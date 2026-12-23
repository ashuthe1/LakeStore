#include "sstable_reader.h"
#include "sstable_writer.h" // for kFooterSize / kTableMagicNumber
#include "../util/coding.h"
#include "../util/crc32c.h"
#include "../util/json_builder.h"
#include "../cache/lru_cache.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <cmath>
#include <cstring>
#include <memory>

namespace lakestore {

Status SSTableReader::ReadRaw(uint64_t offset, uint64_t size, std::unique_ptr<char[]>* out) const {
    const uint64_t trailer = checksummed_ ? kBlockTrailerSize : 0;
    if (offset > file_size_ || size > file_size_ || offset + size + trailer > file_size_) {
        return Corrupt("block handle out of range");
    }

    std::unique_ptr<char[]> buf(new char[size + trailer]);
    size_t have = 0;
    while (have < size + trailer) {
        ssize_t r = ::pread(fd_, buf.get() + have, size + trailer - have, offset + have);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return Status::IOError("short read in table " + std::to_string(file_number_));
        have += static_cast<size_t>(r);
    }
    if (checksummed_ && crc32c::Value(buf.get(), size) != DecodeFixed32(buf.get() + size)) {
        return Corrupt("block checksum mismatch at offset " + std::to_string(offset));
    }
    *out = std::move(buf);
    return Status::OK();
}

Status SSTableReader::ReadBlock(uint64_t offset, size_t size, Block** block) const {
    std::unique_ptr<char[]> buf;
    Status s = ReadRaw(offset, size, &buf);
    if (!s.ok()) return s;
    if (size < sizeof(uint32_t) ||
        DecodeFixed32(buf.get() + size - sizeof(uint32_t)) > size / sizeof(uint32_t) - 1) {
        return Corrupt("malformed block at offset " + std::to_string(offset));
    }
    *block = new Block(buf.release(), size);
    return Status::OK();
}

Status SSTableReader::Corrupt(const std::string& what) const {
    return Status::Corruption("table " + std::to_string(file_number_) + ": " + what);
}

bool SSTableReader::MayContain(const Slice& user_key) const {
    return filter_data_.empty() || BloomFilter::MayContain(filter_data_, user_key);
}

Status SSTableReader::GetBlock(const ReadOptions& opts, uint64_t offset, size_t size,
                               std::shared_ptr<Block>* block) const {
    if (opts.block_cache) {
        *block = opts.block_cache->Lookup(file_number_, offset);
        if (opts.stats) {
            (*block ? opts.stats->cache_hits : opts.stats->cache_misses)
                .fetch_add(1, std::memory_order_relaxed);
        }
        if (*block) return Status::OK();
    }

    Block* raw_block = nullptr;
    Status s = ReadBlock(offset, size, &raw_block);
    if (!s.ok()) return s;

    block->reset(raw_block);
    if (opts.block_cache && opts.fill_cache) {
        opts.block_cache->Insert(file_number_, offset, *block, size);
    }
    return Status::OK();
}

Status SSTableReader::Open(const std::string& filename, uint64_t file_number,
                           SSTableReader** reader) {
    *reader = nullptr;

    int fd = ::open(filename.c_str(), O_RDONLY);
    if (fd < 0) return Status::IOError("Could not open SSTable: " + filename);

    struct stat st;
    ::fstat(fd, &st);
    uint64_t size = st.st_size;

    if (size < kFooterSize) {
        ::close(fd);
        return Status::Corruption("File too short: " + filename);
    }

    char footer_buf[kFooterSize];
    if (::pread(fd, footer_buf, kFooterSize, size - kFooterSize) !=
        static_cast<ssize_t>(kFooterSize)) {
        ::close(fd);
        return Status::IOError("Failed to read footer: " + filename);
    }

    uint64_t magic = DecodeFixed64(footer_buf + 32);
    if (magic != kTableMagicNumber && magic != kTableMagicNumberV1) {
        ::close(fd);
        return Status::Corruption("Bad magic number: " + filename);
    }

    uint64_t filter_offset = DecodeFixed64(footer_buf);
    uint64_t filter_size   = DecodeFixed64(footer_buf + 8);
    uint64_t index_offset  = DecodeFixed64(footer_buf + 16);
    uint64_t index_size    = DecodeFixed64(footer_buf + 24);

    SSTableReader* r = new SSTableReader();
    r->fd_ = fd;
    r->file_size_ = size;
    r->file_number_ = file_number;
    r->checksummed_ = (magic == kTableMagicNumber);

    Status s = r->ReadBlock(index_offset, index_size, &r->index_block_);
    if (!s.ok()) {
        delete r;
        return s;
    }

    if (filter_size > 0) {
        std::unique_ptr<char[]> filter;
        s = r->ReadRaw(filter_offset, filter_size, &filter);
        if (!s.ok()) {
            delete r;
            return s;
        }
        r->filter_data_.assign(filter.get(), filter_size);
    }

    *reader = r;
    return Status::OK();
}

SSTableReader::~SSTableReader() {
    if (fd_ >= 0) ::close(fd_);
    delete index_block_;
}

Status SSTableReader::Get(const ReadOptions& opts, const Slice& internal_key,
                          std::string* value, TableLookup* result) {
    *result = TableLookup::kAbsent;
    Slice user_key = ExtractUserKey(internal_key);

    bool may_contain = MayContain(user_key);
    if (opts.stats) {
        opts.stats->bloom_checks.fetch_add(1, std::memory_order_relaxed);
        if (!may_contain) opts.stats->bloom_skips.fetch_add(1, std::memory_order_relaxed);
    }
    if (!may_contain) return Status::OK();

    std::unique_ptr<lakestore::Iterator> iiter(index_block_->NewIterator());
    iiter->Seek(internal_key);

    if (!iiter->Valid()) return Status::OK(); // Past the largest key

    Slice handle_val = iiter->value();
    uint64_t block_offset, block_size;
    if (!GetVarint64(&handle_val, &block_offset) ||
        !GetVarint64(&handle_val, &block_size)) {
        return Corrupt("bad block handle in index");
    }

    std::shared_ptr<Block> data_block;
    Status s = GetBlock(opts, block_offset, block_size, &data_block);
    if (!s.ok()) return s;

    std::unique_ptr<lakestore::Iterator> diter(data_block->NewIterator());
    diter->Seek(internal_key);

    if (diter->Valid()) {
        // Seek landed on the newest entry with the same user key whose
        // sequence <= snapshot, OR on a later user key entirely.
        if (ExtractUserKey(diter->key()) == user_key) {
            if ((ExtractTag(diter->key()) & 0xff) == kTypeValue) {
                *value = diter->value().ToString();
                *result = TableLookup::kFound;
            } else {
                *result = TableLookup::kDeleted;
            }
        }
    }
    return Status::OK();
}

lakestore::Iterator* SSTableReader::NewIterator(const ReadOptions& opts) const {
    return new TableIterator(this, nullptr, opts);
}

namespace {
// One decoded internal entry for the inspector.
void AppendEntryJSON(std::string* out, const Slice& encoded_key, const Slice& value) {
    constexpr size_t kMaxValuePreview = 128;
    InternalKey ik = InternalKey::Decode(encoded_key);
    out->append("{");
    json::KVStr(out, "key", Slice(ik.user_key));
    out->append(",");
    json::KV(out, "seq", ik.seq);
    out->append(",\"type\":\"");
    out->append(ik.type == kTypeValue ? "PUT" : "DEL");
    out->append("\",");
    json::KV(out, "value_len", value.size);
    out->append(",");
    Slice preview(value.data, value.size < kMaxValuePreview ? value.size : kMaxValuePreview);
    json::KVStr(out, "value", preview);
    if (value.size > kMaxValuePreview) {
        out->append(",\"value_truncated\":true");
    }
    out->append("}");
}
} // namespace

Status SSTableReader::DebugJSON(std::string* out, size_t max_entries) const {
    constexpr size_t kMaxBlocksListed = 500;
    ReadOptions no_cache; // never pollute the cache from the inspector
    no_cache.block_cache = nullptr;
    no_cache.fill_cache = false;

    out->clear();
    out->append("{");
    json::KV(out, "file_number", file_number_);
    out->append(",");
    json::KV(out, "file_size", file_size_);

    // --- Bloom filter statistics ---
    out->append(",\"bloom\":{");
    if (!filter_data_.empty()) {
        size_t bytes = filter_data_.size();
        int k = static_cast<uint8_t>(filter_data_[bytes - 1]);
        size_t bits = (bytes - 1) * 8;
        size_t set = 0;
        for (size_t i = 0; i + 1 < bytes; i++) {
            set += __builtin_popcount(static_cast<uint8_t>(filter_data_[i]));
        }
        double fill = bits > 0 ? static_cast<double>(set) / bits : 0.0;
        json::KV(out, "size_bytes", bytes);
        out->append(",");
        json::KV(out, "bits", bits);
        out->append(",");
        json::KV(out, "bits_set", set);
        out->append(",");
        json::KV(out, "hash_probes_k", k);
        out->append(",");
        json::KVDouble(out, "fill_ratio", fill);
        out->append(",");
        // A lookup false-positives only if all k probed bits are set.
        json::KVDouble(out, "est_false_positive_rate", std::pow(fill, k));
    } else {
        json::KV(out, "size_bytes", 0);
    }
    out->append("}");

    // --- Data block map (via the index block) ---
    out->append(",\"blocks\":[");
    size_t block_count = 0;
    uint64_t data_bytes = 0;
    {
        std::unique_ptr<lakestore::Iterator> iiter(index_block_->NewIterator());
        for (iiter->SeekToFirst(); iiter->Valid(); iiter->Next()) {
            Slice handle_val = iiter->value();
            uint64_t offset, size;
            if (!GetVarint64(&handle_val, &offset) || !GetVarint64(&handle_val, &size)) {
                break;
            }
            data_bytes += size;
            if (block_count < kMaxBlocksListed) {
                if (block_count > 0) out->append(",");
                // Read the block (uncached) for its first key + entry count.
                std::string first_key;
                size_t entries = 0;
                Block* raw = nullptr;
                if (ReadBlock(offset, size, &raw).ok()) {
                    std::unique_ptr<lakestore::Iterator> diter(raw->NewIterator());
                    for (diter->SeekToFirst(); diter->Valid(); diter->Next()) {
                        if (entries == 0) {
                            first_key = ExtractUserKey(diter->key()).ToString();
                        }
                        entries++;
                    }
                    delete raw;
                }
                InternalKey last = InternalKey::Decode(iiter->key());
                out->append("{");
                json::KV(out, "offset", offset);
                out->append(",");
                json::KV(out, "size", size);
                out->append(",");
                json::KV(out, "entries", entries);
                out->append(",");
                json::KVStr(out, "first_key", Slice(first_key));
                out->append(",");
                json::KVStr(out, "last_key", Slice(last.user_key));
                out->append("}");
            }
            block_count++;
        }
    }
    out->append("],");
    json::KV(out, "block_count", block_count);
    out->append(",");
    json::KVBool(out, "blocks_capped", block_count > kMaxBlocksListed);
    out->append(",");
    json::KV(out, "data_bytes", data_bytes);

    // --- Decoded entries ---
    out->append(",\"entries\":[");
    size_t count = 0;
    std::unique_ptr<lakestore::Iterator> it(NewIterator(no_cache));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        if (count < max_entries) {
            if (count > 0) out->append(",");
            AppendEntryJSON(out, it->key(), it->value());
        }
        count++;
    }
    out->append("],");
    json::KV(out, "entry_count", count);
    out->append(",");
    json::KVBool(out, "entries_capped", count > max_entries);
    out->append("}");
    return Status::OK();
}

Status SSTableReader::Probe(const Slice& user_key, const LRUCache* cache, size_t max_versions,
                            TableProbe* probe) const {
    constexpr size_t kAround = 2;
    *probe = TableProbe();
    probe->bloom_maybe = MayContain(user_key);
    probe->bloom_probes = BloomFilter::Probes(filter_data_, user_key);
    probe->bloom_bits = filter_data_.empty() ? 0 : (filter_data_.size() - 1) * 8;

    InternalKey newest{user_key.ToString(), kMaxSequenceNumber, kTypeValue};
    std::string target = newest.Encode();
    auto version = [](const lakestore::Iterator* it) {
        uint64_t tag = ExtractTag(it->key());
        return KeyVersion{tag >> 8, static_cast<ValueType>(tag & 0xff), it->value().ToString()};
    };

    std::unique_ptr<lakestore::Iterator> index(index_block_->NewIterator());
    for (index->SeekToFirst(); index->Valid(); index->Next()) {
        size_t number = ++probe->block_count;
        bool before = CompareEncodedInternalKeys(index->key(), Slice(target)) < 0;
        if (before || probe->block == 0 || number == probe->block + 1) {
            probe->index.push_back({number, ExtractUserKey(index->key()).ToString()});
            if (before && probe->index.size() > 1) probe->index.erase(probe->index.begin());
        }
        if (before || probe->block != 0) continue;
        probe->block = number;

        Slice handle = index->value();
        uint64_t offset;
        if (!GetVarint64(&handle, &offset) || !GetVarint64(&handle, &probe->block_size)) {
            return Corrupt("bad block handle in index");
        }
        probe->cached = cache != nullptr && cache->Contains(file_number_, offset);
        Block* raw = nullptr;
        Status s = ReadBlock(offset, probe->block_size, &raw);
        if (!s.ok()) return s;
        std::unique_ptr<Block> block(raw);
        std::unique_ptr<lakestore::Iterator> it(block->NewIterator());
        size_t after = 0;
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
            probe->block_entries++;
            int order = ExtractUserKey(it->key()).compare(user_key);
            if (order >= 0 && ++after > kAround + 1) continue;
            probe->entries.push_back({ExtractUserKey(it->key()).ToString(), version(it.get())});
            if (order < 0 && probe->entries.size() > kAround) probe->entries.erase(probe->entries.begin());
        }
    }

    ReadOptions uncached;
    uncached.fill_cache = false;
    std::unique_ptr<lakestore::Iterator> it(NewIterator(uncached));
    for (it->Seek(Slice(target)); it->Valid() && probe->versions.size() < max_versions; it->Next()) {
        if (ExtractUserKey(it->key()) != user_key) break;
        probe->versions.push_back(version(it.get()));
    }
    return it->status();
}

// --- TableIterator ---

TableIterator::TableIterator(const SSTableReader* reader,
                             std::shared_ptr<const SSTableReader> pin,
                             const ReadOptions& opts)
    : reader_(reader), pin_(std::move(pin)), opts_(opts),
      index_iter_(reader->index_block_->NewIterator()) {}

bool TableIterator::Valid() const {
    return data_iter_ != nullptr && data_iter_->Valid();
}

void TableIterator::LoadDataBlock() {
    data_iter_.reset();
    data_block_.reset();
    if (!index_iter_->Valid()) return;

    Slice handle_val = index_iter_->value();
    uint64_t block_offset, block_size;
    if (!GetVarint64(&handle_val, &block_offset) ||
        !GetVarint64(&handle_val, &block_size)) {
        status_ = Status::Corruption("Bad block handle in index");
        return;
    }

    Status s = reader_->GetBlock(opts_, block_offset, block_size, &data_block_);
    if (!s.ok()) {
        status_ = s;
        return;
    }
    data_iter_.reset(data_block_->NewIterator());
}

void TableIterator::SkipEmptyBlocksForward() {
    while ((data_iter_ == nullptr || !data_iter_->Valid()) &&
           status_.ok() && index_iter_->Valid()) {
        index_iter_->Next();
        LoadDataBlock();
        if (data_iter_) data_iter_->SeekToFirst();
    }
}

void TableIterator::SeekToFirst() {
    index_iter_->SeekToFirst();
    LoadDataBlock();
    if (data_iter_) data_iter_->SeekToFirst();
    SkipEmptyBlocksForward();
}

void TableIterator::Seek(const Slice& target) {
    index_iter_->Seek(target);
    LoadDataBlock();
    if (data_iter_) data_iter_->Seek(target);
    SkipEmptyBlocksForward();
}

void TableIterator::Next() {
    if (data_iter_) data_iter_->Next();
    SkipEmptyBlocksForward();
}

Slice TableIterator::key() const { return data_iter_->key(); }
Slice TableIterator::value() const { return data_iter_->value(); }

} // namespace lakestore
