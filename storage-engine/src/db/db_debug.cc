// Read-only introspection for the inspector UI. Pins a view the same way
// reads do and builds the JSON without holding the mutex.
#include "db_impl.h"
#include "db_iter.h"
#include "../util/coding.h"
#include "../util/json_builder.h"
#include <algorithm>
#include <deque>
#include <filesystem>

namespace lakestore {

namespace {

constexpr size_t kMaxValuePreview = 128;  // bytes of a value shown per entry
constexpr size_t kMaxVersionsPerKey = 3;  // memtable versions listed per key
constexpr size_t kMaxSSTEntries = 5000;   // SSTable entries listed per dump
constexpr size_t kMaxWALRecords = 2000;   // WAL records listed per dump

// One decoded internal entry: {"key":..,"seq":..,"type":"PUT|DEL","value":..}
void AppendEntry(std::string* out, const Slice& encoded_key, const Slice& value) {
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

void AppendMemTableJSON(std::string* out, const MemTable* mem, size_t max_entries) {
    size_t total = mem->NumEntries();
    out->append("{");
    json::KV(out, "memory_bytes", mem->ApproximateMemoryUsage());
    out->append(",\"entries\":[");
    std::unique_ptr<Iterator> it(mem->NewIterator());
    size_t listed = 0, versions = 0;
    std::string last_key;
    if (max_entries > 0) it->SeekToFirst();
    for (; listed < max_entries && it->Valid(); it->Next()) {
        Slice user_key = ExtractUserKey(it->key());
        versions = user_key == Slice(last_key) ? versions + 1 : 1;
        if (versions > kMaxVersionsPerKey) continue;
        last_key = user_key.ToString();
        if (listed++ > 0) out->append(",");
        AppendEntry(out, it->key(), it->value());
    }
    out->append("],");
    json::KV(out, "entry_count", total);
    out->append(",");
    json::KVBool(out, "entries_capped", total > listed);
    out->append("}");
}

// Decode a WriteBatch ops payload ([type][klen][key]([vlen][val]))* to JSON.
void AppendOpsJSON(std::string* out, Slice input) {
    out->append("[");
    bool first = true;
    while (input.size > 0) {
        char type = input.data[0];
        input.data++; input.size--;

        uint32_t key_len = 0;
        if (!GetVarint32(&input, &key_len) || input.size < key_len) break;
        Slice key(input.data, key_len);
        input.data += key_len; input.size -= key_len;

        if (!first) out->append(",");
        first = false;
        out->append("{\"op\":\"");
        if (type == kTypeValue) {
            uint32_t val_len = 0;
            if (!GetVarint32(&input, &val_len) || input.size < val_len) {
                out->append("CORRUPT\"}");
                break;
            }
            Slice val(input.data, val_len);
            input.data += val_len; input.size -= val_len;
            out->append("PUT\",");
            json::KVStr(out, "key", key);
            out->append(",");
            json::KV(out, "value_len", val.size);
            out->append(",");
            Slice preview(val.data, val.size < kMaxValuePreview ? val.size : kMaxValuePreview);
            json::KVStr(out, "value", preview);
            if (val.size > kMaxValuePreview) out->append(",\"value_truncated\":true");
        } else {
            out->append("DEL\",");
            json::KVStr(out, "key", key);
        }
        out->append("}");
    }
    out->append("]");
}

void AppendInternalKeyJSON(std::string* out, const char* name, const InternalKey& ik) {
    out->append("\"");
    out->append(name);
    out->append("\":{");
    json::KVStr(out, "key", Slice(ik.user_key));
    out->append(",");
    json::KV(out, "seq", ik.seq);
    out->append("}");
}

} // namespace

void DBImpl::DebugJSON(std::string* out, size_t max_entries) {
    ReadView view;
    uint64_t log_num, imm_log_num;
    std::deque<Event> events;
    std::string activity, error;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        view = {mem_, imm_, current_version_, last_sequence_};
        log_num = log_file_number_;
        imm_log_num = imm_log_file_number_;
        events = events_;
        activity = bg_activity_;
        if (!bg_error_.ok()) error = bg_error_.ToString();
    }
    const auto& [mem, imm, current, last_seq] = view;

    out->clear();
    out->append("{");
    json::KV(out, "last_sequence", last_seq);
    out->append(",");
    json::KV(out, "active_wal_file", log_num);
    out->append(",");
    json::KV(out, "imm_wal_file", imm_log_num);
    out->append(",");
    json::KV(out, "write_buffer_size", options_.write_buffer_size);
    out->append(",");
    json::KV(out, "l0_compaction_trigger", options_.l0_compaction_trigger);
    out->append(",");
    json::KV(out, "l0_stall_trigger", options_.l0_stall_trigger);
    out->append(",");
    json::KV(out, "target_file_size", options_.target_file_size);

    out->append(",");
    json::KVStr(out, "background", Slice(activity));
    out->append(",");
    json::KVStr(out, "error", Slice(error));

    out->append(",\"stats\":{");
    json::KV(out, "memtable_flushes", stat_flushes_.load(std::memory_order_relaxed));
    out->append(",");
    json::KV(out, "major_compactions", stat_major_compactions_.load(std::memory_order_relaxed));
    out->append(",");
    json::KV(out, "write_stalls", stat_write_stalls_.load(std::memory_order_relaxed));
    out->append(",");
    json::KV(out, "compacted_bytes", stat_compacted_bytes_.load(std::memory_order_relaxed));
    const std::pair<const char*, uint64_t> counters[] = {
        {"user_bytes", stat_user_bytes_},
        {"table_bytes_written", stat_table_bytes_},
        {"gets", stat_gets_},
        {"writes", stat_writes_},
        {"write_groups", stat_write_groups_},
        {"bloom_checks", read_stats_.bloom_checks},
        {"bloom_skips", read_stats_.bloom_skips},
    };
    for (const auto& [name, value] : counters) {
        out->append(",");
        json::KV(out, name, value);
    }
    out->append("}");

    out->append(",\"block_cache\":{");
    if (block_cache_) {
        json::KV(out, "used_bytes", block_cache_->TotalCharge());
        out->append(",");
        json::KV(out, "capacity_bytes", block_cache_->Capacity());
        out->append(",");
        json::KV(out, "hits", read_stats_.cache_hits);
        out->append(",");
        json::KV(out, "misses", read_stats_.cache_misses);
    } else {
        json::KV(out, "used_bytes", 0);
        out->append(",");
        json::KV(out, "capacity_bytes", 0);
    }
    out->append("}");

    out->append(",\"memtable\":");
    AppendMemTableJSON(out, mem.get(), max_entries);
    out->append(",\"immutable_memtable\":");
    if (imm) {
        AppendMemTableJSON(out, imm.get(), max_entries);
    } else {
        out->append("null");
    }

    // Per level: files, total size, and the compaction threshold so the UI
    // can show "how close is this level to compacting".
    out->append(",\"levels\":[");
    uint64_t max_bytes = options_.max_bytes_for_level_base;
    for (int level = 0; level < kNumLevels; level++) {
        if (level > 0) out->append(",");
        out->append("{\"level\":");
        out->append(std::to_string(level));
        out->append(",");
        json::KV(out, "total_bytes", current->LevelSize(level));
        out->append(",");
        if (level == 0) {
            json::KV(out, "compaction_trigger_files", options_.l0_compaction_trigger);
        } else {
            json::KV(out, "max_bytes", max_bytes);
            max_bytes *= 10;
        }
        out->append(",\"files\":[");
        const auto& files = current->Files(level);
        for (size_t i = 0; i < files.size(); i++) {
            if (i > 0) out->append(",");
            const FileMetaData& f = files[i];
            out->append("{");
            json::KV(out, "number", f.number);
            out->append(",");
            json::KV(out, "size_bytes", f.file_size);
            out->append(",");
            json::KVStr(out, "smallest_key", Slice(f.smallest.user_key));
            out->append(",");
            json::KVStr(out, "largest_key", Slice(f.largest.user_key));
            out->append(",");
            json::KV(out, "smallest_seq", f.smallest.seq);
            out->append(",");
            json::KV(out, "largest_seq", f.largest.seq);
            out->append("}");
        }
        out->append("]}");
    }
    out->append("],\"events\":[");
    bool first = true;
    for (const Event& e : events) {
        if (!first) out->append(",");
        first = false;
        out->append("{");
        json::KV(out, "id", e.id);
        out->append(",");
        json::KV(out, "ts", static_cast<uint64_t>(e.ts_ms));
        out->append(",");
        json::KVStr(out, "type", Slice(e.type));
        out->append(",\"detail\":");
        out->append(e.detail);
        out->append("}");
    }
    out->append("]}");
}

namespace {

constexpr size_t kMaxVersions = 5;
constexpr size_t kNeighbors = 3;

Slice Preview(const std::string& v) {
    return Slice(v.data(), std::min(v.size(), kMaxValuePreview));
}

void AppendVersion(std::string* out, SequenceNumber seq, ValueType type, const std::string& value) {
    json::KV(out, "seq", seq);
    out->append(",\"type\":\"");
    out->append(type == kTypeValue ? "PUT" : "DEL");
    out->append("\",");
    json::KVStr(out, "value", Preview(value));
}

// How a lookup finds key in the skip list. Long runs are cut short.
void AppendSkipListPath(std::string* out, const MemTable* mem, const InternalKey& target) {
    constexpr size_t kMaxPassed = 4;
    size_t comparisons = 0;
    auto path = mem->TracePath(target, &comparisons);
    out->append("\"skiplist\":{");
    json::KV(out, "comparisons", comparisons);
    out->append(",\"levels\":[");
    for (size_t i = 0; i < path.size(); i++) {
        const auto& p = path[i];
        if (i > 0) out->append(",");
        out->append("{");
        json::KV(out, "level", p.level);
        out->append(",");
        json::KV(out, "moves", p.passed.size());
        out->append(",\"passed\":[");
        size_t from = p.passed.size() > kMaxPassed ? p.passed.size() - kMaxPassed : 0;
        for (size_t j = from; j < p.passed.size(); j++) {
            if (j > from) out->append(",");
            out->append("\"");
            json::EscapeTo(out, Slice(p.passed[j]));
            out->append("\"");
        }
        out->append("],");
        json::KVStr(out, "stopped_at", Slice(p.stopped_at));
        out->append("}");
    }
    out->append("]}");
}

// The entries around key, leaving out other reserved keys and all but the
// newest kNeighbors versions of each.
void AppendMemTableAround(std::string* out, const MemTable* mem, const Slice& key, uint64_t log,
                          size_t limit) {
    struct Row {
        std::string key;
        KeyVersion version;
    };
    std::deque<Row> rows;
    size_t before = 0, after = 0, versions = 0;
    std::string last;
    std::unique_ptr<Iterator> it(mem->NewIterator());
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        Slice user_key = ExtractUserKey(it->key());
        if (user_key.size > 0 && user_key.data[0] == '\0') continue;
        versions = Slice(last) == user_key ? versions + 1 : 1;
        last = user_key.ToString();
        int order = user_key.compare(key);
        if (versions > kNeighbors || (order > 0 && after >= kNeighbors)) {
            (order < 0 ? before : after)++;
            continue;
        }
        uint64_t tag = ExtractTag(it->key());
        rows.push_back({last, {tag >> 8, static_cast<ValueType>(tag & 0xff), it->value().ToString()}});
        if (order > 0) after++;
        if (order < 0 && rows.size() > kNeighbors) {
            rows.pop_front();
            before++;
        }
    }

    size_t shown_after = 0;
    out->append("{");
    json::KV(out, "log", log);
    out->append(",");
    json::KV(out, "entries", mem->NumEntries());
    out->append(",");
    json::KV(out, "bytes", mem->ApproximateMemoryUsage());
    out->append(",");
    json::KV(out, "limit", limit);
    out->append(",");
    AppendSkipListPath(out, mem, InternalKey{key.ToString(), kMaxSequenceNumber, kTypeValue});
    out->append(",\"rows\":[");
    for (size_t i = 0; i < rows.size(); i++) {
        if (Slice(rows[i].key).compare(key) > 0) shown_after++;
        if (i > 0) out->append(",");
        out->append("{");
        json::KVStr(out, "key", Slice(rows[i].key));
        out->append(",");
        AppendVersion(out, rows[i].version.seq, rows[i].version.type, rows[i].version.value);
        out->append("}");
    }
    out->append("],");
    json::KV(out, "before", before);
    out->append(",");
    json::KV(out, "after", after - shown_after);
    out->append("}");
}

} // namespace

void DBImpl::DebugKeyJSON(const Slice& key, std::string* out) {
    ReadView view;
    uint64_t log_num, imm_log_num;
    std::deque<LogRecord> records;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        view = {mem_, imm_, current_version_, last_sequence_};
        log_num = log_file_number_;
        imm_log_num = imm_log_file_number_;
        records = recent_log_;
    }

    out->assign("{");
    json::KVStr(out, "key", key);
    out->append(",\"wal\":{");
    json::KV(out, "file", log_num);
    std::error_code ec;
    auto size = std::filesystem::file_size(dbname_ + "/" + std::to_string(log_num) + ".log", ec);
    out->append(",");
    json::KV(out, "bytes", ec ? 0 : size);
    out->append(",\"records\":[");
    for (size_t i = 0; i < records.size(); i++) {
        const LogRecord& r = records[i];
        if (i > 0) out->append(",");
        out->append("{");
        json::KV(out, "count", r.count);
        out->append(",");
        json::KV(out, "bytes", r.bytes);
        out->append(",");
        json::KVStr(out, "key", Slice(r.key));
        out->append(",");
        json::KV(out, "log_ns", r.log_ns);
        out->append(",");
        json::KV(out, "insert_ns", r.insert_ns);
        out->append(",");
        AppendVersion(out, r.seq, r.type, r.value);
        out->append("}");
    }
    out->append("]},\"memtable\":");
    AppendMemTableAround(out, view.mem.get(), key, log_num, options_.write_buffer_size);
    out->append(",\"frozen\":");
    if (view.imm) {
        AppendMemTableAround(out, view.imm.get(), key, imm_log_num, options_.write_buffer_size);
    } else {
        out->append("null");
    }
    out->append(",\"cache\":{");
    json::KV(out, "bytes", block_cache_ ? block_cache_->TotalCharge() : 0);
    out->append(",");
    json::KV(out, "limit", block_cache_ ? block_cache_->Capacity() : 0);

    out->append("},\"levels\":[");
    uint64_t max_bytes = options_.max_bytes_for_level_base;
    for (int level = 0; level < kNumLevels; level++) {
        if (level > 0) out->append(",");
        out->append("{");
        json::KV(out, "level", level);
        out->append(",");
        json::KV(out, "bytes", view.version->LevelSize(level));
        out->append(",");
        if (level == 0) {
            json::KV(out, "max_files", options_.l0_compaction_trigger);
        } else {
            json::KV(out, "max_bytes", max_bytes);
            max_bytes *= 10;
        }
        out->append(",\"files\":[");
        bool first = true;
        for (const FileMetaData& f : view.version->Files(level)) {
            if (!first) out->append(",");
            first = false;
            bool covers = key.compare(Slice(f.smallest.user_key)) >= 0 &&
                          key.compare(Slice(f.largest.user_key)) <= 0;
            out->append("{");
            json::KV(out, "number", f.number);
            out->append(",");
            json::KV(out, "bytes", f.file_size);
            out->append(",");
            json::KVStr(out, "smallest", Slice(f.smallest.user_key));
            out->append(",");
            json::KVStr(out, "largest", Slice(f.largest.user_key));
            out->append(",");
            json::KVBool(out, "covers", covers);
            out->append(",\"versions\":[");
            TableProbe probe;
            std::shared_ptr<SSTableReader> reader;
            if (covers && table_cache_->GetReader(f.number, &reader).ok() &&
                reader->Probe(key, nullptr, kMaxVersions, &probe).ok()) {
                for (size_t i = 0; i < probe.versions.size(); i++) {
                    const KeyVersion& v = probe.versions[i];
                    if (i > 0) out->append(",");
                    out->append("{");
                    AppendVersion(out, v.seq, v.type, v.value);
                    out->append("}");
                }
            }
            out->append("]}");
        }
        out->append("]}");
    }
    out->append("]}");
}

// Replays the read path for one key and reports what each layer answers.
void DBImpl::DebugGetJSON(const Slice& key, std::string* out) {
    ReadView view = AcquireView();
    LookupKey lkey(key, view.sequence);

    out->assign("{");
    json::KVStr(out, "key", key);
    out->append(",\"steps\":[");

    bool first = true;
    bool done = false;
    std::string outcome = "not_found";
    auto open_step = [&](const std::string& where, uint64_t file, const char* result) {
        if (!first) out->append(",");
        first = false;
        out->append("{");
        json::KVStr(out, "where", Slice(where));
        out->append(",");
        json::KV(out, "file", file);
        out->append(",\"result\":\"");
        out->append(result);
        out->append("\"");
    };
    auto found = [&](SequenceNumber seq, ValueType type, const std::string& value) {
        done = true;
        outcome = type == kTypeValue ? "found" : "deleted";
        out->append(",");
        AppendVersion(out, seq, type, value);
    };

    auto probe_mem = [&](const char* where, const MemTable* mem) {
        std::unique_ptr<Iterator> it(mem->NewIterator());
        std::string target = lkey.internal_key().Encode();
        it->Seek(Slice(target));
        if (!it->Valid() || ExtractUserKey(it->key()) != key) {
            open_step(where, 0, "miss");
        } else {
            uint64_t tag = ExtractTag(it->key());
            ValueType type = static_cast<ValueType>(tag & 0xff);
            open_step(where, 0, type == kTypeValue ? "hit" : "tombstone");
            found(tag >> 8, type, it->value().ToString());
        }
        out->append(",");
        json::KV(out, "entries", mem->NumEntries());
        out->append(",");
        AppendSkipListPath(out, mem, lkey.internal_key());
        out->append("}");
    };
    probe_mem("memtable", view.mem.get());
    if (!done && view.imm) probe_mem("immutable", view.imm.get());

    auto probe_file = [&](int level, const FileMetaData& f) {
        std::string where = "L" + std::to_string(level);
        auto range = [&]() {
            out->append(",");
            json::KVStr(out, "smallest", Slice(f.smallest.user_key));
            out->append(",");
            json::KVStr(out, "largest", Slice(f.largest.user_key));
        };
        if (key.compare(Slice(f.smallest.user_key)) < 0 ||
            key.compare(Slice(f.largest.user_key)) > 0) {
            open_step(where, f.number, "out_of_range");
            range();
            out->append("}");
            return;
        }

        std::shared_ptr<SSTableReader> reader;
        TableProbe probe;
        Status s = table_cache_->GetReader(f.number, &reader);
        if (s.ok()) s = reader->Probe(key, block_cache_.get(), 1, &probe);
        if (!s.ok()) {
            open_step(where, f.number, "error");
            done = true;
            outcome = "error";
        } else if (!probe.bloom_maybe) {
            open_step(where, f.number, "bloom_skip");
        } else if (probe.versions.empty()) {
            open_step(where, f.number, "bloom_false_positive");
        } else {
            const KeyVersion& v = probe.versions[0];
            open_step(where, f.number, v.type == kTypeValue ? "hit" : "tombstone");
            found(v.seq, v.type, v.value);
        }
        range();
        out->append(",");
        json::KV(out, "block", probe.block);
        out->append(",");
        json::KV(out, "block_count", probe.block_count);
        out->append(",");
        json::KV(out, "block_size", probe.block_size);
        out->append(",");
        json::KV(out, "block_entries", probe.block_entries);
        out->append(",");
        json::KVBool(out, "cached", probe.cached);
        out->append(",");
        json::KV(out, "bloom_bits", probe.bloom_bits);
        out->append(",\"bloom\":[");
        for (size_t i = 0; i < probe.bloom_probes.size(); i++) {
            if (i > 0) out->append(",");
            out->append("{");
            json::KV(out, "bit", probe.bloom_probes[i].first);
            out->append(",");
            json::KVBool(out, "set", probe.bloom_probes[i].second);
            out->append("}");
        }
        out->append("],\"index\":[");
        for (size_t i = 0; i < probe.index.size(); i++) {
            if (i > 0) out->append(",");
            out->append("{");
            json::KV(out, "block", probe.index[i].first);
            out->append(",");
            json::KVStr(out, "last_key", Slice(probe.index[i].second));
            out->append("}");
        }
        out->append("],\"entries\":[");
        for (size_t i = 0; i < probe.entries.size(); i++) {
            const auto& [k, v] = probe.entries[i];
            if (i > 0) out->append(",");
            out->append("{");
            json::KVStr(out, "key", Slice(k));
            out->append(",");
            AppendVersion(out, v.seq, v.type, v.value);
            out->append("}");
        }
        out->append("]}");
    };
    const auto& l0 = view.version->Files(0);
    for (auto it = l0.rbegin(); it != l0.rend() && !done; ++it) probe_file(0, *it);
    for (int level = 1; level < kNumLevels && !done; level++) {
        const FileMetaData* f = view.version->FindFileInLevel(level, key);
        if (f != nullptr) {
            probe_file(level, *f);
        } else if (!view.version->Files(level).empty()) {
            open_step("L" + std::to_string(level), 0, "no_file_covers_key");
            out->append("}");
        }
    }

    out->append("],");
    json::KVStr(out, "outcome", Slice(outcome));
    out->append("}");
}

Status DBImpl::DebugSSTableJSON(uint64_t file_number, std::string* out) {
    std::shared_ptr<SSTableReader> reader;
    Status s = table_cache_->GetReader(file_number, &reader);
    if (!s.ok()) {
        return Status::NotFound("SSTable " + std::to_string(file_number) + " not found");
    }
    return reader->DebugJSON(out, kMaxSSTEntries);
}

Status DBImpl::DebugWALJSON(uint64_t file_number, std::string* out) {
    std::string filename = dbname_ + "/" + std::to_string(file_number) + ".log";
    if (!std::filesystem::exists(filename)) {
        return Status::NotFound("WAL " + filename + " not found");
    }

    std::error_code ec;
    out->clear();
    out->append("{");
    json::KV(out, "file_number", file_number);
    out->append(",");
    json::KV(out, "file_size", std::filesystem::file_size(filename, ec));
    out->append(",\"records\":[");

    size_t count = 0;
    WAL::ReadAll(filename, [&](const Slice& record) {
        if (count < kMaxWALRecords) {
            if (count > 0) out->append(",");
            out->append("{");
            SequenceNumber seq;
            uint32_t op_count;
            Slice payload;
            if (DecodeBatchRecord(record, &seq, &op_count, &payload)) {
                json::KV(out, "seq", seq);
                out->append(",");
                json::KV(out, "op_count", op_count);
                out->append(",");
                json::KV(out, "bytes", record.size);
                out->append(",\"ops\":");
                AppendOpsJSON(out, payload);
            } else {
                json::KVBool(out, "unparseable", true);
                out->append(",");
                json::KV(out, "bytes", record.size);
            }
            out->append("}");
        }
        count++;
        return Status::OK();
    });

    out->append("],");
    json::KV(out, "record_count", count);
    out->append(",");
    json::KVBool(out, "records_capped", count > kMaxWALRecords);
    out->append("}");
    return Status::OK();
}

Status DBImpl::DebugManifestJSON(uint64_t file_number, std::string* out) {
    std::string filename = dbname_ + "/MANIFEST-" + std::to_string(file_number);
    if (!std::filesystem::exists(filename)) {
        return Status::NotFound(filename + " not found");
    }

    out->clear();
    out->append("{");
    json::KV(out, "file_number", file_number);
    out->append(",\"edits\":[");

    size_t count = 0;
    WAL::ReadAll(filename, [&](const Slice& record) {
        VersionEdit edit;
        if (count > 0) out->append(",");
        out->append("{");
        if (edit.DecodeFrom(record).ok()) {
            bool first = true;
            auto sep = [&]() { if (!first) out->append(","); first = false; };
            if (edit.log_number_) {
                sep(); json::KV(out, "log_number", *edit.log_number_);
            }
            if (edit.next_file_number_) {
                sep(); json::KV(out, "next_file_number", *edit.next_file_number_);
            }
            if (edit.last_sequence_) {
                sep(); json::KV(out, "last_sequence", *edit.last_sequence_);
            }
            sep();
            out->append("\"added_files\":[");
            for (size_t i = 0; i < edit.new_files_.size(); i++) {
                if (i > 0) out->append(",");
                const FileMetaData& f = edit.new_files_[i];
                out->append("{");
                json::KV(out, "level", f.level);
                out->append(",");
                json::KV(out, "number", f.number);
                out->append(",");
                json::KV(out, "size_bytes", f.file_size);
                out->append(",");
                AppendInternalKeyJSON(out, "smallest", f.smallest);
                out->append(",");
                AppendInternalKeyJSON(out, "largest", f.largest);
                out->append("}");
            }
            out->append("],\"deleted_files\":[");
            for (size_t i = 0; i < edit.deleted_files_.size(); i++) {
                if (i > 0) out->append(",");
                out->append("{");
                json::KV(out, "level", edit.deleted_files_[i].first);
                out->append(",");
                json::KV(out, "number", edit.deleted_files_[i].second);
                out->append("}");
            }
            out->append("]");
        } else {
            json::KVBool(out, "unparseable", true);
        }
        out->append("}");
        count++;
        return Status::OK();
    });

    out->append("],");
    json::KV(out, "edit_count", count);
    out->append("}");
    return Status::OK();
}

} // namespace lakestore
