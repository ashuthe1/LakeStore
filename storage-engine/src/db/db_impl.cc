#include "db_impl.h"
#include "db_iter.h"
#include "compaction.h"
#include "merging_iterator.h"
#include "../sstable/sstable_writer.h"
#include "../util/coding.h"
#include "../util/file_util.h"
#include "../util/json_builder.h"
#include <sys/file.h>
#include <algorithm>
#include <chrono>
#include <filesystem>

namespace lakestore {

namespace {

constexpr size_t kMaxGroupBytes = 1 << 20;
constexpr size_t kMaxEvents = 200;
constexpr size_t kRecentLogRecords = 5;

int64_t NowMillis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

DBImpl::DBImpl(const Options& options, const std::string& dbpath)
    : options_(options), dbname_(dbpath) {
    if (options_.block_cache_size > 0) {
        block_cache_ = std::make_unique<LRUCache>(options_.block_cache_size);
    }
    manifest_ = std::make_unique<Manifest>(dbname_);
    table_cache_ = std::make_unique<TableCache>(dbname_, options_, options_.table_cache_size);
    current_version_ = std::make_shared<Version>();
}

DBImpl::~DBImpl() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        shutting_down_ = true;
        bg_work_cv_.notify_all();
    }
    if (bg_thread_.joinable()) bg_thread_.join();
    wal_.reset();
    if (lock_fd_ >= 0) ::close(lock_fd_);
}

Status DBImpl::LockDirectory() {
    std::string name = dbname_ + "/LOCK";
    lock_fd_ = ::open(name.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (lock_fd_ < 0) return Status::IOError("open " + name + ": " + std::strerror(errno));
    if (::flock(lock_fd_, LOCK_EX | LOCK_NB) != 0) {
        return Status::IOError(dbname_ + " is already open in another process");
    }
    return Status::OK();
}

// --- Batch record framing ---
// [fixed64 sequence][fixed32 op_count][ops payload]
void DBImpl::EncodeBatchRecord(SequenceNumber seq, uint32_t count,
                               const std::string& payload, std::string* record) {
    record->clear();
    PutFixed64(record, seq);
    PutFixed32(record, count);
    record->append(payload);
}

bool DBImpl::DecodeBatchRecord(const Slice& record, SequenceNumber* seq,
                               uint32_t* count, Slice* payload) {
    if (record.size < 12) return false;
    *seq = DecodeFixed64(record.data);
    *count = DecodeFixed32(record.data + 8);
    *payload = Slice(record.data + 12, record.size - 12);
    return true;
}

Status DBImpl::Open(const Options& options, const std::string& dbpath, DBImpl** dbptr) {
    *dbptr = nullptr;

    std::error_code ec;
    std::filesystem::create_directories(dbpath, ec);
    if (ec) return Status::IOError("Cannot create db directory: " + dbpath);

    std::unique_ptr<DBImpl> impl(new DBImpl(options, dbpath));
    Status s = impl->LockDirectory();
    if (!s.ok()) return s;

    {
        std::unique_lock<std::mutex> lock(impl->mutex_);

        auto base = std::make_shared<Version>();
        s = impl->manifest_->Open(base.get());
        if (!s.ok()) return s;
        impl->current_version_ = base;
        impl->last_sequence_ = impl->manifest_->LastSequence();

        impl->mem_ = std::make_shared<MemTable>();
        s = impl->Recover();
        if (!s.ok()) return s;

        impl->log_file_number_ = impl->manifest_->NextFileNumber();
        impl->wal_ = std::make_unique<WAL>(
            impl->dbname_ + "/" + std::to_string(impl->log_file_number_) + ".log",
            impl->log_file_number_);
        if (!impl->wal_->IsOpen()) return Status::IOError("Cannot create WAL in " + dbpath);

        // Move whatever was replayed into a table so the old logs can go.
        VersionEdit edit;
        if (!impl->mem_->IsEmpty()) {
            s = impl->WriteLevel0Table(impl->mem_.get(), impl->manifest_->NextFileNumber(), &edit);
            if (!s.ok()) return s;
        }
        edit.SetLogNumber(impl->log_file_number_);
        edit.SetLastSequence(impl->last_sequence_);
        s = impl->InstallVersion(&edit);
        if (!s.ok()) return s;
        impl->mem_ = std::make_shared<MemTable>();

        impl->RemoveObsoleteFiles();
        impl->bg_thread_ = std::thread(&DBImpl::BackgroundThreadMain, impl.get());
        impl->MaybeScheduleCompaction();
    }

    *dbptr = impl.release();
    return Status::OK();
}

Status DBImpl::Recover() {
    std::vector<uint64_t> logs;
    for (const auto& entry : std::filesystem::directory_iterator(dbname_)) {
        std::string ext = entry.path().extension().string();
        uint64_t num;
        if ((ext != ".log" && ext != ".ldb") ||
            !ParseFileNumber(entry.path().stem().string(), &num)) {
            continue;
        }
        // Rotation creates files the manifest hasn't heard of yet.
        manifest_->MarkFileNumberUsed(num);
        if (ext == ".log" && num >= manifest_->LogNumber()) logs.push_back(num);
    }
    std::sort(logs.begin(), logs.end());

    SequenceNumber max_seq = last_sequence_;
    uint64_t damaged_log = 0;
    for (uint64_t log_num : logs) {
        bool damaged = false;
        Status s = WAL::ReadAll(
            dbname_ + "/" + std::to_string(log_num) + ".log",
            [&](const Slice& record) {
                // A log is synced before its successor gets any data, so a
                // hole here isn't a crash artifact and can't be skipped.
                if (damaged_log != 0) {
                    return Status::Corruption("log " + std::to_string(damaged_log) +
                                              " is damaged but newer logs have data");
                }
                SequenceNumber seq;
                uint32_t count;
                Slice payload;
                if (!DecodeBatchRecord(record, &seq, &count, &payload)) {
                    return Status::Corruption("Malformed WAL record");
                }
                DecodeAndInsert(mem_.get(), seq, payload);
                if (count > 0) max_seq = std::max(max_seq, seq + count - 1);
                return Status::OK();
            },
            &damaged);
        if (!s.ok()) return s;
        if (damaged && damaged_log == 0) damaged_log = log_num;
    }
    last_sequence_ = max_seq;
    return Status::OK();
}

Status DBImpl::RotateMemTable() {
    uint64_t number = manifest_->NextFileNumber();
    auto new_wal = std::make_unique<WAL>(
        dbname_ + "/" + std::to_string(number) + ".log", number);
    if (!new_wal->IsOpen()) return Status::IOError("Cannot create WAL in " + dbname_);
    Status s = wal_->Sync();
    if (!s.ok()) {
        bg_error_ = s;
        return s;
    }

    std::string detail = "{";
    json::KV(&detail, "entries", mem_->NumEntries());
    detail += ",";
    json::KV(&detail, "bytes", mem_->ApproximateMemoryUsage());
    detail += ",";
    json::KV(&detail, "old_log", log_file_number_);
    detail += ",";
    json::KV(&detail, "new_log", number);
    RecordEvent("rotate", detail + "}");

    imm_ = std::move(mem_);
    has_imm_ = true;
    imm_log_file_number_ = log_file_number_;
    mem_ = std::make_shared<MemTable>();
    wal_ = std::move(new_wal);
    log_file_number_ = number;
    recent_log_.clear();
    MaybeScheduleCompaction();
    return Status::OK();
}

Status DBImpl::MakeRoomForWrite(std::unique_lock<std::mutex>& lock, bool force) {
    bool counted_stall = false;
    while (true) {
        if (!bg_error_.ok()) return bg_error_;

        if (force ? mem_->IsEmpty()
                  : mem_->ApproximateMemoryUsage() <= options_.write_buffer_size) {
            return Status::OK();
        }

        bool l0_full = static_cast<int>(current_version_->Files(0).size()) >= options_.l0_stall_trigger;
        if (imm_ != nullptr || (l0_full && !force)) {
            if (!counted_stall && !force) {
                counted_stall = true;
                stat_write_stalls_.fetch_add(1, std::memory_order_relaxed);
                RecordEvent("stall", imm_ != nullptr
                    ? "{\"reason\":\"previous memtable is still flushing\"}"
                    : "{\"reason\":\"too many L0 files\"}");
            }
            bg_cv_.wait(lock);
            continue;
        }
        return RotateMemTable();
    }
}

Status DBImpl::Write(const WriteOptions& opts, WriteBatch* batch) {
    Writer w;
    w.batch = batch;
    w.opts = opts;

    std::unique_lock<std::mutex> lock(mutex_);
    writers_.push_back(&w);
    w.cv.wait(lock, [&] { return w.done || writers_.front() == &w; });
    if (w.done) return w.status;

    // From here until this writer is popped, it is the only one touching the
    // log and the memtable, even while the mutex is released.
    Status s = MakeRoomForWrite(lock, batch == nullptr);
    size_t group_size = 1;

    if (s.ok() && batch != nullptr) {
        SequenceNumber base = last_sequence_ + 1;
        SequenceNumber next = base;
        std::string merged;
        const std::string* payload = &batch->payload;
        size_t bytes = batch->payload.size();

        batch->sequence_number = next;
        next += CountOps(batch);
        for (; group_size < writers_.size(); group_size++) {
            Writer* f = writers_[group_size];
            if (f->batch == nullptr || f->opts.disable_wal != opts.disable_wal ||
                (f->opts.sync && !opts.sync) ||
                bytes + f->batch->payload.size() > kMaxGroupBytes) {
                break;
            }
            if (payload != &merged) {
                merged = batch->payload;
                payload = &merged;
            }
            merged += f->batch->payload;
            bytes += f->batch->payload.size();
            f->batch->sequence_number = next;
            next += CountOps(f->batch);
        }

        std::shared_ptr<MemTable> mem = mem_;
        WAL* wal = wal_.get();
        lock.unlock();
        using Clock = std::chrono::steady_clock;
        Clock::time_point started, logged, inserted;
        if (options_.tracking) started = Clock::now();
        if (!opts.disable_wal) {
            std::string record;
            EncodeBatchRecord(base, static_cast<uint32_t>(next - base), *payload, &record);
            s = wal->AppendRecord(Slice(record));
            if (s.ok() && opts.sync) s = wal->Sync();
        }
        if (options_.tracking) logged = Clock::now();
        if (s.ok()) DecodeAndInsert(mem.get(), base, Slice(*payload));
        if (options_.tracking) inserted = Clock::now();
        lock.lock();

        if (s.ok()) {
            last_sequence_ = next - 1;
            if (options_.tracking) {
                stat_user_bytes_.fetch_add(bytes, std::memory_order_relaxed);
                stat_writes_.fetch_add(group_size, std::memory_order_relaxed);
                stat_write_groups_.fetch_add(1, std::memory_order_relaxed);
                if (!opts.disable_wal) {
                    RecordLogAppend(base, static_cast<uint32_t>(next - base), Slice(*payload),
                                    static_cast<uint64_t>((logged - started) / std::chrono::nanoseconds(1)),
                                    static_cast<uint64_t>((inserted - logged) / std::chrono::nanoseconds(1)));
                }
            }
        } else {
            bg_error_ = s;
        }
    }

    for (size_t i = 0; i < group_size; i++) {
        Writer* done = writers_.front();
        writers_.pop_front();
        if (done != &w) {
            done->status = s;
            done->done = true;
            done->cv.notify_one();
        }
    }
    if (!writers_.empty()) writers_.front()->cv.notify_one();
    return s;
}

Status DBImpl::Put(const WriteOptions& opts, const Slice& key, const Slice& value) {
    WriteBatch batch;
    batch.payload.push_back(static_cast<char>(kTypeValue));
    PutVarint32(&batch.payload, key.size);
    batch.payload.append(key.data, key.size);
    PutVarint32(&batch.payload, value.size);
    batch.payload.append(value.data, value.size);

    return Write(opts, &batch);
}

Status DBImpl::Delete(const WriteOptions& opts, const Slice& key) {
    WriteBatch batch;
    // Encode: [Type] [Key Length] [Key]
    batch.payload.push_back(static_cast<char>(kTypeDeletion));
    PutVarint32(&batch.payload, key.size);
    batch.payload.append(key.data, key.size);

    return Write(opts, &batch);
}

DBImpl::ReadView DBImpl::AcquireView() {
    std::lock_guard<std::mutex> lock(mutex_);
    return {mem_, imm_, current_version_, last_sequence_};
}

Status DBImpl::Get(const ReadOptions& opts, const Slice& key, std::string* value) {
    if (options_.tracking) stat_gets_.fetch_add(1, std::memory_order_relaxed);
    ReadView view = AcquireView();
    LookupKey lkey(key, view.sequence);

    Status s;
    if (view.mem->Get(lkey, value, &s)) return s;
    if (view.imm != nullptr && view.imm->Get(lkey, value, &s)) return s;

    ReadOptions r_opts = opts;
    r_opts.block_cache = block_cache_.get();
    r_opts.stats = options_.tracking ? &read_stats_ : nullptr;
    std::string encoded_lookup = lkey.internal_key().Encode();

    TableLookup result = TableLookup::kAbsent;
    auto probe = [&](const FileMetaData& f) {
        s = table_cache_->Get(r_opts, f.number, Slice(encoded_lookup), value, &result);
        return !s.ok() || result != TableLookup::kAbsent;
    };
    auto finish = [&]() {
        if (!s.ok() || result == TableLookup::kFound) return s;
        return Status::NotFound("Key not found");
    };

    // L0 files overlap, so the newest one holding the key wins.
    const auto& l0 = view.version->Files(0);
    for (auto it = l0.rbegin(); it != l0.rend(); ++it) {
        if (key.compare(Slice(it->smallest.user_key)) < 0 ||
            key.compare(Slice(it->largest.user_key)) > 0) {
            continue;
        }
        if (probe(*it)) return finish();
    }
    for (int level = 1; level < kNumLevels; level++) {
        const FileMetaData* f = view.version->FindFileInLevel(level, key);
        if (f != nullptr && probe(*f)) return finish();
    }
    return Status::NotFound("Key not found");
}

// --- Background work ---

void DBImpl::RecordEvent(const char* type, std::string detail) {
    if (!options_.tracking) return;
    events_.push_back({next_event_id_++, NowMillis(), type, std::move(detail)});
    if (events_.size() > kMaxEvents) events_.pop_front();
}

void DBImpl::RecordLogAppend(SequenceNumber seq, uint32_t count, Slice payload, uint64_t log_ns,
                             uint64_t insert_ns) {
    LogRecord r{seq, count, payload.size + 12, kTypeDeletion, "", "", log_ns, insert_ns};
    if (payload.size == 0) return;
    r.type = static_cast<ValueType>(payload.data[0]);
    payload.data++;
    payload.size--;
    uint32_t len;
    if (!GetVarint32(&payload, &len) || payload.size < len) return;
    r.key.assign(payload.data, len);
    payload.data += len;
    payload.size -= len;
    if (r.type == kTypeValue && GetVarint32(&payload, &len) && payload.size >= len) {
        r.value.assign(payload.data, std::min<size_t>(len, 64));
    }
    recent_log_.push_back(std::move(r));
    if (recent_log_.size() > kRecentLogRecords) recent_log_.pop_front();
}

void DBImpl::MaybeScheduleCompaction() {
    if (shutting_down_ || !bg_error_.ok()) return;
    if (imm_ != nullptr || compact_down_ || current_version_->PickCompactionLevel(options_) >= 0) {
        bg_work_pending_ = true;
        bg_work_cv_.notify_one();
    }
}

void DBImpl::BackgroundThreadMain() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!shutting_down_) {
        if (!bg_work_pending_) {
            bg_work_cv_.wait(lock);
            continue;
        }
        bg_work_pending_ = false;

        Status s = BackgroundCompaction(lock);
        bg_activity_ = "idle";
        if (!s.ok() && !shutting_down_) {
            bg_error_ = s;
            std::string detail = "{";
            json::KVStr(&detail, "error", Slice(s.ToString()));
            RecordEvent("error", detail + "}");
        }

        MaybeScheduleCompaction();
        bg_cv_.notify_all();
    }
}

Status DBImpl::BackgroundCompaction(std::unique_lock<std::mutex>& lock) {
    if (!bg_error_.ok()) return bg_error_;
    if (imm_ != nullptr) return CompactMemTable(lock);

    int level = current_version_->PickCompactionLevel(options_);
    if (level >= 0) return DoMajorCompaction(lock, level);
    if (compact_down_) {
        Status s;
        for (level = 0; level < kNumLevels - 1; level++) {
            if (!current_version_->Files(level).empty()) {
                s = DoMajorCompaction(lock, level);
                break;
            }
        }
        compact_down_ = false;
        return s;
    }
    return Status::OK();
}

Status DBImpl::InstallVersion(VersionEdit* edit) {
    Status s = manifest_->LogAndApply(edit, &current_version_);
    if (s.ok()) live_versions_.push_back(current_version_);
    return s;
}

Status DBImpl::CompactMemTable(std::unique_lock<std::mutex>& lock) {
    std::shared_ptr<MemTable> imm = imm_;
    uint64_t log_boundary = log_file_number_;
    uint64_t number = manifest_->NextFileNumber();
    pending_outputs_.insert(number);
    std::string previous_activity = bg_activity_;
    bg_activity_ = "flushing memtable to L0";
    int64_t start = NowMillis();

    VersionEdit edit;
    lock.unlock();
    Status s = WriteLevel0Table(imm.get(), number, &edit);
    lock.lock();

    if (s.ok()) {
        edit.SetLogNumber(log_boundary);
        edit.SetLastSequence(last_sequence_);
        s = InstallVersion(&edit);
    }
    pending_outputs_.erase(number);
    bg_activity_ = previous_activity;
    if (!s.ok()) return s;

    imm_ = nullptr;
    has_imm_ = false;
    imm_log_file_number_ = 0;
    stat_flushes_.fetch_add(1, std::memory_order_relaxed);

    std::string detail = "{";
    json::KV(&detail, "file", number);
    detail += ",";
    json::KV(&detail, "entries", imm->NumEntries());
    detail += ",";
    json::KV(&detail, "bytes", edit.new_files_.empty() ? 0 : edit.new_files_[0].file_size);
    detail += ",";
    json::KV(&detail, "ms", static_cast<uint64_t>(NowMillis() - start));
    RecordEvent("flush", detail + "}");

    RemoveObsoleteFiles();
    bg_cv_.notify_all();
    return s;
}

Status DBImpl::WriteLevel0Table(MemTable* mem, uint64_t file_number, VersionEdit* edit) {
    std::string filename = TableCache::TableFileName(dbname_, file_number);
    SSTableWriter writer(filename, options_);

    std::unique_ptr<lakestore::Iterator> iter(mem->NewIterator());
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        writer.Add(iter->key(), iter->value());
    }

    Status s = writer.Finish();
    if (s.ok() && writer.NumEntries() > 0) {
        edit->AddFile(0, file_number, writer.FileSize(),
                      InternalKey::Decode(writer.SmallestKey()),
                      InternalKey::Decode(writer.LargestKey()));
        stat_table_bytes_.fetch_add(writer.FileSize(), std::memory_order_relaxed);
    } else {
        std::error_code ec;
        std::filesystem::remove(filename, ec);
    }
    return s;
}

// Merges c's inputs into new tables recorded in c's edit. Called with the
// mutex held; releases it for the duration of the merge.
Status DBImpl::MergeInputs(std::unique_lock<std::mutex>& lock, Compaction* c,
                           SequenceNumber smallest_snapshot, uint64_t* dropped) {
    ReadOptions r_opts;
    r_opts.fill_cache = false;
    r_opts.block_cache = block_cache_.get();

    lock.unlock();

    std::vector<lakestore::Iterator*> children;
    for (int which = 0; which < 2; which++) {
        for (const FileMetaData& f : c->inputs(which)) {
            children.push_back(table_cache_->NewIterator(r_opts, f.number));
        }
    }
    MergingIterator merged(children);

    Status s;
    std::unique_ptr<SSTableWriter> out;
    uint64_t out_number = 0;
    auto finish_output = [&]() {
        if (!out) return;
        s = out->Finish();
        if (s.ok()) {
            c->edit()->AddFile(c->level() + 1, out_number, out->FileSize(),
                               InternalKey::Decode(out->SmallestKey()),
                               InternalKey::Decode(out->LargestKey()));
            stat_table_bytes_.fetch_add(out->FileSize(), std::memory_order_relaxed);
        }
        out.reset();
    };

    for (merged.SeekToFirst(); merged.Valid() && s.ok(); merged.Next()) {
        if (shutting_down_) {
            s = Status::IOError("shutting down");
            break;
        }
        // Don't make writers wait out a long merge for a memtable flush.
        if (has_imm_) {
            lock.lock();
            if (imm_ != nullptr) s = CompactMemTable(lock);
            lock.unlock();
            if (!s.ok()) break;
        }

        if (c->ShouldDrop(InternalKey::Decode(merged.key()), smallest_snapshot)) {
            (*dropped)++;
            continue;
        }
        if (!out) {
            lock.lock();
            out_number = manifest_->NextFileNumber();
            pending_outputs_.insert(out_number);
            lock.unlock();
            out = std::make_unique<SSTableWriter>(
                TableCache::TableFileName(dbname_, out_number), options_);
        }
        out->Add(merged.key(), merged.value());
        if (!out->status().ok()) {
            s = out->status();
        } else if (out->FileSize() >= options_.target_file_size) {
            finish_output();
        }
    }
    if (s.ok()) s = merged.status();
    if (s.ok()) finish_output();
    out.reset();

    lock.lock();
    return s;
}

Status DBImpl::DoMajorCompaction(std::unique_lock<std::mutex>& lock, int level) {
    std::shared_ptr<const Version> base = current_version_;
    Compaction compaction(options_, level, base.get());
    if (!compaction.PickInputs(compact_cursor_[level])) return Status::OK();

    bg_activity_ = "compacting L" + std::to_string(level) + " into L" + std::to_string(level + 1);
    int64_t start = NowMillis();
    uint64_t dropped = 0;

    Status s = MergeInputs(lock, &compaction, last_sequence_, &dropped);
    if (s.ok()) s = InstallVersion(compaction.edit());
    pending_outputs_.clear();

    if (!s.ok()) {
        // The outputs were never installed, so this sweeps them up.
        RemoveObsoleteFiles();
        return s;
    }

    uint64_t input_bytes = 0;
    std::string inputs;
    for (int which = 0; which < 2; which++) {
        for (const FileMetaData& f : compaction.inputs(which)) {
            input_bytes += f.file_size;
            if (!inputs.empty()) inputs += ",";
            inputs += std::to_string(f.number);
        }
    }
    compact_cursor_[level] = compaction.inputs(0)[0].largest.user_key;

    uint64_t output_bytes = 0;
    std::string outputs;
    for (const FileMetaData& f : compaction.edit()->new_files_) {
        output_bytes += f.file_size;
        if (!outputs.empty()) outputs += ",";
        outputs += std::to_string(f.number);
    }

    std::string detail = "{";
    json::KV(&detail, "from_level", level);
    detail += ",";
    json::KV(&detail, "to_level", level + 1);
    detail += ",\"inputs\":[" + inputs + "],\"outputs\":[" + outputs + "],";
    json::KV(&detail, "input_bytes", input_bytes);
    detail += ",";
    json::KV(&detail, "output_bytes", output_bytes);
    detail += ",";
    json::KV(&detail, "dropped_entries", dropped);
    detail += ",";
    json::KV(&detail, "ms", static_cast<uint64_t>(NowMillis() - start));
    RecordEvent("compaction", detail + "}");

    stat_major_compactions_.fetch_add(1, std::memory_order_relaxed);
    stat_compacted_bytes_.fetch_add(input_bytes, std::memory_order_relaxed);
    RemoveObsoleteFiles();
    return s;
}

void DBImpl::RemoveObsoleteFiles() {
    std::set<uint64_t> live = pending_outputs_;
    auto keep = [&](const Version& v) {
        for (int level = 0; level < kNumLevels; level++) {
            for (const auto& f : v.Files(level)) live.insert(f.number);
        }
    };
    keep(*current_version_);
    for (auto it = live_versions_.begin(); it != live_versions_.end();) {
        if (auto v = it->lock()) {
            keep(*v);
            ++it;
        } else {
            it = live_versions_.erase(it);
        }
    }

    std::vector<std::filesystem::path> doomed;
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(dbname_, ec)) {
        std::string name = entry.path().filename().string();
        std::string ext = entry.path().extension().string();
        uint64_t num;

        if (ext == ".ldb" && ParseFileNumber(entry.path().stem().string(), &num)) {
            if (live.count(num) == 0) {
                table_cache_->Evict(num);
                doomed.push_back(entry.path());
            }
        } else if (ext == ".log" && ParseFileNumber(entry.path().stem().string(), &num)) {
            if (num < manifest_->LogNumber()) doomed.push_back(entry.path());
        } else if (name.rfind("MANIFEST-", 0) == 0 && ParseFileNumber(name.substr(9), &num)) {
            if (num != manifest_->ManifestFileNumber()) doomed.push_back(entry.path());
        } else if (name == "CURRENT.tmp") {
            doomed.push_back(entry.path());
        }
    }
    for (const auto& path : doomed) std::filesystem::remove(path, ec);
}

Status DBImpl::FlushMemTable() {
    Status s = Write(WriteOptions(), nullptr);
    if (!s.ok()) return s;
    std::unique_lock<std::mutex> lock(mutex_);
    bg_cv_.wait(lock, [&] { return imm_ == nullptr || !bg_error_.ok(); });
    return bg_error_;
}

Status DBImpl::CompactDown() {
    std::unique_lock<std::mutex> lock(mutex_);
    compact_down_ = true;
    MaybeScheduleCompaction();
    bg_cv_.wait(lock, [&] { return !compact_down_ || !bg_error_.ok(); });
    return bg_error_;
}

Status DBImpl::FlushAll() {
    Status s = Write(WriteOptions(), nullptr);
    if (!s.ok()) return s;

    std::unique_lock<std::mutex> lock(mutex_);
    while (bg_error_.ok() &&
           (imm_ != nullptr || bg_work_pending_ || bg_activity_ != "idle" ||
            current_version_->PickCompactionLevel(options_) >= 0)) {
        MaybeScheduleCompaction();
        bg_cv_.wait(lock);
    }
    return bg_error_;
}

// --- Batch decoding helpers ---

uint32_t DBImpl::CountOps(const WriteBatch* batch) {
    uint32_t count = 0;
    Slice input(batch->payload);

    while (input.size > 0) {
        char type = input.data[0];
        input.data++; input.size--;

        uint32_t len = 0;
        if (!GetVarint32(&input, &len)) break;
        if (input.size < len) break;

        input.data += len; input.size -= len;

        if (type == kTypeValue) {
            if (!GetVarint32(&input, &len)) break;
            if (input.size < len) break;
            input.data += len; input.size -= len;
        }
        count++;
    }
    return count;
}

void DBImpl::DecodeAndInsert(MemTable* mem, SequenceNumber seq, const Slice& payload) {
    Slice input = payload;
    SequenceNumber current_seq = seq;

    while (input.size > 0) {
        char type = input.data[0];
        input.data++; input.size--;

        uint32_t key_len = 0;
        // Strict bounds checking
        if (!GetVarint32(&input, &key_len) || input.size < key_len) break;

        Slice key(input.data, key_len);
        input.data += key_len; input.size -= key_len;

        if (type == kTypeValue) {
            uint32_t val_len = 0;
            if (!GetVarint32(&input, &val_len) || input.size < val_len) break;
            Slice val(input.data, val_len);
            input.data += val_len; input.size -= val_len;

            mem->Add(current_seq, kTypeValue, key, val);
        } else {
            mem->Add(current_seq, kTypeDeletion, key, Slice());
        }
        current_seq++;
    }
}

// --- Iterators ---

lakestore::Iterator* DBImpl::NewInternalIterator() {
    std::lock_guard<std::mutex> lock(mutex_);
    return mem_->NewIterator();
}

lakestore::Iterator* DBImpl::NewIterator() {
    ReadView view = AcquireView();
    ReadOptions r_opts;
    r_opts.block_cache = block_cache_.get();

    std::vector<lakestore::Iterator*> children;
    children.push_back(view.mem->NewIterator());
    if (view.imm) children.push_back(view.imm->NewIterator());
    for (int level = 0; level < kNumLevels; level++) {
        for (const auto& f : view.version->Files(level)) {
            children.push_back(table_cache_->NewIterator(r_opts, f.number));
        }
    }

    std::vector<std::shared_ptr<const void>> pins{view.mem, view.version};
    if (view.imm) pins.push_back(view.imm);
    return new DBIter(new MergingIterator(children), view.sequence, std::move(pins));
}

} // namespace lakestore
