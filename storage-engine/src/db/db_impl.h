#pragma once

#include "../types.h"
#include "../options.h"
#include "../wal/wal.h"
#include "../memtable/memtable.h"
#include "../cache/lru_cache.h"
#include "../sstable/sstable_reader.h"
#include "manifest.h"
#include "table_cache.h"
#include <atomic>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

namespace lakestore {

class Compaction;

struct WriteOptions {
    bool sync = false;        // fsync the WAL before returning
    bool disable_wal = false; // benchmarks only
};

class DBImpl {
public:
    static Status Open(const Options& options, const std::string& dbpath, DBImpl** dbptr);
    ~DBImpl();

    DBImpl(const DBImpl&) = delete;
    DBImpl& operator=(const DBImpl&) = delete;

    Status Put(const WriteOptions& opts, const Slice& key, const Slice& value);
    Status Delete(const WriteOptions& opts, const Slice& key);
    Status Get(const ReadOptions& opts, const Slice& key, std::string* value);

    // Atomic. Concurrent callers are group-committed: one thread writes and
    // syncs the log for everyone queued behind it.
    Status Write(const WriteOptions& opts, WriteBatch* batch);

    // User keys and values at a consistent snapshot. Check status() once
    // Valid() turns false. Caller owns it.
    lakestore::Iterator* NewIterator();

    // Raw internal keys of the active memtable (tests/tooling).
    lakestore::Iterator* NewInternalIterator();

    // Blocks until every memtable is flushed and no compaction is pending.
    Status FlushAll();
    // Writes the current memtable to L0 without waiting for compactions.
    Status FlushMemTable();
    // Compacts the first level that has files into the next one, whether or
    // not it is due.
    Status CompactDown();

    // Introspection for the inspector UI (db_debug.cc). None of these touch
    // the block cache or write anything.
    void DebugJSON(std::string* out, size_t max_entries);
    void DebugGetJSON(const Slice& key, std::string* out);
    // Every stored version of key, with its surroundings in each component.
    void DebugKeyJSON(const Slice& key, std::string* out);
    Status DebugSSTableJSON(uint64_t file_number, std::string* out);
    Status DebugWALJSON(uint64_t file_number, std::string* out);
    Status DebugManifestJSON(uint64_t file_number, std::string* out);

    // WAL record framing: [fixed64 sequence][fixed32 op_count][ops payload]
    static void EncodeBatchRecord(SequenceNumber seq, uint32_t count,
                                  const std::string& payload, std::string* record);
    static bool DecodeBatchRecord(const Slice& record, SequenceNumber* seq,
                                  uint32_t* count, Slice* payload);

private:
    struct Writer {
        WriteBatch* batch; // null forces a memtable rotation
        WriteOptions opts;
        bool done = false;
        Status status;
        std::condition_variable cv;
    };

    struct Event {
        uint64_t id;
        int64_t ts_ms;
        std::string type;
        std::string detail; // JSON object
    };

    // Start of a recent WAL record, kept while tracking.
    struct LogRecord {
        SequenceNumber seq;
        uint32_t count;
        size_t bytes;
        ValueType type;
        std::string key;
        std::string value;
        uint64_t log_ns = 0;    // spent appending this record
        uint64_t insert_ns = 0; // and inserting it into the memtable
    };

    struct ReadView {
        std::shared_ptr<MemTable> mem;
        std::shared_ptr<MemTable> imm;
        std::shared_ptr<const Version> version;
        SequenceNumber sequence;
    };

    DBImpl(const Options& options, const std::string& dbpath);

    Status LockDirectory();
    Status Recover();
    ReadView AcquireView();

    static uint32_t CountOps(const WriteBatch* batch);
    static void DecodeAndInsert(MemTable* mem, SequenceNumber seq, const Slice& payload);

    // Everything below runs with mutex_ held; the background work drops it
    // around I/O.
    Status MakeRoomForWrite(std::unique_lock<std::mutex>& lock, bool force);
    Status RotateMemTable();
    void MaybeScheduleCompaction();
    void BackgroundThreadMain();
    Status BackgroundCompaction(std::unique_lock<std::mutex>& lock);
    Status CompactMemTable(std::unique_lock<std::mutex>& lock);
    Status DoMajorCompaction(std::unique_lock<std::mutex>& lock, int level);
    Status MergeInputs(std::unique_lock<std::mutex>& lock, Compaction* c,
                       SequenceNumber smallest_snapshot, uint64_t* dropped);
    Status WriteLevel0Table(MemTable* mem, uint64_t file_number, VersionEdit* edit);
    Status InstallVersion(VersionEdit* edit);
    void RemoveObsoleteFiles();
    void RecordEvent(const char* type, std::string detail);
    void RecordLogAppend(SequenceNumber seq, uint32_t count, Slice payload, uint64_t log_ns,
                         uint64_t insert_ns);

    std::mutex mutex_;
    std::condition_variable bg_cv_;      // background state changed
    std::condition_variable bg_work_cv_; // wakes the background thread
    bool bg_work_pending_ = false;
    bool compact_down_ = false;
    Status bg_error_; // sticky: once set, all writes fail
    std::atomic<bool> shutting_down_{false};
    std::atomic<bool> has_imm_{false};
    std::thread bg_thread_;
    std::deque<Writer*> writers_;

    Options options_;
    std::string dbname_;
    int lock_fd_ = -1;

    std::shared_ptr<MemTable> mem_;
    std::shared_ptr<MemTable> imm_;
    std::unique_ptr<WAL> wal_;
    std::unique_ptr<Manifest> manifest_;
    std::shared_ptr<const Version> current_version_;
    std::unique_ptr<LRUCache> block_cache_;
    std::unique_ptr<TableCache> table_cache_;

    // Older versions still pinned by reads, whose files must stay on disk.
    std::vector<std::weak_ptr<const Version>> live_versions_;
    std::set<uint64_t> pending_outputs_;
    std::string compact_cursor_[kNumLevels];

    std::atomic<SequenceNumber> last_sequence_{0};
    uint64_t log_file_number_ = 0;     // log backing mem_
    uint64_t imm_log_file_number_ = 0; // log backing imm_

    std::deque<Event> events_;
    std::deque<LogRecord> recent_log_;
    uint64_t next_event_id_ = 1;
    std::string bg_activity_ = "idle";

    ReadStats read_stats_;
    std::atomic<uint64_t> stat_flushes_{0};
    std::atomic<uint64_t> stat_major_compactions_{0};
    std::atomic<uint64_t> stat_write_stalls_{0};
    std::atomic<uint64_t> stat_compacted_bytes_{0};
    std::atomic<uint64_t> stat_user_bytes_{0};
    std::atomic<uint64_t> stat_table_bytes_{0};
    std::atomic<uint64_t> stat_gets_{0};
    std::atomic<uint64_t> stat_writes_{0};
    std::atomic<uint64_t> stat_write_groups_{0};
};

} // namespace lakestore
