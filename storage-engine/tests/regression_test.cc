#include <gtest/gtest.h>
#include "db/db_impl.h"
#include "db/manifest.h"
#include "options.h"
#include "wal/wal.h"
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <string>
#include <thread>
#include <vector>

using namespace lakestore;
namespace fs = std::filesystem;

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key_%06d", i);
    return buf;
}

std::string Value(int i) { return "value_" + std::to_string(i) + std::string(40, 'x'); }

std::vector<fs::path> FilesWithExt(const std::string& dir, const std::string& ext) {
    std::vector<fs::path> out;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ext) out.push_back(e.path());
    }
    std::sort(out.begin(), out.end());
    return out;
}

void FlipByte(const fs::path& path, std::streamoff offset) {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    f.seekg(offset);
    char c;
    f.get(c);
    f.seekp(offset);
    f.put(static_cast<char>(c ^ 0x5a));
}

} // namespace

class RegressionTest : public ::testing::Test {
protected:
    std::string path = "./lakestore_test_data_regression";
    DBImpl* db = nullptr;
    Options opts;
    WriteOptions wopts;
    ReadOptions ropts;

    void SetUp() override {
        fs::remove_all(path);
        opts.write_buffer_size = 16 * 1024;
        opts.block_size = 1024;
        opts.max_bytes_for_level_base = 64 * 1024;
        opts.target_file_size = 16 * 1024;
        opts.block_cache_size = 0;
        opts.tracking = true;
        ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    }

    void TearDown() override {
        delete db;
        fs::remove_all(path);
    }

    void CloseDB() {
        delete db;
        db = nullptr;
    }
};

TEST_F(RegressionTest, SeekToSameKeyTwice) {
    for (int i = 0; i < 5; i++) ASSERT_TRUE(db->Put(wopts, Key(i), Value(i)).ok());
    std::unique_ptr<Iterator> it(db->NewIterator());
    it->Seek(Key(2));
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key().ToString(), Key(2));
    it->Seek(Key(2));
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key().ToString(), Key(2));
    it->SeekToFirst();
    it->SeekToFirst();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key().ToString(), Key(0));
}

TEST_F(RegressionTest, MissingManifestFailsInsteadOfWipingData) {
    for (int i = 0; i < 500; i++) ASSERT_TRUE(db->Put(wopts, Key(i), Value(i)).ok());
    ASSERT_TRUE(db->FlushAll().ok());
    CloseDB();

    size_t tables = FilesWithExt(path, ".ldb").size();
    ASSERT_GT(tables, 0u);
    for (const auto& e : fs::directory_iterator(path)) {
        if (e.path().filename().string().rfind("MANIFEST-", 0) == 0) fs::remove(e.path());
    }

    Status s = DBImpl::Open(opts, path, &db);
    EXPECT_FALSE(s.ok());
    EXPECT_EQ(FilesWithExt(path, ".ldb").size(), tables);
}

TEST_F(RegressionTest, SecondOpenOfSameDirectoryIsRejected) {
    ASSERT_TRUE(db->Put(wopts, "k", "v").ok());
    DBImpl* second = nullptr;
    EXPECT_FALSE(DBImpl::Open(opts, path, &second).ok());
    delete second;

    CloseDB();
    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    std::string val;
    EXPECT_TRUE(db->Get(ropts, "k", &val).ok());
}

TEST_F(RegressionTest, CorruptBlockIsReportedNotReturned) {
    std::map<std::string, std::string> expected;
    for (int i = 0; i < 100; i++) {
        expected[Key(i)] = Value(i);
        ASSERT_TRUE(db->Put(wopts, Key(i), Value(i)).ok());
    }
    ASSERT_TRUE(db->FlushAll().ok());
    CloseDB();

    auto tables = FilesWithExt(path, ".ldb");
    ASSERT_EQ(tables.size(), 1u);
    FlipByte(tables[0], 300);

    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    int errors = 0;
    for (const auto& [k, v] : expected) {
        std::string val;
        Status s = db->Get(ropts, k, &val);
        if (s.ok()) {
            EXPECT_EQ(val, v) << "silent corruption for " << k;
        } else {
            EXPECT_FALSE(s.IsNotFound()) << k << " silently vanished";
            errors++;
        }
    }
    EXPECT_GT(errors, 0);

    std::unique_ptr<Iterator> it(db->NewIterator());
    for (it->SeekToFirst(); it->Valid(); it->Next()) {}
    EXPECT_FALSE(it->status().ok());
}

TEST_F(RegressionTest, CompactionDoesNotDropDataOnReadError) {
    CloseDB();
    opts.l0_compaction_trigger = 100;
    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    for (int round = 0; round < 3; round++) {
        for (int i = 0; i < 100; i++) ASSERT_TRUE(db->Put(wopts, Key(round * 100 + i), Value(i)).ok());
        ASSERT_TRUE(db->FlushAll().ok());
    }
    CloseDB();

    auto tables = FilesWithExt(path, ".ldb");
    ASSERT_GE(tables.size(), 3u);
    FlipByte(tables[0], 300);
    std::vector<std::string> before;
    for (const auto& t : tables) before.push_back(t.filename().string());

    opts.l0_compaction_trigger = 2;
    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    EXPECT_FALSE(db->FlushAll().ok());
    CloseDB();
    for (const auto& name : before) EXPECT_TRUE(fs::exists(path + "/" + name)) << name;
}

TEST_F(RegressionTest, UnrelatedFilesInDirectoryAreIgnored) {
    ASSERT_TRUE(db->Put(wopts, "k", "v").ok());
    CloseDB();
    std::ofstream(path + "/notes.log") << "hi";
    std::ofstream(path + "/backup.ldb") << "hi";
    ASSERT_NO_THROW({ ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok()); });
    std::string val;
    EXPECT_TRUE(db->Get(ropts, "k", &val).ok());
    EXPECT_TRUE(fs::exists(path + "/backup.ldb"));
}

// The first record of a fresh manifest must not claim the replayed WAL is
// obsolete: the table holding its data is only added by the next record.
TEST_F(RegressionTest, FreshManifestDoesNotDiscardUnflushedLog) {
    ASSERT_TRUE(db->Put(wopts, "k", "v").ok());
    CloseDB();
    auto logs = FilesWithExt(path, ".log");
    ASSERT_FALSE(logs.empty());
    uint64_t live_log = std::stoull(logs.back().stem().string());

    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    std::string manifest;
    std::ifstream(path + "/CURRENT") >> manifest;
    std::vector<VersionEdit> edits;
    ASSERT_TRUE(WAL::ReadAll(path + "/" + manifest, [&](const Slice& rec) {
        VersionEdit e;
        Status s = e.DecodeFrom(rec);
        edits.push_back(e);
        return s;
    }).ok());
    ASSERT_FALSE(edits.empty());
    if (edits[0].new_files_.empty()) {
        EXPECT_LE(*edits[0].log_number_, live_log);
    }
}

TEST(WALRegression, RecoveryStopsAtFirstDamagedRecord) {
    std::string file = "./lakestore_test_wal_damage.log";
    fs::remove(file);
    {
        WAL wal(file, 1);
        for (int i = 0; i < 40; i++) ASSERT_TRUE(wal.AppendRecord(std::string(2000, 'a' + i % 26)).ok());
    }
    // A bad length in the first 32KB block must not let later blocks through.
    std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(3 * 2007 + 4);
    f.put('\xff');
    f.put('\xff');
    f.close();

    int records = 0;
    WAL::ReadAll(file, [&](const Slice&) { records++; return Status::OK(); });
    EXPECT_EQ(records, 3);
    fs::remove(file);
}

// Emulates a crash between rotating the log and the manifest hearing about
// the new file number, with a torn record at the end of that log.
TEST_F(RegressionTest, RecoveredLogNumberIsNotReused) {
    ASSERT_TRUE(db->Put(wopts, "before", "1").ok());
    CloseDB();

    std::string manifest;
    std::ifstream(path + "/CURRENT") >> manifest;
    uint64_t next_file = 0;
    WAL::ReadAll(path + "/" + manifest, [&](const Slice& rec) {
        VersionEdit e;
        e.DecodeFrom(rec);
        if (e.next_file_number_) next_file = *e.next_file_number_;
        return Status::OK();
    });
    auto logs = FilesWithExt(path, ".log");
    ASSERT_EQ(logs.size(), 1u);
    fs::path renamed = path + "/" + std::to_string(next_file) + ".log";
    fs::rename(logs[0], renamed);
    std::ofstream(renamed, std::ios::app | std::ios::binary) << "torn";

    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    ASSERT_TRUE(db->Put(wopts, "after", "2").ok());
    CloseDB();
    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    std::string val;
    EXPECT_TRUE(db->Get(ropts, "before", &val).ok());
    EXPECT_TRUE(db->Get(ropts, "after", &val).ok());
}

TEST_F(RegressionTest, PinnedIteratorKeepsItsFiles) {
    std::map<std::string, std::string> expected;
    for (int i = 0; i < 600; i++) {
        expected[Key(i)] = Value(i);
        ASSERT_TRUE(db->Put(wopts, Key(i), Value(i)).ok());
    }
    std::unique_ptr<Iterator> it(db->NewIterator());
    for (int round = 1; round < 6; round++) {
        for (int i = 0; i < 600; i++) ASSERT_TRUE(db->Put(wopts, Key(i), Value(i + round)).ok());
    }
    ASSERT_TRUE(db->FlushAll().ok());

    size_t seen = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next(), seen++) {
        ASSERT_EQ(it->value().ToString(), expected[it->key().ToString()]);
    }
    EXPECT_TRUE(it->status().ok());
    EXPECT_EQ(seen, expected.size());
}

TEST_F(RegressionTest, DeepLevelsStaySortedAndComplete) {
    std::map<std::string, std::string> expected;
    uint32_t rnd = 7;
    for (int i = 0; i < 30000; i++) {
        rnd = rnd * 1103515245 + 12345;
        std::string k = Key((rnd >> 8) % 12000);
        if ((rnd >> 4) % 10 == 0) {
            expected.erase(k);
            ASSERT_TRUE(db->Delete(wopts, k).ok());
        } else {
            expected[k] = Value(i);
            ASSERT_TRUE(db->Put(wopts, k, Value(i)).ok());
        }
    }
    ASSERT_TRUE(db->FlushAll().ok());

    std::string state;
    db->DebugJSON(&state, 0);
    EXPECT_NE(state.find("\"from_level\":1"), std::string::npos);

    std::unique_ptr<Iterator> it(db->NewIterator());
    auto want = expected.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++want) {
        ASSERT_NE(want, expected.end());
        ASSERT_EQ(it->key().ToString(), want->first);
        ASSERT_EQ(it->value().ToString(), want->second);
    }
    EXPECT_TRUE(it->status().ok());
    EXPECT_EQ(want, expected.end());
}

TEST_F(RegressionTest, GroupCommitKeepsEveryWrite) {
    WriteOptions sync;
    sync.sync = true;
    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int t = 0; t < 8; t++) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 200; i++) {
                std::string k = "t" + std::to_string(t) + "_" + Key(i);
                if (!db->Put(i % 3 ? wopts : sync, k, k).ok()) failures++;
                std::string v;
                if (!db->Get(ropts, k, &v).ok() || v != k) failures++;
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(failures.load(), 0);

    CloseDB();
    ASSERT_TRUE(DBImpl::Open(opts, path, &db).ok());
    std::string v;
    for (int t = 0; t < 8; t++) {
        for (int i = 0; i < 200; i++) {
            std::string k = "t" + std::to_string(t) + "_" + Key(i);
            ASSERT_TRUE(db->Get(ropts, k, &v).ok()) << k;
        }
    }
}

TEST_F(RegressionTest, DebugGetExplainsTheReadPath) {
    ASSERT_TRUE(db->Put(wopts, "a", "old").ok());
    ASSERT_TRUE(db->FlushAll().ok());
    std::string out;
    db->DebugGetJSON("a", &out);
    EXPECT_NE(out.find("\"where\":\"memtable\",\"file\":0,\"result\":\"miss\""), std::string::npos) << out;
    EXPECT_NE(out.find("\"where\":\"L0\""), std::string::npos) << out;
    EXPECT_NE(out.find("\"outcome\":\"found\""), std::string::npos) << out;
    ASSERT_TRUE(db->Delete(wopts, "a").ok());
    db->DebugGetJSON("a", &out);
    EXPECT_NE(out.find("\"outcome\":\"deleted\""), std::string::npos) << out;
}

TEST_F(RegressionTest, DebugKeyFollowsVersionsThroughTheTree) {
    auto dump = [&](const char* key) {
        std::string out;
        db->DebugKeyJSON(key, &out);
        return out;
    };
    auto count = [](const std::string& s, const std::string& what) {
        size_t n = 0;
        for (size_t at = s.find(what); at != std::string::npos; at = s.find(what, at + 1)) n++;
        return n;
    };

    ASSERT_TRUE(db->Put(wopts, "a", "x").ok());
    ASSERT_TRUE(db->Put(wopts, "city", "Paris").ok());
    ASSERT_TRUE(db->Put(wopts, "z", "x").ok());
    std::string s = dump("city");
    EXPECT_EQ(count(s, "\"value\":\"Paris\""), 2u) << s; // log and memtable
    EXPECT_NE(s.find("\"key\":\"a\""), std::string::npos) << s;

    ASSERT_TRUE(db->FlushMemTable().ok());
    ASSERT_TRUE(db->Put(wopts, "city", "Rome").ok());
    s = dump("city");
    EXPECT_EQ(count(s, "Paris"), 1u) << s;
    EXPECT_EQ(count(s, "Rome"), 2u) << s;

    ASSERT_TRUE(db->FlushMemTable().ok());
    ASSERT_TRUE(db->CompactDown().ok());
    s = dump("city");
    EXPECT_EQ(count(s, "Paris"), 0u) << s;
    EXPECT_EQ(count(s, "Rome"), 1u) << s;
    EXPECT_EQ(count(s, "\"covers\":true"), 1u) << s;

    db->DebugGetJSON("city", &s);
    EXPECT_NE(s.find("\"where\":\"L1\""), std::string::npos) << s;
    EXPECT_NE(s.find("\"block\":1,\"block_count\":1"), std::string::npos) << s;
    std::string val;
    ASSERT_TRUE(db->Get(ropts, "city", &val).ok());
    EXPECT_EQ(val, "Rome");
    ASSERT_TRUE(db->CompactDown().ok());
    ASSERT_TRUE(db->Get(ropts, "city", &val).ok());
    EXPECT_EQ(val, "Rome");
}

TEST_F(RegressionTest, DebugGetShowsTheRealInternals) {
    for (int i = 0; i < 100; i++) ASSERT_TRUE(db->Put(wopts, Key(i * 2), Value(i)).ok());
    std::string s;
    db->DebugGetJSON(Key(40), &s);
    EXPECT_NE(s.find("\"skiplist\":{\"comparisons\":"), std::string::npos) << s;
    EXPECT_NE(s.find("\"stopped_at\":\"" + Key(40) + "\""), std::string::npos) << s;

    ASSERT_TRUE(db->FlushMemTable().ok());
    db->DebugGetJSON(Key(40), &s);
    EXPECT_NE(s.find("\"outcome\":\"found\""), std::string::npos) << s;
    EXPECT_EQ(s.find("\"set\":false"), std::string::npos) << s;
    EXPECT_NE(s.find("{\"key\":\"" + Key(38) + "\""), std::string::npos) << s;
    EXPECT_NE(s.find("{\"key\":\"" + Key(42) + "\""), std::string::npos) << s;
    EXPECT_EQ(s.find("{\"key\":\"" + Key(50) + "\""), std::string::npos) << s;

    db->DebugGetJSON(Key(41), &s);
    bool skipped = s.find("bloom_skip") != std::string::npos;
    EXPECT_EQ(skipped, s.find("\"set\":false") != std::string::npos) << s;
}
