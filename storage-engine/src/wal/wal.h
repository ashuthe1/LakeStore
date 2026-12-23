#pragma once

#include "../types.h"
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

namespace lakestore {

enum RecordType : uint8_t {
    kZeroType   = 0,
    kFullType   = 1,
    kFirstType  = 2,
    kMiddleType = 3,
    kLastType   = 4
};

// A length-prefixed, CRC-protected record log used for both the data logs
// (write batches) and the MANIFEST (version edits). Records are split into
// fragments so that none crosses a 32KB block boundary.
class WAL {
public:
    WAL(const std::string& filename, uint64_t file_number);
    ~WAL();

    WAL(const WAL&) = delete;
    WAL& operator=(const WAL&) = delete;

    bool IsOpen() const { return fd_ >= 0; }

    // After a failed append the tail of the file is unknown, so the log
    // refuses further writes.
    Status AppendRecord(const Slice& record);
    Status Sync();

    Status Recover(const std::function<Status(const Slice& record)>& apply_fn);

    // Replays records up to the end or the first damaged one. *damaged tells
    // the two apart; a torn tail after a crash counts as damage.
    static Status ReadAll(const std::string& filename,
                          const std::function<Status(const Slice& record)>& apply_fn,
                          bool* damaged = nullptr);

    uint64_t FileNumber() const { return file_number_; }
    const std::string& Filename() const { return filename_; }

private:
    static constexpr size_t kBlockSize = 32768;
    static constexpr size_t kHeaderSize = 7; // crc32c(4) length(2) type(1)

    static uint32_t ComputeCRC(RecordType type, const char* data, size_t n);

    std::string filename_;
    uint64_t file_number_;
    int fd_;
    size_t block_offset_ = 0;
    std::mutex mu_;
    Status error_;
};

} // namespace lakestore
