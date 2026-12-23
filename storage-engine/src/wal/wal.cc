#include "wal.h"
#include "../util/coding.h"
#include "../util/crc32c.h"
#include "../util/file_util.h"
#include <sys/stat.h>
#include <algorithm>
#include <vector>

namespace lakestore {

uint32_t WAL::ComputeCRC(RecordType type, const char* data, size_t n) {
    char type_byte = static_cast<char>(type);
    return crc32c::Extend(crc32c::Value(&type_byte, 1), data, n);
}

WAL::WAL(const std::string& filename, uint64_t file_number)
    : filename_(filename), file_number_(file_number) {
    fd_ = ::open(filename_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd_ < 0) {
        error_ = Status::IOError("open " + filename_ + ": " + std::strerror(errno));
        return;
    }
    struct stat st;
    if (::fstat(fd_, &st) == 0 && st.st_size > 0) {
        block_offset_ = static_cast<size_t>(st.st_size) % kBlockSize;
    }
}

WAL::~WAL() {
    if (fd_ >= 0) {
        Sync();
        ::close(fd_);
    }
}

Status WAL::Sync() {
    if (fd_ < 0) return error_;
#ifdef __APPLE__
    int r = ::fsync(fd_);
#else
    int r = ::fdatasync(fd_);
#endif
    if (r != 0) return Status::IOError("fsync " + filename_ + ": " + std::strerror(errno));
    return Status::OK();
}

Status WAL::AppendRecord(const Slice& record) {
    std::lock_guard<std::mutex> lock(mu_);
    if (!error_.ok()) return error_;

    std::string buffer;
    buffer.reserve(record.size + kHeaderSize * (2 + record.size / kBlockSize));

    const char* ptr = record.data;
    size_t left = record.size;
    bool begin = true;
    do {
        size_t leftover = kBlockSize - block_offset_;
        if (leftover < kHeaderSize) {
            buffer.append(leftover, '\0');
            block_offset_ = 0;
            leftover = kBlockSize;
        }

        size_t fragment = std::min(left, leftover - kHeaderSize);
        bool end = (left == fragment);
        RecordType type = begin ? (end ? kFullType : kFirstType)
                                : (end ? kLastType : kMiddleType);

        PutFixed32(&buffer, ComputeCRC(type, ptr, fragment));
        buffer.push_back(static_cast<char>(fragment & 0xff));
        buffer.push_back(static_cast<char>(fragment >> 8));
        buffer.push_back(static_cast<char>(type));
        buffer.append(ptr, fragment);

        ptr += fragment;
        left -= fragment;
        block_offset_ += kHeaderSize + fragment;
        begin = false;
    } while (left > 0);

    error_ = WriteFully(fd_, buffer.data(), buffer.size(), filename_);
    return error_;
}

Status WAL::Recover(const std::function<Status(const Slice& record)>& apply_fn) {
    return ReadAll(filename_, apply_fn);
}

Status WAL::ReadAll(const std::string& filename,
                    const std::function<Status(const Slice& record)>& apply_fn,
                    bool* damaged) {
    if (damaged) *damaged = false;
    int fd = ::open(filename.c_str(), O_RDONLY);
    if (fd < 0) {
        if (errno == ENOENT) return Status::OK();
        return Status::IOError("open " + filename + ": " + std::strerror(errno));
    }

    std::vector<char> block(kBlockSize);
    std::string assembled;
    bool in_record = false;
    bool bad = false;
    Status s;

    while (!bad && s.ok()) {
        size_t have = 0;
        while (have < kBlockSize) {
            ssize_t r = ::read(fd, block.data() + have, kBlockSize - have);
            if (r < 0 && errno == EINTR) continue;
            if (r < 0) s = Status::IOError("read " + filename + ": " + std::strerror(errno));
            if (r <= 0) break;
            have += static_cast<size_t>(r);
        }
        if (!s.ok() || have == 0) break;

        size_t offset = 0;
        while (offset + kHeaderSize <= have) {
            const char* header = block.data() + offset;
            const char* data = header + kHeaderSize;
            size_t length = static_cast<uint8_t>(header[4]) |
                            (static_cast<size_t>(static_cast<uint8_t>(header[5])) << 8);
            RecordType type = static_cast<RecordType>(header[6]);

            if (type == kZeroType || type > kLastType ||
                offset + kHeaderSize + length > have ||
                ComputeCRC(type, data, length) != DecodeFixed32(header) ||
                in_record != (type == kMiddleType || type == kLastType)) {
                bad = true;
                break;
            }

            if (type == kFullType) {
                s = apply_fn(Slice(data, length));
            } else {
                if (type == kFirstType) assembled.clear();
                assembled.append(data, length);
                in_record = (type != kLastType);
                if (type == kLastType) s = apply_fn(Slice(assembled));
            }
            if (!s.ok()) break;
            offset += kHeaderSize + length;
        }

        if (have < kBlockSize) {
            if (offset < have) bad = true;
            break;
        }
    }

    ::close(fd);
    if (damaged) *damaged = bad || in_record;
    return s;
}

} // namespace lakestore
