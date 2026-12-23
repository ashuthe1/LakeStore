#pragma once
#include "../types.h"
#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <string>
#include <unistd.h>

namespace lakestore {

inline Status WriteFully(int fd, const char* data, size_t n, const std::string& name) {
    while (n > 0) {
        ssize_t w = ::write(fd, data, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            return Status::IOError("write " + name + ": " + std::strerror(errno));
        }
        data += w;
        n -= static_cast<size_t>(w);
    }
    return Status::OK();
}

// Makes creations and renames inside dir survive a power loss.
inline Status SyncDir(const std::string& dir) {
    int fd = ::open(dir.c_str(), O_RDONLY);
    if (fd < 0) return Status::IOError("open dir " + dir + ": " + std::strerror(errno));
    int r = ::fsync(fd);
    ::close(fd);
    if (r != 0) return Status::IOError("fsync dir " + dir + ": " + std::strerror(errno));
    return Status::OK();
}

inline bool ParseFileNumber(const std::string& s, uint64_t* num) {
    if (s.empty() || s.size() > 19) return false;
    uint64_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        v = v * 10 + static_cast<uint64_t>(c - '0');
    }
    *num = v;
    return true;
}

} // namespace lakestore
