#pragma once
#include <cstdint>
#include <cstddef>
#include <cstring>

#if defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#elif defined(__SSE4_2__)
#include <nmmintrin.h>
#endif

namespace lakestore {
namespace crc32c {

// CRC32C (Castagnoli polynomial, reflected: 0x82F63B78).
class Table {
public:
    Table() {
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t crc = i;
            for (int j = 0; j < 8; j++) {
                crc = (crc & 1) ? (crc >> 1) ^ 0x82F63B78u : crc >> 1;
            }
            entries[i] = crc;
        }
    }
    uint32_t entries[256];
};

inline uint32_t ExtendPortable(uint32_t crc, const char* data, size_t n) {
    static const Table table;
    uint32_t c = crc ^ 0xFFFFFFFFu;
    for (size_t i = 0; i < n; i++) {
        c = (c >> 8) ^ table.entries[(c ^ static_cast<uint8_t>(data[i])) & 0xFF];
    }
    return c ^ 0xFFFFFFFFu;
}

inline uint32_t Extend(uint32_t crc, const char* data, size_t n) {
#if defined(__ARM_FEATURE_CRC32) || defined(__SSE4_2__)
    uint32_t c = crc ^ 0xFFFFFFFFu;
    for (; n >= 8; data += 8, n -= 8) {
        uint64_t word;
        std::memcpy(&word, data, 8);
#if defined(__ARM_FEATURE_CRC32)
        c = __crc32cd(c, word);
#else
        c = static_cast<uint32_t>(_mm_crc32_u64(c, word));
#endif
    }
    for (; n > 0; data++, n--) {
#if defined(__ARM_FEATURE_CRC32)
        c = __crc32cb(c, static_cast<uint8_t>(*data));
#else
        c = _mm_crc32_u8(c, static_cast<uint8_t>(*data));
#endif
    }
    return c ^ 0xFFFFFFFFu;
#else
    return ExtendPortable(crc, data, n);
#endif
}

inline uint32_t Value(const char* data, size_t n) {
    return Extend(0, data, n);
}

} // namespace crc32c
} // namespace lakestore
