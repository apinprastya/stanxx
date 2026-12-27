#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace stanxx {

// Finds damaged data. Fast, but not safe against somebody who knows the seed.
inline uint64_t checksum (uint64_t seed, std::string_view data) {
    constexpr uint64_t A = 0xa0761d6478bd642f, B = 0xe7037ed1a0b428db;
    const auto mix = [] (uint64_t a, uint64_t b) {
        const auto product = static_cast<unsigned __int128> (a) * b;
        return static_cast<uint64_t> (product) ^ static_cast<uint64_t> (product >> 64);
    };
    const auto read = [] (const char* from) {
        uint64_t result;
        std::memcpy (&result, from, sizeof (result));
        return result;
    };
    uint64_t result  = mix (seed ^ A, data.size () ^ B);
    uint64_t second  = result;
    const char* next = data.data ();
    size_t left      = data.size ();
    // Two at a time, because the CPU can do that at once.
    for (; left >= 32; left -= 32, next += 32) {
        result = mix (read (next) ^ A, read (next + 8) ^ result);
        second = mix (read (next + 16) ^ B, read (next + 24) ^ second);
    }
    // Not simply with ^, because they are the same for short data.
    result = mix (result ^ A, second ^ B);
    while (left > 0) {
        char last[16]{};
        const size_t size = std::min (left, sizeof (last));
        std::memcpy (last, next, size);
        result = mix (read (last) ^ A, read (last + 8) ^ result);
        next += size;
        left -= size;
    }
    return mix (result ^ A, B);
}

} // namespace stanxx
