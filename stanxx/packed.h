#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

// Numbers in as few whole bytes as the largest one of a group needs.
namespace stanxx {

static_assert (std::endian::native == std::endian::little);

// How many bytes numbers up to `max` need. 0 when all are 0.
constexpr uint8_t packedWidth (uint64_t max) {
    return static_cast<uint8_t> ((std::bit_width (max) + 7) / 8);
}

// These always read and write 8 bytes, which is a lot faster. So there must be
// room for that, also after the last number. Write them in order.
inline constexpr size_t PACKED_PADDING = sizeof (uint64_t);

// Keeps only the lowest bytes.
inline uint64_t lowBytes (uint64_t value, size_t width) {
    constexpr std::array<uint64_t, 9> MASKS = [] {
        std::array<uint64_t, 9> masks{};
        for (size_t i = 1; i < masks.size (); i++) {
            masks[i] = masks[i - 1] << 8 | 0xff;
        }
        return masks;
    }();
    return value & MASKS[width];
}

inline uint64_t readPacked (const char* data, size_t width) {
    uint64_t result;
    std::memcpy (&result, data, sizeof (result));
    return lowBytes (result, width);
}

inline void writePacked (char* data, uint64_t value) {
    std::memcpy (data, &value, sizeof (value));
}

} // namespace stanxx
