#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace stanxx {

// Numbers as in Go: seven bits per byte, the lowest ones first.
inline void appendNumber (std::string& out, uint64_t value) {
    for (; value >= 128; value >>= 7) {
        out += static_cast<char> (value | 128);
    }
    out += static_cast<char> (value);
}
// Small also when it is negative.
inline void appendSigned (std::string& out, int64_t value) {
    appendNumber (out,
    static_cast<uint64_t> (value) << 1 ^ static_cast<uint64_t> (value >> 63));
}

// Removes the number from `data`. Nothing when more is needed. Throws
// std::runtime_error when it is no number.
inline std::optional<uint64_t> takeNumber (std::string_view& data) {
    uint64_t result = 0;
    for (size_t i = 0; i < data.size (); i++) {
        const auto byte = static_cast<uint8_t> (data[i]);
        if (i > 9 || (i == 9 && byte > 1)) {
            throw std::runtime_error ("a number is damaged");
        }
        result |= uint64_t{ byte & 127u } << 7 * i;
        if (byte < 128) {
            data.remove_prefix (i + 1);
            return result;
        }
    }
    return std::nullopt;
}
inline int64_t toSigned (uint64_t number) {
    return static_cast<int64_t> (number >> 1) ^ -static_cast<int64_t> (number & 1);
}

} // namespace stanxx
