#pragma once

#include <cstddef>
#include <optional>
#include <string_view>

namespace stanxx {

struct Character {
    char32_t code;
    size_t size;
};

// The first character. Returns nothing when it is not valid UTF-8, which
// includes longer forms than needed, surrogates and anything above U+10FFFF.
inline std::optional<Character> firstCharacter (std::string_view text) {
    const auto first  = static_cast<unsigned char> (text[0]);
    const size_t size = first < 0x80 ? 1 :
    first < 0xc0                     ? 0 :
    first < 0xe0                     ? 2 :
    first < 0xf0                     ? 3 :
    first < 0xf8                     ? 4 :
                                       0;
    if (size == 0 || size > text.size ()) {
        return std::nullopt;
    }
    char32_t code = size == 1 ? first : first & (0x7f >> size);
    for (size_t i = 1; i < size; i++) {
        const auto next = static_cast<unsigned char> (text[i]);
        if ((next & 0xc0) != 0x80) {
            return std::nullopt;
        }
        code = code << 6 | (next & 0x3f);
    }
    constexpr char32_t SMALLEST[]{ 0, 0, 0x80, 0x800, 0x10000 };
    if (code < SMALLEST[size] || (code >= 0xd800 && code < 0xe000) || code > 0x10ffff) {
        return std::nullopt;
    }
    return Character{ code, size };
}

inline bool isUtf8 (std::string_view text) {
    while (!text.empty ()) {
        const auto character = firstCharacter (text);
        if (!character) {
            return false;
        }
        text.remove_prefix (character->size);
    }
    return true;
}

} // namespace stanxx
