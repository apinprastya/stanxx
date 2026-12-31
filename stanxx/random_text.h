#pragma once

#include <cstddef>
#include <random>
#include <string>

namespace stanxx {

inline std::mt19937_64& randomSource () {
    static thread_local std::mt19937_64 random{ std::random_device{}() };
    return random;
}

// From 0 to 99.
inline int randomPercent () {
    return static_cast<int> (randomSource () () % 100);
}

// Letters and digits, for ids and names. Nobody must rely on them being secret.
inline std::string randomText (size_t length) {
    auto& random = randomSource ();
    std::string result (length, ' ');
    for (char& c : result) {
        c = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"[random () % 62];
    }
    return result;
}

} // namespace stanxx
