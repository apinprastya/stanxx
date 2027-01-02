#include "nkey.h"
#include <algorithm>
#include <memory>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <stdexcept>

namespace stanxx {

namespace {

constexpr std::string_view BASE32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
constexpr std::string_view BASE64 =
"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
constexpr std::string_view BASE64_URL =
"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

// The kind, 32 bytes of key and a checksum. They are exactly 56 characters.
using RawKey = std::array<uint8_t, 35>;

// CRC-16/XMODEM
uint16_t checksum (std::span<const uint8_t> data) {
    uint16_t crc = 0;
    for (const uint8_t byte : data) {
        crc ^= static_cast<uint16_t> (byte << 8);
        for (int bit = 0; bit < 8; bit++) {
            crc = static_cast<uint16_t> (crc & 0x8000 ? crc << 1 ^ 0x1021 : crc << 1);
        }
    }
    return crc;
}

// Bits that do not fill the last character are followed by zeros.
std::string
encode (std::span<const uint8_t> data, std::string_view alphabet, int bitsPerCharacter) {
    std::string text;
    uint32_t bits = 0;
    int count     = 0;
    for (const uint8_t byte : data) {
        bits = bits << 8 | byte;
        count += 8;
        while (count >= bitsPerCharacter) {
            count -= bitsPerCharacter;
            text += alphabet[bits >> count & (alphabet.size () - 1)];
        }
    }
    if (count > 0) {
        text += alphabet[bits << (bitsPerCharacter - count) & (alphabet.size () - 1)];
    }
    return text;
}

// Ignores what is left of the last character. Nothing when there is a wrong one.
std::optional<std::string>
decode (std::string_view text, std::string_view alphabet, int bitsPerCharacter) {
    std::string data;
    uint32_t bits = 0;
    int count     = 0;
    for (const char c : text) {
        const size_t value = alphabet.find (c);
        if (value == std::string_view::npos) {
            return std::nullopt;
        }
        bits = bits << bitsPerCharacter | static_cast<uint32_t> (value);
        count += bitsPerCharacter;
        if (count >= 8) {
            count -= 8;
            data += static_cast<char> (bits >> count);
        }
    }
    return data;
}

// The points of small order, also in their other spellings. The highest bit of
// the last byte is the sign, and does not matter. The list is from libsodium.
bool isWeak (PublicKey key) {
    static constexpr PublicKey WEAK[]{ {},
        { 1 },
        { 38, 232, 149, 143, 194, 178, 39, 176, 69, 195, 244, 137, 242, 239, 152,
        240, 213, 223, 172, 5, 211, 198, 51, 57, 177, 56, 2, 136, 109, 83, 252, 5 },
        { 199, 23, 106, 112, 61, 77, 216, 79, 186, 60, 11, 118, 13, 16, 103, 15, 42,
        32, 83, 250, 44, 57, 204, 198, 78, 199, 253, 119, 146, 172, 3, 122 } };
    key[31] &= 0x7f;
    // p - 1, p and p + 1, where p is 2^255 - 19
    const bool isNearPrime = key[0] >= 0xec && key[0] <= 0xee && key[31] == 0x7f &&
    std::ranges::all_of (
    std::span (key).subspan (1, 30), [] (uint8_t byte) { return byte == 0xff; });
    return isNearPrime || std::ranges::find (WEAK, key) != std::end (WEAK);
}

} // namespace

std::string encodeKey (KeyKind kind, const PublicKey& key) {
    RawKey raw{ static_cast<uint8_t> (kind) };
    std::ranges::copy (key, raw.begin () + 1);
    const uint16_t crc = checksum (std::span (raw).first<33> ());
    raw[33]            = static_cast<uint8_t> (crc & 0xff);
    raw[34]            = static_cast<uint8_t> (crc >> 8);
    return encode (raw, BASE32, 5);
}

std::optional<PublicKey> decodeKey (KeyKind kind, std::string_view text) {
    const auto raw = decode (text, BASE32, 5);
    PublicKey key;
    if (!raw || raw->size () != RawKey{}.size ()) {
        return std::nullopt;
    }
    std::copy_n (raw->begin () + 1, key.size (), key.begin ());
    // Also compares the kind and the checksum.
    if (encodeKey (kind, key) != text || isWeak (key)) {
        return std::nullopt;
    }
    return key;
}

bool isSignedBy (const PublicKey& key, std::string_view data, std::string_view signature) {
    const auto bytes = [] (std::string_view text) {
        return reinterpret_cast<const unsigned char*> (text.data ());
    };
    const std::unique_ptr<EVP_PKEY, decltype (&EVP_PKEY_free)> publicKey (
    EVP_PKEY_new_raw_public_key (EVP_PKEY_ED25519, nullptr, key.data (), key.size ()),
    &EVP_PKEY_free);
    const std::unique_ptr<EVP_MD_CTX, decltype (&EVP_MD_CTX_free)> context (
    EVP_MD_CTX_new (), &EVP_MD_CTX_free);
    return publicKey && context &&
    EVP_DigestVerifyInit (context.get (), nullptr, nullptr, nullptr, publicKey.get ()) == 1 &&
    EVP_DigestVerify (context.get (), bytes (signature), signature.size (),
    bytes (data), data.size ()) == 1;
}

std::optional<std::string> decodeSignature (std::string_view text) {
    // Go ignores these.
    std::string clean (text);
    std::erase_if (clean, [] (char c) { return c == '\r' || c == '\n'; });
    // A single character is too little for a byte.
    if (clean.size () % 4 != 1) {
        if (auto result = decode (clean, BASE64_URL, 6)) {
            return result;
        }
    }
    if (clean.size () % 4 != 0) {
        return std::nullopt;
    }
    for (int i = 0; i < 2 && clean.ends_with ('='); i++) {
        clean.pop_back ();
    }
    return clean.size () % 4 == 1 ? std::nullopt : decode (clean, BASE64, 6);
}

std::string makeNonce () {
    std::array<uint8_t, 11> random;
    if (RAND_bytes (random.data (), random.size ()) != 1) {
        throw std::runtime_error ("there are no random numbers for a login");
    }
    return encode (random, BASE64_URL, 6);
}

} // namespace stanxx
