#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace stanxx {

// Ed25519 keys in the text format of NATS: 56 letters and digits, and the first
// letter says what the key is for.
enum class KeyKind : uint8_t {
    Server = 13 << 3, // N...
    User   = 20 << 3, // U...
};

using PublicKey = std::array<uint8_t, 32>;

std::string encodeKey (KeyKind kind, const PublicKey& key);
// Nothing when the text is not exactly a key of this kind, or when it is one of
// the few keys for which anybody can make signatures.
std::optional<PublicKey> decodeKey (KeyKind kind, std::string_view text);

// Whether the owner of the key has signed the data. This takes about a tenth of
// a millisecond.
bool isSignedBy (const PublicKey& key, std::string_view data, std::string_view signature);

// The two variants that nats-server accepts for signatures: for URLs and without
// padding, or the usual one with padding.
std::optional<std::string> decodeSignature (std::string_view text);

// What a client must sign to log in. Nobody can guess the next one.
std::string makeNonce ();

} // namespace stanxx
