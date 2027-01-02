#include "nkey.h"
#include "signing_key.h"
#include <gtest/gtest.h>
#include <set>

using namespace stanxx;

// Both are from the Go library.
TEST (NKey, KnownKeys) {
    EXPECT_EQ (SigningKey (1).name, "UCFIRY65OQE7DFP5KLNS2PF2LVZMUZYJX4OZIEQ36N2IQANUB5XVZ45L");
    const std::string server =
    "NAMOJINDECEFYDQEE4RM7MOZXRWSKIHLAZRRUPCAN6O5UQOYIVANLYAJ";
    const auto key = decodeKey (KeyKind::Server, server);
    ASSERT_TRUE (key);
    EXPECT_EQ (encodeKey (KeyKind::Server, *key), server);
}

TEST (NKey, DecodesOnlyExactKeys) {
    const SigningKey key (1);
    EXPECT_EQ (decodeKey (KeyKind::User, key.name), key.publicKey);
    EXPECT_FALSE (decodeKey (KeyKind::Server, key.name));
    for (size_t i = 0; i < key.name.size (); i++) {
        std::string changed = key.name;
        changed[i]          = changed[i] == 'A' ? 'B' : 'A';
        EXPECT_FALSE (decodeKey (KeyKind::User, changed)) << i;
    }
    std::string lower = key.name;
    lower[0]          = 'u';
    for (const auto& wrong : { std::string (), std::string ("U"), lower, key.name + "A",
         key.name + "=", key.name + "\n", key.name.substr (0, 55), std::string (56, '1') }) {
        EXPECT_FALSE (decodeKey (KeyKind::User, wrong)) << wrong;
    }
}

TEST (NKey, RefusesKeysThatProveNothing) {
    PublicKey nearPrime;
    nearPrime.fill (0xff);
    nearPrime[31] = 0x7f;
    const auto isAccepted = [] (const PublicKey& key) {
        return decodeKey (KeyKind::User, encodeKey (KeyKind::User, key)).has_value ();
    };
    EXPECT_TRUE (isAccepted (nearPrime));
    for (const uint8_t sign : { 0, 0x80 }) {
        for (const uint8_t first : { 0xec, 0xed, 0xee }) {
            PublicKey key = nearPrime;
            key[0]        = first;
            key[31] |= sign;
            EXPECT_FALSE (isAccepted (key)) << int (first);
        }
        PublicKey zero{};
        zero[31] = sign;
        EXPECT_FALSE (isAccepted (zero));
        zero[0] = 1;
        EXPECT_FALSE (isAccepted (zero));
        zero[0] = 2;
        EXPECT_TRUE (isAccepted (zero));
    }
}

TEST (NKey, Signatures) {
    const SigningKey key (1);
    const std::string signature = key.sign ("nonce");
    EXPECT_TRUE (isSignedBy (key.publicKey, "nonce", signature));
    EXPECT_FALSE (isSignedBy (key.publicKey, "Nonce", signature));
    EXPECT_FALSE (isSignedBy (key.publicKey, "", signature));
    EXPECT_FALSE (isSignedBy (SigningKey (2).publicKey, "nonce", signature));
    EXPECT_FALSE (isSignedBy (key.publicKey, "nonce", ""));
    EXPECT_FALSE (isSignedBy (key.publicKey, "nonce", signature.substr (1)));
    EXPECT_FALSE (isSignedBy (key.publicKey, "nonce", signature + "x"));
}

// Checked against nats-server v2.15.4.
TEST (NKey, DecodesSignaturesLikeGo) {
    for (const auto& [text, result] : std::vector<std::pair<std::string, std::optional<std::string>>>{
         { "", "" }, { "-_-_", "\xfb\xff\xbf" }, { "+/+/", "\xfb\xff\xbf" },
         { "YWI", "ab" }, { "YWI=", "ab" }, { "YQ==", "a" }, { "Y\r\nQ", "a" },
         // The last bits do not matter.
         { "YR", "a" }, { "YWJ=", "ab" },
         { "-_-=", {} }, { "+/+", {} }, { "Y", {} }, { "Y===", {} }, { "YQ=", {} },
         { "-/==", {} }, { "Y Q=", {} } }) {
        EXPECT_EQ (decodeSignature (text), result) << text;
    }
    const SigningKey key (1);
    EXPECT_EQ (decodeSignature (key.signature ("x")), key.sign ("x"));
    EXPECT_EQ (decodeSignature (key.signature ("x", false)), key.sign ("x"));
}

TEST (NKey, NoncesDiffer) {
    std::set<std::string> nonces;
    for (int i = 0; i < 100; i++) {
        nonces.insert (makeNonce ());
        EXPECT_EQ (nonces.begin ()->size (), 15u);
    }
    EXPECT_EQ (nonces.size (), 100u);
}
