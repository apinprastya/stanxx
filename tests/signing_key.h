#pragma once

#include "nkey.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <openssl/evp.h>
#include <stdexcept>
#include <string>
#include <string_view>

// The private key of a user, always the same one for a number.
class SigningKey {
    public:
    explicit SigningKey (uint8_t number) : _key (nullptr, &EVP_PKEY_free) {
        std::array<uint8_t, 32> seed;
        seed.fill (number);
        _key.reset (
        EVP_PKEY_new_raw_private_key (EVP_PKEY_ED25519, nullptr, seed.data (), seed.size ()));
        size_t size = publicKey.size ();
        check (_key && EVP_PKEY_get_raw_public_key (_key.get (), publicKey.data (), &size) == 1);
        name = encodeKey (stanxx::KeyKind::User, publicKey);
    }

    std::string sign (std::string_view data) const {
        const std::unique_ptr<EVP_MD_CTX, decltype (&EVP_MD_CTX_free)> context (
        EVP_MD_CTX_new (), &EVP_MD_CTX_free);
        std::string result (64, '\0');
        size_t size = result.size ();
        check (EVP_DigestSignInit (context.get (), nullptr, nullptr, nullptr, _key.get ()) == 1 &&
        EVP_DigestSign (context.get (), reinterpret_cast<unsigned char*> (result.data ()),
        &size, reinterpret_cast<const unsigned char*> (data.data ()), data.size ()) == 1);
        return result;
    }

    // As clients send it: in base64, for URLs or the usual one.
    std::string signature (std::string_view nonce, bool forUrls = true) const {
        const std::string raw = sign (nonce);
        std::string text (89, '\0');
        text.resize (static_cast<size_t> (
        EVP_EncodeBlock (reinterpret_cast<unsigned char*> (text.data ()),
        reinterpret_cast<const unsigned char*> (raw.data ()), static_cast<int> (raw.size ()))));
        if (forUrls) {
            std::ranges::replace (text, '+', '-');
            std::ranges::replace (text, '/', '_');
            text.erase (text.find ('='));
        }
        return text;
    }

    stanxx::PublicKey publicKey{};
    // U...
    std::string name;

    private:
    std::unique_ptr<EVP_PKEY, decltype (&EVP_PKEY_free)> _key;

    static void check (bool worked) {
        if (!worked) {
            throw std::runtime_error ("OpenSSL can not sign");
        }
    }
};
