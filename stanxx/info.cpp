#include "info.h"
#include "nkey.h"
#include <random>

namespace stanxx {

std::string makeServerId () {
    PublicKey key;
    std::random_device random;
    for (auto& byte : key) {
        byte = static_cast<uint8_t> (random ());
    }
    return encodeKey (KeyKind::Server, key);
}

} // namespace stanxx
