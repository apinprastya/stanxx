#include "info.h"
#include <array>
#include <random>

namespace stanxx {

namespace {

// CRC-16/XMODEM, as used in NATS keys.
uint16_t checksum (const uint8_t* data, size_t size) {
    uint16_t crc = 0;
    for (size_t i = 0; i < size; i++) {
        crc ^= static_cast<uint16_t> (data[i] << 8);
        for (int bit = 0; bit < 8; bit++) {
            crc = static_cast<uint16_t> (crc & 0x8000 ? crc << 1 ^ 0x1021 : crc << 1);
        }
    }
    return crc;
}

} // namespace

std::string makeServerId () {
    // Type of the key, 32 bytes of key, checksum.
    std::array<uint8_t, 35> bytes{ 13 << 3 };
    std::random_device random;
    for (size_t i = 1; i < 33; i++) {
        bytes[i] = static_cast<uint8_t> (random ());
    }
    const uint16_t crc = checksum (bytes.data (), 33);
    bytes[33]          = static_cast<uint8_t> (crc & 0xff);
    bytes[34]          = static_cast<uint8_t> (crc >> 8);

    // Base32. 35 bytes are exactly 56 characters.
    std::string text;
    uint32_t bits = 0;
    int count     = 0;
    for (const uint8_t byte : bytes) {
        bits = bits << 8 | byte;
        count += 8;
        while (count >= 5) {
            count -= 5;
            text += "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"[bits >> count & 31];
        }
    }
    return text;
}

} // namespace stanxx
