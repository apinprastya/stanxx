#include "info.h"
#include <gtest/gtest.h>
#include <set>

using namespace stanxx;

namespace {

std::string decode (const std::string& text) {
    const std::string alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    std::string bytes;
    uint32_t bits = 0;
    int count     = 0;
    for (const char c : text) {
        bits = bits << 5 | static_cast<uint32_t> (alphabet.find (c));
        count += 5;
        if (count >= 8) {
            count -= 8;
            bytes += static_cast<char> (bits >> count);
        }
    }
    return bytes;
}

// With the checksum included, the result is 0.
int checksum (const std::string& data) {
    int crc = 0;
    for (const unsigned char c : data) {
        for (int bit = 7; bit >= 0; bit--) {
            const int carry = (crc >> 15 & 1) ^ (c >> bit & 1);
            crc             = (crc << 1 & 0xffff) ^ (carry ? 0x1021 : 0);
        }
    }
    return crc;
}

} // namespace

TEST (ServerId, LooksLikeAServerKey) {
    std::set<std::string> ids;
    for (int i = 0; i < 100; i++) {
        const std::string id = makeServerId ();
        ASSERT_EQ (id.size (), 56u);
        EXPECT_EQ (id[0], 'N');
        std::string bytes = decode (id);
        ASSERT_EQ (bytes.size (), 35u);
        // It is stored with the low byte first.
        std::swap (bytes[33], bytes[34]);
        EXPECT_EQ (checksum (bytes), 0);
        ids.insert (id);
    }
    EXPECT_EQ (ids.size (), 100u);
}

TEST (ServerId, ChecksumOfAnIdFromNatsServer) {
    std::string bytes =
    decode ("NAMOJINDECEFYDQEE4RM7MOZXRWSKIHLAZRRUPCAN6O5UQOYIVANLYAJ");
    std::swap (bytes[33], bytes[34]);
    EXPECT_EQ (checksum (bytes), 0);
}
