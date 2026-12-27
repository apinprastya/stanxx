#include "backup_data.h"
#include "s2.h"
#include <gtest/gtest.h>
#include <random>
#include <stdexcept>

using namespace stanxx;

namespace {

void read (S2Reader& reader, std::string_view data, std::string& result) {
    reader.add (data);
    while (reader.read (result)) {
    }
}

const std::string START ("\xff\x06\0\0sNaPpY", 10);

std::string chunk (uint8_t type, const std::string& content) {
    std::string result (1, static_cast<char> (type));
    for (int i = 0; i < 3; i++) {
        result += static_cast<char> (content.size () >> 8 * i);
    }
    return result + content;
}

// The checksum in the way that the format wants it.
std::string checksum (const std::string& data) {
    const uint32_t crc    = crc32c (data);
    const uint32_t masked = (crc >> 15 | crc << 17) + 0xa282ead8;
    std::string result;
    for (int i = 0; i < 4; i++) {
        result += static_cast<char> (masked >> 8 * i);
    }
    return result;
}

std::string decode (const std::string& data) {
    S2Reader reader;
    std::string result;
    read (reader, data, result);
    EXPECT_TRUE (reader.isComplete ());
    return result;
}

bool isDamaged (const std::string& data) {
    S2Reader reader;
    std::string result;
    try {
        read (reader, data, result);
        return false;
    } catch (const std::runtime_error&) {
        return true;
    }
}

// What a compressed block becomes.
std::string decodeBlock (const std::string& block, const std::string& expected) {
    return decode (START + chunk (0, checksum (expected) + block));
}

bool isDamagedBlock (const std::string& block, const std::string& expected = "") {
    return isDamaged (START + chunk (0, checksum (expected) + block));
}

std::string encode (const std::string& data) {
    S2Writer writer;
    writer.write (data);
    writer.finish ();
    return writer.output;
}

using namespace std::string_literals;

} // namespace

TEST (S2, HasTheRightChecksum) {
    EXPECT_EQ (crc32c ("123456789"), 0xe3069283);
    EXPECT_EQ (crc32c (""), 0);
}

TEST (S2, ReadsWhatItWrites) {
    std::mt19937 random (1);
    std::string noise, mixed;
    for (int i = 0; i < 200'000; i++) {
        noise += static_cast<char> (random ());
        mixed += random () % 50 == 0 ? "something longer" :
                                       std::string (1, "abc"[random () % 3]);
    }
    for (const std::string& data :
    { ""s, "a"s, "abcd"s, std::string (1'000'000, 'x'), noise, mixed,
    noise + mixed + noise, noise.substr (0, 61), noise.substr (0, 300) }) {
        const std::string compressed = encode (data);
        EXPECT_LE (compressed.size (), data.size () + 10 + 8 * (data.size () / 65536 + 1));
        if (data.empty ()) {
            EXPECT_EQ (compressed, "");
        } else {
            EXPECT_EQ (decode (compressed), data);
        }
    }
    EXPECT_LT (encode (mixed).size (), mixed.size () * 3 / 4);
    EXPECT_LT (encode (std::string (1'000'000, 'x')).size (), 60'000);
}

TEST (S2, CanBeSplitAnywhere) {
    const std::string compressed = natsServerBackup ();
    const std::string expected   = decode (compressed);
    EXPECT_TRUE (expected.starts_with ("NATSARC1"));
    for (size_t i = 0; i <= compressed.size (); i++) {
        S2Reader reader;
        std::string result;
        read (reader, compressed.substr (0, i), result);
        EXPECT_EQ (reader.isComplete (), i == 10 || i == compressed.size ()) << i;
        read (reader, compressed.substr (i), result);
        EXPECT_EQ (result, expected);
    }
}

TEST (S2, ReadsEveryKindOfElement) {
    const std::string text = "0123456789";
    const auto literal     = [] (const std::string& data) {
        return static_cast<char> ((data.size () - 1) << 2) + data;
    };
    // Offsets of 11 bits, 16 bits and 32 bits.
    EXPECT_EQ (decodeBlock ("\x0e"s + literal (text) + "\x01\x0a"s, text + "0123"),
    text + "0123");
    EXPECT_EQ (decodeBlock ("\x0c"s + literal (text) + "\x06\x03\0"s, text + "78"),
    text + "78");
    EXPECT_EQ (decodeBlock ("\x0c"s + literal (text) + "\x07\x03\0\0\0"s, text + "78"),
    text + "78");
    // The part that is copied can overlap.
    EXPECT_EQ (decodeBlock ("\x0e"s + literal (text) + "\x01\x01"s, text + "9999"),
    text + "9999");

    // The same offset again: 4 more, and with 1, 2 and 3 bytes for the length.
    const std::string once = literal (text) + "\x01\x01"s;
    const std::string nine (4, '9');
    EXPECT_EQ (decodeBlock ("\x12"s + once + "\x01\0"s, text + nine + nine),
    text + nine + nine);
    EXPECT_EQ (decodeBlock ("\x17"s + once + "\x15\0\x01"s, text + std::string (13, '9')),
    text + std::string (13, '9'));
    const std::string longer = text + std::string (4 + 4 + 256 + 1, '9');
    EXPECT_EQ (decodeBlock ("\x93\x02"s + once + "\x19\0\x01\0"s, longer), longer);
    const std::string longest = text + std::string (4 + 4 + 65536 + 1, '9');
    EXPECT_EQ (decodeBlock ("\x93\x80\x04"s + once + "\x1d\0\x01\0\0"s, longest), longest);

    // Literals with 1 to 4 bytes for the length.
    const std::string data (100, 'q');
    EXPECT_EQ (decodeBlock ("\x64\xf0\x63"s + data, data), data);
    EXPECT_EQ (decodeBlock ("\x64\xf4\x63\0"s + data, data), data);
    EXPECT_EQ (decodeBlock ("\x64\xf8\x63\0\0"s + data, data), data);
    EXPECT_EQ (decodeBlock ("\x64\xfc\x63\0\0\0"s + data, data), data);
}

TEST (S2, SkipsWhatItMay) {
    EXPECT_EQ (decode (START + chunk (0xfe, "padding") + chunk (0x80, "x") +
               chunk (1, checksum ("ab") + "ab") + START),
    "ab");
}

TEST (S2, FindsDamage) {
    // Not the format at all, a wrong name, an unknown kind.
    EXPECT_TRUE (isDamaged ("hello world"));
    EXPECT_TRUE (isDamaged (chunk (0xff, "sNaPpX")));
    EXPECT_TRUE (isDamaged (START + chunk (2, "")));
    EXPECT_TRUE (isDamaged (START + chunk (1, "abc")));
    EXPECT_TRUE (isDamaged (START + chunk (1, checksum ("ab") + "ac")));
    // Too large, which shows before it is there.
    EXPECT_TRUE (isDamaged (START + "\x01\xff\xff\xff"));

    EXPECT_TRUE (isDamagedBlock (""));
    // The size never ends, or is too large.
    EXPECT_TRUE (isDamagedBlock ("\xff\xff\xff\xff\xff\xff"));
    EXPECT_TRUE (isDamagedBlock ("\xff\xff\xff\x7f"));
    // Literals that are longer than the input, or than the block.
    EXPECT_TRUE (isDamagedBlock ("\x05\x10xx"));
    EXPECT_TRUE (isDamagedBlock ("\x01\x04xx"));
    EXPECT_TRUE (isDamagedBlock ("\x05\xf4\x01"));
    // Copies from before the start, without an offset, or longer than the block.
    EXPECT_TRUE (isDamagedBlock ("\x05\0x\x01\x02"s));
    EXPECT_TRUE (isDamagedBlock ("\x05\0x\x01\0"s));
    EXPECT_TRUE (isDamagedBlock ("\x03\0x\x01\x01"s));
    // Shorter than it says.
    EXPECT_TRUE (isDamagedBlock ("\x05\0x"s));
}

TEST (S2, SurvivesRandomDamage) {
    const std::string good = natsServerBackup ();
    std::mt19937 random (1);
    for (int i = 0; i < 20'000; i++) {
        std::string data = good;
        for (size_t j = 0; j <= random () % 3; j++) {
            data[random () % data.size ()] = static_cast<char> (random ());
        }
        isDamaged (data);
    }
    // Also behind the checksum.
    for (int i = 0; i < 20'000; i++) {
        std::string block                = good.substr (18, 300);
        block[random () % block.size ()] = static_cast<char> (random ());
        EXPECT_TRUE (isDamagedBlock (block));
    }
}

// A few bytes can become very much, so the caller takes one block at a time.
TEST (S2, ReadsOneBlockAtATime) {
    const std::string start = encode (std::string (65536, 'x'));
    S2Reader reader;
    reader.add (start + start + start);
    std::string result;
    size_t blocks = 0;
    while (reader.read (result)) {
        EXPECT_LE (result.size (), 65536);
        blocks += !result.empty ();
        result.clear ();
    }
    EXPECT_EQ (blocks, 3);
    EXPECT_TRUE (reader.isComplete ());
}
