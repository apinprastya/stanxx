#include "s2.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <stdexcept>
#include <utility>
#include <vector>

namespace stanxx {

namespace {

// Of what this writes. Snappy has no larger ones.
constexpr size_t BLOCK_SIZE = 64 * 1024;
// Of what this reads, before and after compression.
constexpr size_t MAX_BLOCK = 4 * 1024 * 1024;
constexpr size_t MAX_CHUNK = MAX_BLOCK + MAX_BLOCK / 6 + 64;

constexpr uint8_t COMPRESSED = 0x00, PLAIN = 0x01, IDENTIFIER = 0xff;
constexpr uint8_t FIRST_SKIPPABLE = 0x80;

[[noreturn]] void fail () {
    throw std::runtime_error ("the compressed data is damaged");
}

void append (std::string& out, uint64_t value, size_t bytes) {
    for (size_t i = 0; i < bytes; i++) {
        out += static_cast<char> (value >> 8 * i);
    }
}

uint32_t load (const char* from) {
    uint32_t result;
    std::memcpy (&result, from, sizeof (result));
    return result;
}

// The checksums are not stored as they are.
uint32_t mask (uint32_t crc) {
    return (crc >> 15 | crc << 17) + 0xa282ead8;
}

void writeLiteral (std::string& out, std::string_view text) {
    if (text.empty ()) {
        return;
    }
    const size_t size = text.size () - 1;
    if (size < 60) {
        out += static_cast<char> (size << 2);
    } else {
        const size_t bytes = size < 256 ? 1 : 2;
        out += static_cast<char> ((59 + bytes) << 2);
        append (out, size, bytes);
    }
    out += text;
}

void writeCopy (std::string& out, size_t offset, size_t size) {
    while (size > 0) {
        size_t part = std::min<size_t> (size, 64);
        if (part >= 4 && part < 12 && offset < 2048) {
            out += static_cast<char> (1 | (part - 4) << 2 | offset >> 8 << 5);
            out += static_cast<char> (offset);
        } else {
            out += static_cast<char> (2 | (part - 1) << 2);
            append (out, offset, 2);
        }
        size -= part;
    }
}

std::string compress (std::string_view data) {
    std::string out;
    out.reserve (data.size ());
    for (size_t size = data.size (); true; size >>= 7) {
        out += static_cast<char> (size < 128 ? size : size | 128);
        if (size < 128) {
            break;
        }
    }
    // Where four bytes with this hash were last. 0 also means nowhere.
    constexpr int HASH_BITS = 14;
    std::vector<uint16_t> known (1 << HASH_BITS);
    size_t written = 0, i = 1, misses = 0;
    while (i + 4 <= data.size ()) {
        const uint32_t next = load (data.data () + i);
        uint16_t& place     = known[next * 0x1e35a7bdu >> (32 - HASH_BITS)];
        const size_t before = std::exchange (place, static_cast<uint16_t> (i));
        if (before == 0 || load (data.data () + before) != next) {
            // Faster and faster through what can not be compressed.
            i += 1 + (misses++ >> 5);
            continue;
        }
        misses      = 0;
        size_t size = 4;
        while (i + size < data.size () && data[before + size] == data[i + size]) {
            size++;
        }
        writeLiteral (out, data.substr (written, i - written));
        writeCopy (out, i - before, size);
        written = i += size;
    }
    writeLiteral (out, data.substr (written));
    return out;
}

class BlockReader {
    public:
    explicit BlockReader (std::string_view data) : _data (data) {
    }

    void read (std::string& out) {
        const size_t size = readSize ();
        if (size > MAX_BLOCK) {
            fail ();
        }
        const size_t start = out.size (), end = start + size;
        out.reserve (end);
        size_t offset = 0;
        while (!_data.empty ()) {
            const auto tag = static_cast<uint8_t> (number (1));
            if ((tag & 3) == 0) {
                size_t length = tag >> 2;
                length = (length < 60 ? length : number (length - 59)) + 1;
                if (length > _data.size () || length > end - out.size ()) {
                    fail ();
                }
                out += _data.substr (0, length);
                _data.remove_prefix (length);
                continue;
            }
            size_t length = (tag >> 2) + 1;
            if ((tag & 3) == 1) {
                length                = tag >> 2 & 7;
                const size_t distance = size_t{ tag } >> 5 << 8 | number (1);
                if (distance > 0) {
                    offset = distance;
                } else if (length >= 5) {
                    // The same offset again, for a longer part.
                    constexpr std::array<size_t, 3> LEAST{ 4, 1 << 8, 1 << 16 };
                    const size_t bytes = length - 4;
                    length             = number (bytes) + LEAST[bytes - 1];
                }
                length += 4;
            } else {
                offset = number ((tag & 3) == 2 ? 2 : 4);
            }
            if (offset == 0 || offset > out.size () - start ||
            length > end - out.size ()) {
                fail ();
            }
            // Both can overlap, so one byte after the other.
            for (size_t i = 0; i < length; i++) {
                out += out[out.size () - offset];
            }
        }
        if (out.size () != end) {
            fail ();
        }
    }

    private:
    std::string_view _data;

    size_t number (size_t bytes) {
        if (bytes > _data.size ()) {
            fail ();
        }
        size_t result = 0;
        for (size_t i = 0; i < bytes; i++) {
            result |= size_t{ static_cast<uint8_t> (_data[i]) } << 8 * i;
        }
        _data.remove_prefix (bytes);
        return result;
    }
    size_t readSize () {
        size_t result = 0;
        for (size_t shift = 0; shift < 35; shift += 7) {
            const size_t byte = number (1);
            result |= (byte & 127) << shift;
            if (byte < 128) {
                return result;
            }
        }
        fail ();
    }
};

} // namespace

uint32_t crc32c (std::string_view data) {
    static constexpr auto TABLE = [] {
        std::array<uint32_t, 256> result{};
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t value = i;
            for (int bit = 0; bit < 8; bit++) {
                value = value >> 1 ^ (value & 1 ? 0x82f63b78 : 0);
            }
            result[i] = value;
        }
        return result;
    }();
    uint32_t result = UINT32_MAX;
    for (const char c : data) {
        result = TABLE[(result ^ static_cast<uint8_t> (c)) & 255] ^ result >> 8;
    }
    return ~result;
}

void S2Writer::write (std::string_view data) {
    while (!data.empty ()) {
        const auto part = data.substr (0, BLOCK_SIZE - _block.size ());
        data.remove_prefix (part.size ());
        _block += part;
        if (_block.size () == BLOCK_SIZE) {
            writeBlock (_block);
            _block.clear ();
        }
    }
}

void S2Writer::finish () {
    if (!_block.empty ()) {
        writeBlock (_block);
        _block.clear ();
    }
}

void S2Writer::writeBlock (std::string_view data) {
    if (!_isStarted) {
        _isStarted = true;
        output += std::string_view ("\xff\x06\0\0sNaPpY", 10);
    }
    const std::string compressed = compress (data);
    const bool isSmaller         = compressed.size () < data.size ();
    const std::string_view content = isSmaller ? std::string_view (compressed) : data;
    output += static_cast<char> (isSmaller ? COMPRESSED : PLAIN);
    append (output, content.size () + 4, 3);
    append (output, mask (crc32c (data)), 4);
    output += content;
}

bool S2Reader::read (std::string& output) {
    constexpr size_t START      = 4;
    const std::string_view rest = std::string_view (_input).substr (_used);
    if (rest.size () < START) {
        return false;
    }
    const auto type   = static_cast<uint8_t> (rest[0]);
    const size_t size = load (rest.data ()) >> 8;
    if ((!_isStarted && type != IDENTIFIER) || (type < FIRST_SKIPPABLE && size > MAX_CHUNK)) {
        fail ();
    }
    if (rest.size () < START + size) {
        return false;
    }
    readChunk (type, rest.substr (START, size), output);
    _used += START + size;
    return true;
}

void S2Reader::readChunk (uint8_t type, std::string_view content, std::string& output) {
    if (type == IDENTIFIER) {
        if (content != "sNaPpY" && content != "S2sTwO") {
            fail ();
        }
        _isStarted = true;
    } else if (type == COMPRESSED || type == PLAIN) {
        if (content.size () < 4) {
            fail ();
        }
        const uint32_t expected = load (content.data ());
        content.remove_prefix (4);
        std::string block;
        if (type == COMPRESSED) {
            BlockReader (content).read (block);
            content = block;
        }
        if (mask (crc32c (content)) != expected) {
            fail ();
        }
        output += content;
    } else if (type < FIRST_SKIPPABLE) {
        fail ();
    }
}

} // namespace stanxx
