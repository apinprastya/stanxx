#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

namespace stanxx {

// The compression of nats-server for backups: the framing format of Snappy,
// with blocks that can be larger and repeat their last offset.

// Writes only what every reader of Snappy understands.
class S2Writer {
    public:
    // Collects, and compresses whenever a block is full.
    void write (std::string_view data);
    // Nothing comes after this.
    void finish ();

    // What is ready. The caller can take it out.
    std::string output;

    private:
    std::string _block;
    bool _isStarted{};

    void writeBlock (std::string_view data);
};

class S2Reader {
    public:
    // The next part, which can be split at any byte.
    void add (std::string_view data) {
        _input.erase (0, std::exchange (_used, 0));
        _input += data;
    }
    // Appends the next block to `output`. False when there is no complete one.
    // Only one at a time, because a few bytes can become megabytes. Throws
    // std::runtime_error when something is damaged.
    bool read (std::string& output);
    // Whether nothing is missing at this place.
    bool isComplete () const {
        return _isStarted && _used == _input.size ();
    }

    private:
    std::string _input;
    // Bytes of _input that are done.
    size_t _used{};
    bool _isStarted{};

    void readChunk (uint8_t type, std::string_view content, std::string& output);
};

// CRC-32C.
uint32_t crc32c (std::string_view data);

} // namespace stanxx
