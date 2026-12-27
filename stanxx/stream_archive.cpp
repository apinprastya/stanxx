#include "stream_archive.h"
#include <algorithm>
#include <fmt/format.h>
#include <optional>
#include <stdexcept>

namespace stanxx {

namespace {

constexpr std::string_view MAGIC = "NATSARC1";
// Clients can not publish to longer subjects either.
constexpr size_t MAX_NAME = 4096;

// The numbers of Go: seven bits per byte, the lowest ones first.
void append (std::string& out, uint64_t value) {
    for (; value >= 128; value >>= 7) {
        out += static_cast<char> (value | 128);
    }
    out += static_cast<char> (value);
}

// Nothing when more is needed.
std::optional<uint64_t> takeNumber (std::string_view& data) {
    uint64_t result = 0;
    for (size_t i = 0; i < data.size (); i++) {
        const auto byte = static_cast<uint8_t> (data[i]);
        if (i > 9 || (i == 9 && byte > 1)) {
            throw std::runtime_error ("the backup is damaged");
        }
        result |= uint64_t{ byte & 127u } << 7 * i;
        if (byte < 128) {
            data.remove_prefix (i + 1);
            return result;
        }
    }
    return std::nullopt;
}

} // namespace

void ArchiveWriter::write (const ArchiveEntry& entry) {
    std::string start;
    if (!_isStarted) {
        _isStarted = true;
        start      = MAGIC;
    }
    append (start, entry.name.size ());
    // Small also when it is negative.
    append (start,
    static_cast<uint64_t> (entry.time) << 1 ^ static_cast<uint64_t> (entry.time >> 63));
    append (start, entry.sequence);
    append (start, entry.headers.size ());
    append (start, entry.data.size ());
    _compressed.write (start);
    _compressed.write (entry.name);
    _compressed.write (entry.headers);
    _compressed.write (entry.data);
}

void ArchiveWriter::finish () {
    write ({ .name = "" });
    _compressed.finish ();
}

void ArchiveReader::add (std::string_view data) {
    if (!_isFinished) {
        _compressed.add (data);
    }
}

bool ArchiveReader::readBlock (const std::function<void (const ArchiveEntry&)>& visit) {
    if (_isFinished || !_compressed.read (_data)) {
        return false;
    }
    readEntries (visit);
    return true;
}

void ArchiveReader::readEntries (const std::function<void (const ArchiveEntry&)>& visit) {
    std::string_view rest = _data;
    if (!_isStarted) {
        if (!MAGIC.starts_with (rest.substr (0, MAGIC.size ()))) {
            throw std::runtime_error (
            "this is not a backup, or one of a nats-server before 2.15");
        }
        if (rest.size () < MAGIC.size ()) {
            return;
        }
        rest.remove_prefix (MAGIC.size ());
        _isStarted = true;
    }
    ArchiveEntry entry;
    while (!_isFinished && readEntry (rest, entry)) {
        _isFinished = entry.name.empty () && entry.time == 0 &&
        entry.sequence == 0 && entry.headers.empty () && entry.data.empty ();
        if (!_isFinished) {
            visit (entry);
        }
    }
    _data.erase (0, _data.size () - rest.size ());
}

bool ArchiveReader::readEntry (std::string_view& data, ArchiveEntry& entry) const {
    std::string_view rest = data;
    uint64_t numbers[5];
    for (auto& number : numbers) {
        const auto value = takeNumber (rest);
        if (!value) {
            return false;
        }
        number = *value;
    }
    const auto [name, time, sequence, headers, content] = numbers;
    constexpr size_t MAX_STATE                          = 1024 * 1024;
    const size_t limit = std::max (_maxEntry, sequence == 0 ? MAX_STATE : 0);
    if (name > MAX_NAME) {
        throw std::runtime_error (
        fmt::format ("message sequence {} has a too long subject", sequence));
    }
    if (headers > limit || content > limit - headers) {
        throw std::runtime_error (
        fmt::format ("message sequence {} exceeds maximum payload size", sequence));
    }
    if (rest.size () < name + headers + content) {
        return false;
    }
    entry = { rest.substr (0, name),
        static_cast<Timestamp> (time >> 1) ^ -static_cast<Timestamp> (time & 1), sequence,
        rest.substr (name, headers), rest.substr (name + headers, content) };
    data  = rest.substr (name + headers + content);
    return true;
}

} // namespace stanxx
