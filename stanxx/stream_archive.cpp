#include "stream_archive.h"
#include "varint.h"
#include <algorithm>
#include <fmt/format.h>
#include <stdexcept>

namespace stanxx {

namespace {

constexpr std::string_view MAGIC = "NATSARC1";
// Clients can not publish to longer subjects either.
constexpr size_t MAX_NAME = 4096;

} // namespace

void ArchiveWriter::write (const ArchiveEntry& entry) {
    std::string start;
    if (!_isStarted) {
        _isStarted = true;
        start      = MAGIC;
    }
    appendNumber (start, entry.name.size ());
    appendSigned (start, entry.time);
    appendNumber (start, entry.sequence);
    appendNumber (start, entry.headers.size ());
    appendNumber (start, entry.data.size ());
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
    // For about a million open messages of a consumer.
    constexpr size_t MAX_STATE = 64 * 1024 * 1024;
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
    entry = { rest.substr (0, name), toSigned (time), sequence,
        rest.substr (name, headers), rest.substr (name + headers, content) };
    data  = rest.substr (name + headers + content);
    return true;
}

} // namespace stanxx
