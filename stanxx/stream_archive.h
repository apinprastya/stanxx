#pragma once

#include "s2.h"
#include "timestamp.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

namespace stanxx {

// One part of a backup: a message, or something else without a sequence number.
struct ArchiveEntry {
    // The subject of a message.
    std::string_view name;
    Timestamp time{};
    uint64_t sequence{};
    std::string_view headers{};
    std::string_view data{};
};

// Backups look exactly like those of nats-server since version 2.15: an entry
// "state.json", then the messages, and an empty entry as the end.
class ArchiveWriter {
    public:
    void write (const ArchiveEntry& entry);
    // Also writes the empty entry.
    void finish ();
    // What is ready. The caller can take it out.
    std::string& output () {
        return _compressed.output;
    }
    const std::string& output () const {
        return _compressed.output;
    }

    private:
    S2Writer _compressed;
    bool _isStarted{};
};

class ArchiveReader {
    public:
    // Refuses larger entries before they are here. Smaller ones than that of
    // the state are always fine.
    explicit ArchiveReader (size_t maxEntry) : _maxEntry (maxEntry) {
    }

    // Calls visit (entry) for each one that is complete. The data can be split
    // at any byte, and what follows the end is ignored. Throws
    // std::runtime_error when the data is damaged.
    void read (std::string_view data,
    const std::function<void (const ArchiveEntry&)>& visit) {
        add (data);
        while (readBlock (visit)) {
        }
    }
    // The same in steps, because a few bytes can become a lot: first add (),
    // and then readBlock () until it returns false.
    void add (std::string_view data);
    bool readBlock (const std::function<void (const ArchiveEntry&)>& visit);
    // Whether the empty entry was there.
    bool isFinished () const {
        return _isFinished;
    }

    private:
    const size_t _maxEntry;
    S2Reader _compressed;
    std::string _data;
    bool _isStarted{};
    bool _isFinished{};

    void readEntries (const std::function<void (const ArchiveEntry&)>& visit);
    // False when more is needed. Otherwise removes the entry from `data`.
    bool readEntry (std::string_view& data, ArchiveEntry& entry) const;
};

} // namespace stanxx
