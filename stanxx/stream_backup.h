#pragma once

#include "stream.h"
#include "stream_archive.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// Makes a backup of a stream, piece by piece. The stream goes on meanwhile: the
// backup leaves out what is newer than its start, and what was removed before
// its turn.
class StreamBackup {
    public:
    StreamBackup (const Stream& stream, size_t chunkSize, Timestamp now);

    // The next chunk. Smaller than the others when it is the last one, and
    // maybe empty then. Throws std::runtime_error when a message is damaged.
    std::string next (const Stream& stream);
    bool isFinished () const {
        return _isFinished && _archive.output ().empty ();
    }

    private:
    const size_t _chunkSize;
    const uint64_t _last;
    uint64_t _next{ 1 };
    ArchiveWriter _archive;
    bool _isFinished{};
};

// Makes a stream from a backup.
class StreamRestore {
    public:
    // `create` runs when it is clear that this is a backup.
    StreamRestore (std::function<std::unique_ptr<Stream> ()> create, size_t maxPayload)
    : _create (std::move (create)), _archive (maxPayload) {
    }

    // The next part, of any size. Needs proceed () until that returns false.
    void add (std::string_view data);
    // Handles only a bit of it. False when nothing is left to do. Throws
    // JetStreamError, and then the stream is gone.
    bool proceed ();
    // Returns the stream. In files, it is only complete after startSync () and
    // finishSync ().
    std::unique_ptr<Stream> finish (Timestamp now);

    private:
    std::function<std::unique_ptr<Stream> ()> _create;
    ArchiveReader _archive;
    std::unique_ptr<Stream> _stream;
    uint64_t _previous{};
    uint64_t _last{};
    std::optional<Timestamp> _lastTime;

    void handle (const ArchiveEntry& entry);
    void readState (std::string_view text);
};

} // namespace stanxx
