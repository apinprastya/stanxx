#pragma once

#include "consumer_state.h"
#include "stream.h"
#include "stream_archive.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// Makes a backup of a stream, piece by piece. The stream goes on meanwhile: the
// backup leaves out what is newer than its start, and what was removed before
// its turn.
class StreamBackup {
    public:
    // With the consumers as they are at the start.
    StreamBackup (const Stream& stream,
    size_t chunkSize,
    Timestamp now,
    std::vector<SavedConsumer> consumers = {});

    // The next chunk. Smaller than the others when it is the last one, and
    // maybe empty then. Throws std::runtime_error when a message is damaged.
    std::string next (const Stream& stream);
    bool isFinished () const {
        return _isFinished && _archive.output ().empty ();
    }

    private:
    const size_t _chunkSize;
    const uint64_t _last;
    const Timestamp _start;
    // Come before the messages.
    std::vector<SavedConsumer> _consumers;
    size_t _nextConsumer{};
    uint64_t _next{ 1 };
    ArchiveWriter _archive;
    bool _isFinished{};
};

// Makes a stream from a backup.
class StreamRestore {
    public:
    // `create` runs when it is clear that this is a backup.
    StreamRestore (std::function<std::unique_ptr<Stream> ()> create,
    size_t maxPayload,
    JetStreamLimits limits = {})
    : _create (std::move (create)), _limits (std::move (limits)),
      _archive (maxPayload) {
    }

    // The next part, of any size. Needs proceed () until that returns false.
    void add (std::string_view data);
    // Handles only a bit of it. False when nothing is left to do. Throws
    // JetStreamError, and then the stream is gone.
    bool proceed ();
    // Returns the stream, which has the consumers for Stream::takeConsumers ().
    // In files, it is only complete after startSync () and finishSync ().
    std::unique_ptr<Stream> finish (Timestamp now);

    private:
    std::function<std::unique_ptr<Stream> ()> _create;
    const JetStreamLimits _limits;
    ArchiveReader _archive;
    std::unique_ptr<Stream> _stream;
    uint64_t _previous{};
    uint64_t _last{};
    std::optional<Timestamp> _lastTime;
    std::map<std::string, SavedConsumer> _consumers;
    // How many are still missing.
    int64_t _consumersLeft{};

    void handle (const ArchiveEntry& entry);
    void readState (std::string_view text);
    void readConsumer (std::string_view name, const ArchiveEntry& entry);
};

} // namespace stanxx
