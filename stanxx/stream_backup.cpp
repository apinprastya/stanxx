#include "stream_backup.h"
#include "json_object.h"
#include <fmt/format.h>
#include <stdexcept>

namespace stanxx {

namespace {

JetStreamError failed (const std::string& reason) {
    return { 500, 10062, "restore failed: " + reason };
}

} // namespace

StreamBackup::StreamBackup (const Stream& stream, size_t chunkSize, Timestamp now)
: _chunkSize (chunkSize), _last (stream.messages ().state ().lastSequence) {
    _archive.write ({ .name = "state.json",
    .time                   = now,
    .data                   = stream.info (false, now)["state"].dump () });
}

std::string StreamBackup::next (const Stream& stream) {
    std::string& ready = _archive.output ();
    if (!_isFinished && ready.size () < _chunkSize) {
        stream.messages ().visit (">", _next, [&] (const StoredMessage* message) {
            if (!message) {
                throw std::runtime_error ("a message is damaged");
            }
            if (message->sequence > _last) {
                return false;
            }
            _archive.write ({ message->subject, message->time,
            message->sequence, message->headers, message->data });
            _next = message->sequence + 1;
            return ready.size () < _chunkSize;
        });
        if (ready.size () < _chunkSize) {
            _isFinished = true;
            _archive.finish ();
        }
    }
    std::string result = ready.substr (0, _chunkSize);
    ready.erase (0, result.size ());
    return result;
}

void StreamRestore::add (std::string_view data) {
    _archive.add (data);
}

bool StreamRestore::proceed () {
    try {
        return _archive.readBlock (
        [this] (const ArchiveEntry& entry) { handle (entry); });
    } catch (const JetStreamError&) {
        _stream.reset ();
        throw;
    } catch (const std::exception& error) {
        _stream.reset ();
        throw failed (error.what ());
    }
}

void StreamRestore::handle (const ArchiveEntry& entry) {
    if (!_stream) {
        if (entry.name != "state.json") {
            throw failed ("expected state.json first");
        }
        readState (entry.data);
        return;
    }
    if (entry.sequence == 0) {
        throw failed (entry.name.starts_with ("consumers/") ?
        "consumers are not supported by this server yet, make the backup "
        "without them" :
        "expected message sequence");
    }
    if (entry.sequence <= _previous) {
        throw failed (fmt::format ("message sequence {} out of order", entry.sequence));
    }
    if (entry.sequence > MAX_SEQUENCE) {
        throw failed ("the sequence numbers are too high");
    }
    if (const int64_t limit = _stream->config ().maxMessageSize; limit >= 0 &&
        entry.headers.size () + entry.data.size () > static_cast<uint64_t> (limit)) {
        throw failed (fmt::format (
        "message sequence {} exceeds maximum message size", entry.sequence));
    }
    if (entry.headers.size () > UINT16_MAX) {
        throw failed (fmt::format (
        "message sequence {} exceeds maximum header size of 64k", entry.sequence));
    }
    // All others can be in a stream, also "a.*". These can not be published,
    // and the subject becomes a header in many answers.
    if (entry.name.find_first_of (" \t\n") != std::string_view::npos) {
        throw failed (
        fmt::format ("message sequence {} has no valid subject", entry.sequence));
    }
    if (!entry.headers.empty () &&
    (!entry.headers.starts_with ("NATS/1.0") || !entry.headers.ends_with ("\r\n\r\n"))) {
        throw failed (
        fmt::format ("message sequence {} has no valid headers", entry.sequence));
    }
    _previous = entry.sequence;
    _stream->restore (
    { entry.sequence, entry.time, entry.name, entry.headers, entry.data });
}

void StreamRestore::readState (std::string_view text) {
    uint64_t messages = 0, first = 0;
    int64_t consumers = 0;
    try {
        const auto json = parseRequest (text);
        JsonObject fields (json, "StreamState");
        fields.read ("messages", messages);
        fields.read ("first_seq", first);
        fields.read ("last_seq", _last);
        fields.read ("last_ts", _lastTime);
        fields.read ("consumer_count", consumers);
    } catch (const JetStreamError& error) {
        throw failed (std::string ("error in state.json: ") + error.what ());
    }
    if (_lastTime && *_lastTime < 0) {
        // Never set.
        _lastTime.reset ();
    }
    if (consumers != 0) {
        throw failed (consumers < 0 ?
        "invalid stream state: negative consumer count" :
        "consumers are not supported by this server yet, make the backup "
        "without them");
    }
    const uint64_t numbers = first == 0 ? 0 : _last - (first - 1);
    if ((first == 0 && _last != 0) || (first > 0 && _last < first - 1) ||
    messages > numbers || first > MAX_SEQUENCE || _last > MAX_SEQUENCE) {
        throw failed (
        "invalid stream state: inconsistent message count or sequence range");
    }
    _stream = _create ();
    _stream->startRestore (first);
    _previous = first == 0 ? 0 : first - 1;
}

std::unique_ptr<Stream> StreamRestore::finish (Timestamp now) {
    if (!_stream || !_archive.isFinished ()) {
        _stream.reset ();
        throw failed ("the backup is not complete");
    }
    _stream->finishRestore (_last, _lastTime, now);
    return std::move (_stream);
}

} // namespace stanxx
