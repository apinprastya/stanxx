#include "stream_backup.h"
#include "consumer_api.h"
#include "json_object.h"
#include <algorithm>
#include <fmt/format.h>
#include <stdexcept>

namespace stanxx {

namespace {

JetStreamError failed (const std::string& reason) {
    return { 500, 10062, "restore failed: " + reason };
}

} // namespace

StreamBackup::StreamBackup (const Stream& stream,
size_t chunkSize,
Timestamp now,
std::vector<SavedConsumer> consumers)
: _chunkSize (chunkSize), _last (stream.messages ().state ().lastSequence),
  _start (now), _consumers (std::move (consumers)) {
    nlohmann::json state    = stream.info (false, now)["state"];
    state["consumer_count"] = _consumers.size ();
    const std::string text  = state.dump ();
    _archive.write ({ .name = "state.json", .time = now, .data = text });
}

std::string StreamBackup::next (const Stream& stream) {
    std::string& ready = _archive.output ();
    for (; _nextConsumer < _consumers.size () && ready.size () < _chunkSize; _nextConsumer++) {
        const SavedConsumer consumer = std::move (_consumers[_nextConsumer]);
        const std::string name       = "consumers/" + consumer.name;
        const std::string text       = nlohmann::json{
                  { "config", toJson (consumer.config, false) },
                  { "state", toJson (consumer.state) }
        }.dump ();
        _archive.write ({ .name = name, .time = _start, .data = text });
    }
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
    if (_consumersLeft > 0) {
        constexpr std::string_view DIRECTORY = "consumers/";
        if (!entry.name.starts_with (DIRECTORY)) {
            throw failed (fmt::format ("expected consumer, found \"{}\"", entry.name));
        }
        _consumersLeft--;
        readConsumer (entry.name.substr (DIRECTORY.size ()), entry);
        return;
    }
    if (entry.sequence == 0) {
        throw failed ("expected message sequence");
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
    try {
        const auto json = parseRequest (text);
        JsonObject fields (json, "StreamState");
        fields.read ("messages", messages);
        fields.read ("first_seq", first);
        fields.read ("last_seq", _last);
        fields.read ("last_ts", _lastTime);
        fields.read ("consumer_count", _consumersLeft);
    } catch (const JetStreamError& error) {
        throw failed (std::string ("error in state.json: ") + error.what ());
    }
    if (_lastTime && *_lastTime < 0) {
        // Never set.
        _lastTime.reset ();
    }
    if (_consumersLeft < 0) {
        throw failed ("invalid stream state: negative consumer count");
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

// Nothing in here can be trusted.
void StreamRestore::readConsumer (std::string_view name, const ArchiveEntry& entry) {
    const auto text = fmt::format ("consumer \"{}\"", name);
    SavedConsumer consumer;
    try {
        const auto json = parseRequest (entry.data);
        JsonObject fields (json, "SnapshotConsumerState");
        const auto* config = fields.take ("config");
        const auto* state  = fields.take ("state");
        if (!config || !state) {
            throw failed (text + " is missing " + (config ? "state" : "config"));
        }
        consumer.config = readConsumerConfig (*config, false);
        consumer.state  = readConsumerState (*state, currentTime ());
    } catch (const JetStreamError& error) {
        throw error.code == 10062 ?
        error :
        failed (fmt::format ("failed to decode {} state: {}", text, error.what ()));
    } catch (const std::runtime_error& error) {
        throw failed (fmt::format ("failed to set {} state: {}", text, error.what ()));
    }
    auto& config = consumer.config;
    try {
        if (config.durable.empty () && !name.empty ()) {
            // Like in nats-server, the rules for durable names count here.
            ConsumerConfig named = config;
            named.durable        = name;
            validate (named, _stream->config (), _limits, false);
            config.name = name;
        }
        if (config.name.empty ()) {
            config.name = config.durable;
        }
        if (config.name.empty ()) {
            do {
                config.name = randomConsumerName ();
            } while (_consumers.contains (config.name));
        }
        consumer.name = config.durable.empty () ? config.name : config.durable;
        // The last one counts.
        _consumers.erase (consumer.name);
        setMetadata (config);
        validate (config, _stream->config (), _limits, false);
        std::vector<const ConsumerConfig*> others;
        if (_stream->config ().retention == StreamConfig::Retention::WorkQueue) {
            for (const auto& [name, other] : _consumers) {
                others.push_back (&other.config);
            }
        }
        checkNewConsumer (config, _stream->config (), _limits, _consumers.size (), others);
    } catch (const JetStreamError& error) {
        throw failed (
        fmt::format ("failed to add {}: {} ({})", text, error.what (), error.code));
    }
    requireStart (consumer.state, config);
    _consumers.emplace (consumer.name, std::move (consumer));
}

namespace {

// Nobody waits for anything yet.
struct NoOutput : ConsumerOutput {
    Reader findReader (std::string_view) override {
        return Reader::None;
    }
    bool deliver (std::string_view, const StoredMessage&, std::string_view) override {
        return false;
    }
    bool hasListener (std::string_view, std::string_view) const override {
        return false;
    }
    size_t maxPayload () const override {
        return 0;
    }
    void sendStatus (std::string_view, std::string_view, std::string_view) override {
    }
    void sendEvent (std::string_view, const std::string&, nlohmann::json) override {
    }
    const std::string& accountName () const override {
        static const std::string NONE;
        return NONE;
    }
};

} // namespace

std::unique_ptr<Stream> StreamRestore::finish (Timestamp now) {
    if (!_stream || !_archive.isFinished ()) {
        _stream.reset ();
        throw failed ("the backup is not complete");
    }
    if (_consumersLeft > 0) {
        // The end came instead of them.
        _stream.reset ();
        throw failed ("expected consumer, found \"\"");
    }
    _stream->finishRestore (_last, _lastTime, now);
    if (!_consumers.empty ()) {
        // Writes them now, so that a full disk is noticed before anybody can
        // use the stream.
        ConsumerLog::Content content{ .exists = true, .isFromBackup = true };
        for (auto& [name, consumer] : _consumers) {
            content.consumers.push_back (std::move (consumer));
        }
        _stream->setConsumers (std::move (content));
        NoOutput output;
        const Consumers consumers (*_stream, output, now);
        // It has removed what was confirmed. No older file could tell the next
        // start about that, so it must be written now.
        _stream->requireFlush (10062);
        _stream->setConsumers ({ .exists = true, .consumers = consumers.save () });
    }
    return std::move (_stream);
}

} // namespace stanxx
