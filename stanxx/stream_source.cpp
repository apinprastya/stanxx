#include "stream_source.h"
#include "message_headers.h"
#include "random_text.h"
#include "subject.h"
#include <algorithm>
#include <charconv>
#include <fmt/format.h>
#include <spdlog/spdlog.h>

namespace stanxx {

using nlohmann::json;

namespace {

constexpr int64_t SECOND         = 1'000'000'000;
constexpr int64_t HEARTBEAT      = SECOND;
constexpr int64_t CHECK_INTERVAL = 10 * SECOND;
// Between two requests.
constexpr int64_t SHORTEST_RETRY = 2 * SECOND;
constexpr int64_t LONGEST_RETRY  = 120 * SECOND;
constexpr int64_t MAX_WAIT       = 30 * SECOND;
// A consumer that is there already only has to be reset.
constexpr int64_t MAX_RESET_WAIT = 5 * SECOND;
constexpr uint64_t CAUGHT_UP     = 10;
constexpr int STALLS             = 3;
constexpr int STALLED            = 10228;
constexpr int WRONG_IDENTITY     = 10225;
constexpr std::string_view FLOW  = "$JS.FC.";

std::optional<uint64_t> toNumber (std::string_view text) {
    uint64_t result = 0;
    const auto [end, bad] =
    std::from_chars (text.data (), text.data () + text.size (), result);
    return bad == std::errc () && end == text.data () + text.size () ?
    std::optional (result) :
    std::nullopt;
}

// What the reply subject of a message says about it.
struct Delivery {
    std::string_view consumer;
    uint64_t deliveries{};
    uint64_t sequence{};
    uint64_t number{};
    Timestamp time{};
    uint64_t pending{};
};
std::optional<Delivery> readDelivery (std::string_view reply) {
    if (!reply.starts_with ("$JS.ACK.")) {
        return std::nullopt;
    }
    const auto tokens = splitTokens (reply);
    // Other servers can also add a domain and an account.
    const size_t start = tokens.size () == 9 ? 3 : 5;
    if (tokens.size () != 9 && tokens.size () < 11) {
        return std::nullopt;
    }
    uint64_t numbers[5];
    for (size_t i = 0; i < 5; i++) {
        const auto number = toNumber (tokens[start + 1 + i]);
        if (!number) {
            return std::nullopt;
        }
        numbers[i] = *number;
    }
    return Delivery{ tokens[start], numbers[0], numbers[1], numbers[2],
        static_cast<Timestamp> (numbers[3]), numbers[4] };
}

std::string withoutEmptyTokens (std::string subject) {
    for (size_t at = 0; (at = subject.find ("..", at)) != std::string::npos;) {
        subject.erase (at, 1);
    }
    return subject;
}

// Whether the same message can be stored later.
bool isTemporary (const JetStreamError& error) {
    return error.status == 503 || error.code == 10002 || error.code == 10028 ||
    error.code == 10047;
}

// Whether a stream with counters got something else. The next message of a
// counter makes up for one that is damaged.
bool isNoCounter (const JetStreamError& error) {
    return error.code == 10169 || error.code == 10171 || error.code == 10172;
}

} // namespace

StreamSource::StreamSource (Stream& stream,
const std::string& account,
const SourceConfig& config,
SourceOutput& output,
Timestamp now)
: _stream (stream), _config (config), _output (output),
  _isMirror (stream.config ().mirror.has_value ()),
  _indexName (config.indexName ()), _account (account),
  _wantedName (consumerName (stream.config (), account, config)), _wakeAt (now) {
    for (const auto& transform : config.transforms) {
        _transforms.emplace_back (transform.source.empty () ? ">" : transform.source,
        makeTransform (transform));
    }
}

std::string StreamSource::consumerName (const StreamConfig& stream,
const std::string& account,
const SourceConfig& source) {
    if (source.consumer) {
        return source.consumer->name;
    }
    const std::string hash = hashText (stream.name + " " + account);
    if (stream.mirror) {
        return "JS_MIRROR_" + hash;
    }
    const bool isUnique =
    std::ranges::count (stream.sources, source.name, &SourceConfig::name) < 2;
    return "JS_SRC_" + hashText (isUnique ? hash : hash + " " + source.indexName ());
}

std::string StreamSource::apiSubject (std::string_view rest) const {
    return _config.external ?
    withoutEmptyTokens (fmt::format ("{}.{}", _config.external->api, rest)) :
    fmt::format ("$JS.API.{}", rest);
}

void StreamSource::readStart (json& config) const {
    const auto& state     = _stream.messages ().state ();
    const auto atSequence = [&config] (uint64_t sequence) {
        config["deliver_policy"] = "by_start_sequence";
        config["opt_start_seq"]  = sequence;
    };
    const auto atTime = [&config] (Timestamp time) {
        config["deliver_policy"] = "by_start_time";
        config["opt_start_time"] = formatTime (time);
    };
    config["deliver_policy"] = "all";
    const bool isNew = _isMirror ? state.lastSequence == 0 : _known == 0;
    if (!isNew) {
        atSequence (_known + 1);
    } else if (_config.startSequence > 0) {
        atSequence (_config.startSequence);
    } else if (_config.startTime) {
        // A source without a saved position can have sent some before.
        const auto last = _isMirror ? std::nullopt : state.lastTime;
        atTime (std::max (*_config.startTime, last.value_or (INT64_MIN)));
    } else if (!_isMirror && state.firstSequence > 1 && state.lastTime && !_isRecreated) {
        atTime (*state.lastTime);
    }
}

json StreamSource::makeRequest () const {
    const std::string kind = _isMirror ? "_nats.mirror." : "_nats.src.";
    json config{ { "name", _wantedName }, { "deliver_subject", _deliverSubject },
        { "ack_policy", "none" }, { "ack_wait", 22 * 3600 * SECOND },
        { "max_deliver", 1 }, { "replay_policy", "instant" },
        { "idle_heartbeat", HEARTBEAT }, { "flow_control", true }, { "direct", true },
        { "sourcing", true }, { "inactive_threshold", CHECK_INTERVAL },
        { "metadata",
        { { kind + "stream", _stream.config ().name }, { kind + "acc", _account } } } };
    readStart (config);
    const auto filters = _config.filters ();
    if (filters.size () == 1) {
        config["filter_subject"] = filters.front ();
    } else if (!filters.empty ()) {
        config["filter_subjects"] = filters;
    }
    return { { "stream_name", _config.name }, { "config", std::move (config) } };
}

void StreamSource::request (Timestamp now) {
    _output.disconnect ();
    _answers.clear ();
    _hasFailed = false;
    _stalledOn.clear ();
    if (_isMirror) {
        _known = _stream.messages ().state ().lastSequence;
    } else if (_isRecreated) {
        _known = 0;
        _identity.clear ();
    } else {
        auto position = _stream.sourcePosition (_indexName);
        _known        = position.sequence;
        _identity     = std::move (position.identity);
    }

    _state       = State::Requested;
    _requestedAt = now;
    _inbox       = "$JSC.R." + randomText (8);
    _output.listen (_inbox);
    const std::string headers =
    _isMirror ? "" : fmt::format ("NATS/1.0\r\n{}: {}\r\n\r\n", IDENTITY, _identity);
    if (_config.consumer) {
        _wakeAt         = now + MAX_RESET_WAIT;
        _deliverSubject = _config.consumer->deliverSubject;
        _output.send (
        apiSubject (fmt::format ("CONSUMER.RESET.{}.{}", _config.name, _wantedName)),
        headers, "", _inbox);
        return;
    }
    _wakeAt = now + MAX_WAIT;
    const std::string prefix = _config.external && !_config.external->deliver.empty () ?
    _config.external->deliver :
    "$JS";
    _deliverSubject = withoutEmptyTokens (
    fmt::format ("{}.{}.{}", prefix, _isMirror ? "M" : "S", randomText (8)));
    const json body     = makeRequest ();
    const auto& config  = body["config"];
    std::string subject = "CONSUMER.CREATE." + _config.name;
    if (config.contains ("filter_subject")) {
        subject +=
        "." + _wantedName + "." + config["filter_subject"].get<std::string> ();
    }
    _output.send (apiSubject (subject), headers, body.dump (), _inbox);
}

void StreamSource::retry (Timestamp now) {
    _output.disconnect ();
    _answers.clear ();
    _state            = State::Waiting;
    const int64_t add = std::min (_fails * 2 * 5 * SECOND, LONGEST_RETRY);
    _wakeAt           = std::max (now, _requestedAt + SHORTEST_RETRY) + add;
}

void StreamSource::fail (json error, Timestamp now) {
    spdlog::warn ("Stream {} can not read from {}: {}", _stream.config ().name,
    _config.name, error.value ("description", ""));
    _error = std::move (error);
    _fails = std::min (_fails + 1, 100);
    retry (now);
}

void StreamSource::connect (const Message& response, Timestamp now) {
    const json body = json::parse (response.data, nullptr, false);
    if (body.is_object () && body.contains ("error") && body["error"].is_object ()) {
        const auto& error = body["error"];
        if (error.contains ("err_code") && error["err_code"] == WRONG_IDENTITY && !_isMirror) {
            // Starts from the beginning of the new one.
            _isRecreated = true;
            retry (now);
        } else {
            fail (error, now);
        }
        return;
    }
    std::string ack;
    uint64_t delivered = 0, pending = 0;
    try {
        const auto& config = body.at ("config");
        ack                = config.at ("ack_policy").get<std::string> ();
        _heartbeat         = config.value ("idle_heartbeat", int64_t{});
        _consumer          = body.at ("name").get<std::string> ();
        delivered = body.at ("delivered").at ("stream_seq").get<uint64_t> ();
        pending   = body.at ("num_pending").get<uint64_t> ();
    } catch (const json::exception&) {
        fail (JetStreamError (500, _isMirror ? 10029 : 10045, "invalid consumer create response"),
        now);
        return;
    }
    if (_config.consumer && ack != "flow_control") {
        // Otherwise nobody tells that consumer what it can forget.
        fail (
        JetStreamError (400, _isMirror ? 10214 : 10217,
        fmt::format ("stream {} consumer requires flow control ack policy",
        _isMirror ? "mirror" : "source")),
        now);
        return;
    }
    if (_isMirror) {
        if (delivered > _known) {
            _stream.skipMirrored (delivered);
        }
    } else {
        const std::string identity (findHeader (response.headers, IDENTITY));
        if (_isRecreated ||
        (!identity.empty () && !_identity.empty () && identity != _identity)) {
            spdlog::warn (
            "Stream {} starts again with {}, which is a new stream",
            _stream.config ().name, _config.name);
            _known = 0;
        }
        _identity    = identity;
        _isRecreated = false;
    }
    _known      = std::max (_known, delivered);
    _counted    = delivered;
    _delivered  = 0;
    _error      = nullptr;
    _fails      = 0;
    _stalls     = 0;
    _lag        = pending;
    _isCaughtUp = _isCaughtUp || pending < CAUGHT_UP;
    _state      = State::Connected;
    _lastHeard  = now;
    _wakeAt     = now + std::max (CHECK_INTERVAL, 3 * _heartbeat);
    _output.listen (_deliverSubject);
}

void StreamSource::clearStalled () {
    _stalledOn.clear ();
    _stalls = 0;
    if (_error.is_object () && _error.value ("err_code", 0) == STALLED) {
        _error = nullptr;
    }
}

void StreamSource::handleControl (const Message& message, Timestamp now) {
    // Anybody who can publish to the subject can send these.
    const auto answer = [this] (std::string_view subject) {
        if (subject.starts_with (FLOW)) {
            _answers.push_back ({ std::string (subject), _delivered, _known });
        }
    };
    if (!message.reply.empty ()) {
        answer (message.reply);
        return;
    }
    const auto last = toNumber (findHeader (message.headers, "Nats-Last-Consumer"));
    const auto stalledOn = findHeader (message.headers, "Nats-Consumer-Stalled");
    if (last && *last > 0 && *last != _delivered) {
        retry (now);
    } else if (stalledOn.empty ()) {
        clearStalled ();
    } else {
        if (stalledOn != _stalledOn) {
            _stalledOn = stalledOn;
            _stalls    = 0;
        }
        if (++_stalls == STALLS) {
            const JetStreamError error (
            500, STALLED, "stream source consumer stalled on flow control");
            spdlog::warn ("Stream {} can not read from {}: {}",
            _stream.config ().name, _config.name, error.what ());
            _error = error;
        }
        answer (stalledOn);
    }
}

void StreamSource::receive (const Message& message, Timestamp now) {
    if (_state == State::Requested) {
        if (message.subject == _inbox && !message.isDropped) {
            connect (message, now);
        }
        return;
    }
    if (_state == State::Waiting) {
        // The consumer that did not answer is there.
        _wakeAt = std::min (_wakeAt, std::max (now, _requestedAt + SHORTEST_RETRY));
        return;
    }
    if (_hasFailed) {
        return;
    }
    const auto delivery = readDelivery (message.reply);
    if (!delivery) {
        if (message.isDropped) {
            // Comes again.
            return;
        }
        if (message.data.empty () && message.headers.starts_with ("NATS/1.0 100 ")) {
            _lastHeard = now;
            handleControl (message, now);
        }
        return;
    }
    if (delivery->consumer != _consumer || delivery->deliveries > 1) {
        return;
    }
    _lastHeard           = now;
    const bool isNext    = delivery->number == _delivered + 1;
    const uint64_t place = delivery->sequence;
    if (message.isDropped) {
        retry (now);
    } else if (place <= _known) {
        if (isNext && place > _counted) {
            _delivered++;
            _counted = place;
        }
    } else if (isNext || (_isMirror && place == _known + 1)) {
        store (message, place, delivery->time, now);
        if (_state != State::Connected || _hasFailed) {
            return;
        }
        _known      = place;
        _counted    = place;
        _delivered  = delivery->number;
        _lag        = delivery->pending == 0 ? 0 : delivery->pending - 1;
        _isCaughtUp = _isCaughtUp || delivery->pending < CAUGHT_UP;
        clearStalled ();
    } else {
        // Some are missing.
        retry (now);
    }
}

void StreamSource::store (const Message& message, uint64_t sequence, Timestamp time, Timestamp now) {
    std::string renamed;
    std::string_view subject = message.subject;
    for (const auto& [source, transform] : _transforms) {
        if (matchesPattern (subject, source)) {
            if (transform) {
                renamed = transform->apply (subject, MAX_SUBJECT);
                subject = renamed;
            }
            break;
        }
    }
    if (!_isMirror && subject.size () > MAX_SUBJECT) {
        // It would never work, and block all others.
        spdlog::warn (
        "Stream {} leaves out message {} of {}: its subject is too long",
        _stream.config ().name, sequence, _config.name);
        _stream.setSourcePosition (_indexName, { sequence, _identity });
        return;
    }
    auto result = _isMirror ?
    _stream.mirror ({ sequence, time, subject, message.headers, message.data }, now) :
    _stream.source (_indexName, { sequence, _identity }, message.subject,
    subject, message.headers, message.data, now);
    if (result) {
        _output.stored (std::move (*result));
        return;
    }
    const auto& error = result.error ();
    // These would never work, and block all others.
    if (!_isMirror && isNoCounter (error)) {
        spdlog::warn ("Stream {} leaves out message {} of {}: {}",
        _stream.config ().name, sequence, _config.name, error.what ());
        _stream.setSourcePosition (_indexName, { sequence, _identity });
        return;
    }
    if (_isMirror && !isTemporary (error)) {
        spdlog::warn ("Mirror {} leaves out message {} of {}: {}",
        _stream.config ().name, sequence, _config.name, error.what ());
        _stream.skipMirrored (sequence);
        return;
    }
    spdlog::debug ("Stream {} has no room for message {} of {}: {}",
    _stream.config ().name, sequence, _config.name, error.what ());
    // What came before it is not written yet, so the next flush does the rest.
    _hasFailed = true;
}

void StreamSource::flushed (bool isDone, Timestamp now) {
    if (_state == State::Connected && (!isDone || _hasFailed)) {
        retry (now);
    }
    for (const auto& [subject, delivered, sequence] : std::exchange (_answers, {})) {
        std::string headers = "NATS/1.0\r\n";
        addHeader (headers, "Nats-Last-Consumer", delivered);
        addHeader (headers, "Nats-Last-Stream", sequence);
        headers += "\r\n";
        _output.send (subject, headers, "", "");
    }
}

Timestamp StreamSource::wake (Timestamp now) {
    if (_state == State::Connected) {
        _wakeAt = *_lastHeard + std::max (CHECK_INTERVAL, 3 * _heartbeat);
        if (now >= _wakeAt) {
            retry (now);
        }
    }
    if (now < _wakeAt) {
        return _wakeAt;
    }
    if (_state == State::Requested) {
        _fails = std::min (_fails + 1, 100);
        retry (now);
        if (_config.consumer) {
            // As soon as it sends something, a reset will work.
            _output.listen (_deliverSubject);
        }
    } else {
        request (now);
    }
    return _wakeAt;
}

void StreamSource::stop (bool remove) {
    _output.disconnect ();
    if (remove && !_config.consumer) {
        _output.send (apiSubject (fmt::format ("CONSUMER.DELETE.{}.{}",
                      _config.name, _consumer.empty () ? _wantedName : _consumer)),
        "", "", "");
    }
    _state  = State::Waiting;
    _wakeAt = INT64_MAX;
}

SourceStatus StreamSource::status (Timestamp now) const {
    SourceStatus result;
    result.lag = _lag;
    if (_lastHeard) {
        result.active = now - *_lastHeard;
    }
    result.error = _error;
    const std::string stored =
    _isMirror ? "" : _stream.sourcePosition (_indexName).identity;
    result.isRecreated = _isRecreated ||
    (_state == State::Connected && !stored.empty () && stored != _identity);
    return result;
}

} // namespace stanxx
