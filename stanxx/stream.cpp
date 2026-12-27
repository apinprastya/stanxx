#include "stream.h"
#include "message_headers.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <fmt/format.h>

namespace stanxx {

Stream::Stream (StreamConfig config, MemoryUsage& account, MemoryUsage& server)
: _config (std::move (config)), _store (_config), _accountUsage (account),
  _serverUsage (server) {
}

Stream::~Stream () {
    releaseUsage ();
}

void Stream::releaseUsage () {
    // The usages can be gone after the first time.
    if (const int64_t bytes = std::exchange (_reported, 0); bytes != 0) {
        _accountUsage.used -= bytes;
        _serverUsage.used -= bytes;
    }
}

void Stream::reportUsage () {
    const auto bytes = static_cast<int64_t> (_store.state ().bytes);
    if (bytes != _reported) {
        _accountUsage.used += bytes - _reported;
        _serverUsage.used += bytes - _reported;
        _reported = bytes;
    }
}

namespace {

// Like in nats-server, anything else is a number that never fits.
uint64_t parseSequence (std::string_view text) {
    uint64_t result{};
    const char* end          = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return error == std::errc () && stop == end && result <= INT64_MAX ? result : UINT64_MAX;
}

JetStreamError wrongSequence (uint64_t last) {
    return { 400, 10071, fmt::format ("wrong last sequence: {}", last) };
}

// How long to keep a message, such as "5", "1h30m" or "never".
bool isTimeToLive (std::string_view text) {
    std::string lower (text);
    std::ranges::transform (lower, lower.begin (),
    [] (unsigned char c) { return static_cast<char> (std::tolower (c)); });
    if (lower == "never") {
        return true;
    }
    if (text.find_first_not_of ("0123456789") == std::string_view::npos) {
        return text.find_first_not_of ('0') != std::string_view::npos;
    }
    double seconds = 0;
    while (!text.empty ()) {
        double number{};
        const auto [stop, error] = std::from_chars (text.data (),
        text.data () + text.size (), number, std::chars_format::fixed);
        if (error != std::errc () ||
        !std::isdigit (static_cast<unsigned char> (text[0]))) {
            return false;
        }
        text.remove_prefix (stop - text.data ());
        const auto unit = text.substr (0, text.find_first_of (".0123456789"));
        text.remove_prefix (unit.size ());
        constexpr std::pair<std::string_view, double> UNITS[]{ { "ns", 1e-9 },
            { "us", 1e-6 }, { "ms", 1e-3 }, { "s", 1 }, { "m", 60 }, { "h", 3600 } };
        const auto* const found =
        std::ranges::find (UNITS, unit, &std::pair<std::string_view, double>::first);
        if (found == std::end (UNITS)) {
            return false;
        }
        seconds += number * found->second;
    }
    return seconds >= 1;
}

// Without going past the end of time.
Timestamp after (Timestamp time, int64_t duration) {
    return time > INT64_MAX - duration ? INT64_MAX : time + duration;
}

bool isInteger (std::string_view text) {
    if (text.starts_with ('+') || text.starts_with ('-')) {
        text.remove_prefix (1);
    }
    return !text.empty () && text.find_first_not_of ("0123456789") == std::string_view::npos;
}

} // namespace

// In the order of nats-server. Also refuses everything that would need features
// which this stream does not have.
void Stream::checkHeaders (std::string_view subject, std::string_view headers) const {
    const auto header = [headers] (std::string_view name) {
        return findHeader (headers, name);
    };
    if (!header ("Nats-Batch-Id").empty ()) {
        throw JetStreamError (400, 10174, "atomic publish is disabled");
    }
    if (const auto increment = header ("Nats-Incr"); !increment.empty ()) {
        throw isInteger (increment) ?
        JetStreamError (400, 10168, "message counters is disabled") :
        JetStreamError (400, 10171, "message counter increment is invalid");
    }
    if (const auto name = header ("Nats-Expected-Stream");
        !name.empty () && name != _config.name) {
        throw JetStreamError (400, 10060, "expected stream does not match");
    }
    const auto timeToLive = header ("Nats-TTL");
    if (!timeToLive.empty () && isTimeToLive (timeToLive)) {
        throw JetStreamError (400, 10166, "per-message TTL is disabled");
    }

    const auto sameSubject =
    header ("Nats-Expected-Last-Subject-Sequence-Subject");
    if (const auto expected = header ("Nats-Expected-Last-Subject-Sequence");
        !expected.empty ()) {
        const auto last = _store.findLast (sameSubject.empty () ? subject : sameSubject);
        const uint64_t sequence = last ? last->sequence : 0;
        if (parseSequence (expected) != sequence) {
            throw wrongSequence (sequence);
        }
    } else if (!sameSubject.empty ()) {
        throw JetStreamError (
        400, 10193, "missing sequence for expected last sequence per subject");
    }
    if (const auto expected = header ("Nats-Expected-Last-Sequence"); !expected.empty ()) {
        const uint64_t last = _store.state ().lastSequence;
        if (parseSequence (expected) != last) {
            throw wrongSequence (last);
        }
    }

    const auto next = header ("Nats-Schedule-Next"), scheduler = header ("Nats-Scheduler");
    if (header ("Nats-Schedule").empty () && (!next.empty () || !scheduler.empty ()) &&
    (next != "purge" || scheduler == subject || !isPublishSubject (scheduler))) {
        throw JetStreamError (400, 10212, "message schedules invalid scheduler");
    }
    if (!header ("Nats-Schedule").empty () || !next.empty ()) {
        throw JetStreamError (400, 10188, "message schedules is disabled");
    }
    if (!header ("Nats-Stream-Source").empty ()) {
        throw JetStreamError (400, 10227, "message stream source header is not allowed");
    }
}

void Stream::check (std::string_view subject, std::string_view headers, std::string_view data) const {
    if (_config.sealed) {
        throw JetStreamError (400, 10109, "invalid operation on sealed stream");
    }
    if (_config.maxMessageSize >= 0 &&
    headers.size () + data.size () > static_cast<uint64_t> (_config.maxMessageSize)) {
        throw JetStreamError (400, 10054, "message size exceeds maximum allowed");
    }
    if (headers.size () > UINT16_MAX) {
        throw JetStreamError (400, 10097, "header size exceeds maximum allowed of 64k");
    }
    if (!headers.empty ()) {
        checkHeaders (subject, headers);
    }
}

std::expected<PublishResult, JetStreamError> Stream::publish (std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp now) {
    // Requests from other accounts have it, but it is not a part of the message.
    std::string cleaned;
    if (constexpr std::string_view REQUEST_INFO = "Nats-Request-Info";
        headers.contains (REQUEST_INFO)) {
        cleaned = removeHeader (headers, REQUEST_INFO);
        headers = cleaned;
    }
    std::string_view id;
    try {
        check (subject, headers, data);
        if (!headers.empty ()) {
            id = findHeader (headers, "Nats-Msg-Id");
            forgetIds (now);
            if (const auto known = _ids.find (id); !id.empty () && known != _ids.end ()) {
                return PublishResult{ known->second.sequence, true };
            }
            const auto lastId = findHeader (headers, "Nats-Expected-Last-Msg-Id");
            if (!lastId.empty () && lastId != _lastId) {
                throw JetStreamError (400, 10070, "wrong last msg ID: " + _lastId);
            }
            if (!findHeader (headers, "Nats-Rollup").empty ()) {
                throw JetStreamError (500, 10111, "rollup not permitted");
            }
        }
        if (_serverUsage.isExceededBy (0)) {
            throw JetStreamError (503, 10023, "insufficient resources");
        }
        const uint64_t size = MemoryStore::sizeOf (subject, headers, data);
        if (_accountUsage.isExceededBy (static_cast<int64_t> (size))) {
            throw JetStreamError (400, 10002, "resource limits exceeded for account");
        }
        // Those that are valid were refused before.
        if (!findHeader (headers, "Nats-TTL").empty ()) {
            throw JetStreamError (400, 10165, "invalid per-message TTL");
        }
    } catch (const JetStreamError& error) {
        return std::unexpected (error);
    }

    const auto sequence = _store.store (subject, headers, data, now);
    if (!sequence) {
        using enum MemoryStore::Error;
        return std::unexpected (JetStreamError (503, 10077,
        sequence.error () == MaxMessages ? "maximum messages exceeded" :
        sequence.error () == MaxBytes    ? "maximum bytes exceeded" :
                                           "maximum messages per subject "
                                        "exceeded"));
    }
    _lastId = id;
    if (!id.empty ()) {
        _ids.insert_or_assign (std::string (id), KnownId{ *sequence, now });
        _idTimes.push_back ({ std::string (id), now });
    }
    reportUsage ();
    return PublishResult{ *sequence };
}

void Stream::forgetIds (Timestamp now) {
    while (!_idTimes.empty () && now - _idTimes.front ().time >= _config.duplicateWindow) {
        _ids.erase (_idTimes.front ().id);
        _idTimes.pop_front ();
    }
}

void Stream::configure (StreamConfig config, Timestamp now) {
    _config = std::move (config);
    _store.configure (_config);
    expire (now);
    reportUsage ();
}

uint64_t Stream::purge (const PurgeRequest& request) {
    if (_config.sealed) {
        throw JetStreamError (400, 10109, "invalid operation on sealed stream");
    }
    if (_config.denyPurge) {
        throw JetStreamError (500, 10110, "stream purge not permitted");
    }
    const uint64_t purged =
    _store.purge (request.filter, request.sequence, request.keep);
    reportUsage ();
    return purged;
}

void Stream::remove (uint64_t sequence) {
    if (_config.sealed) {
        throw JetStreamError (400, 10109, "invalid operation on sealed stream");
    }
    if (_config.denyDelete) {
        throw JetStreamError (500, 10057, "message delete not permitted");
    }
    if (!_store.remove (sequence)) {
        throw JetStreamError (400, JetStreamError::SEQUENCE_NOT_FOUND,
        fmt::format ("sequence {} not found", sequence));
    }
    reportUsage ();
}

StoredMessage Stream::get (const GetRequest& request) const {
    const uint64_t sequence =
    request.since ? _store.sequenceAt (*request.since) : request.sequence;
    const auto message = !request.nextFor.empty () ?
    _store.findNext (request.nextFor, sequence) :
    !request.lastFor.empty () ? _store.findLast (request.lastFor) :
                                _store.find (sequence);
    if (!message) {
        throw JetStreamError (404, 10037, "no message found");
    }
    return *message;
}

std::optional<Timestamp> Stream::expire (Timestamp now) {
    forgetIds (now);
    std::optional<Timestamp> next;
    if (!_idTimes.empty ()) {
        next = after (_idTimes.front ().time, _config.duplicateWindow);
    }
    if (_config.maxAge > 0) {
        _store.expire (now - _config.maxAge);
        reportUsage ();
        if (const auto oldest = _store.oldest ()) {
            next = std::min (next.value_or (INT64_MAX), after (*oldest, _config.maxAge));
        }
    }
    return next;
}

nlohmann::json Stream::info (bool serverMetadata, Timestamp now) const {
    const auto state = _store.state ();
    nlohmann::json j{
        { "config", toJson (_config, serverMetadata) },
        { "created", formatTime (_created) },
        { "ts", formatTime (now) },
        { "state",
        { { "messages", state.messages }, { "bytes", state.bytes },
        { "first_seq", state.firstSequence },
        { "first_ts", state.firstTime ? formatTime (*state.firstTime) : NO_TIME },
        { "last_seq", state.lastSequence },
        { "last_ts", state.lastTime ? formatTime (*state.lastTime) : NO_TIME },
        { "consumer_count", 0 } } },
    };
    if (state.subjects > 0) {
        j["state"]["num_subjects"] = state.subjects;
        const uint64_t deleted =
        state.lastSequence - state.firstSequence + 1 - state.messages;
        if (deleted > 0) {
            j["state"]["num_deleted"] = deleted;
        }
    }
    return j;
}

nlohmann::json Stream::info (const InfoRequest& request, Timestamp now) const {
    nlohmann::json j = info (true, now);
    if (request.deletedDetails && j["state"].contains ("num_deleted")) {
        j["state"]["deleted"] = _store.deleted ();
    }
    j["total"] = j["offset"] = j["limit"] = 0;
    if (request.subjectsFilter.empty ()) {
        return j;
    }
    const auto counts = _store.countSubjects (request.subjectsFilter);
    if (counts.empty ()) {
        return j;
    }
    const uint64_t offset = std::min<uint64_t> (request.offset, counts.size ());
    j["total"]            = counts.size ();
    j["offset"]           = request.offset;
    j["limit"]            = MAX_SUBJECTS;
    auto selected         = nlohmann::json::object ();
    for (auto it = std::next (counts.begin (), static_cast<ptrdiff_t> (offset));
         it != counts.end () && selected.size () < MAX_SUBJECTS; ++it) {
        selected[it->first] = it->second;
    }
    if (!selected.empty ()) {
        j["state"]["subjects"] = std::move (selected);
    }
    return j;
}

} // namespace stanxx
