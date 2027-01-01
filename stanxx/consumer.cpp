#include "consumer.h"
#include "duration.h"
#include "message_headers.h"
#include "random_text.h"
#include <algorithm>
#include <charconv>
#include <cmath>
#include <fmt/format.h>
#include <iterator>
#include <utility>

namespace stanxx {

namespace {

constexpr int64_t MILLISECOND = 1'000'000;
constexpr int64_t SECOND      = 1000 * MILLISECOND;
// More than a century is the same as never, and can not overflow.
constexpr int64_t LONGEST = 4'000'000'000 * SECOND;

// How much can be on its way without a confirmation.
constexpr size_t MAX_WINDOW = 32 * 1024 * 1024;

constexpr const char* DELETED_MESSAGE = "Unacknowledged message was deleted";

std::string_view trim (std::string_view text) {
    constexpr const char* BLANKS = " \t\r\n\v\f";
    const size_t start           = text.find_first_not_of (BLANKS);
    return start == std::string_view::npos ?
    "" :
    text.substr (start, text.find_last_not_of (BLANKS) - start + 1);
}

// Like in nats-server, anything else is a number that never fits.
uint64_t parseNumber (std::string_view text) {
    uint64_t result{};
    const char* end          = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return error == std::errc () && stop == end ? result : UINT64_MAX;
}

// With dots between them. Faster than fmt, because this runs for every message.
void addNumbers (std::string& text, auto... numbers) {
    auto add = [&text, separator = ""] (auto number) mutable {
        char digits[20];
        text += std::exchange (separator, ".");
        text.append (digits, std::to_chars (digits, std::end (digits), number).ptr);
    };
    (add (numbers), ...);
}

} // namespace

Consumer::Consumer (const StreamConfig& stream,
std::string name,
ConsumerConfig config,
Timestamp created,
const MessageStore& store,
ConsumerOutput& output)
: _stream (stream.name), _name (std::move (name)), _config (std::move (config)),
  _filter (_config.allFilters ()), _store (store), _output (output),
  _created (created), _ackPrefix (fmt::format ("$JS.ACK.{}.{}.", _stream, _name)) {
}

Consumer::Consumer (const StreamConfig& stream,
std::string name,
ConsumerConfig config,
const MessageStore& store,
ConsumerOutput& output,
Timestamp now)
: Consumer (stream, std::move (name), std::move (config), now, store, output) {
    findStart (stream);
    _delivered.stream = _floor.stream = _next - 1;
    if (_config.replay == ConsumerConfig::ReplayPolicy::Original) {
        _replayEnd = _store.state ().lastSequence;
    }
    recount ();
    startWork (now);
}

Consumer::Consumer (const StreamConfig& stream,
const SavedConsumer& saved,
const MessageStore& store,
ConsumerOutput& output,
Timestamp now)
: Consumer (stream, saved.name, saved.config, saved.state.created, store, output) {
    restore (saved.state);
    for (const auto& [sequence, pending] : _pending) {
        if (pending.queuedAt > 0) {
            _redeliveries.emplace (pending.queuedAt, sequence);
            _lastPlace = std::max (_lastPlace, pending.queuedAt);
        }
    }
    // The next deliver () tells about those that are gone.
    const auto check = [this] (uint64_t sequence) {
        const auto subject = _store.findSubject (sequence);
        if (!subject) {
            _removed.push_back (sequence);
        } else if (!_filter.matches (*subject)) {
            _hasOthers = true;
        }
    };
    for (const auto& [sequence, pending] : _pending) {
        check (sequence);
    }
    for (const auto& [sequence, count] : _repetitions) {
        if (!_pending.contains (sequence)) {
            check (sequence);
        }
    }
    recount ();
    startWork (now);
    if (!_pending.empty ()) {
        // Those who work on them need a moment to come back.
        _nextRedelivery = after (now, std::min (_config.ackWait, SECOND));
    }
}

void Consumer::restore (const ConsumerState& state) {
    _next             = state.next;
    _matches          = state.matches;
    _nextMatch        = 0;
    _searched         = state.searched;
    _start            = state.start;
    _isLastPerSubject = state.isLastPerSubject;
    _delivered        = state.delivered;
    _floor            = state.floor;
    _replayEnd        = state.replayEnd;
    _filterStart      = state.filterStart;
    _pending          = state.pending;
    _repetitions = { state.repetitions.begin (), state.repetitions.end () };
}

ConsumerState Consumer::stateAfterReset (uint64_t sequence) const {
    using enum ConsumerConfig::DeliverPolicy;
    const auto require = [] (bool condition, const char* error) {
        if (!condition) {
            throw JetStreamError (400, 10204, std::string ("invalid reset: ") + error);
        }
    };
    if (sequence == 0) {
        sequence = _floor.stream + 1;
    } else {
        // Nothing from before the start that was chosen for it.
        require (_config.deliver == All || _config.deliver == ByStartSequence ||
        _config.deliver == ByStartTime,
        "not allowed");
        require (sequence >= _config.startSequence, "below start seq");
        require (!_config.startTime || sequence >= _store.sequenceAt (*_config.startTime),
        "below start time");
    }
    // Counting would start again at 0 at some time.
    require (sequence <= MAX_SEQUENCE, "sequence is too high");
    ConsumerState result;
    result.created          = _created;
    result.delivered.stream = result.floor.stream = sequence - 1;
    result.next = result.searched = result.start = sequence;
    result.replayEnd                             = _replayEnd;
    // It never had those that it skips.
    result.filterStart = sequence;
    if (_config.deliver == LastPerSubject) {
        auto last = *_store.findLastOfEach (_filter.subjects (), UINT64_MAX, SIZE_MAX);
        last.erase (last.begin (), std::ranges::lower_bound (last, sequence));
        if (!last.empty ()) {
            result.isLastPerSubject = true;
            result.searched         = _store.state ().lastSequence + 1;
            result.matches          = std::move (last);
        }
    }
    return result;
}

void Consumer::reset (const ConsumerState& state) {
    restore (state);
    _redeliveries.clear ();
    _removed.clear ();
    _hasOthers = false;
    _lastDelivery.reset ();
    _lastAck.reset ();
    _lastTime.reset ();
    forgetChanges ();
    recount ();
}

void Consumer::restartFlowControl () {
    // Grows when clients can keep up.
    _window      = _config.flowControl ? MAX_WINDOW / 16 : 0;
    _unconfirmed = 0;
    _flowBytes   = 0;
    _flowReply.clear ();
}

void Consumer::startWork (Timestamp now) {
    _lastActivity = now;
    restartActivityCheck (now);
    restartFlowControl ();
    if (_config.heartbeat > 0) {
        _nextHeartbeat = after (now, _config.heartbeat);
    }
    notePause (now);
    _credit     = INFINITY;
    _creditTime = now;
    checkListener (now);
}

void Consumer::notePause (Timestamp now) {
    _pauseEnd = _config.isPaused (now) ? *_config.pauseUntil : INT64_MAX;
}

ConsumerState Consumer::positions () const {
    ConsumerState result;
    result.delivered = _delivered;
    result.floor     = _floor;
    result.next      = _next;
    // Without the matches that are found already, it must find them again.
    result.searched         = _isLastPerSubject ? _searched : _next;
    result.start            = _start;
    result.isLastPerSubject = _isLastPerSubject;
    return result;
}

ConsumerState Consumer::state () const {
    ConsumerState result = positions ();
    result.created       = _created;
    if (_isLastPerSubject) {
        result.matches.assign (
        _matches.begin () + static_cast<ptrdiff_t> (_nextMatch), _matches.end ());
    }
    result.replayEnd   = _replayEnd;
    result.filterStart = _filterStart;
    result.pending     = _pending;
    result.repetitions.insert (_repetitions.begin (), _repetitions.end ());
    return result;
}

std::vector<MessageChange> Consumer::takeChanges () {
    std::ranges::sort (_touched);
    const auto same = std::ranges::unique (_touched);
    _touched.erase (same.begin (), same.end ());
    std::vector<MessageChange> result;
    result.reserve (_touched.size ());
    for (const uint64_t sequence : _touched) {
        const auto pending = _pending.find (sequence);
        result.push_back ({ sequence,
        pending == _pending.end () ? std::nullopt : std::optional (pending->second),
        repetitionsOf (sequence) });
    }
    forgetChanges ();
    return result;
}

void Consumer::findStart (const StreamConfig& stream) {
    using enum ConsumerConfig::DeliverPolicy;
    const auto state = _store.state ();
    switch (_config.deliver) {
    case All: _next = state.firstSequence; break;
    case Last:
        _next = _filter.isEverything () ? state.lastSequence : 0;
        if (!_filter.isEverything ()) {
            for (const auto& subject : _filter.subjects ()) {
                _next = std::max (_next, _store.findLastSequence (subject));
            }
        }
        break;
    case LastPerSubject:
        _next = state.firstSequence;
        // Otherwise the stream has nothing else anyway.
        if (stream.maxMessagesPerSubject != 1) {
            _isLastPerSubject = true;
            _matches = *_store.findLastOfEach (_filter.subjects (), UINT64_MAX, SIZE_MAX);
            _searched = state.lastSequence + 1;
            _next = _matches.empty () ? state.lastSequence : _matches.front ();
        }
        break;
    case New: _next = state.lastSequence + 1; break;
    case ByStartSequence: _next = _config.startSequence; break;
    case ByStartTime: _next = firstMatchSince (*_config.startTime); break;
    }
    if (_config.deliver != ByStartSequence) {
        _next = std::min (_next, state.lastSequence + 1);
    }
    _next     = std::max ({ _next, state.firstSequence, uint64_t{ 1 } });
    _searched = std::max (_searched, _next);
}

uint64_t Consumer::firstMatchSince (Timestamp time) const {
    const auto state      = _store.state ();
    const uint64_t result = _store.sequenceAt (time);
    if (_filter.isEverything ()) {
        return result;
    }
    // Goes on to the first match when that is easy to say.
    uint64_t first = state.lastSequence;
    for (const auto& subject : _filter.subjects ()) {
        const uint64_t sequence = _store.findFirstSequence (subject);
        if (sequence >= result) {
            first = std::min (first, sequence);
        }
    }
    return first > result && first < state.lastSequence ? first : result;
}

void Consumer::configure (ConsumerConfig config, Timestamp now) {
    const bool hasNewThreshold = config.inactiveThreshold != _config.inactiveThreshold;
    const bool hasNewFilter = config.allFilters () != _config.allFilters ();
    const bool hasNewTarget = config.deliverSubject != _config.deliverSubject ||
    config.deliverGroup != _config.deliverGroup;
    const bool hasNewPause = config.pauseUntil != _config.pauseUntil;
    if (config.ackWait != _config.ackWait && _nextRedelivery < INT64_MAX) {
        _nextRedelivery = std::min (_nextRedelivery, after (now, 100 * MILLISECOND));
    }
    _config = std::move (config);
    if (hasNewThreshold) {
        _lastActivity = now;
        restartActivityCheck (now);
    }
    if (hasNewPause) {
        notePause (now);
        sendPauseEvent (now);
    }
    if (!_pinId.empty () &&
    (_config.priority != ConsumerConfig::PriorityPolicy::PinnedClient ||
    !std::ranges::contains (_config.priorityGroups, _pinGroup))) {
        unpin (_pinGroup, "admin");
    }
    if (_config.priority == ConsumerConfig::PriorityPolicy::Prioritized) {
        _requests.sort ([] (const Request& a, const Request& b) {
            return a.priority < b.priority;
        });
    }
    if (hasNewTarget) {
        // Somebody else gets the open messages from now on.
        expireAcks (now, true);
        restartFlowControl ();
    }
    checkListener (now);
    if (hasNewFilter) {
        _filterStart = _next;
        const SubjectFilter old =
        std::exchange (_filter, SubjectFilter (_config.allFilters ()));
        if (_isLastPerSubject) {
            changeLastOfEach (old);
        } else {
            _matches.clear ();
            _nextMatch = 0;
            _searched  = _next;
        }
        _hasOthers = !_pending.empty () || !_repetitions.empty ();
        recount ();
    }
}

// Which messages are the last ones is decided at the start, so this keeps those
// that still match, and only adds those of other subjects.
void Consumer::changeLastOfEach (const SubjectFilter& old) {
    std::vector<uint64_t> matches;
    for (size_t i = _nextMatch; i < _matches.size (); i++) {
        const auto message = _store.find (_matches[i]);
        if (message && _filter.matches (message->subject)) {
            matches.push_back (_matches[i]);
        }
    }
    // What is before the current position stays skipped, like for others.
    const uint64_t start = _delivered.consumer > 0 ? _next : _start;
    const auto last = _store.findLastOfEach (_filter.subjects (), _searched - 1, SIZE_MAX);
    for (const uint64_t sequence : *last) {
        const auto message = _store.find (sequence);
        if (sequence >= start && message && !old.matches (message->subject)) {
            matches.push_back (sequence);
        }
    }
    std::ranges::sort (matches);
    if (_delivered.consumer == 0 && !matches.empty ()) {
        _next = matches.front ();
    }
    _matches   = std::move (matches);
    _nextMatch = 0;
}

void Consumer::recount () {
    if (_isLastPerSubject) {
        _unread = std::count_if (
        _matches.begin () + static_cast<ptrdiff_t> (_nextMatch), _matches.end (),
        [this] (uint64_t sequence) { return _store.contains (sequence); });
        _unread += static_cast<int64_t> (_store.count (_filter, _searched));
    } else {
        _unread = static_cast<int64_t> (_store.count (_filter, _next));
    }
}

// Requests.

void Consumer::sendStatus (const Request& request, std::string_view status) {
    _output.sendStatus (request.reply,
    fmt::format ("NATS/1.0 {}\r\nNats-Pending-Messages: "
                 "{}\r\nNats-Pending-Bytes: {}\r\n\r\n",
    status, request.messages, request.bytes));
}

Consumer::Requests::iterator Consumer::removeRequest (Requests::iterator request) {
    _noWaits -= request->noWait ? 1 : 0;
    return _requests.erase (request);
}

void Consumer::pull (std::string_view reply, std::string_view request, Timestamp now) {
    if (reply.empty ()) {
        return;
    }
    const auto refuse = [this, reply] (const std::string& status) {
        _output.sendStatus (reply, "NATS/1.0 " + status + "\r\n\r\n");
    };
    if (_config.isPush ()) {
        refuse ("409 Consumer is push based");
        return;
    }
    Request wanted{ .reply = std::string (reply) };
    int64_t expires = 0;
    request         = trim (request);
    if (request.starts_with ('{')) {
        wanted.messages = 0;
        wanted.priority = 0;
        try {
            const auto json = parseRequest (request);
            JsonObject fields (json, "");
            fields.read ("batch", wanted.messages);
            fields.read ("expires", expires);
            fields.read ("max_bytes", wanted.bytes);
            fields.read ("no_wait", wanted.noWait);
            fields.read ("idle_heartbeat", wanted.heartbeat);
            fields.read ("group", wanted.group);
            fields.read ("min_pending", wanted.minPending);
            fields.read ("min_ack_pending", wanted.minAckPending);
            fields.read ("id", wanted.pinId);
            fields.read ("priority", wanted.priority);
        } catch (const JetStreamError& error) {
            std::string_view text             = error.what ();
            constexpr std::string_view PREFIX = "invalid JSON: ";
            text.remove_prefix (text.starts_with (PREFIX) ? PREFIX.size () : 0);
            refuse ("400 Bad Request - " + std::string (text));
            return;
        }
        if (wanted.heartbeat > 0 && wanted.heartbeat > expires / 2) {
            refuse ("400 Bad Request - heartbeat value too large");
            return;
        }
        if (_config.maxBatch > 0 && wanted.messages > _config.maxBatch) {
            refuse (fmt::format ("409 Exceeded MaxRequestBatch of {}", _config.maxBatch));
            return;
        }
        if (_config.maxExpires > 0 && expires > _config.maxExpires) {
            refuse ("409 Exceeded MaxRequestExpires of " +
            formatDuration (_config.maxExpires));
            return;
        }
        if (_config.maxBytes > 0 && wanted.bytes > _config.maxBytes) {
            refuse (
            fmt::format ("409 Exceeded MaxRequestMaxBytes of {}", _config.maxBytes));
            return;
        }
        using enum ConsumerConfig::PriorityPolicy;
        if ((wanted.minPending != 0 || wanted.minAckPending != 0) &&
        _config.priority != Overflow) {
            refuse ("400 Bad Request - Not a Overflow Priority consumer");
            return;
        }
        if (!wanted.pinId.empty () && _config.priority != PinnedClient) {
            refuse ("400 Bad Request - Not a Pinned Client Priority consumer");
            return;
        }
        if (wanted.priority < 0 || wanted.priority > 9) {
            refuse ("400 Bad Request - Priority must be between 0 and 9");
            return;
        }
        if (_config.priority != None) {
            if (wanted.group.empty ()) {
                refuse ("400 Bad Request - Priority Group missing");
                return;
            }
            if (!std::ranges::contains (_config.priorityGroups, wanted.group)) {
                refuse ("400 Bad Request - Invalid Priority Group");
                return;
            }
        }
        if (now >= _pinEnd) {
            // wake () comes later, and this request must not give more time.
            unpin (_pinGroup, "timeout");
        }
        if (!_pinId.empty () && !wanted.pinId.empty ()) {
            if (wanted.pinId != _pinId) {
                refuse ("423 Nats-Pin-Id mismatch");
                return;
            }
            _pinEnd = after (now, _config.priorityTimeout);
        }
    } else if (!request.empty ()) {
        int64_t number{};
        const char* end = request.data () + request.size ();
        const auto [stop, error] = std::from_chars (request.data (), end, number);
        if (error == std::errc () && stop == end) {
            wanted.messages = number;
        }
        if (_config.maxBatch > 0 && wanted.messages > _config.maxBatch) {
            refuse (fmt::format ("409 Exceeded MaxRequestBatch of {}", _config.maxBatch));
            return;
        }
    }
    // No limit, like 0.
    wanted.bytes = std::max<int64_t> (0, wanted.bytes);

    const auto maxRequests = static_cast<size_t> (_config.maxWaiting);
    if (_requests.size () >= maxRequests && now - _lastCheck > SECOND) {
        _nextExpiry = now;
        checkRequests (false, now);
    }
    if (wanted.noWait) {
        const uint64_t pending =
        static_cast<uint64_t> (std::max<int64_t> (0, _unread)) + _redeliveries.size ();
        if (pending == 0 && expires == 0) {
            _lastActivity = now;
            refuse ("404 No Messages");
            return;
        }
        if (pending > 0 && !_requests.empty ()) {
            _nextExpiry = now;
            checkRequests (false, now);
            uint64_t promised = 0;
            for (const auto& other : _requests) {
                promised += static_cast<uint64_t> (std::max<int64_t> (0, other.messages));
            }
            if (pending < promised) {
                _lastActivity = now;
                refuse ("408 Requests Pending");
                return;
            }
        }
    }
    if (_requests.size () >= maxRequests) {
        // With heartbeats the client notices it by itself. An answer would only
        // make it ask again at once.
        if (wanted.heartbeat <= 0) {
            refuse ("409 Exceeded MaxWaiting");
        }
        return;
    }
    if (expires != 0) {
        wanted.expires = after (now, std::max<int64_t> (0, expires));
    }
    if (wanted.heartbeat > 0) {
        wanted.nextHeartbeat = after (now, wanted.heartbeat);
    }
    _nextExpiry = std::min ({ _nextExpiry, wanted.expires, wanted.nextHeartbeat });
    _lastActivity = now;
    _noWaits += wanted.noWait ? 1 : 0;
    const auto place = _config.priority == ConsumerConfig::PriorityPolicy::Prioritized ?
    placeFor (wanted, _requests.begin ()) :
    _requests.end ();
    _requests.insert (place, std::move (wanted));
}

// Looks at all requests, but only when that can change something.
void Consumer::checkRequests (bool isAtEnd, Timestamp now) {
    if (now < _nextExpiry && !(isAtEnd && _noWaits > 0)) {
        return;
    }
    _lastCheck  = now;
    _nextExpiry = INT64_MAX;
    for (auto it = _requests.begin (); it != _requests.end ();) {
        Request& request = *it;
        if (now >= request.expires) {
            sendStatus (request, "408 Request Timeout");
            _lastActivity = std::max (_lastActivity, request.expires);
            it            = removeRequest (it);
            continue;
        }
        if (isAtEnd && request.noWait &&
        (request.expires == INT64_MAX || request.isServed)) {
            _output.sendStatus (request.reply, "NATS/1.0 404 No Messages\r\n\r\n");
            _lastActivity = now;
            it            = removeRequest (it);
            continue;
        }
        if (_output.findReader (request.reply) == ConsumerOutput::Reader::None) {
            it = removeRequest (it);
            continue;
        }
        if (now >= request.nextHeartbeat) {
            sendHeartbeat (request.reply);
            request.nextHeartbeat = after (now, request.heartbeat);
        }
        _nextExpiry = std::min ({ _nextExpiry, request.expires, request.nextHeartbeat });
        ++it;
    }
}

void Consumer::sendHeartbeat (std::string_view to, std::string_view more) {
    _output.sendStatus (to,
    fmt::format ("NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: "
                 "{}\r\nNats-Last-Stream: {}\r\n{}\r\n",
    _delivered.consumer, _next - 1, more));
}

Consumer::Requests::iterator
Consumer::placeFor (const Request& request, Requests::iterator from) {
    return std::find_if (from, _requests.end (), [&request] (const Request& other) {
        return other.priority > request.priority;
    });
}

bool Consumer::hasEnough (const Request& request, const Next& next) const {
    if (request.minPending <= 0 && request.minAckPending <= 0) {
        return true;
    }
    // Together with this message.
    const int64_t left = _unread + (next.deliveries > 1 ? 1 : 0);
    return (request.minPending > 0 && left >= request.minPending) ||
    (request.minAckPending > 0 &&
    static_cast<int64_t> (_pending.size ()) >= request.minAckPending);
}

// Usually they take turns, one message each.
Consumer::Requests::iterator
Consumer::findRequest (const Next& next, size_t size, Timestamp now) {
    using enum ConsumerConfig::PriorityPolicy;
    const bool isSorted = _config.priority == Prioritized;
    const bool isPinned = _config.priority == PinnedClient;
    auto it             = _requests.begin ();
    for (size_t left = _requests.size (); left > 0; left--) {
        it              = isSorted ? it : _requests.begin ();
        const auto skip = [this, isSorted, &it] {
            if (isSorted) {
                ++it;
            } else {
                _requests.splice (_requests.end (), _requests, it);
            }
        };
        if (now >= it->expires) {
            sendStatus (*it, "408 Request Timeout");
            _lastActivity = std::max (_lastActivity, it->expires);
            it            = removeRequest (it);
            continue;
        }
        const auto reader = _output.findReader (it->reply);
        if (reader == ConsumerOutput::Reader::None) {
            it = removeRequest (it);
            continue;
        }
        if (reader == ConsumerOutput::Reader::Slow) {
            _nextTry = after (now, 2 * MILLISECOND);
            skip ();
            continue;
        }
        if (isPinned && !it->pinId.empty () && it->pinId != _pinId) {
            sendStatus (*it, "423 Nats-Wrong-Pin-Id");
            it = removeRequest (it);
            continue;
        }
        if ((isPinned && !_pinId.empty () && it->pinId.empty ()) ||
        (_config.priority == Overflow && !hasEnough (*it, next))) {
            skip ();
            continue;
        }
        if (it->bytes > 0 && size > static_cast<size_t> (it->bytes)) {
            sendStatus (*it, "409 Message Size Exceeds MaxBytes");
            it = removeRequest (it);
            continue;
        }
        return it;
    }
    return _requests.end ();
}

void Consumer::pin (Request& request, Timestamp now) {
    _pinGroup     = request.group;
    _pinTime      = now;
    _pinEnd       = after (now, _config.priorityTimeout);
    request.pinId = _pinId;
    sendGroupEvent ("PINNED", "consumer_group_pinned",
    { { "group", _pinGroup }, { "pinned_id", _pinId } });
}

void Consumer::unpin (std::string_view group, const char* reason) {
    _pinId.clear ();
    _pinEnd = INT64_MAX;
    sendGroupEvent ("UNPINNED", "consumer_group_unpinned",
    { { "group", group }, { "reason", reason } });
}

// Like nats-server, also when nobody is pinned: then the id is empty.
void Consumer::addPin (StoredMessage& message) {
    // They can be in _headers already.
    std::string headers = message.headers.empty () ?
    "NATS/1.0\r\n" :
    std::string (message.headers.substr (0, message.headers.size () - 2));
    addHeader (headers, "Nats-Pin-Id", _pinId);
    headers += "\r\n";
    _headers        = std::move (headers);
    message.headers = _headers;
}

// Messages.

void Consumer::finishDelivery (Requests::iterator served, Timestamp now) {
    Request& request = *served;
    request.isServed = true;
    // Clients can send any number. The lowest one becomes the highest, like in
    // nats-server.
    __builtin_sub_overflow (request.messages, 1, &request.messages);
    if (request.messages <= 0) {
        if (request.bytes > 0) {
            sendStatus (request, "409 Batch Completed");
        }
        removeRequest (served);
        return;
    }
    if (request.heartbeat > 0) {
        request.nextHeartbeat = after (now, request.heartbeat);
    }
    const auto place = _config.priority == ConsumerConfig::PriorityPolicy::Prioritized ?
    placeFor (request, std::next (served)) :
    _requests.end ();
    _requests.splice (place, _requests, served);
}

std::optional<Consumer::Next> Consumer::nextRedelivery (Timestamp now) {
    while (!_redeliveries.empty ()) {
        const auto pending = _pending.find (_redeliveries.begin ()->second);
        const uint64_t sequence   = pending->first;
        const uint64_t deliveries = repetitionsOf (sequence) + 2;
        if (_config.maxDeliver > 0 &&
        deliveries > static_cast<uint64_t> (_config.maxDeliver)) {
            giveUp (pending, deliveries - 1);
            continue;
        }
        const auto message = _store.find (sequence);
        if (!message) {
            const uint64_t delivery = pending->second.delivery;
            removePending (pending);
            _lastAck = now;
            terminate (sequence, delivery, deliveries - 1, DELETED_MESSAGE);
            continue;
        }
        return Next{ Next::State::Found, message, deliveries };
    }
    return std::nullopt;
}

Consumer::Next Consumer::findNext (Timestamp now) {
    if (auto next = nextRedelivery (now)) {
        return *next;
    }
    if (isFull ()) {
        return { Next::State::TooManyPending };
    }
    while (true) {
        while (_nextMatch < _matches.size ()) {
            const uint64_t sequence = _matches[_nextMatch];
            if (const auto message = _store.find (sequence)) {
                return { Next::State::Found, message };
            }
            // Those that are gone do not count any more, but damaged ones do.
            _unread -= _store.contains (sequence) ? 1 : 0;
            _nextMatch++;
        }
        _next             = std::max (_next, _searched);
        _isLastPerSubject = false;
        _matches.clear ();
        _nextMatch = 0;
        auto found = _store.findMatches (
        _filter, _next, static_cast<uint64_t> (std::max<int64_t> (0, _unread)));
        _matches  = std::move (found.sequences);
        _searched = found.end;
        if (_matches.empty ()) {
            _next = std::max (_next, _searched);
            return { _searched > _store.state ().lastSequence ? Next::State::Nothing :
                                                                Next::State::Searching };
        }
    }
}

bool Consumer::hasToWait (const StoredMessage& message, Timestamp now) {
    if (_replayEnd == 0) {
        return false;
    }
    if (_next > _replayEnd) {
        _replayEnd = 0;
        return false;
    }
    // The times in a backup can be anything.
    int64_t delay = 0;
    if (_lastTime && __builtin_sub_overflow (message.time, *_lastTime, &delay)) {
        delay = message.time > *_lastTime ? INT64_MAX : 0;
    }
    const Timestamp start = delay > MILLISECOND ? after (*_lastDelivery, delay) : now;
    _nextReplay = start > now ? start : INT64_MAX;
    return start > now;
}

void Consumer::noteDelivery (const Next& next, Timestamp now) {
    const uint64_t sequence = next.message->sequence;
    _delivered.consumer++;
    _delivered.stream = std::max (_delivered.stream, sequence);
    _lastDelivery     = now;
    _lastActivity     = now;
    _lastTime         = next.message->time;
    if (next.deliveries == 1) {
        _unread--;
        _nextMatch++;
        _next = sequence + 1;
    } else {
        _repetitions[sequence] = next.deliveries - 1;
    }
    if (_config.ack == ConsumerConfig::AckPolicy::None) {
        _floor      = { _delivered.consumer, sequence };
        _hasChanged = true;
        letGo (sequence);
        return;
    }
    touch (sequence);
    if (next.deliveries == 1) {
        _pending.emplace_hint (
        _pending.end (), sequence, Pending{ _delivered.consumer, now });
    } else {
        Pending& pending = _pending.find (sequence)->second;
        unqueue (pending);
        pending.time = now;
    }
    _nextRedelivery =
    std::min (_nextRedelivery, after (now, after (waitFor (sequence), MILLISECOND)));
}

size_t Consumer::prepare (const Next& next, StoredMessage& message) {
    if (_config.headersOnly) {
        _headers = message.headers.empty () ?
        "NATS/1.0\r\n" :
        message.headers.substr (0, message.headers.size () - 2);
        addHeader (_headers, "Nats-Msg-Size", message.data.size ());
        _headers += "\r\n";
        message.headers = _headers;
        message.data    = {};
    }
    const int64_t left = std::max<int64_t> (0, _unread - (next.deliveries == 1 ? 1 : 0));
    _reply = _ackPrefix;
    addNumbers (_reply, next.deliveries, message.sequence,
    _delivered.consumer + 1, message.time, left);
    return message.subject.size () + _reply.size () + message.headers.size () +
    message.data.size ();
}

bool Consumer::deliver (Budget& budget, Timestamp now) {
    dropRemoved (now);
    if (_config.isPaused (now)) {
        _nextTry = INT64_MAX;
        // For those who do not want to wait, there is nothing.
        checkRequests (true, now);
        return false;
    }
    if (_config.isPush ()) {
        return push (budget, now);
    }
    _nextTry     = INT64_MAX;
    bool isAtEnd = false;
    while (!_requests.empty ()) {
        if (budget.isUsedUp ()) {
            return true;
        }
        const Next next = findNext (now);
        if (next.state == Next::State::Searching) {
            // That was a lot already.
            budget.messages = 0;
            return true;
        }
        if (next.state != Next::State::Found) {
            isAtEnd = next.state == Next::State::Nothing;
            break;
        }
        StoredMessage message = *next.message;
        if (hasToWait (message, now)) {
            break;
        }
        const size_t size  = prepare (next, message);
        const auto request = findRequest (next, size, now);
        if (request == _requests.end ()) {
            // Nothing for those that are left, unless one is only too slow.
            isAtEnd = _nextTry == INT64_MAX;
            break;
        }
        bool isNewPin = false;
        if (_config.priority == ConsumerConfig::PriorityPolicy::PinnedClient) {
            isNewPin = _pinId.empty () && !request->group.empty ();
            if (isNewPin) {
                _pinId = randomText (22);
            }
            // Does not count for `max_bytes`, like in nats-server.
            addPin (message);
        }
        if (!_output.deliver (request->reply, message, _reply)) {
            // Has just gone, so somebody else can be the pinned one.
            if (isNewPin) {
                _pinId.clear ();
            }
            removeRequest (request);
            continue;
        }
        if (isNewPin) {
            pin (*request, now);
        }
        budget.use (size);
        if (request->bytes > 0) {
            request->bytes -= static_cast<int64_t> (size);
            if (request->bytes == 0) {
                // There is no room for another one.
                request->messages = 1;
            }
        }
        noteDelivery (next, now);
        finishDelivery (request, now);
    }
    checkRequests (isAtEnd, now);
    return false;
}

// Without being asked.

void Consumer::checkListener (Timestamp now) {
    if (!_config.isPush ()) {
        return;
    }
    const bool wasActive = std::exchange (_isActive,
    _output.hasListener (_config.deliverSubject, _config.deliverGroup));
    if (_isActive) {
        _nextActivityCheck = INT64_MAX;
    } else if (wasActive) {
        _lastActivity = now;
        restartActivityCheck (now);
    }
}

Timestamp Consumer::book (uint64_t sequence, size_t size, Timestamp now) {
    if (_config.rateLimit == 0) {
        return now;
    }
    if (_booked.sequence == sequence && _booked.size > 0) {
        return _booked.time;
    }
    // Another message came first, so that one needs nothing yet.
    _credit += std::exchange (_booked.size, 0);
    const double rate  = static_cast<double> (_config.rateLimit) / 8 / SECOND;
    const auto highest = static_cast<double> (_output.maxPayload ());
    _credit += static_cast<double> (std::max<int64_t> (0, now - _creditTime)) * rate;
    _credit     = std::min (_credit, highest) - static_cast<double> (size);
    _creditTime = now;
    const double wait = std::min (std::max (0., -_credit) / rate, double{ LONGEST });
    _booked = { sequence, static_cast<double> (size),
        after (now, static_cast<int64_t> (wait)) };
    return _booked.time;
}

bool Consumer::push (Budget& budget, Timestamp now) {
    _nextTry = INT64_MAX;
    while (canPush ()) {
        if (budget.isUsedUp ()) {
            return true;
        }
        const Next next = findNext (now);
        if (next.state == Next::State::Searching) {
            budget.messages = 0;
            return true;
        }
        if (next.state != Next::State::Found || hasToWait (*next.message, now)) {
            break;
        }
        const std::string& target = _config.deliverSubject;
        StoredMessage message     = *next.message;
        const size_t size         = prepare (next, message);
        if (const Timestamp start = book (message.sequence, size, now); start > now) {
            _nextTry = start;
            break;
        }
        const auto reader = _output.findReader (target);
        if (reader == ConsumerOutput::Reader::Slow) {
            _nextTry = after (now, 2 * MILLISECOND);
            break;
        }
        if (reader == ConsumerOutput::Reader::None ||
        !_output.deliver (target, message, _reply)) {
            // They may not get it, or are just going away.
            _nextTry = after (now, 100 * MILLISECOND);
            break;
        }
        _booked = {};
        budget.use (size);
        noteDelivery (next, now);
        notePush (size, now);
    }
    return false;
}

void Consumer::notePush (size_t size, Timestamp now) {
    if (_config.heartbeat > 0) {
        _nextHeartbeat = after (now, _config.heartbeat);
    }
    if (_window == 0) {
        return;
    }
    const bool isConfirming = _config.ack == ConsumerConfig::AckPolicy::FlowControl;
    if (isConfirming && _config.heartbeat > SECOND) {
        _nextFlowControl = after (now, SECOND);
    }
    _unconfirmed += size;
    if (!_flowReply.empty ()) {
        // One answer must be enough to go on.
        _flowBytes += _unconfirmed - _flowBytes >= _window ? size : 0;
    } else if (_unconfirmed > _window / 2 || (isConfirming && isFull ())) {
        sendFlowControl ();
    }
}

void Consumer::sendFlowControl () {
    _flowReply = fmt::format ("$JS.FC.{}.{}.{}", _stream, _name, randomText (4));
    _flowBytes = _unconfirmed;
    _output.sendStatus (_config.deliverSubject,
    "NATS/1.0 100 FlowControl Request\r\n\r\n", _flowReply);
}

void Consumer::answerFlowControl (std::string_view subject, std::string_view headers, Timestamp now) {
    // Only the last one counts.
    if (_flowReply.empty () || subject != _flowReply) {
        return;
    }
    _window = std::min (_window * 2, MAX_WINDOW);
    _unconfirmed -= std::min (_unconfirmed, _flowBytes);
    _flowReply.clear ();
    _flowBytes = 0;
    if (_config.ack == ConsumerConfig::AckPolicy::FlowControl) {
        // The last message that the client has.
        const uint64_t sequence = parseNumber (findHeader (headers, "Nats-Last-Stream"));
        const uint64_t delivery =
        parseNumber (findHeader (headers, "Nats-Last-Consumer"));
        if (sequence > 0 && sequence < UINT64_MAX && delivery < UINT64_MAX) {
            confirm (sequence, delivery, now);
        }
    }
}

void Consumer::wakeListener (Timestamp now) {
    const bool canAsk = _isActive && _flowReply.empty () &&
    !_pending.empty () && _config.ack == ConsumerConfig::AckPolicy::FlowControl;
    if (now >= _nextFlowControl) {
        _nextFlowControl = INT64_MAX;
        if (canAsk) {
            sendFlowControl ();
            // Only after that time, it looks as if nobody answers.
            _nextHeartbeat = after (now, _config.heartbeat);
        }
    }
    if (now >= _nextHeartbeat) {
        _nextHeartbeat = after (now, _config.heartbeat);
        if (_isActive) {
            // Clients answer this as well, so that a lost one does no harm.
            sendHeartbeat (_config.deliverSubject,
            _flowReply.empty () ? "" : "Nats-Consumer-Stalled: " + _flowReply + "\r\n");
            if (canAsk && _flowReply.empty ()) {
                sendFlowControl ();
            }
        }
    }
}

// Confirmations.

int64_t Consumer::waitFor (uint64_t sequence) const {
    if (_config.ack == ConsumerConfig::AckPolicy::FlowControl) {
        return LONGEST;
    }
    const int64_t wait = _config.backoff.empty () ?
    _config.ackWait :
    _config
    .backoff[std::min<uint64_t> (repetitionsOf (sequence), _config.backoff.size () - 1)];
    return std::min (wait, LONGEST);
}

void Consumer::redeliver (AllPending::value_type& entry) {
    auto& [sequence, pending] = entry;
    if (pending.queuedAt == 0) {
        pending.queuedAt = ++_lastPlace;
        _redeliveries.emplace_hint (_redeliveries.end (), pending.queuedAt, sequence);
    }
}

void Consumer::unqueue (Pending& pending) {
    if (pending.queuedAt > 0) {
        _redeliveries.erase (std::exchange (pending.queuedAt, 0));
    }
}

void Consumer::removePending (AllPending::iterator entry) {
    const auto [sequence, pending] = *entry;
    touch (sequence);
    unqueue (entry->second);
    _pending.erase (entry);
    _repetitions.erase (sequence);
    if (_pending.empty ()) {
        _floor = _delivered;
    } else if (pending.delivery == _floor.consumer + 1) {
        _floor = { pending.delivery, sequence };
        if (const auto next = _pending.upper_bound (sequence); next != _pending.end ()) {
            _floor = { next->second.delivery - 1, next->first - 1 };
        }
    }
}

// It was sent too often.
void Consumer::giveUp (AllPending::iterator entry, uint64_t deliveries) {
    const uint64_t sequence = entry->first;
    removePending (entry);
    // Still counts as one that was sent again.
    _repetitions[sequence] = deliveries;
    sendEvent ("MAX_DELIVERIES", "max_deliver",
    { { "stream_seq", sequence }, { "deliveries", deliveries } });
}

void Consumer::expireAcks (Timestamp now, bool isForAll) {
    if (_pending.empty ()) {
        _nextRedelivery = INT64_MAX;
        return;
    }
    int64_t next = LONGEST;
    // Since when their time is over, and which ones.
    std::vector<std::pair<Timestamp, uint64_t>> expired;
    for (const auto& [sequence, pending] : _pending) {
        const int64_t wait = waitFor (sequence), waited = now - pending.time;
        if (waited < wait && !isForAll) {
            next = std::min (next, wait - waited);
        } else if (pending.queuedAt == 0) {
            expired.emplace_back (after (pending.time, wait), sequence);
        }
    }
    std::ranges::sort (expired);
    std::optional<int64_t> shift;
    for (const auto& [end, sequence] : expired) {
        const auto entry          = _pending.find (sequence);
        const uint64_t deliveries = repetitionsOf (sequence) + 1;
        if (_config.maxDeliver > 0 &&
        deliveries >= static_cast<uint64_t> (_config.maxDeliver)) {
            giveUp (entry, deliveries);
            continue;
        }
        // Not for files: after a restart, their time is still over.
        redeliver (*entry);
        // Keeps the order, in case that nobody asks for them until then.
        shift = shift.value_or (now - entry->second.time);
        entry->second.time += *shift;
        next = std::min (next, waitFor (sequence));
    }
    // With many messages this takes long, so it must not happen all the time.
    const auto pause = static_cast<int64_t> (_pending.size ()) * 1000;
    _nextRedelivery  = _pending.empty () ?
     INT64_MAX :
     after (now, std::max (after (next, MILLISECOND), pause));
}

void Consumer::sample (uint64_t sequence, uint64_t delivery, uint64_t deliveries, Timestamp now) const {
    const int percent = _config.samplePercent ();
    if (percent == 0 || _config.ack != ConsumerConfig::AckPolicy::Explicit) {
        return;
    }
    const auto entry = _pending.find (sequence);
    if (entry == _pending.end () || (percent < 100 && randomPercent () >= percent)) {
        return;
    }
    sendFields (fmt::format ("$JS.EVENT.METRIC.CONSUMER.ACK.{}.{}", _stream, _name),
    "metric.v1.consumer_ack",
    { { "consumer_seq", delivery }, { "stream_seq", sequence }, { "deliveries", deliveries },
    { "ack_time", std::max<int64_t> (0, now - entry->second.time) } });
}

bool Consumer::confirm (uint64_t sequence, uint64_t delivery, Timestamp now) {
    // Was not sent yet.
    if (sequence >= _next && !_pending.contains (sequence)) {
        return false;
    }
    if (_config.ack == ConsumerConfig::AckPolicy::Explicit) {
        // Otherwise a message could be removed that this has nothing to do with.
        if (isOpen (sequence)) {
            if (const auto entry = _pending.find (sequence); entry != _pending.end ()) {
                removePending (entry);
            }
            _repetitions.erase (sequence);
            touch (sequence);
            letGo (sequence);
        }
        _lastAck = now;
        return true;
    }
    // Everything up to this one.
    if (delivery <= _floor.consumer || sequence <= _floor.stream) {
        return true;
    }
    if (const auto entry = _pending.find (sequence); entry != _pending.end ()) {
        delivery = entry->second.delivery;
    }
    const auto end = _pending.upper_bound (sequence);
    for (auto it = _pending.begin (); it != end; it = _pending.erase (it)) {
        unqueue (it->second);
        _repetitions.erase (it->first);
        touch (it->first);
        letGo (it->first);
    }
    if (_isReleasing) {
        // Also those that were sent too often. Otherwise they would stay forever.
        std::erase_if (_repetitions, [this, sequence] (const auto& entry) {
            const bool isConfirmed = entry.first <= sequence;
            if (isConfirmed) {
                letGo (entry.first);
            }
            return isConfirmed;
        });
    }
    _hasChanged = true;
    _floor      = _pending.empty () ?
         _delivered :
         Position{ std::min (delivery, _pending.begin ()->second.delivery - 1), sequence };
    _lastAck    = now;
    return true;
}

void Consumer::refuse (uint64_t sequence,
uint64_t delivery,
uint64_t deliveries,
std::string_view arguments,
Timestamp now) {
    const auto entry = _pending.find (sequence);
    if (delivery <= _floor.consumer || delivery > _delivered.consumer + 1 ||
    entry == _pending.end ()) {
        return;
    }
    sendEvent ("MSG_NAKED", "nak",
    { { "consumer_seq", delivery }, { "stream_seq", sequence }, { "deliveries", deliveries } });
    arguments = trim (arguments);
    std::optional<int64_t> delay;
    if (arguments.starts_with ('{')) {
        try {
            const auto json = parseRequest (arguments);
            JsonObject fields (json, "");
            int64_t value = 0;
            fields.read ("delay", value);
            delay = value;
        } catch (const JetStreamError&) {
            // Then it is sent again at once, like in nats-server.
        }
    } else {
        delay = parseDuration (arguments);
    }
    touch (sequence);
    if (!delay) {
        redeliver (*entry);
        return;
    }
    Pending& pending = entry->second;
    unqueue (pending);
    pending.time = now - std::min (_config.ackWait, LONGEST) +
    std::clamp<int64_t> (*delay, 0, LONGEST);
    _nextRedelivery = std::min (_nextRedelivery, after (now, 10 * MILLISECOND));
}

void Consumer::terminate (uint64_t sequence, uint64_t delivery, uint64_t deliveries, std::string_view reason) {
    nlohmann::json fields{ { "consumer_seq", delivery },
        { "stream_seq", sequence }, { "deliveries", deliveries } };
    if (!reason.empty ()) {
        fields["reason"] = reason;
    }
    sendEvent ("MSG_TERMINATED", "terminated", std::move (fields));
}

bool Consumer::acknowledge (std::string_view subject,
std::string_view reply,
std::string_view content,
Timestamp now) {
    if (_config.ack == ConsumerConfig::AckPolicy::None ||
    _config.ack == ConsumerConfig::AckPolicy::FlowControl ||
    !subject.starts_with (_ackPrefix)) {
        return false;
    }
    // Deliveries, sequence, delivery, time, unread.
    const auto numbers = splitTokens (subject.substr (_ackPrefix.size ()));
    if (numbers.size () != 5) {
        return false;
    }
    const uint64_t deliveries = parseNumber (numbers[0]);
    const uint64_t sequence   = parseNumber (numbers[1]);
    const uint64_t delivery   = parseNumber (numbers[2]);
    _lastActivity             = now;

    constexpr std::string_view NAK = "-NAK", NEXT = "+NXT", TERM = "+TERM";
    bool hasAnswer = sequence > 0;
    if (content.empty () || content == "+ACK" || content == "+OK") {
        sample (sequence, delivery, deliveries, now);
        hasAnswer = confirm (sequence, delivery, now);
    } else if (content.starts_with (NEXT)) {
        sample (sequence, delivery, deliveries, now);
        confirm (sequence, delivery, now);
        pull (reply, content.substr (NEXT.size ()), now);
        hasAnswer = false;
    } else if (content.starts_with (NAK)) {
        refuse (sequence, delivery, deliveries, content.substr (NAK.size ()), now);
    } else if (content == "+WPI") {
        if (const auto entry = _pending.find (sequence); entry != _pending.end ()) {
            entry->second.time = now;
            touch (sequence);
        }
    } else if (content.starts_with (TERM)) {
        hasAnswer = confirm (sequence, delivery, now);
        terminate (sequence, delivery, deliveries, trim (content.substr (TERM.size ())));
    }
    return hasAnswer && !reply.empty ();
}

// Changes of the stream.

bool Consumer::isUnread (uint64_t sequence) const {
    return _isLastPerSubject ? sequence >= _searched ||
    std::binary_search (_matches.begin () + static_cast<ptrdiff_t> (_nextMatch),
    _matches.end (), sequence) :
                               sequence >= _next;
}

void Consumer::countRemoved (std::span<const uint64_t> sequences, bool isSorted) {
    if (isSorted && !_isLastPerSubject) {
        _unread -= sequences.end () - std::ranges::lower_bound (sequences, _next);
        return;
    }
    for (const uint64_t sequence : sequences) {
        countRemoved (sequence);
    }
}

bool Consumer::noteRemoved (std::span<const uint64_t> sequences, bool isSorted) {
    if (_repetitions.empty () &&
    (_pending.empty () ||
    (isSorted &&
    (sequences.back () < _pending.begin ()->first ||
    sequences.front () > _pending.rbegin ()->first)))) {
        return false;
    }
    const size_t before = _removed.size ();
    std::ranges::copy_if (sequences, std::back_inserter (_removed), [this] (uint64_t sequence) {
        return _pending.contains (sequence) || _repetitions.contains (sequence);
    });
    // They can come back until the next flush.
    return _removed.size () > before;
}

void Consumer::dropRemoved (Timestamp now) {
    for (const uint64_t sequence : std::exchange (_removed, {})) {
        if (_store.contains (sequence)) {
            continue;
        }
        const auto entry = _pending.find (sequence);
        if (entry == _pending.end ()) {
            _repetitions.erase (sequence);
            touch (sequence);
            continue;
        }
        const uint64_t delivery = entry->second.delivery;
        // Like in nats-server, one less than it was when it was sent again.
        const uint64_t deliveries = std::max<uint64_t> (1, repetitionsOf (sequence));
        removePending (entry);
        _lastAck = now;
        terminate (sequence, delivery, deliveries, DELETED_MESSAGE);
    }
}

void Consumer::notePurged (std::string_view filter, Timestamp now) {
    const auto state     = _store.state ();
    const auto& mine     = _filter.subjects ();
    const auto isCovered = [filter] (const std::string& subject) {
        return isCoveredBy (subject, filter);
    };
    const bool isAll = filter.empty () || filter == ">" ||
    (!mine.empty () && std::ranges::all_of (mine, isCovered));
    const bool isAffected = isAll || _filter.isEverything () ||
    std::ranges::any_of (mine, [filter] (const std::string& subject) {
        return intersect (subject, filter).has_value ();
    });
    if (isAffected) {
        uint64_t first = state.firstSequence;
        if (isAll && !filter.empty ()) {
            const uint64_t match = _store.findFirstSequence (filter);
            first                = match > 0 ? match : state.lastSequence + 1;
        }
        // A stream that was never used starts at 0.
        first             = std::max<uint64_t> (first, 1);
        _next             = std::max (_next, first);
        _delivered.stream = std::max (_delivered.stream, first - 1);
        // Messages from before the last change of the filter can still be there.
        const auto left = std::ranges::find_if (_pending,
        [this] (const auto& entry) { return _store.contains (entry.first); });
        if (left != _pending.end ()) {
            first = std::min (first, left->first);
        }
        _floor.stream = std::max (_floor.stream, first - 1);
    }
    // Here the filters say nothing, for the same reason. What is gone would
    // count as sent until its time is over.
    const size_t before = _pending.size ();
    for (auto it = _pending.begin (); it != _pending.end ();) {
        const auto entry = it++;
        if (_store.contains (entry->first)) {
            continue;
        }
        if (entry->first <= _floor.stream) {
            _floor.consumer = std::max (_floor.consumer, entry->second.delivery);
        }
        removePending (entry);
    }
    if (_pending.size () != before) {
        _lastAck = now;
    }
    if (isAffected && _pending.empty ()) {
        for (const auto& [sequence, count] : std::exchange (_repetitions, {})) {
            touch (sequence);
        }
        _floor = _delivered;
    }
    _hasChanged = true;
    recount ();
}

// Time.

void Consumer::restartActivityCheck (Timestamp now) {
    // Not at once, because the client can be a bit late.
    _nextActivityCheck = _config.inactiveThreshold > 0 ?
    after (now, after (_config.inactiveThreshold, 100 * MILLISECOND)) :
    INT64_MAX;
}

Timestamp Consumer::nextWake () const {
    return std::min ({ _requests.empty () ? INT64_MAX : _nextExpiry,
    _nextRedelivery, _nextReplay, _nextTry, _nextActivityCheck, _nextHeartbeat,
    _nextFlowControl, _pauseEnd, _pinEnd });
}

void Consumer::wake (Timestamp now) {
    dropRemoved (now);
    if (now >= _nextRedelivery) {
        expireAcks (now);
    }
    if (now >= _nextReplay) {
        _nextReplay = INT64_MAX;
    }
    if (now >= _nextTry) {
        _nextTry = INT64_MAX;
    }
    if (now >= _pauseEnd) {
        _pauseEnd = INT64_MAX;
        sendPauseEvent (now);
    }
    if (now >= _pinEnd) {
        unpin (_pinGroup, "timeout");
    }
    checkRequests (false, now);
    wakeListener (now);
    if (now < _nextActivityCheck) {
        return;
    }
    if (!_requests.empty ()) {
        // Some may be from clients that are gone.
        _nextExpiry = now;
        checkRequests (false, now);
    }
    if (!_requests.empty ()) {
        restartActivityCheck (now);
        return;
    }
    // The news that somebody listens can still be on its way.
    checkListener (now);
    if (_isActive) {
        return;
    }
    // While somebody can work on a message, the consumer is in use.
    Timestamp last = _lastActivity;
    if (!_config.isPush ()) {
        for (const auto& [sequence, pending] : _pending) {
            last = std::max (last, after (pending.time, waitFor (sequence)));
        }
    }
    restartActivityCheck (last);
    _isInactive = now >= _nextActivityCheck;
}

void Consumer::close (std::string_view status) {
    for (const auto& request : _requests) {
        _output.sendStatus (request.reply, fmt::format ("NATS/1.0 {}\r\n\r\n", status));
    }
    _requests.clear ();
    _noWaits = 0;
}

void Consumer::sendFields (const std::string& subject,
const std::string& type,
nlohmann::json fields) const {
    if (_output.findReader (subject) == ConsumerOutput::Reader::None) {
        return;
    }
    fields["stream"]   = _stream;
    fields["consumer"] = _name;
    _output.sendEvent (subject, type, std::move (fields));
}

void Consumer::sendEvent (const char* kind, const char* type, nlohmann::json fields) const {
    sendFields (fmt::format ("$JS.EVENT.ADVISORY.CONSUMER.{}.{}.{}", kind, _stream, _name),
    std::string ("advisory.v1.") + type, std::move (fields));
}

void Consumer::sendActionEvent (const char* kind, const char* action) const {
    sendEvent (kind, "consumer_action", { { "action", action } });
}

void Consumer::sendPauseEvent (Timestamp now) const {
    sendEvent ("PAUSE", "consumer_pause",
    { { "paused", _config.isPaused (now) },
    { "pause_until", _config.pauseUntil ? formatTime (*_config.pauseUntil) : NO_TIME } });
}

void Consumer::sendGroupEvent (const char* kind, const char* type, nlohmann::json fields) const {
    fields["account"] = _output.accountName ();
    sendEvent (kind, type, std::move (fields));
}

nlohmann::json Consumer::info (bool serverMetadata, Timestamp now) {
    checkListener (now);
    if (!_requests.empty ()) {
        // Without those of clients that are gone.
        _nextExpiry = now;
        checkRequests (false, now);
    }
    const auto toPosition = [] (const Position& position, const auto& last) {
        nlohmann::json j{ { "consumer_seq", position.consumer },
            { "stream_seq", position.stream } };
        if (last) {
            j["last_active"] = formatTime (*last);
        }
        return j;
    };
    Position delivered = _delivered;
    if (delivered.consumer == 0 && delivered.stream == 0) {
        // Shows how far it has looked, like nats-server.
        delivered.stream = _next - 1;
    }
    nlohmann::json result{
        { "stream_name", _stream },
        { "name", _name },
        { "created", formatTime (_created) },
        { "config", toJson (_config, serverMetadata) },
        { "delivered", toPosition (delivered, _lastDelivery) },
        { "ack_floor", toPosition (_floor, _lastAck) },
        { "num_ack_pending", _pending.size () },
        // Not those that were sent only once.
        { "num_redelivered", _config.maxDeliver == 1 ? 0 : _repetitions.size () },
        { "num_waiting", _requests.size () },
        { "num_pending", std::max<int64_t> (0, _unread) },
        { "ts", formatTime (now) },
    };
    if (_isActive) {
        result["push_bound"] = true;
    }
    if (_config.isPaused (now)) {
        result["paused"]          = true;
        result["pause_remaining"] = *_config.pauseUntil - now;
    }
    if (!_config.priorityGroups.empty ()) {
        // Like nats-server, always the first one: there is only one pinned
        // client for all of them.
        nlohmann::json group{ { "group", _config.priorityGroups.front () },
            { "pinned_ts", _pinId.empty () ? NO_TIME : formatTime (_pinTime) } };
        if (!_pinId.empty ()) {
            group["pinned_client_id"] = _pinId;
        }
        result["priority_groups"] = { std::move (group) };
    }
    return result;
}

} // namespace stanxx
