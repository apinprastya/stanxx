#include "direct_get.h"
#include "json_object.h"
#include "message_headers.h"
#include "stream_config.h"
#include <algorithm>
#include <fmt/format.h>
#include <optional>
#include <vector>

namespace stanxx {

namespace {

constexpr size_t MAX_SUBJECTS         = 1024;
constexpr std::string_view TOO_OLD    = "412 Required Api Level";
constexpr std::string_view EMPTY      = "408 Empty Request";
constexpr std::string_view BAD        = "408 Bad Request";
constexpr std::string_view MALFORMED  = "408 Malformed Request";
constexpr std::string_view NOT_FOUND  = "404 Message Not Found";
constexpr std::string_view NO_RESULTS = "404 No Results";
constexpr std::string_view TOO_MANY   = "413 Too Many Results";

struct Wanted {
    uint64_t sequence{};
    std::string lastFor{};
    std::string nextFor{};
    std::vector<std::string> multiple{};
    std::optional<Timestamp> since{};
    int64_t batch{};
    int64_t maxBytes{};
    uint64_t upToSequence{};
    std::optional<Timestamp> upToTime{};
    bool noHeaders{};
};

// Throws JetStreamError. Unknown fields do not matter here.
Wanted readRequest (std::string_view data) {
    const auto json = parseRequest (data);
    JsonObject fields (json, "JSApiMsgGetRequest");
    Wanted result;
    fields.read ("seq", result.sequence);
    fields.read ("last_by_subj", result.lastFor);
    fields.read ("next_by_subj", result.nextFor);
    fields.read ("multi_last", result.multiple);
    fields.read ("start_time", result.since);
    fields.read ("batch", result.batch);
    fields.read ("max_bytes", result.maxBytes);
    fields.read ("up_to_seq", result.upToSequence);
    fields.read ("up_to_time", result.upToTime);
    fields.read ("no_hdr", result.noHeaders);
    return result;
}

// The status of an error, or empty.
std::string_view check (const Wanted& wanted) {
    const bool hasSequence = wanted.sequence > 0, hasLast = !wanted.lastFor.empty (),
               hasNext = !wanted.nextFor.empty (), hasTime = wanted.since.has_value (),
               hasMultiple = !wanted.multiple.empty ();
    if (!hasSequence && !hasLast && !hasNext && !hasMultiple && !hasTime) {
        return EMPTY;
    }
    const bool isBad = (hasSequence && (hasLast || hasTime)) ||
    (hasLast && (hasTime || hasNext || hasMultiple || wanted.batch > 0)) ||
    (hasNext && hasMultiple) || (wanted.upToSequence > 0 && wanted.upToTime);
    return isBad ? BAD : "";
}

class Answer {
    public:
    Answer (std::string_view stream,
    const MessageStore& messages,
    const std::function<void (std::string_view, std::string_view)>& send)
    : _stream (stream), _messages (messages), _send (send) {
    }

    void sendStatus (std::string_view status) const {
        _send (fmt::format ("NATS/1.0 {}\r\n\r\n", status), "");
    }

    void sendOne (const Wanted& wanted, uint64_t start) const {
        const auto message = !wanted.nextFor.empty () ?
        _messages.findNext (wanted.nextFor, start) :
        start > 0 ? _messages.find (start) :
                    _messages.findLast (wanted.lastFor);
        if (!message) {
            sendStatus (NOT_FOUND);
        } else {
            _send (wanted.noHeaders ? "" : originOf (*message) + "\r\n", message->data);
        }
    }

    void sendBatch (const Wanted& wanted, uint64_t start, int64_t maxBytes) {
        uint64_t left = _messages.count (wanted.nextFor, start);
        int64_t sent = 0, bytes = 0;
        if (wanted.batch > 0) {
            _messages.visit (wanted.nextFor, start, [&] (const StoredMessage* message) {
                if (!message) {
                    return false;
                }
                // Like in nats-server, nobody counts without headers.
                left -= left > 0 && !wanted.noHeaders ? 1 : 0;
                sendPart (*message, left, wanted.noHeaders);
                bytes += sizeOf (*message);
                return bytes < maxBytes && ++sent < wanted.batch;
            });
            if (_last == 0) {
                sendStatus (NOT_FOUND);
                return;
            }
        }
        sendEnd (left);
    }

    void sendLastOfEach (const Wanted& wanted, int64_t maxBytes) {
        const auto state = _messages.state ();
        uint64_t end     = wanted.upToSequence;
        if (wanted.upToTime) {
            end = _messages.sequenceAt (*wanted.upToTime);
            if (end <= state.firstSequence) {
                sendStatus (NO_RESULTS);
                return;
            }
            end--;
        }
        end = end == 0 ? state.lastSequence : end;
        const auto found = _messages.findLastOfEach (wanted.multiple, end, MAX_SUBJECTS);
        if (!found || found->empty ()) {
            sendStatus (found ? NO_RESULTS : TOO_MANY);
            return;
        }
        uint64_t left = found->size ();
        int64_t sent = 0, bytes = 0;
        for (const uint64_t sequence : *found) {
            left--;
            if (sequence < wanted.sequence) {
                continue;
            }
            const auto message = _messages.find (sequence);
            if (!message) {
                sendStatus (NOT_FOUND);
                return;
            }
            // Always with headers: nats-server does not look at no_hdr here.
            sendPart (*message, left, false);
            bytes += sizeOf (*message);
            if (bytes >= maxBytes || (++sent >= wanted.batch && wanted.batch > 0)) {
                break;
            }
        }
        sendEnd (left, end);
    }

    private:
    const std::string_view _stream;
    const MessageStore& _messages;
    const std::function<void (std::string_view, std::string_view)>& _send;
    // The message sent before.
    uint64_t _last{};

    static int64_t sizeOf (const StoredMessage& message) {
        return static_cast<int64_t> (
        message.subject.size () + message.headers.size () + message.data.size ());
    }

    std::string originOf (const StoredMessage& message) const {
        return addOrigin (message.headers, _stream, message.subject,
        message.sequence, message.time);
    }

    void sendEnd (uint64_t left, uint64_t upTo = 0) const {
        std::string headers = "NATS/1.0 204 EOB\r\n";
        addProgress (headers, left);
        if (upTo > 0) {
            addHeader (headers, "Nats-UpTo-Sequence", upTo);
        }
        _send (headers + "\r\n", "");
    }

    void addProgress (std::string& headers, uint64_t left) const {
        addHeader (headers, "Nats-Num-Pending", left);
        addHeader (headers, "Nats-Last-Sequence", _last);
    }

    void sendPart (const StoredMessage& message, uint64_t left, bool noHeaders) {
        std::string headers;
        if (!noHeaders) {
            headers = originOf (message);
            addProgress (headers, left);
            headers += "\r\n";
        }
        _send (headers, message.data);
        _last = message.sequence;
    }
};

} // namespace

void answerDirectGet (const DirectGet& request,
std::string_view stream,
const MessageStore& messages,
int64_t maxBytes,
const std::function<void (std::string_view, std::string_view)>& send) {
    Answer answer (stream, messages, send);
    if (!supportsRequiredLevel (request.headers)) {
        answer.sendStatus (TOO_OLD);
        return;
    }
    const auto name = directGetStream (request.subject);
    const auto rest = request.subject.substr (DIRECT_GET.size () + name.size ());
    const auto lastFor = rest.substr (std::min<size_t> (rest.size (), 1));
    if (lastFor.empty () && request.data.empty ()) {
        answer.sendStatus (EMPTY);
        return;
    }
    Wanted wanted;
    try {
        if (!request.data.empty ()) {
            wanted = readRequest (request.data);
        }
    } catch (const JetStreamError&) {
        answer.sendStatus (MALFORMED);
        return;
    }
    if (!lastFor.empty ()) {
        // Then almost nothing else is allowed.
        if (wanted.sequence > 0 || !wanted.lastFor.empty () ||
        !wanted.nextFor.empty () || !wanted.multiple.empty () || wanted.batch != 0 ||
        wanted.since || wanted.upToSequence > 0 || wanted.upToTime) {
            answer.sendStatus (BAD);
            return;
        }
        wanted.lastFor = lastFor;
    }
    if (const auto status = check (wanted); !status.empty ()) {
        answer.sendStatus (status);
        return;
    }

    // Nobody can ask for more at once, because the stream does nothing else
    // meanwhile. The end says how much is left.
    const int64_t limit =
    wanted.maxBytes == 0 ? maxBytes : std::min (wanted.maxBytes, maxBytes);
    if (!wanted.multiple.empty ()) {
        answer.sendLastOfEach (wanted, limit);
        return;
    }
    const uint64_t start =
    wanted.since ? messages.sequenceAt (*wanted.since) : wanted.sequence;
    if (wanted.batch == 0) {
        answer.sendOne (wanted, start);
    } else {
        answer.sendBatch (wanted, start, limit);
    }
}

} // namespace stanxx
