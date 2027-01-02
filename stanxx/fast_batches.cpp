#include "fast_batches.h"
#include "message_headers.h"
#include <algorithm>
#include <charconv>
#include <fmt/format.h>
#include <limits>

namespace stanxx {

namespace {

template <typename T> std::optional<T> parse (std::string_view text) {
    T result{};
    const char* const end    = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return error == std::errc () && stop == end ? std::optional (result) : std::nullopt;
}

// Ids can have any bytes.
std::string toText (const nlohmann::json& j) {
    return j.dump (-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

// The most messages for one confirmation, like in nats-server.
constexpr uint16_t MAX_STEP = 500;

JetStreamError tooMany () {
    return { 429, 10211, "batch publish too many inflight" };
}

} // namespace

std::optional<std::string> findFastReply (std::string_view reply, std::string_view headers) {
    if (reply.ends_with (FAST_BATCH)) {
        return std::string (reply);
    }
    if (!reply.starts_with ("_R_.") || !headers.contains (FAST_BATCH)) {
        return std::nullopt;
    }
    const auto info =
    nlohmann::json::parse (findHeader (headers, "Nats-Request-Info"), nullptr, false);
    const auto it = info.is_object () ? info.find ("reply") : info.end ();
    if (it == info.end () || !it->is_string () ||
    !it->get<std::string> ().ends_with (FAST_BATCH)) {
        return std::nullopt;
    }
    return it->get<std::string> ();
}

std::optional<FastMessage> FastMessage::read (std::string_view reply) {
    if (!reply.ends_with (FAST_BATCH)) {
        return std::nullopt;
    }
    std::string_view rest = reply.substr (0, reply.size () - FAST_BATCH.size ());
    bool isComplete = true;
    // From the end, because nobody knows how long the prefix is.
    const auto take = [&rest, &isComplete] {
        const size_t dot = rest.rfind ('.');
        if (dot == std::string_view::npos) {
            isComplete = false;
            return std::string_view{};
        }
        const auto result = rest.substr (dot + 1);
        rest              = rest.substr (0, dot);
        return result;
    };
    const auto operation = parse<uint64_t> (take ());
    const auto sequence  = parse<uint64_t> (take ());
    const auto gaps      = take ();
    const auto flow      = parse<uint64_t> (take ());
    const auto id        = take ();
    if (!isComplete || !operation ||
    *operation > static_cast<uint64_t> (Operation::Ping) || sequence.value_or (0) == 0 ||
    *sequence == UINT64_MAX || (gaps != "ok" && gaps != "fail")) {
        return std::nullopt;
    }
    constexpr uint64_t DEFAULT_FLOW = 10;
    const auto max = static_cast<uint64_t> (std::numeric_limits<uint16_t>::max ());
    const FastMessage result{ id, *sequence,
        static_cast<uint16_t> (std::min (flow.value_or (0) == 0 ? DEFAULT_FLOW : *flow, max)),
        gaps == "ok", static_cast<Operation> (*operation) };
    const bool isFirst = *sequence == 1;
    if ((result.operation == Operation::Start && !isFirst) ||
    (isFirst && (result.operation == Operation::Append || result.operation == Operation::End))) {
        return std::nullopt;
    }
    return result;
}

FastBatches::Handle FastBatches::open (const FastMessage& message, Timestamp now) {
    constexpr size_t MAX_ID = 64;
    if (message.id.size () > MAX_ID) {
        throw JetStreamError (400, 10207, "batch publish ID is invalid");
    }
    auto it = _batches.find (message.id);
    if (it == _batches.end ()) {
        if (message.sequence != 1 || message.operation == FastMessage::Operation::Ping) {
            throw JetStreamError (400, 10208, "batch publish ID unknown");
        }
        if (_batches.size () >= _shared->limits.maxFastPerStream) {
            throw tooMany ();
        }
        if (_shared->openFast++ >= _shared->limits.maxFastTotal) {
            _shared->openFast--;
            throw tooMany ();
        }
        auto batch        = std::make_shared<Batch> (std::string (message.id));
        batch->allowsGaps = message.allowsGaps;
        batch->maxStep    = message.flow;
        // Others are there as well, so it has to start slowly.
        batch->step = _batches.empty () ? std::min (MAX_STEP, message.flow) : 1;
        it          = _batches.emplace (message.id, std::move (batch)).first;
        _oldest     = std::min (_oldest, now);
    }
    it->second->time = now;
    return it->second;
}

// The same steps as in nats-server, so that clients see the same.
bool FastBatches::accept (const Handle& handle,
const FastMessage& message,
std::string_view reply,
bool isQuiet) {
    Batch& batch = *handle;
    State& state = batch.state;
    const auto reportGap = [this, &batch, reply] (uint64_t expected, uint64_t sequence) {
        answer (batch, reply,
        fmt::format (R"({{"type":"gap","last_seq":{},"seq":{}}})", expected, sequence));
    };
    if (message.operation == FastMessage::Operation::Ping) {
        if (message.sequence > state.last) {
            reportGap (state.last + 1, message.sequence + 1);
            if (!batch.allowsGaps) {
                finish (handle, reply);
                return false;
            }
            state.last = message.sequence;
            if (confirmIfDue (batch, reply)) {
                return false;
            }
        }
        confirm (batch, reply);
        return false;
    }
    if (message.sequence != state.last + 1) {
        reportGap (state.last + 1, message.sequence);
        if (!batch.allowsGaps || message.sequence <= state.last) {
            finish (handle, reply);
            return false;
        }
        state.last = message.sequence - 1;
    }
    if (message.operation == FastMessage::Operation::End) {
        finish (handle, reply);
        return false;
    }
    state.last++;
    if (message.sequence == 1 && !message.isLast () && !isQuiet) {
        // Nothing is stored yet, so this is always true.
        _answers.push_back ({ std::string (reply),
        fmt::format (R"({{"type":"ack","seq":0,"msgs":{}}})", batch.step) });
    }
    return true;
}

void FastBatches::stored (const Handle& batch,
const FastMessage& message,
std::string_view reply,
uint64_t sequence) {
    batch->state.stored = sequence;
    noteChange (batch, reply);
    if (message.isLast ()) {
        finish (batch, reply);
    } else {
        confirmIfDue (*batch, reply);
    }
}

void FastBatches::duplicate (const Handle& batch,
const FastMessage& message,
std::string_view reply,
uint64_t sequence) {
    // The first try can be as new as the other messages.
    noteChange (batch, reply);
    if (message.isLast () && !message.allowsGaps && batch->state.last == 1) {
        answer (*batch, reply,
        describeResult (*batch, { .last = 1, .stored = sequence }, ",\"duplicate\": true"));
        close (batch);
        return;
    }
    confirmIfDue (*batch, reply);
    if (message.isLast ()) {
        finish (batch, reply);
    }
}

void FastBatches::failed (const Handle& batch,
const FastMessage& message,
std::string_view reply,
const JetStreamError& error) {
    State& state = batch->state;
    if (!message.allowsGaps && state.last == 1) {
        sendFailure (*batch, reply, error);
        close (batch);
        return;
    }
    sendError (*batch, reply, message.sequence, error);
    if (!message.allowsGaps || message.isLast ()) {
        state.last--;
        finish (batch, reply);
    }
}

void FastBatches::keep () {
    for (const Handle& batch : _changed) {
        batch->flushed = batch->state;
        batch->hasNews = false;
    }
    _changed.clear ();
}

void FastBatches::takeBack (const JetStreamError& error) {
    std::erase_if (
    _answers, [] (const Answer& answer) { return answer.needsFlush; });
    for (const Handle& batch : std::exchange (_changed, {})) {
        batch->hasNews = false;
        if (!batch->allowsGaps && batch->flushed.last == 0) {
            sendFailure (*batch, batch->reply, error);
            close (batch);
            continue;
        }
        sendError (*batch, batch->reply, batch->flushed.last + 1, error);
        if (batch->allowsGaps && !batch->hasEnded) {
            batch->state.stored = batch->flushed.stored;
            batch->flushed      = batch->state;
            confirm (*batch, batch->reply);
        } else {
            batch->state = batch->flushed;
            finish (batch, batch->reply);
        }
    }
}

void FastBatches::close (const Handle& batch) {
    if (!std::exchange (batch->hasEnded, true)) {
        _shared->openFast--;
        _batches.erase (batch->id);
    }
}

void FastBatches::clear () {
    while (!_batches.empty ()) {
        close (Handle (_batches.begin ()->second));
    }
}

void FastBatches::expire (Timestamp now) {
    if (nextExpiry () > now) {
        return;
    }
    _oldest = INT64_MAX;
    std::vector<Handle> old;
    for (const auto& [id, batch] : _batches) {
        if (after (batch->time, _shared->limits.timeout) <= now) {
            old.push_back (batch);
        } else {
            _oldest = std::min (_oldest, batch->time);
        }
    }
    for (const Handle& batch : old) {
        close (batch);
    }
}

Timestamp FastBatches::nextExpiry () const {
    return _batches.empty () ? INT64_MAX : after (_oldest, _shared->limits.timeout);
}

void FastBatches::answer (const Batch& batch, std::string_view reply, std::string content) {
    _answers.push_back ({ std::string (reply), std::move (content), batch.hasNews });
}

void FastBatches::confirm (Batch& batch, std::string_view reply) {
    answer (batch, reply,
    fmt::format (R"({{"type":"ack","seq":{},"msgs":{}}})",
    batch.state.confirmed, batch.step));
}

// All batches of a stream share what may be on its way to it.
bool FastBatches::confirmIfDue (Batch& batch, std::string_view reply) {
    State& state        = batch.state;
    const uint64_t news = state.last - state.confirmed;
    if (news < batch.step) {
        return false;
    }
    state.confirmed += news / batch.step * batch.step;
    const auto share = static_cast<uint16_t> (std::min<size_t> (
    std::max<size_t> (1, MAX_STEP / _batches.size ()), batch.maxStep));
    if (batch.step < share) {
        batch.step = static_cast<uint16_t> (std::min<uint32_t> (2 * batch.step, share));
    } else {
        batch.step = std::max<uint16_t> (batch.step / 2, share);
    }
    confirm (batch, reply);
    return true;
}

void FastBatches::sendError (const Batch& batch,
std::string_view reply,
uint64_t sequence,
const JetStreamError& error) {
    answer (batch, reply,
    fmt::format (R"({{"type":"err","seq":{},"error":{}}})", sequence, toText (error)));
}

// The same as for a message without a batch.
void FastBatches::sendFailure (const Batch& batch,
std::string_view reply,
const JetStreamError& error) {
    answer (batch, reply,
    toText ({ { "error", error }, { "stream", _stream }, { "seq", 0 } }));
}

std::string
FastBatches::describeResult (const Batch& batch, const State& state, const char* more) const {
    return fmt::format (R"({{"stream":{},"seq":{}{},"batch":{},"count":{}}})",
    toText (_stream), state.stored, more, toText (batch.id), state.last);
}

void FastBatches::finish (const Handle& batch, std::string_view reply) {
    answer (*batch, reply, describeResult (*batch, batch->state));
    close (batch);
}

void FastBatches::noteChange (const Handle& batch, std::string_view reply) {
    if (_isSafeAtOnce) {
        return;
    }
    batch->reply = reply;
    if (!std::exchange (batch->hasNews, true)) {
        _changed.push_back (batch);
    }
}

} // namespace stanxx
