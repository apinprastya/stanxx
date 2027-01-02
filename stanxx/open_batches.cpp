#include "open_batches.h"
#include "jetstream_error.h"
#include "message_headers.h"
#include "stream_config.h"
#include <algorithm>
#include <charconv>
#include <fmt/format.h>

namespace stanxx {

namespace {

constexpr std::string_view COMMIT = "Nats-Batch-Commit";

std::optional<uint64_t> readSequence (std::string_view headers) {
    const auto text = findHeader (headers, "Nats-Batch-Sequence");
    uint64_t result{};
    const char* const end    = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return !text.empty () && error == std::errc () && stop == end && result <= INT64_MAX ?
    std::optional (result) :
    std::nullopt;
}

JetStreamError incomplete () {
    return { 400, 10176, "atomic publish batch is incomplete" };
}
JetStreamError tooMany () {
    return { 429, 10210, "atomic publish too many inflight" };
}

} // namespace

// The checks are in the order of nats-server.
std::optional<std::vector<OpenBatches::Message>> OpenBatches::add (std::string_view id,
std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp now) {
    constexpr size_t MAX_ID = 64;
    if (id.size () > MAX_ID) {
        throw JetStreamError (400, 10179, "atomic publish batch ID is invalid");
    }
    const auto sequence = readSequence (headers);
    if (!sequence) {
        throw JetStreamError (400, 10175, "atomic publish sequence is missing");
    }
    const auto commit = findHeader (headers, COMMIT);
    // Also an empty one counts.
    const bool isLast = headers.contains (fmt::format ("\r\n{}:", COMMIT));
    // Only says that there are no more messages.
    const bool isEnd      = commit == "eob";
    const auto& limits    = _shared->limits;
    const bool isTooLarge = *sequence - (isEnd ? 1 : 0) > limits.maxMessages;
    const auto tooLarge   = [&limits] {
        return JetStreamError (400, 10199,
          fmt::format ("atomic publish batch is too large: {}", limits.maxMessages));
    };

    auto batch = _batches.find (id);
    if (batch == _batches.end ()) {
        if (*sequence != 1) {
            throw isTooLarge ? tooLarge () : incomplete ();
        }
        batch = open (id);
    }
    const auto abandon = [this, &batch] (const char* reason) {
        _abandoned.push_back ({ batch->first, reason });
        close (batch);
    };
    if (isLast && !isEnd && commit != "1") {
        close (batch);
        throw JetStreamError (400, 10200, "atomic publish batch commit is invalid");
    }
    if (!supportsRequiredLevel (headers)) {
        abandon ("unsupported");
        throw JetStreamError (412, 10185, "JetStream minimum api level required");
    }
    auto& [messages, size, time] = batch->second;
    if (*sequence != messages.size () + 1 || (*sequence == 1 && isEnd)) {
        abandon ("incomplete");
        throw incomplete ();
    }
    if (isTooLarge) {
        abandon ("large");
        throw tooLarge ();
    }
    if (isEnd) {
        std::string& last = messages.back ().headers;
        last.resize (last.size () - 2);
        addHeader (last, COMMIT, "1");
        last += "\r\n";
    } else {
        // About what it needs itself.
        const size_t more =
        sizeof (Message) + subject.size () + headers.size () + data.size ();
        if (_size + more > _shared->maxSize) {
            abandon ("large");
            throw tooMany ();
        }
        messages.push_back ({ std::string (subject),
        removeHeader (headers, "Nats-Required-Api-Level"), std::string (data) });
        size += more;
        _size += more;
    }
    time = now;
    if (!isLast) {
        return std::nullopt;
    }
    auto result = std::move (messages);
    close (batch);
    return result;
}

OpenBatches::Batches::iterator OpenBatches::open (std::string_view id) {
    if (_batches.size () >= _shared->limits.maxPerStream) {
        throw tooMany ();
    }
    if (_shared->open++ >= _shared->limits.maxTotal) {
        _shared->open--;
        throw tooMany ();
    }
    return _batches.emplace (id, Batch{}).first;
}

OpenBatches::Batches::iterator OpenBatches::close (Batches::iterator batch) {
    _shared->open--;
    _size -= batch->second.size;
    return _batches.erase (batch);
}

void OpenBatches::clear () {
    for (auto it = _batches.begin (); it != _batches.end ();) {
        it = close (it);
    }
}

void OpenBatches::expire (Timestamp now) {
    for (auto it = _batches.begin (); it != _batches.end ();) {
        if (after (it->second.time, _shared->limits.timeout) > now) {
            ++it;
            continue;
        }
        _abandoned.push_back ({ it->first, "timeout" });
        it = close (it);
    }
}

Timestamp OpenBatches::nextExpiry () const {
    Timestamp result = INT64_MAX;
    for (const auto& [id, batch] : _batches) {
        result = std::min (result, after (batch.time, _shared->limits.timeout));
    }
    return result;
}

} // namespace stanxx
