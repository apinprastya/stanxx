#include "consumer_state.h"
#include "json_object.h"
#include "varint.h"
#include <algorithm>
#include <charconv>
#include <fmt/format.h>
#include <stdexcept>

namespace stanxx {

namespace {

uint64_t take (std::string_view& data) {
    const auto result = takeNumber (data);
    if (!result) {
        throw std::runtime_error ("the state of a consumer is not complete");
    }
    return *result;
}

// Numbers that follow each other are often close, so this writes only how much
// they grow.
class Growing {
    public:
    void append (std::string& out, uint64_t value) {
        appendNumber (out, value - _last);
        _last = value;
    }
    uint64_t take (std::string_view& data) {
        _last += stanxx::take (data);
        return _last;
    }

    private:
    uint64_t _last{};
};

// Only close, but not in order.
class Times {
    public:
    void append (std::string& out, Timestamp value) {
        appendSigned (out,
        static_cast<int64_t> (static_cast<uint64_t> (value) - static_cast<uint64_t> (_last)));
        _last = value;
    }
    Timestamp take (std::string_view& data) {
        _last = static_cast<int64_t> (static_cast<uint64_t> (_last) +
        static_cast<uint64_t> (toSigned (stanxx::take (data))));
        return _last;
    }

    private:
    Timestamp _last{};
};

void appendPositions (std::string& out, const ConsumerState& state) {
    for (const uint64_t number : { state.delivered.consumer, state.delivered.stream,
         state.floor.consumer, state.floor.stream, state.next, state.searched,
         // Together, because older files have only one number here.
         state.start << 1 | (state.isLastPerSubject ? 1 : 0) }) {
        appendNumber (out, number);
    }
}

void takePositions (std::string_view& data, ConsumerState& state) {
    for (uint64_t* number : { &state.delivered.consumer, &state.delivered.stream,
         &state.floor.consumer, &state.floor.stream, &state.next, &state.searched }) {
        *number = take (data);
    }
    const uint64_t number  = take (data);
    state.start            = number >> 1;
    state.isLastPerSubject = (number & 1) > 0;
}

// Clients can send any number in a backup.
constexpr uint64_t MAX_REPETITIONS = INT32_MAX;

} // namespace

void appendState (std::string& out, const ConsumerState& state) {
    appendPositions (out, state);
    appendSigned (out, state.created);
    appendNumber (out, state.replayEnd);
    appendNumber (out, state.filterStart);
    Growing matches, pending, repeated;
    Times times;
    appendNumber (out, state.matches.size ());
    for (const uint64_t sequence : state.matches) {
        matches.append (out, sequence);
    }
    appendNumber (out, state.pending.size ());
    for (const auto& [sequence, message] : state.pending) {
        pending.append (out, sequence);
        appendNumber (out, message.delivery);
        times.append (out, message.time);
        appendNumber (out, message.queuedAt);
    }
    appendNumber (out, state.repetitions.size ());
    for (const auto& [sequence, count] : state.repetitions) {
        repeated.append (out, sequence);
        appendNumber (out, count);
    }
}

ConsumerState takeState (std::string_view& data) {
    ConsumerState state;
    takePositions (data, state);
    state.created     = toSigned (take (data));
    state.replayEnd   = take (data);
    state.filterStart = take (data);
    Growing matches, pending, repeated;
    Times times;
    for (uint64_t left = take (data); left > 0; left--) {
        state.matches.push_back (matches.take (data));
    }
    for (uint64_t left = take (data); left > 0; left--) {
        const uint64_t sequence = pending.take (data);
        const uint64_t delivery = take (data);
        const Timestamp time    = times.take (data);
        state.pending.emplace_hint (state.pending.end (), sequence,
        ConsumerState::Pending{ delivery, time, take (data) });
    }
    for (uint64_t left = take (data); left > 0; left--) {
        const uint64_t sequence = repeated.take (data);
        state.repetitions.emplace_hint (state.repetitions.end (), sequence, take (data));
    }
    return state;
}

void appendChanges (std::string& out,
const ConsumerState& positions,
std::span<const MessageChange> changes) {
    appendPositions (out, positions);
    Growing sequences;
    Times times;
    appendNumber (out, changes.size ());
    for (const auto& change : changes) {
        sequences.append (out, change.sequence);
        appendNumber (out, change.repetitions << 1 | (change.pending ? 1 : 0));
        if (change.pending) {
            appendNumber (out, change.pending->delivery);
            times.append (out, change.pending->time);
            appendNumber (out, change.pending->queuedAt);
        }
    }
}

void applyChanges (std::string_view data, ConsumerState& state, std::vector<uint64_t>& released) {
    takePositions (data, state);
    Growing sequences;
    Times times;
    for (uint64_t left = take (data); left > 0; left--) {
        const uint64_t sequence = sequences.take (data);
        const uint64_t kind     = take (data);
        if (kind & 1) {
            const uint64_t delivery = take (data);
            const Timestamp time    = times.take (data);
            state.pending.insert_or_assign (
            sequence, ConsumerState::Pending{ delivery, time, take (data) });
        } else {
            state.pending.erase (sequence);
        }
        if (kind > 1) {
            state.repetitions.insert_or_assign (sequence, kind >> 1);
        } else {
            state.repetitions.erase (sequence);
        }
        if (kind == 0) {
            released.push_back (sequence);
        }
    }
}

bool fitToStream (ConsumerState& state, const ConsumerConfig& config, uint64_t lastSequence) {
    bool wasWrong    = false;
    const auto limit = [&wasWrong] (uint64_t& number, uint64_t max) {
        wasWrong = wasWrong || number > max;
        number   = std::min (number, max);
    };
    // It can also wait for messages that are still far away.
    uint64_t first = lastSequence + 1;
    if (state.delivered.consumer == 0) {
        const bool hasStart = config.deliver == ConsumerConfig::DeliverPolicy::ByStartSequence;
        // A reset is never to before that.
        first = std::max (
        { first, state.start, hasStart ? config.startSequence : uint64_t{ 0 } });
    }
    limit (state.next, first);
    limit (state.delivered.stream, first - 1);
    limit (state.floor.stream, first - 1);
    limit (state.replayEnd, lastSequence);
    limit (state.searched, first);
    limit (state.filterStart, first);
    state.searched         = std::max (state.searched, state.next);
    const auto removeAfter = [&wasWrong, lastSequence] (auto& messages) {
        const auto end = messages.upper_bound (lastSequence);
        wasWrong       = wasWrong || end != messages.end ();
        messages.erase (end, messages.end ());
    };
    removeAfter (state.pending);
    removeAfter (state.repetitions);
    // Some can be sent by now, because changes do not tell that.
    std::erase_if (state.matches, [&state, lastSequence] (uint64_t sequence) {
        return sequence < state.next || sequence > lastSequence;
    });
    if (state.pending.empty ()) {
        state.floor = state.delivered;
    }
    return wasWrong;
}

void requireStart (ConsumerState& state, const ConsumerConfig& config) {
    uint64_t start = config.deliver == ConsumerConfig::DeliverPolicy::ByStartSequence ?
    config.startSequence :
    0;
    if (state.delivered.consumer == 0) {
        start = std::max (start, state.start);
    }
    if (state.floor.stream + 1 >= start) {
        return;
    }
    ConsumerState result;
    result.created          = state.created;
    result.delivered.stream = result.floor.stream = start - 1;
    result.next = result.searched = result.start = start;
    // Like after a reset: it never had those before.
    result.filterStart = start;
    state              = std::move (result);
}

nlohmann::json toJson (const ConsumerState& state) {
    const auto position = [] (const ConsumerPosition& position) {
        return nlohmann::json{ { "consumer_seq", position.consumer },
            { "stream_seq", position.stream } };
    };
    nlohmann::json j{ { "delivered", position (state.delivered) },
        { "ack_floor", position (state.floor) } };
    for (const auto& [sequence, message] : state.pending) {
        j["pending"][std::to_string (sequence)] = { { "Sequence", message.delivery },
            { "Timestamp", message.time } };
    }
    for (const auto& [sequence, count] : state.repetitions) {
        j["redelivered"][std::to_string (sequence)] = count;
    }
    if (state.filterStart > 0) {
        // Only for this server, and others ignore it.
        j["stanxx_filter_start"] = state.filterStart;
    }
    if (state.start > 0) {
        j["stanxx_start"] = state.start;
    }
    return j;
}

namespace {

ConsumerPosition readPosition (JsonObject& fields, const char* name) {
    ConsumerPosition result;
    if (const auto* value = fields.take (name)) {
        JsonObject position (*value, "SequencePair");
        position.read ("consumer_seq", result.consumer);
        position.read ("stream_seq", result.stream);
    }
    return result;
}

// Calls read (sequence, value) for each field, whose name is a number.
template <typename Read>
void readMessages (JsonObject& fields, const char* name, Read&& read) {
    const auto* messages = fields.take (name);
    if (!messages) {
        return;
    }
    if (!messages->is_object ()) {
        throw JetStreamError::invalidJson (
        "can not unmarshal the value of " + std::string (name));
    }
    for (const auto& [key, value] : messages->items ()) {
        uint64_t sequence{};
        const char* end          = key.data () + key.size ();
        const auto [stop, error] = std::from_chars (key.data (), end, sequence);
        if (error != std::errc () || stop != end) {
            throw JetStreamError::invalidJson (
            "a name in " + std::string (name) + " is not a number");
        }
        read (sequence, value);
    }
}

} // namespace

ConsumerState readConsumerState (const nlohmann::json& json, Timestamp now) {
    JsonObject fields (json, "ConsumerState");
    ConsumerState state;
    state.created   = now;
    state.delivered = readPosition (fields, "delivered");
    state.floor     = readPosition (fields, "ack_floor");
    if (state.floor.consumer > state.delivered.consumer) {
        throw std::runtime_error ("bad ack floor for consumer");
    }
    if (state.floor.stream > state.delivered.stream) {
        throw std::runtime_error ("bad ack floor for stream");
    }
    // Counting would start again at 0 at some time.
    if (state.delivered.consumer > MAX_SEQUENCE || state.delivered.stream > MAX_SEQUENCE) {
        throw std::runtime_error ("the sequence numbers are too high");
    }
    readMessages (fields, "pending", [&state, now] (uint64_t sequence, const auto& value) {
        if (sequence <= state.floor.stream || sequence > state.delivered.stream) {
            throw std::runtime_error (
            fmt::format ("bad pending entry, sequence [{}] out of range", sequence));
        }
        ConsumerState::Pending message;
        JsonObject entry (value, "Pending");
        entry.read ("sequence", message.delivery);
        entry.read ("timestamp", message.time);
        if (message.delivery == 0 || message.delivery > state.delivered.consumer) {
            throw std::runtime_error (fmt::format (
            "bad pending entry, delivery [{}] out of range", message.delivery));
        }
        // Can be a bit in the future, for a message that was refused for some time.
        constexpr int64_t LONGEST = 4'000'000'000'000'000'000;
        message.time = std::clamp<Timestamp> (message.time, 0, after (now, LONGEST));
        state.pending.emplace (sequence, message);
    });
    readMessages (fields, "redelivered", [&state] (uint64_t sequence, const auto& value) {
        if (!value.is_number_unsigned ()) {
            throw JetStreamError::invalidJson (
            "can not unmarshal the value of redelivered");
        }
        // The others were never sent, so nothing would ever remove them.
        const bool wasSent = sequence > 0 && sequence <= state.delivered.stream;
        if (const auto count = value.template get<uint64_t> (); count > 0 && wasSent) {
            state.repetitions.emplace (sequence, std::min (count, MAX_REPETITIONS));
        }
    });
    fields.read ("stanxx_filter_start", state.filterStart);
    fields.read ("stanxx_start", state.start);
    if (state.start > MAX_SEQUENCE) {
        throw std::runtime_error ("the sequence numbers are too high");
    }
    state.next = state.searched = state.delivered.stream + 1;
    return state;
}

} // namespace stanxx
