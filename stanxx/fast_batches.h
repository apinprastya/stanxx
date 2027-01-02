#pragma once

#include "jetstream_error.h"
#include "open_batches.h"
#include "subject.h"
#include "timestamp.h"
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace stanxx {

// Messages of fast batches say everything in their reply subject:
// <prefix>.<id>.<flow>.<ok or fail>.<number>.<operation>.$FI
inline constexpr std::string_view FAST_BATCH = ".$FI";

// The reply subject of a message in a fast batch, or null for others. Requests
// from other accounts have it only in their Nats-Request-Info header.
std::optional<std::string> findFastReply (std::string_view reply, std::string_view headers);

// Whether it is worth looking, because most messages are others.
inline bool canBeFast (std::string_view reply) {
    return reply.ends_with (FAST_BATCH) || reply.starts_with ("_R_.");
}

struct FastMessage {
    enum class Operation { Start, Append, Commit, End, Ping };

    std::string_view id;
    // From 1 on.
    uint64_t sequence;
    // For at most how many messages the client wants one confirmation.
    uint16_t flow;
    // Lost messages do not end the batch.
    bool allowsGaps;
    Operation operation;

    // Null when it is not valid.
    static std::optional<FastMessage> read (std::string_view reply);
    bool isLast () const {
        return operation == Operation::Commit || operation == Operation::End;
    }
};

// The fast batches of one stream. Their messages are stored one by one, and only
// some of them get an answer. It says how many are stored by then, and after how
// many the next one comes, so that publishers can not overrun the server.
class FastBatches {
    public:
    struct Answer {
        std::string reply;
        std::string content;
        // Not true any more when the last messages are lost.
        bool needsFlush{};
    };

    private:
    struct State {
        // Of the last message in the batch, and in the stream.
        uint64_t last{};
        uint64_t stored{};
        // The one that the last confirmation was for.
        uint64_t confirmed{};
    };
    struct Batch {
        const std::string id;
        State state{};
        // What is safe, and where to say so when the rest is not.
        State flushed{};
        std::string reply{};
        bool hasNews{};
        bool hasEnded{};
        bool allowsGaps{};
        // How many messages get one confirmation, and what the client wants.
        uint16_t step{};
        uint16_t maxStep{};
        Timestamp time{};
    };
    using Batches =
    std::unordered_map<std::string, std::shared_ptr<Batch>, SubjectHash, std::equal_to<>>;

    public:
    // With `isSafeAtOnce`, nobody needs to call keep ().
    FastBatches (std::shared_ptr<SharedBatches> shared, std::string stream, bool isSafeAtOnce)
    : _shared (std::move (shared)), _stream (std::move (stream)),
      _isSafeAtOnce (isSafeAtOnce) {
    }
    ~FastBatches () {
        clear ();
    }
    FastBatches (const FastBatches&)            = delete;
    FastBatches& operator= (const FastBatches&) = delete;

    // The batch of a message. Throws JetStreamError.
    using Handle = std::shared_ptr<Batch>;
    Handle open (const FastMessage& message, Timestamp now);
    // Whether the message has to be stored. Everything else is done by then.
    // `isQuiet` is for streams that do not confirm.
    bool accept (const Handle& batch, const FastMessage& message, std::string_view reply, bool isQuiet);
    // One of these must follow.
    void stored (const Handle& batch, const FastMessage& message, std::string_view reply, uint64_t sequence);
    // It is there since an earlier try.
    void duplicate (const Handle& batch,
    const FastMessage& message,
    std::string_view reply,
    uint64_t sequence);
    void failed (const Handle& batch,
    const FastMessage& message,
    std::string_view reply,
    const JetStreamError& error);

    // Everything stored until now is safe.
    void keep ();
    // It is lost instead.
    void takeBack (const JetStreamError& error);

    // To send after one of these.
    std::vector<Answer> takeAnswers () {
        return std::exchange (_answers, {});
    }

    void close (const Handle& batch);
    void clear ();
    // Ends those without news for too long. Nobody hears about that.
    void expire (Timestamp now);
    // When to call that, or earlier. INT64_MAX without any.
    Timestamp nextExpiry () const;

    private:
    const std::shared_ptr<SharedBatches> _shared;
    const std::string _stream;
    const bool _isSafeAtOnce;
    Batches _batches;
    // No batch has an older message.
    Timestamp _oldest = INT64_MAX;
    std::vector<Answer> _answers;
    // Since the last keep (), also those that have ended meanwhile.
    std::vector<Handle> _changed;

    void answer (const Batch& batch, std::string_view reply, std::string content);
    void confirm (Batch& batch, std::string_view reply);
    // Whether it was time for that.
    bool confirmIfDue (Batch& batch, std::string_view reply);
    void sendError (const Batch& batch,
    std::string_view reply,
    uint64_t sequence,
    const JetStreamError& error);
    void sendFailure (const Batch& batch, std::string_view reply, const JetStreamError& error);
    // Sends the result.
    void finish (const Handle& batch, std::string_view reply);
    std::string
    describeResult (const Batch& batch, const State& state, const char* more = "") const;
    void noteChange (const Handle& batch, std::string_view reply);
};

} // namespace stanxx
