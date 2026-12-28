#pragma once

#include "consumer_config.h"
#include "message_store.h"
#include "subject_filter.h"
#include "timestamp.h"
#include <cstddef>
#include <cstdint>
#include <list>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// What consumers need from the rest of the server.
class ConsumerOutput {
    public:
    virtual ~ConsumerOutput () = default;

    enum class Reader {
        None,
        // Has not read a lot of what it got already.
        Slow,
        Ready
    };
    virtual Reader findReader (std::string_view subject) = 0;
    // A message of the stream, with its own subject. Returns whether somebody
    // got it.
    virtual bool deliver (std::string_view to,
    const StoredMessage& message,
    std::string_view reply) = 0;
    // A message without data.
    virtual void sendStatus (std::string_view to, std::string_view headers) = 0;
    virtual void
    sendEvent (std::string_view subject, const char* type, nlohmann::json fields) = 0;
};

// Gives the messages of a stream to clients that ask for them, and sends them
// again until they are confirmed. Knows nothing about threads and sockets, and
// belongs to the thread of the stream. All messages that it can see must be
// flushed when deliver () or wake () is called.
class Consumer {
    public:
    // How much can be done before others get a turn.
    struct Budget {
        size_t messages;
        size_t bytes;

        bool isUsedUp () const {
            return messages == 0 || bytes == 0;
        }
        void use (size_t size) {
            messages--;
            bytes -= std::min (bytes, size);
        }
    };

    // The settings must be valid. The stream and output must outlive this.
    Consumer (const StreamConfig& stream,
    std::string name,
    ConsumerConfig config,
    const MessageStore& store,
    ConsumerOutput& output,
    Timestamp now);

    const std::string& name () const {
        return _name;
    }
    const ConsumerConfig& config () const {
        return _config;
    }
    const SubjectFilter& filter () const {
        return _filter;
    }
    // Must be valid, and fit to the current ones.
    void configure (ConsumerConfig config, Timestamp now);

    // A client asks for messages, usually in JSON. The answers go to `reply`.
    void pull (std::string_view reply, std::string_view request, Timestamp now);
    bool hasRequests () const {
        return !_requests.empty ();
    }
    // `subject` is the reply subject of a message that this has sent.
    void acknowledge (std::string_view subject,
    std::string_view reply,
    std::string_view content,
    Timestamp now);

    // Sends what it can. Returns whether there is more to do right now.
    bool deliver (Budget& budget, Timestamp now);

    // When to call wake (). Can be too early.
    Timestamp nextWake () const;
    // Does what depends on the time. A deliver () should follow.
    void wake (Timestamp now);
    // Nobody has used it for too long.
    bool isInactive () const {
        return _isInactive;
    }

    // Changes of the stream. For new messages only when they match the filter,
    // with the number of the last one. Several must follow each other.
    void addStored (uint64_t count, uint64_t last) {
        // It can wait for messages that are still far away.
        const uint64_t wanted = last < _next ? 0 : last - _next + 1;
        _unread += static_cast<int64_t> (std::min (count, wanted));
    }
    // The same for messages that are gone.
    void countRemoved (uint64_t sequence) {
        _unread -= isUnread (sequence) ? 1 : 0;
    }
    void countRemoved (std::span<const uint64_t> sequences, bool isSorted);
    // Needs all of them, also those that do not match the filter: it can have
    // changed. Returns whether deliver () should be called.
    bool noteRemoved (std::span<const uint64_t> sequences, bool isSorted);
    void notePurged (std::string_view filter, Timestamp now);
    void recount ();
    void changeLastOfEach (const SubjectFilter& old);

    // Tells the waiting clients that there will be nothing. The consumer can
    // not be used after that.
    void close (std::string_view status);

    // As clients see it.
    nlohmann::json info (bool serverMetadata, Timestamp now);
    // For one that was created or deleted.
    void sendActionEvent (const char* kind, const char* action);

    private:
    struct Position {
        // Counts what this has sent.
        uint64_t consumer{};
        // The number of the message.
        uint64_t stream{};
    };
    struct Request {
        std::string reply;
        // How many messages are left.
        int64_t messages{ 1 };
        // Room for these, or no limit when it is 0.
        int64_t bytes{};
        bool noWait{};
        // Whether it got any message.
        bool isServed{};
        // Never, when these are INT64_MAX.
        Timestamp expires       = INT64_MAX;
        Timestamp nextHeartbeat = INT64_MAX;
        int64_t heartbeat{};
    };
    using Requests = std::list<Request>;
    // A message that waits for its confirmation.
    struct Pending {
        // When it was sent for the first time.
        uint64_t delivery;
        // Counts from here until it is sent again.
        Timestamp time;
        // Its place in _redeliveries, or 0.
        uint64_t queuedAt{};
    };
    using AllPending = std::map<uint64_t, Pending>;

    const std::string _stream;
    const std::string _name;
    ConsumerConfig _config;
    SubjectFilter _filter;
    const MessageStore& _store;
    ConsumerOutput& _output;
    const Timestamp _created;
    const std::string _ackPrefix;

    // The next message has at least this number.
    uint64_t _next{};
    // The next messages, from _nextMatch on. After them it goes on at
    // _searched. They can be gone by now.
    std::vector<uint64_t> _matches;
    size_t _nextMatch{};
    uint64_t _searched{};
    // _matches has only the last message of each subject.
    bool _isLastPerSubject{};
    // How many messages are left to send for the first time.
    int64_t _unread{};
    // The last one that was sent.
    Position _delivered;
    // Everything up to here is confirmed.
    Position _floor;
    std::optional<Timestamp> _lastDelivery;
    std::optional<Timestamp> _lastAck;

    AllPending _pending;
    // Those to send again, in order.
    std::map<uint64_t, uint64_t> _redeliveries;
    uint64_t _lastPlace{};
    // How often messages were sent again. Also for those that are given up.
    std::unordered_map<uint64_t, uint64_t> _repetitions;
    // Those that may be gone from the stream.
    std::vector<uint64_t> _removed;

    // The one that is next comes first.
    Requests _requests;
    size_t _noWaits{};

    // Sends messages as fast as they came, up to this one.
    uint64_t _replayEnd{};
    std::optional<Timestamp> _lastTime;

    // When to look at these again.
    Timestamp _nextExpiry        = INT64_MAX;
    Timestamp _nextRedelivery    = INT64_MAX;
    Timestamp _nextReplay        = INT64_MAX;
    Timestamp _nextTry           = INT64_MAX;
    Timestamp _nextActivityCheck = INT64_MAX;
    Timestamp _lastActivity;
    // When all requests were checked.
    Timestamp _lastCheck{};
    bool _isInactive{};

    // Reused for every message.
    std::string _reply;
    std::string _headers;

    void findStart (const StreamConfig& stream);
    uint64_t firstMatchSince (Timestamp time) const;
    void restartActivityCheck (Timestamp now);

    struct Next {
        enum class State {
            Found,
            // There can be more behind what was searched so far.
            Searching,
            Nothing,
            TooManyPending
        } state;
        std::optional<StoredMessage> message{};
        // Including this time.
        uint64_t deliveries{ 1 };
    };
    Next findNext (Timestamp now);
    std::optional<Next> nextRedelivery (Timestamp now);
    bool hasToWait (const StoredMessage& message, Timestamp now);
    // The request that gets the next message, or null.
    Request* findRequest (size_t size, Timestamp now);
    void noteDelivery (const Next& next, Timestamp now);
    void finishDelivery (Request& request, Timestamp now);
    void checkRequests (bool isAtEnd, Timestamp now);
    Requests::iterator removeRequest (Requests::iterator request);
    void sendStatus (const Request& request, std::string_view status);

    void redeliver (AllPending::value_type& entry);
    void unqueue (Pending& pending);
    int64_t waitFor (uint64_t sequence) const;
    void expireAcks (Timestamp now);
    // Without telling anybody. Moves the floor.
    void removePending (AllPending::iterator entry);
    void giveUp (AllPending::iterator entry, uint64_t deliveries);
    // Returns whether the client gets an answer.
    bool confirm (uint64_t sequence, uint64_t delivery, Timestamp now);
    void refuse (uint64_t sequence,
    uint64_t delivery,
    uint64_t deliveries,
    std::string_view arguments,
    Timestamp now);
    void terminate (uint64_t sequence, uint64_t delivery, uint64_t deliveries, std::string_view reason);
    void dropRemoved (Timestamp now);
    uint64_t repetitionsOf (uint64_t sequence) const {
        const auto it = _repetitions.find (sequence);
        return it == _repetitions.end () ? 0 : it->second;
    }
    // It will be sent, or could be.
    bool isUnread (uint64_t sequence) const;
    bool isFull () const {
        return _config.maxAckPending > 0 &&
        _pending.size () >= static_cast<size_t> (_config.maxAckPending);
    }
    void sendEvent (const char* kind, const char* type, nlohmann::json fields);
};

} // namespace stanxx
