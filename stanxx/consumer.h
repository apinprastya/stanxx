#pragma once

#include "consumer_config.h"
#include "consumer_state.h"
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
#include <utility>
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
    // Whether somebody listens to exactly this subject, in this queue group.
    virtual bool hasListener (std::string_view subject, std::string_view group) const = 0;
    // The largest message that a client can send.
    virtual size_t maxPayload () const = 0;
    // A message of the stream, with its own subject. Returns whether somebody
    // got it.
    virtual bool deliver (std::string_view to,
    const StoredMessage& message,
    std::string_view reply) = 0;
    // A message without data.
    virtual void sendStatus (std::string_view to,
    std::string_view headers,
    std::string_view reply = {}) = 0;
    // `type` comes after "io.nats.jetstream.".
    virtual void sendEvent (std::string_view subject,
    const std::string& type,
    nlohmann::json fields)                          = 0;
    virtual const std::string& accountName () const = 0;
};

// Gives the messages of a stream to clients that ask for them, or to a subject
// as long as somebody listens there. Sends them again until they are confirmed. Knows nothing about threads, sockets and
// files, and belongs to the thread of the stream. All messages that it can see
// must be flushed when deliver () or wake () is called.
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
    // One that was there before. Its state must fit to the stream.
    Consumer (const StreamConfig& stream,
    const SavedConsumer& saved,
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
    // Whether somebody wants new messages.
    bool isWaiting () const {
        return _isActive || !_requests.empty ();
    }
    // Only when it sends messages without being asked: finds out whether
    // somebody listens. To be called whenever that can have changed.
    void checkListener (Timestamp now);
    // The answer to a flow control message: this was its reply subject.
    void answerFlowControl (std::string_view subject, std::string_view headers, Timestamp now);
    // `subject` is the reply subject of a message that this has sent.
    // Returns whether `reply` should get an empty message, once the state is saved.
    bool acknowledge (std::string_view subject,
    std::string_view reply,
    std::string_view content,
    Timestamp now);

    // Where it would be after starting again at this message, or after the last
    // one before which all are confirmed when it is 0. Throws JetStreamError
    // when that is not possible.
    ConsumerState stateAfterReset (uint64_t sequence) const;
    // Goes on from there. All open messages are forgotten.
    void reset (const ConsumerState& state);

    // Another client can become the pinned one.
    void unpin (std::string_view group, const char* reason);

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

    // For files. With `isRecording`, it remembers what has changed, until the
    // next call of these. The changes are only what is new since then.
    void record (bool isRecording) {
        _isRecording = isRecording;
        forgetChanges ();
    }
    bool hasChanged () const {
        return _hasChanged;
    }
    ConsumerState state () const;
    // Without what is in the changes, and the messages.
    ConsumerState positions () const;
    // In order.
    std::vector<MessageChange> takeChanges ();
    void forgetChanges () {
        _hasChanged = false;
        _touched.clear ();
    }

    // For streams that remove messages which nobody needs any more. It
    // remembers those that it does not need, unless `isReleasing` is off.
    void release (bool isReleasing) {
        _isReleasing = isReleasing;
        _released.clear ();
    }
    std::vector<uint64_t> takeReleased () {
        return std::exchange (_released, {});
    }
    // Whether it needs a message that matches the filter now.
    bool needs (uint64_t sequence) const {
        return isUnread (sequence) || isOpen (sequence);
    }
    // The same without looking at new ones, whatever the filter is.
    bool isOpen (uint64_t sequence) const {
        // Also when it was sent too often: somebody has to look at it.
        return _pending.contains (sequence) || _repetitions.contains (sequence);
    }
    // Whether it has sent a message that matches the filter now, and does not
    // need it any more. False when that is not known.
    bool isDoneWith (uint64_t sequence) const {
        return sequence >= _filterStart && !needs (sequence);
    }
    // Whether it may have open messages that do not match the filter.
    bool hasOthers () const {
        return _hasOthers && !(_pending.empty () && _repetitions.empty ());
    }

    // Tells the waiting clients that there will be nothing. The consumer can
    // not be used after that.
    void close (std::string_view status);

    // As clients see it.
    nlohmann::json info (bool serverMetadata, Timestamp now);
    // For one that was created or deleted.
    void sendActionEvent (const char* kind, const char* action) const;
    // For one that was paused, or is not any more.
    void sendPauseEvent (Timestamp now) const;

    private:
    using Position = ConsumerPosition;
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
        // The rest is only for priority groups. The request has none when it
        // is not in JSON.
        std::string group{};
        int64_t minPending{};
        int64_t minAckPending{};
        // Of the pinned client, once it is one.
        std::string pinId{};
        int64_t priority = INT64_MAX;
    };
    using Requests   = std::list<Request>;
    using Pending    = ConsumerState::Pending;
    using AllPending = std::map<uint64_t, Pending>;

    const std::string _stream;
    const std::string _name;
    ConsumerConfig _config;
    SubjectFilter _filter;
    const MessageStore& _store;
    ConsumerOutput& _output;
    const Timestamp _created;
    // See ConsumerState.
    uint64_t _filterStart{};
    uint64_t _start{};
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

    bool _isRecording{};
    bool _hasChanged{};
    // Messages for which something has changed. Can have the same one twice.
    std::vector<uint64_t> _touched;
    bool _isReleasing{};
    std::vector<uint64_t> _released;
    bool _hasOthers{};

    // The one that is next comes first.
    Requests _requests;
    size_t _noWaits{};

    // Who gets all messages, or empty.
    std::string _pinId;
    std::string _pinGroup;
    Timestamp _pinTime{};

    // For those that send without being asked, see ConsumerConfig. Whether
    // somebody listens.
    bool _isActive{};
    // Flow control. How much was sent that clients have not confirmed yet, and
    // how much that can be.
    size_t _unconfirmed{};
    size_t _window{};
    // The request that is on its way to a client, if any, and how much its
    // answer confirms.
    std::string _flowReply;
    size_t _flowBytes{};
    // The rate limit. How many bytes can go out at once, at the time when that
    // was looked at. Below 0 when they had to wait.
    double _credit{};
    Timestamp _creditTime{};
    // The message that has used some of it already, and may go out then.
    struct {
        uint64_t sequence;
        double size;
        Timestamp time;
    } _booked{};

    // Sends messages as fast as they came, up to this one.
    uint64_t _replayEnd{};
    std::optional<Timestamp> _lastTime;

    // When to look at these again.
    Timestamp _nextExpiry        = INT64_MAX;
    Timestamp _nextRedelivery    = INT64_MAX;
    Timestamp _nextReplay        = INT64_MAX;
    Timestamp _nextTry           = INT64_MAX;
    Timestamp _nextActivityCheck = INT64_MAX;
    Timestamp _nextHeartbeat     = INT64_MAX;
    Timestamp _pauseEnd          = INT64_MAX;
    // When the pinned client has not asked for too long.
    Timestamp _pinEnd = INT64_MAX;
    // When to ask for a confirmation, because nothing new comes.
    Timestamp _nextFlowControl = INT64_MAX;
    Timestamp _lastActivity{};
    // When all requests were checked.
    Timestamp _lastCheck{};
    bool _isInactive{};

    // Reused for every message.
    std::string _reply;
    std::string _headers;

    // Without a place in the stream.
    Consumer (const StreamConfig& stream,
    std::string name,
    ConsumerConfig config,
    Timestamp created,
    const MessageStore& store,
    ConsumerOutput& output);
    void touch (uint64_t sequence) {
        _hasChanged = true;
        if (_isRecording) {
            _touched.push_back (sequence);
        }
    }
    void letGo (uint64_t sequence) {
        if (_isReleasing) {
            touch (sequence);
            _released.push_back (sequence);
        }
    }
    void restore (const ConsumerState& state);
    void findStart (const StreamConfig& stream);
    uint64_t firstMatchSince (Timestamp time) const;
    // At the end of the constructors.
    void startWork (Timestamp now);
    // Nothing is on its way to those who listen now.
    void restartFlowControl ();
    void restartActivityCheck (Timestamp now);
    void notePause (Timestamp now);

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
    // Makes a message as clients get it, and returns its size.
    size_t prepare (const Next& next, StoredMessage& message);
    bool push (Budget& budget, Timestamp now);
    bool canPush () const {
        return _isActive && (_window == 0 || _unconfirmed <= _window);
    }
    void notePush (size_t size, Timestamp now);
    void sendFlowControl ();
    void sendHeartbeat (std::string_view to, std::string_view more = {});
    void wakeListener (Timestamp now);
    // When the rate limit allows to send it.
    Timestamp book (uint64_t sequence, size_t size, Timestamp now);
    // The request that gets the next message, or the end.
    Requests::iterator findRequest (const Next& next, size_t size, Timestamp now);
    // Whether there are enough messages for this one.
    bool hasEnough (const Request& request, const Next& next) const;
    // Behind those with the same priority.
    Requests::iterator placeFor (const Request& request, Requests::iterator from);
    // It has got the first message with the new id.
    void pin (Request& request, Timestamp now);
    // Tells the client that it is the pinned one.
    void addPin (StoredMessage& message);
    void sendGroupEvent (const char* kind, const char* type, nlohmann::json fields) const;
    void noteDelivery (const Next& next, Timestamp now);
    void finishDelivery (Requests::iterator request, Timestamp now);
    void checkRequests (bool isAtEnd, Timestamp now);
    Requests::iterator removeRequest (Requests::iterator request);
    void sendStatus (const Request& request, std::string_view status);

    void redeliver (AllPending::value_type& entry);
    void unqueue (Pending& pending);
    int64_t waitFor (uint64_t sequence) const;
    // Or all of them, whatever their time is.
    void expireAcks (Timestamp now, bool isForAll = false);
    // Without telling anybody. Moves the floor.
    void removePending (AllPending::iterator entry);
    void giveUp (AllPending::iterator entry, uint64_t deliveries);
    // Tells about some of the confirmations.
    void sample (uint64_t sequence, uint64_t delivery, uint64_t deliveries, Timestamp now) const;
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
    void sendEvent (const char* kind, const char* type, nlohmann::json fields) const;
    void sendFields (const std::string& subject, const std::string& type, nlohmann::json fields) const;
};

} // namespace stanxx
