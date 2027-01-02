#pragma once

#include "log_format.h"
#include "message_index.h"
#include "message_log.h"
#include "sequence_list.h"
#include "stream_config.h"
#include "subject.h"
#include "subject_filter.h"
#include "timestamp.h"
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace stanxx {

// Only valid until the store changes.
struct StoredMessage {
    uint64_t sequence;
    Timestamp time;
    std::string_view subject;
    std::string_view headers;
    std::string_view data;
};

// The messages of one stream, within its limits. Every message has a sequence
// number, and there can be gaps where some were removed. They are in memory, or
// in files. Then only an index of about 10 bytes per message is in memory.
class MessageStore : private MessageLog::Index {
    public:
    enum class Error { MaxMessages, MaxMessagesPerSubject, MaxBytes, TooLarge };

    struct State {
        uint64_t messages{};
        uint64_t bytes{};
        // The next one when the store is empty.
        uint64_t firstSequence{};
        uint64_t lastSequence{};
        std::optional<Timestamp> firstTime{};
        // Stays when that message is removed.
        std::optional<Timestamp> lastTime{};
        size_t subjects{};
    };

    // Hears about all changes, except for those of flush () and purge () only
    // once at the end. Must not change the store.
    class Observer {
        public:
        virtual ~Observer () = default;
        virtual void stored (uint64_t sequence, std::string_view subject) = 0;
        // Can come back in flush (), when there was no space for others.
        virtual void removed (uint64_t sequence, std::string_view subject) = 0;
        virtual void purged (std::string_view filter)                      = 0;
        // Everything can be different.
        virtual void takenBack () = 0;
    };

    // With `log`, the messages are in files. Then it reads those that are
    // there, and throws std::system_error when that fails.
    explicit MessageStore (const StreamConfig& config,
    std::optional<MessageLog::Settings> log = {});
    ~MessageStore ();
    MessageStore (const MessageStore&)            = delete;
    MessageStore& operator= (const MessageStore&) = delete;

    // How much a message counts for the limits. The same as in nats-server.
    uint64_t sizeOf (std::string_view subject, std::string_view headers, std::string_view data) const {
        return _log ? recordSize (subject.size (), headers.size (), data.size ()) :
                      subject.size () + headers.size () + data.size () + 16;
    }

    // Null for nobody.
    void setObserver (Observer* observer) {
        _observer = observer;
    }

    // The messages with a schedule that were in the files at the start, for a
    // stream that needs them.
    std::vector<uint64_t> takeScheduled () {
        return std::exchange (_scheduled, {});
    }

    // The files, or null.
    MessageLog* log () {
        return _log ? &*_log : nullptr;
    }
    // Makes sure that all changes are in the files. When that fails, the
    // messages stored since the last time are gone, and this returns the first
    // sequence number of them. It is the next one again.
    std::optional<uint64_t> flush ();

    // What is stored until flush () belongs together, see
    // MessageLog::startBatch ().
    void startBatch () {
        if (_log) {
            _log->startBatch ();
        }
    }
    // Why the last message of a batch is too much, when the whole batch has
    // `messages` with `bytes`, and `ofSubject` for the subject of this one.
    std::optional<Error> checkBatch (uint64_t messages,
    uint64_t bytes,
    std::string_view subject,
    uint64_t ofSubject,
    bool isRollup) const;
    bool isTooLarge (uint64_t size) const {
        return size > (_log ? MAX_RECORD : INT32_MAX);
    }

    struct Options {
        // Never refuses the message because of the limits.
        bool ignoresLimits{};
        // It will replace the others of its subject, see replaceOlder ().
        bool isRollup{};
        // See readTimeToLive ().
        int32_t timeToLive{};
    };
    // Returns the sequence number.
    std::expected<uint64_t, Error> store (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp time,
    const Options& options);
    std::expected<uint64_t, Error> store (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp time) {
        return store (subject, headers, data, time, Options{});
    }
    // Removes all messages before `sequence`, or only those with exactly this
    // subject. They come back when what replaces them can not be written.
    void replaceOlder (std::optional<std::string_view> subject, uint64_t sequence);
    // Leaves a gap, so that the next message gets this number. Must not go back.
    void skipTo (uint64_t sequence);
    // Uses the next number for a message that nobody wants. Returns it.
    uint64_t skip (Timestamp time);
    // The same for everything up to this one. Also remembers that in files.
    void leaveGap (uint64_t last);
    // When the last message came that is not there any more.
    void setLastTime (Timestamp time) {
        _state.lastTime = time;
    }
    // Without any messages, for a stream that goes on here.
    void startAt (uint64_t sequence) {
        clear (sequence);
    }

    // Changes the limits, and removes what is too much now.
    void configure (const StreamConfig& config);

    State state () const;
    // The gaps between the first and the last message.
    std::vector<uint64_t> deleted () const;

    // The last message that fits, or 0. Filters can have wildcards.
    uint64_t findLastSequence (std::string_view filter) const;
    // Null also when the message is damaged.
    std::optional<StoredMessage> find (uint64_t sequence) const;
    std::optional<StoredMessage> findLast (std::string_view filter) const;
    // The first one from `start` on.
    std::optional<StoredMessage> findNext (std::string_view filter, uint64_t start) const;
    // Calls visit (message) for each match from `start` on, until that returns
    // false. Null when a message is damaged.
    void visit (std::string_view filter,
    uint64_t start,
    const std::function<bool (const StoredMessage*)>& visit) const;
    // How many messages match from `start` on.
    uint64_t count (std::string_view filter, uint64_t start) const;
    uint64_t count (const SubjectFilter& filter, uint64_t start) const;
    bool contains (uint64_t sequence) const {
        return _index.at (sequence).has_value ();
    }
    // Without reading files. Null when there is no such message.
    std::optional<std::string_view> findSubject (uint64_t sequence) const {
        const auto message = _index.at (sequence);
        return message ? std::optional (subjectOf (*message)) : std::nullopt;
    }
    // Calls visit (sequence, subject) for each message from `start` on, until
    // that returns false. Does not read files either.
    template <typename Visitor>
    void visitSubjects (uint64_t start, Visitor&& visit) const {
        for (auto message = _index.from (start);
             message && visit (message->sequence, subjectOf (*message));
             message = _index.from (message->sequence + 1)) {
        }
    }
    // The first message that fits, or 0.
    uint64_t findFirstSequence (std::string_view filter) const;
    struct Matches {
        // In order.
        std::vector<uint64_t> sequences;
        // Nothing else matches before this one.
        uint64_t end{};
    };
    // The next messages from `start` on, but only as many as can be found fast.
    // `expected` is about how many there are in total.
    Matches findMatches (const SubjectFilter& filter, uint64_t start, uint64_t expected) const;
    // The last message of each subject that is not after `end`, in order.
    // Nothing when there are more than `limit`, or more filters with wildcards.
    std::optional<std::vector<uint64_t>>
    findLastOfEach (const std::vector<std::string>& filters, uint64_t end, size_t limit) const;
    // The first message at this time or later. The next sequence number when
    // there is none.
    uint64_t sequenceAt (Timestamp time) const;
    // Calls visit (message) for all with headers, from `start` on.
    template <typename Visitor>
    void visitWithHeaders (uint64_t start, Visitor&& visit) const {
        for (auto message = _index.from (start); message;
             message      = _index.from (message->sequence + 1)) {
            // Reading files takes long.
            const auto found = message->hasHeaders ? view (*message) : std::nullopt;
            if (found) {
                visit (*found);
            }
        }
    }
    // How many messages each subject has.
    std::map<std::string, uint64_t> countSubjects (std::string_view filter) const;

    bool remove (uint64_t sequence);
    // Where a message is in the files. Null in memory.
    struct Location {
        MessageLog::Place place;
        uint32_t size;
    };
    std::optional<Location> locate (uint64_t sequence) const;
    // Removes messages before `sequence`, or everything when that is 0, except
    // for the last `keep` ones. An empty filter means all. Returns how many.
    uint64_t purge (std::string_view filter, uint64_t sequence, uint64_t keep);

    // A message whose time is over, or null. A `maxAge` of 0 means no limit.
    std::optional<uint64_t> findExpired (Timestamp now, int64_t maxAge);
    // When there will be one.
    std::optional<Timestamp> nextExpiry (int64_t maxAge);
    // Removes all of them.
    void expire (Timestamp now, int64_t maxAge);
    // Whether no other message has the subject of this one, which must be there.
    bool isOnlyOne (uint64_t sequence) const {
        return _names[_index.at (sequence)->subject]->second.sequences.size () == 1;
    }

    private:
    // The place is a MessageLog::Place, or the address of the content.
    using Message = MessageIndex::Message;
    struct Subject {
        // The one in the index.
        uint32_t number{};
        SequenceList sequences{};
    };
    using Subjects =
    std::unordered_map<std::string, Subject, SubjectHash, std::equal_to<>>;

    // Not over the limit when they are 0 or less.
    int64_t _maxMessages{};
    int64_t _maxBytes{};
    int64_t _maxPerSubject{};
    bool _discardNew{};
    bool _discardNewPerSubject{};
    bool _allowsTtl{};
    bool _needsScheduled{};
    std::vector<uint64_t> _scheduled;

    Observer* _observer{};
    MessageIndex _index;
    Subjects _subjects;
    // By their number. Null when it is free.
    std::vector<Subjects::value_type*> _names;
    std::vector<uint32_t> _freeNumbers;
    State _state;
    mutable std::optional<MessageLog> _log;
    // When messages with a time to live end, as a heap with the next one first.
    // Can have some that are gone, but not too many.
    using Expiry = std::pair<Timestamp, uint64_t>;
    std::vector<Expiry> _expiries;
    // Those that the maximum age does not remove.
    SequenceList _keptForever;
    // All messages before this one are kept forever.
    uint64_t _firstAging{};
    // Of the last flush.
    uint64_t _flushedFirst{};
    // What had to go for messages that are not flushed yet.
    struct Evicted {
        Message message;
        std::string subject;
    };
    std::vector<Evicted> _evicted;
    uint64_t _flushedSequence{};
    std::optional<Timestamp> _flushedTime{};

    std::optional<StoredMessage> view (const Message& message) const;
    std::string_view subjectOf (const Message& message) const {
        return _names[message.subject]->first;
    }
    static uint64_t toNumber (MessageLog::Place place) {
        return uint64_t{ place.file } << 32 | place.offset;
    }
    static MessageLog::Place placeOf (const Message& message) {
        return { static_cast<uint32_t> (message.place >> 32),
            static_cast<uint32_t> (message.place) };
    }
    // Only in memory.
    void deleteContents ();
    Subjects::value_type& addSubject (std::string_view name);
    // Adds it as the last one.
    Subject& append (std::string_view subject, Message message);

    void load (const LogMessage& message, const LogEntry& entry, MessageLog::Place place) override;
    std::optional<MessageLog::Place> unload (uint64_t sequence) override;
    void finishLoading (const MessageLog::State& state) override;
    std::optional<MessageLog::Place> placeOf (uint64_t sequence) const override;
    void move (uint32_t file, const std::vector<std::pair<uint64_t, uint32_t>>& offsets) override;
    MessageLog::State logState () const override;

    std::optional<Error> check (const Subject* subject, uint64_t size, bool isRollup) const;
    void addTimeToLive (uint64_t sequence, Timestamp time, int32_t timeToLive);
    void trimExpiries ();
    // The next one, or null. Forgets those that are gone.
    const Expiry* firstExpiry ();
    std::optional<Message> firstAging ();
    void enforceLimits ();
    void enforceLimit (Subject& subject);
    void markFlushed ();
    std::optional<Message> last (std::string_view filter) const;
    std::optional<Message> next (std::string_view filter, uint64_t start) const;
    // A copy, because it must not be a view of what this changes.
    void remove (Message message);
    // The same, but the content stays.
    void take (const Message& message);
    // For a new message. Can be undone until the next flush ().
    void evict (const Message& message);
    // The same when the new one makes this one obsolete.
    void replace (const Message& message);
    void restoreEvicted ();
    // Everything before this sequence number.
    uint64_t purgeSome (std::string_view filter, uint64_t sequence, uint64_t keep);
    uint64_t compact (uint64_t sequence);
    uint64_t clear (uint64_t nextSequence);
    // Calls visit (subject) for each one that matches.
    template <typename Visitor>
    void visitSubjects (std::string_view filter, Visitor&& visit) const;
    template <typename Visitor>
    void visitSubjects (const SubjectFilter& filter, Visitor&& visit) const;
    std::vector<uint64_t>
    collect (const SubjectFilter& filter, uint64_t start, size_t limit) const;
};

} // namespace stanxx
