#pragma once

#include "message_log.h"
#include "stream_config.h"
#include "subject.h"
#include "timestamp.h"
#include <array>
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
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
// in files. Then only an index of about 70 bytes per message is in memory.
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

    // With `log`, the messages are in files. Then it reads those that are
    // there, and throws std::system_error when that fails.
    explicit MessageStore (const StreamConfig& config,
    std::optional<MessageLog::Settings> log = {});

    // How much a message counts for the limits. The same as in nats-server.
    uint64_t sizeOf (std::string_view subject, std::string_view headers, std::string_view data) const {
        return _log ? recordSize (subject.size (), headers.size (), data.size ()) :
                      subject.size () + headers.size () + data.size () + 16;
    }

    // The files, or null.
    MessageLog* log () {
        return _log ? &*_log : nullptr;
    }
    // Makes sure that all changes are in the files. When that fails, the
    // messages stored since the last time are gone, and this returns the first
    // sequence number of them. It is the next one again.
    std::optional<uint64_t> flush ();

    // Returns the sequence number. With `isRestored`, never refuses a message
    // because of the limits.
    std::expected<uint64_t, Error> store (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp time,
    bool isRestored = false);
    // Leaves a gap, so that the next message gets this number. Must not go back.
    void skipTo (uint64_t sequence);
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
        for (const auto* message = from (start); message;
             message             = from (message->sequence + 1)) {
            // Reading files takes long.
            const auto found = message->headerSize > 0 ? view (*message) : std::nullopt;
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

    // Removes messages of this time or older.
    void expire (Timestamp time);
    std::optional<Timestamp> oldest () const;

    private:
    struct Subject;
    // Followed by the headers and the data, or by a MessageLog::Place.
    struct Message {
        uint64_t sequence;
        Timestamp time;
        Subject* subject;
        // Those with the same subject.
        Message* previous;
        Message* next;
        uint32_t headerSize;
        uint32_t dataSize;

        MessageLog::Place& place () const {
            return *reinterpret_cast<MessageLog::Place*> (const_cast<Message*> (this) + 1);
        }
        std::string_view content () const {
            return { reinterpret_cast<const char*> (this + 1), size_t{ headerSize } + dataSize };
        }
    };
    struct Free {
        void operator() (Message* message) const {
            ::operator delete (message);
        }
    };
    struct Subject {
        std::string_view name;
        uint64_t count{};
        Message* first{};
        Message* last{};

        // The first message from this sequence number on, or null.
        struct Position {
            const Message* message;
            // How many come before it.
            uint64_t index;
        };
        Position from (uint64_t sequence) const;
    };

    // Neighbours share a block, so that long gaps cost nothing.
    static constexpr uint64_t BLOCK_SIZE = 32;
    struct Block {
        std::array<std::unique_ptr<Message, Free>, BLOCK_SIZE> messages;
        // A bit for each message.
        uint32_t used{};
    };

    // Not over the limit when they are 0 or less.
    int64_t _maxMessages{};
    int64_t _maxBytes{};
    int64_t _maxPerSubject{};
    bool _discardNew{};
    bool _discardNewPerSubject{};

    std::map<uint64_t, Block> _blocks;
    std::unordered_map<std::string, Subject, SubjectHash, std::equal_to<>> _subjects;
    State _state;
    mutable std::optional<MessageLog> _log;
    // Of the last flush.
    uint64_t _flushedFirst{};
    // What had to go for messages that are not flushed yet.
    struct Evicted {
        std::unique_ptr<Message, Free> message;
        std::string subject;
    };
    std::vector<Evicted> _evicted;
    uint64_t _flushedSequence{};
    std::optional<Timestamp> _flushedTime{};

    std::optional<StoredMessage> view (const Message& message) const;
    uint64_t sizeOf (const Message& message) const;
    // Adds it as the last one. The content stays empty.
    Message& append (std::string_view subject,
    uint64_t sequence,
    Timestamp time,
    uint32_t headerSize,
    uint32_t dataSize,
    size_t extraSize);

    void load (const LogMessage& message,
    uint32_t size,
    uint32_t headerSize,
    MessageLog::Place place) override;
    std::optional<MessageLog::Place> unload (uint64_t sequence) override;
    void finishLoading (const MessageLog::State& state) override;
    std::optional<MessageLog::Place> placeOf (uint64_t sequence) const override;
    void move (uint64_t sequence, MessageLog::Place place) override;
    MessageLog::State logState () const override;

    std::optional<Error> check (const Subject* subject, uint64_t size) const;
    void enforceLimits ();
    void enforceLimit (Subject& subject);
    void markFlushed ();
    Message* at (uint64_t sequence) const;
    // The first message from this sequence number on, or null.
    const Message* from (uint64_t sequence) const;
    const Message* last (std::string_view filter) const;
    const Message* next (std::string_view filter, uint64_t start) const;
    void remove (const Message& message);
    // The same, without deleting it.
    std::unique_ptr<Message, Free> take (const Message& message);
    // For a new message. Can be undone until the next flush ().
    void evict (const Message& message);
    void restoreEvicted ();
    // Everything before this sequence number.
    uint64_t compact (uint64_t sequence);
    uint64_t clear (uint64_t nextSequence);
    // Calls visit (subject) for each one that matches.
    template <typename Visitor>
    void visitSubjects (std::string_view filter, Visitor&& visit) const;
};

} // namespace stanxx
