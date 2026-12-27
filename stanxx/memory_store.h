#pragma once

#include "stream_config.h"
#include "subject.h"
#include "timestamp.h"
#include <array>
#include <cstdint>
#include <expected>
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

// The messages of one stream in memory, within its limits. Every message has a
// sequence number, and there can be gaps where some were removed.
class MemoryStore {
    public:
    enum class Error { MaxMessages, MaxMessagesPerSubject, MaxBytes };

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

    explicit MemoryStore (const StreamConfig& config);

    // How much a message counts for the limits. The same as in nats-server.
    static uint64_t
    sizeOf (std::string_view subject, std::string_view headers, std::string_view data) {
        return subject.size () + headers.size () + data.size () + 16;
    }

    // Returns the sequence number.
    std::expected<uint64_t, Error> store (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp time);

    // Changes the limits, and removes what is too much now.
    void configure (const StreamConfig& config);

    State state () const;
    // The gaps between the first and the last message.
    std::vector<uint64_t> deleted () const;

    // Filters can have wildcards.
    std::optional<StoredMessage> find (uint64_t sequence) const;
    std::optional<StoredMessage> findLast (std::string_view filter) const;
    // The first one from `start` on.
    std::optional<StoredMessage> findNext (std::string_view filter, uint64_t start) const;
    // The first message at this time or later. The next sequence number when
    // there is none.
    uint64_t sequenceAt (Timestamp time) const;
    // How many messages each subject has.
    std::map<std::string, uint64_t> countSubjects (std::string_view filter) const;

    bool remove (uint64_t sequence);
    // Removes messages before `sequence`, or everything when that is 0, except
    // for the last `keep` ones. An empty filter means all. Returns how many.
    uint64_t purge (std::string_view filter, uint64_t sequence, uint64_t keep);

    // Removes messages of this time or older.
    void expire (Timestamp time);
    std::optional<Timestamp> oldest () const;

    private:
    struct Subject;
    // Followed by the headers and the data.
    struct Message {
        uint64_t sequence;
        Timestamp time;
        Subject* subject;
        // Those with the same subject.
        Message* previous;
        Message* next;
        uint32_t headerSize;
        uint32_t dataSize;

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

    static StoredMessage view (const Message& message);
    static uint64_t sizeOf (const Message& message);
    std::optional<Error> check (const Subject* subject, uint64_t size) const;
    void enforceLimits ();
    void enforceLimit (Subject& subject);
    const Message* at (uint64_t sequence) const;
    // The first message from this sequence number on, or null.
    const Message* from (uint64_t sequence) const;
    void remove (const Message& message);
    // Everything before this sequence number.
    uint64_t compact (uint64_t sequence);
    uint64_t clear (uint64_t nextSequence);
    // Calls visit (subject) for each one that matches.
    template <typename Visitor>
    void visitSubjects (std::string_view filter, Visitor&& visit) const;
};

} // namespace stanxx
