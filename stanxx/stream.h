#pragma once

#include "jetstream_error.h"
#include "memory_store.h"
#include "stream_config.h"
#include "timestamp.h"
#include <atomic>
#include <cstdint>
#include <deque>
#include <expected>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace stanxx {

// How much memory streams use, for an account or the whole server. Can be used
// from any thread.
struct MemoryUsage {
    std::atomic<int64_t> used{};
    std::optional<int64_t> max{};

    bool isExceededBy (int64_t more) const {
        return max && used + more > *max;
    }
};

struct PublishResult {
    uint64_t sequence;
    // The message is there since an earlier try.
    bool isDuplicate{};
};

struct PurgeRequest {
    std::string filter{};
    uint64_t sequence{};
    uint64_t keep{};
};

// Which message a client wants to have.
struct GetRequest {
    uint64_t sequence{};
    std::string lastFor{};
    std::string nextFor{};
    std::optional<Timestamp> since{};
};

// The messages of a stream, and the rules for adding and removing them. Knows
// nothing about clients. Belongs to one thread.
class Stream {
    public:
    // The settings must be valid. Both usages must outlive the stream.
    Stream (StreamConfig config, MemoryUsage& account, MemoryUsage& server);
    ~Stream ();
    Stream (const Stream&)            = delete;
    Stream& operator= (const Stream&) = delete;

    const StreamConfig& config () const {
        return _config;
    }

    std::expected<PublishResult, JetStreamError> publish (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp now);

    // No longer counts for the usages.
    void releaseUsage ();

    void configure (StreamConfig config, Timestamp now);

    // These throw JetStreamError.
    uint64_t purge (const PurgeRequest& request);
    void remove (uint64_t sequence);
    StoredMessage get (const GetRequest& request) const;

    // Removes what is too old by now. Returns when to call it again.
    std::optional<Timestamp> expire (Timestamp now);

    // With `deletedDetails`, lists the gaps. With a subject filter, counts the
    // messages of up to MAX_SUBJECTS subjects from `offset` on.
    struct InfoRequest {
        bool deletedDetails{};
        std::string subjectsFilter{};
        uint64_t offset{};
    };
    static constexpr uint64_t MAX_SUBJECTS = 100'000;
    // As clients see it.
    nlohmann::json info (bool serverMetadata, Timestamp now) const;
    nlohmann::json info (const InfoRequest& request, Timestamp now) const;

    private:
    struct MessageId {
        std::string id;
        Timestamp time;
    };
    struct KnownId {
        uint64_t sequence;
        Timestamp time;
    };

    StreamConfig _config;
    MemoryStore _store;
    const Timestamp _created = currentTime ();
    MemoryUsage& _accountUsage;
    MemoryUsage& _serverUsage;
    // What both usages know of.
    int64_t _reported{};

    std::unordered_map<std::string, KnownId, SubjectHash, std::equal_to<>> _ids;
    // The oldest one first.
    std::deque<MessageId> _idTimes;
    // Of the last message, which can be empty.
    std::string _lastId;

    void check (std::string_view subject, std::string_view headers, std::string_view data) const;
    void checkHeaders (std::string_view subject, std::string_view headers) const;
    void forgetIds (Timestamp now);
    void reportUsage ();
};

} // namespace stanxx
