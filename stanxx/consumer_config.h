#pragma once

#include "json_object.h"
#include "stream_config.h"
#include "timestamp.h"
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

struct ConsumerConfig {
    // Where to start in the stream.
    enum class DeliverPolicy {
        All,
        Last,
        LastPerSubject,
        New,
        ByStartSequence,
        ByStartTime
    };
    enum class AckPolicy {
        None,
        // Also confirms everything before that message.
        All,
        Explicit,
        // Like All, but clients confirm with their answers to flow control.
        FlowControl
    };
    enum class ReplayPolicy { Instant, Original };
    // Which of the clients that ask gets the next message.
    enum class PriorityPolicy {
        // They take turns.
        None,
        // Some only want messages when there is a lot to do.
        Overflow,
        // Always the same one, until it does not ask any more.
        PinnedClient,
        // Those with the lowest number.
        Prioritized
    };

    // Empty when the client leaves the choice to the server.
    std::string name;
    // The same as the name, for one that does not end on its own.
    std::string durable;
    std::string description;
    DeliverPolicy deliver{};
    uint64_t startSequence{};
    std::optional<Timestamp> startTime{};
    AckPolicy ack{};
    ReplayPolicy replay{};
    // Nanoseconds, like all times here.
    int64_t ackWait{};
    // Instead of ackWait, for each time that a message is sent. The last one
    // counts for all that follow.
    std::vector<int64_t> backoff;
    // -1 means no limit.
    int64_t maxDeliver{};
    // At most one of them. Empty means all messages.
    std::string filter;
    std::vector<std::string> filters;
    int64_t maxWaiting{};
    // How many messages can wait for a confirmation. No limit below 1.
    int64_t maxAckPending{};
    // Per request. 0 means no limit.
    int64_t maxBatch{};
    int64_t maxExpires{};
    int64_t maxBytes{};
    // How long it stays without anybody using it. 0 means forever.
    int64_t inactiveThreshold{};
    int64_t replicas{};
    bool headersOnly{};
    // Not in files, even when the stream is.
    bool inMemory{};
    std::map<std::string, std::string> metadata;

    // Where it sends messages without being asked for them. Empty means that
    // clients ask.
    std::string deliverSubject;
    // Only a queue group with this name counts as somebody who listens there.
    std::string deliverGroup;
    // After this time without a message, it sends one without data.
    int64_t heartbeat{};
    // Clients must confirm from time to time that they can take more.
    bool flowControl{};
    // Bits per second. 0 means no limit.
    uint64_t rateLimit{};

    // For how many confirmations there is an event, such as "10%".
    std::string sampleFrequency;

    // Sends no messages before.
    std::optional<Timestamp> pauseUntil{};

    PriorityPolicy priority{};
    std::vector<std::string> priorityGroups;
    // After this time without a request, another client can be the pinned one.
    int64_t priorityTimeout{};

    // For other streams. Nobody sees a direct one, and it is never in files.
    bool isDirect{};
    bool isSourcing{};

    bool operator== (const ConsumerConfig&) const = default;

    bool isPush () const {
        return !deliverSubject.empty ();
    }

    // Whether it is one of those that the limits of streams are about.
    bool isLimited () const {
        return !isDirect && !isSourcing;
    }

    bool isPaused (Timestamp now) const {
        return pauseUntil && now < *pauseUntil;
    }
    // Of 100 confirmations, and can be more. The setting must be valid.
    int samplePercent () const;

    // Empty means all messages.
    std::vector<std::string> allFilters () const {
        return filter.empty () ? filters : std::vector{ filter };
    }
};

// Throws JetStreamError when the JSON is not one for a consumer.
ConsumerConfig readConsumerConfig (const nlohmann::json& json, bool strict);

// With `serverMetadata`, also says which server this is.
nlohmann::json toJson (const ConsumerConfig& config, bool serverMetadata);

// Checks the settings and fills in defaults. With `isPedantic`, the client
// wants an error instead of a correction. Throws JetStreamError.
void validate (ConsumerConfig& config,
const StreamConfig& stream,
const JetStreamLimits& limits,
bool isPedantic);

// Throws JetStreamError when the name of a priority group is not valid.
void checkPriorityGroup (std::string_view name);

// Null for the time that Go uses when there is none.
std::optional<Timestamp> withoutZero (std::optional<Timestamp> time);

// Notes in the metadata which servers can use these settings.
void setMetadata (ConsumerConfig& config);

// Whether an existing consumer can get these settings, which are already
// validated. Throws JetStreamError.
void validateUpdate (const ConsumerConfig& old, const ConsumerConfig& config);

} // namespace stanxx
