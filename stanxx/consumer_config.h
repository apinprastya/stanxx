#pragma once

#include "json_object.h"
#include "stream_config.h"
#include "timestamp.h"
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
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
        FlowControl
    };
    enum class ReplayPolicy { Instant, Original };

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

    // These have no effect, but clients see them again.
    std::string deliverGroup;
    std::string sampleFrequency;

    // Only for the checks, because all of these are missing.
    std::string deliverSubject;
    int64_t heartbeat{};
    bool flowControl{};
    uint64_t rateLimit{};
    bool isDirect{};
    bool hasPriorityPolicy{};
    std::vector<std::string> priorityGroups;
    int64_t priorityTimeout{};
    // What the client asked for, but is not there yet.
    std::vector<std::string> unsupported;

    bool operator== (const ConsumerConfig&) const = default;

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

// Whether an existing consumer can get these settings, which are already
// validated. Throws JetStreamError.
void validateUpdate (const ConsumerConfig& old, const ConsumerConfig& config);

} // namespace stanxx
