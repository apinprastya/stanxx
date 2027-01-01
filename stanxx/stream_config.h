#pragma once

#include "subject_transform.h"
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// The newest JetStream features that clients can ask for, as nats-server counts
// them. Lower than that of the version in Info, because it means that
// everything up to this level is there.
inline constexpr int JETSTREAM_API_LEVEL = 1;

// What clients can choose as the next sequence number. Leaves enough for all
// messages that can ever follow.
inline constexpr uint64_t MAX_SEQUENCE = UINT64_MAX / 2;

// The longest subject of a stream. Clients can not even send longer ones,
// unless max_control_line was raised.
inline constexpr size_t MAX_SUBJECT = 4096;

// What an account may use. Nothing means no limit.
struct JetStreamLimits {
    std::optional<int64_t> maxMemory{};
    std::optional<int64_t> maxStorage{};
    std::optional<int64_t> maxStreams{};
    std::optional<int64_t> maxConsumers{};
    std::optional<int64_t> maxAckPending{};
    // Per stream.
    std::optional<int64_t> maxMemoryStreamBytes{};
    std::optional<int64_t> maxStorageStreamBytes{};
    bool maxBytesRequired{};
};

struct StreamConfig {
    enum class Retention { Limits, Interest, WorkQueue };
    enum class Discard { Old, New };
    enum class Storage { File, Memory };

    // Other subjects for messages.
    struct Renaming {
        // Empty means all.
        std::string source;
        // Empty means that nothing happens.
        std::string destination;
        // Leaves out the data.
        bool headersOnly{};

        bool operator== (const Renaming&) const = default;
    };

    std::string name;
    std::string description;
    std::vector<std::string> subjects;
    Retention retention{};
    Discard discard{};
    Storage storage{};
    // -1 means no limit.
    int64_t maxConsumers{};
    int64_t maxMessages{};
    int64_t maxBytes{};
    int64_t maxMessagesPerSubject{};
    int64_t maxMessageSize{};
    // Nanoseconds. 0 means no limit.
    int64_t maxAge{};
    int64_t duplicateWindow{};
    int64_t replicas{};
    bool noAck{};
    bool discardNewPerSubject{};
    bool sealed{};
    bool denyDelete{};
    bool denyPurge{};
    // New messages can replace all older ones, or those of their subject.
    bool allowsRollup{};
    // Messages can say how long they stay.
    bool allowsTtl{};
    // How long a marker stays in place of the last message of a subject whose
    // time is over. 0 means that there are none.
    int64_t deleteMarkerTtl{};
    // Clients can read messages with a DirectGet.
    bool allowDirect{};
    // For what is stored.
    std::optional<Renaming> subjectTransform{};
    // Where to send a copy of each new message.
    std::optional<Renaming> republish{};
    uint64_t firstSequence{};
    // These mean nothing yet, but clients see them again.
    std::string compression{ "none" };
    nlohmann::json placement{};
    nlohmann::json consumerLimits = nlohmann::json::object ();
    std::map<std::string, std::string> metadata;

    // What the client asked for, but is not there yet.
    std::vector<std::string> unsupported;
    bool mirrorDirectWithoutMirror{};
    // The client wants an error instead of a correction. Not a part of the
    // stream.
    bool pedantic{};

    bool operator== (const StreamConfig&) const = default;
};

// Whether the headers of a request ask for no newer level than this one.
bool supportsRequiredLevel (std::string_view headers);

// Throws JetStreamError when the request is not valid JSON for a stream.
StreamConfig readStreamConfig (std::string_view request, bool strict);

// Nothing when it has no effect. Throws std::invalid_argument when it is not
// valid.
std::optional<SubjectTransform> makeTransform (const StreamConfig::Renaming& renaming);

// With `serverMetadata`, also says which server this is.
nlohmann::json toJson (const StreamConfig& config, bool serverMetadata);

// Checks the settings and fills in defaults. A `maxDuplicateWindow` of 0 means
// no limit. Throws JetStreamError.
void validate (StreamConfig& config, const JetStreamLimits& limits, int64_t maxDuplicateWindow);

// There is only one server. Throws JetStreamError.
void requireNoReplicas (const StreamConfig& config);

// Whether an existing stream can get these settings, which are already
// validated. Throws JetStreamError.
void validateUpdate (const StreamConfig& old, StreamConfig& config);

// Adds what clients can see of streams and consumers. It must not be a part of
// what they send.
void setMetadata (std::map<std::string, std::string>& metadata, int level = 0);
void setMetadata (StreamConfig& config);
// Which server this is.
void addServerMetadata (nlohmann::json& metadata);

} // namespace stanxx
