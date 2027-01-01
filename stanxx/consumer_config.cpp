#include "consumer_config.h"
#include "duration.h"
#include "subject.h"
#include <algorithm>
#include <array>
#include <charconv>
#include <fmt/format.h>

namespace stanxx {

namespace {

constexpr int64_t MILLISECOND = 1'000'000;
constexpr int64_t SECOND      = 1000 * MILLISECOND;

// "undefined" is the same as nothing.
constexpr std::array DELIVER_POLICIES{ "all", "last", "last_per_subject", "new",
    "by_start_sequence", "by_start_time", "undefined" };
constexpr std::array ACK_POLICIES{ "none", "all", "explicit", "flow_control" };
constexpr std::array REPLAY_POLICIES{ "instant", "original" };
constexpr std::array PRIORITY_POLICIES{ "none", "overflow", "pinned_client", "prioritized" };

using enum ConsumerConfig::DeliverPolicy;
using AckPolicy = ConsumerConfig::AckPolicy;

// Such as "100%". Null when it is not valid. More than 100 is valid, and means
// all, like for nats-server.
std::optional<int> parsePercent (std::string_view text) {
    if (text.ends_with ('%')) {
        text.remove_suffix (1);
    }
    int result{};
    const char* end          = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return error == std::errc () && stop == end && result >= 0 ? std::optional (result) :
                                                                 std::nullopt;
}

void readUnsupported (JsonObject& fields, ConsumerConfig& config) {
    bool isSourcing = false;
    fields.read ("direct", config.isDirect);
    fields.read ("sourcing", isSourcing);
    const auto note = [&config] (bool isUsed, const char* name) {
        if (isUsed) {
            config.unsupported.emplace_back (name);
        }
    };
    note (config.isDirect, "direct");
    note (isSourcing, "sourcing");
}

} // namespace

int ConsumerConfig::samplePercent () const {
    return sampleFrequency.empty () ? 0 : parsePercent (sampleFrequency).value_or (0);
}

void checkPriorityGroup (std::string_view name) {
    constexpr size_t MAX_SIZE = 16;
    if (name.empty () || name.size () > MAX_SIZE ||
    name.find_first_not_of (
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    "0123456789/_=-") != std::string_view::npos) {
        throw JetStreamError (400,
        10162, "Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters");
    }
}

std::optional<Timestamp> withoutZero (std::optional<Timestamp> time) {
    return time == parseTime (NO_TIME) ? std::nullopt : time;
}

void setMetadata (ConsumerConfig& config) {
    const bool usesGroups = config.priority != ConsumerConfig::PriorityPolicy::None;
    setMetadata (config.metadata,
    config.ack == AckPolicy::FlowControl         ? 4 :
    config.pauseUntil.has_value () || usesGroups ? 1 :
                                                   0);
}

ConsumerConfig readConsumerConfig (const nlohmann::json& json, bool strict) {
    JsonObject fields (json, "CreateConsumerRequest.config");
    ConsumerConfig config;
    fields.read ("name", config.name);
    fields.read ("durable_name", config.durable);
    fields.read ("description", config.description);
    int deliver = 0;
    fields.read ("deliver_policy", DELIVER_POLICIES, deliver);
    config.deliver = DELIVER_POLICIES[deliver] == std::string_view ("undefined") ?
    All :
    static_cast<ConsumerConfig::DeliverPolicy> (deliver);
    fields.read ("opt_start_seq", config.startSequence);
    fields.read ("opt_start_time", config.startTime);
    fields.read ("ack_policy", ACK_POLICIES, config.ack);
    fields.read ("replay_policy", REPLAY_POLICIES, config.replay);
    fields.read ("ack_wait", config.ackWait);
    fields.read ("backoff", config.backoff);
    fields.read ("max_deliver", config.maxDeliver);
    fields.read ("filter_subject", config.filter);
    fields.read ("filter_subjects", config.filters);
    fields.read ("max_waiting", config.maxWaiting);
    fields.read ("max_ack_pending", config.maxAckPending);
    fields.read ("max_batch", config.maxBatch);
    fields.read ("max_expires", config.maxExpires);
    fields.read ("max_bytes", config.maxBytes);
    fields.read ("inactive_threshold", config.inactiveThreshold);
    fields.read ("num_replicas", config.replicas);
    fields.read ("headers_only", config.headersOnly);
    fields.read ("mem_storage", config.inMemory);
    fields.read ("metadata", config.metadata);
    fields.read ("deliver_subject", config.deliverSubject);
    fields.read ("deliver_group", config.deliverGroup);
    fields.read ("idle_heartbeat", config.heartbeat);
    fields.read ("flow_control", config.flowControl);
    fields.read ("rate_limit_bps", config.rateLimit);
    fields.read ("sample_freq", config.sampleFrequency);
    fields.read ("pause_until", config.pauseUntil);
    config.pauseUntil = withoutZero (config.pauseUntil);
    fields.read ("priority_policy", PRIORITY_POLICIES, config.priority);
    fields.read ("priority_groups", config.priorityGroups);
    fields.read ("priority_timeout", config.priorityTimeout);
    readUnsupported (fields, config);
    fields.finish (strict);
    return config;
}

nlohmann::json toJson (const ConsumerConfig& config, bool serverMetadata) {
    nlohmann::json j{
        { "deliver_policy", nameOf (DELIVER_POLICIES, config.deliver) },
        { "ack_policy", nameOf (ACK_POLICIES, config.ack) },
        { "replay_policy", nameOf (REPLAY_POLICIES, config.replay) },
        { "num_replicas", config.replicas },
    };
    // Left out when they are not set, like nats-server does.
    const auto add = [&j] (const char* name, const auto& value) {
        if (value != std::decay_t<decltype (value)>{}) {
            j[name] = value;
        }
    };
    add ("name", config.name);
    add ("durable_name", config.durable);
    add ("description", config.description);
    add ("opt_start_seq", config.startSequence);
    if (config.startTime) {
        j["opt_start_time"] = formatTime (*config.startTime);
    }
    add ("ack_wait", config.ackWait);
    add ("backoff", config.backoff);
    add ("max_deliver", config.maxDeliver);
    add ("filter_subject", config.filter);
    add ("filter_subjects", config.filters);
    add ("max_waiting", config.maxWaiting);
    add ("max_ack_pending", config.maxAckPending);
    add ("max_batch", config.maxBatch);
    add ("max_expires", config.maxExpires);
    add ("max_bytes", config.maxBytes);
    add ("inactive_threshold", config.inactiveThreshold);
    add ("headers_only", config.headersOnly);
    add ("mem_storage", config.inMemory);
    add ("metadata", config.metadata);
    add ("deliver_subject", config.deliverSubject);
    add ("deliver_group", config.deliverGroup);
    add ("idle_heartbeat", config.heartbeat);
    add ("flow_control", config.flowControl);
    add ("rate_limit_bps", config.rateLimit);
    add ("sample_freq", config.sampleFrequency);
    if (config.pauseUntil) {
        j["pause_until"] = formatTime (*config.pauseUntil);
    }
    if (config.priority != ConsumerConfig::PriorityPolicy::None) {
        j["priority_policy"] = nameOf (PRIORITY_POLICIES, config.priority);
    }
    add ("priority_groups", config.priorityGroups);
    add ("priority_timeout", config.priorityTimeout);
    if (serverMetadata) {
        addServerMetadata (j["metadata"]);
    }
    return j;
}

namespace {

void require (bool condition, int code, const std::string& error) {
    if (!condition) {
        throw JetStreamError (400, code, error);
    }
}

void requireConfig (bool condition, const std::string& error) {
    if (!condition) {
        throw JetStreamError::invalidConfig (error);
    }
}

void fillInDefaults (ConsumerConfig& config,
const StreamConfig& stream,
const JetStreamLimits& limits,
bool isPedantic) {
    const auto correct = [isPedantic] (bool isWrong, const std::string& error) {
        if (isWrong && isPedantic) {
            throw JetStreamError::pedantic (error);
        }
        return isWrong;
    };
    if (correct (config.maxDeliver < -1, "max_deliver must be set to -1") ||
    config.maxDeliver == 0) {
        config.maxDeliver = -1;
    }
    if (correct (config.maxWaiting < 0, "max_waiting must not be negative")) {
        config.maxWaiting = 0;
    }
    if (correct (config.maxAckPending < -1, "max_ack_pending must be set to -1")) {
        config.maxAckPending = -1;
    }
    for (auto [name, value] : { std::pair ("max_batch", &config.maxBatch),
         std::pair ("max_expires", &config.maxExpires),
         std::pair ("max_bytes", &config.maxBytes),
         std::pair ("idle_heartbeat", &config.heartbeat),
         std::pair ("inactive_threshold", &config.inactiveThreshold),
         std::pair ("priority_timeout", &config.priorityTimeout) }) {
        if (correct (*value < 0, std::string (name) + " must not be negative")) {
            *value = 0;
        }
    }

    const bool isConfirmed =
    config.ack == AckPolicy::Explicit || config.ack == AckPolicy::All;
    if (config.maxWaiting == 0 && !config.isPush ()) {
        config.maxWaiting = 512;
    }
    if (config.ackWait == 0 && isConfirmed) {
        config.ackWait = 30 * SECOND;
    }
    if (!config.backoff.empty ()) {
        correct (config.ackWait != config.backoff[0],
        "first backoff value has to equal batch AckWait");
        config.ackWait = config.backoff[0];
    }
    for (auto [name, value] : { std::pair ("max_ack_pending", &config.maxAckPending),
         std::pair ("inactive_threshold", &config.inactiveThreshold) }) {
        const auto limit = stream.consumerLimits.value (name, int64_t{});
        if (*value == 0) {
            correct (limit > 0,
            std::string (name) + " must be set if it's configured in stream limits");
            *value = limit;
        }
    }
    if (config.maxAckPending == 0 && config.ack != AckPolicy::None) {
        const int64_t limit = limits.maxAckPending.value_or (0);
        config.maxAckPending = limit > 0 ? std::min<int64_t> (1000, limit) : 1000;
    }
    if (config.priority == ConsumerConfig::PriorityPolicy::PinnedClient &&
    config.priorityTimeout == 0) {
        config.priorityTimeout = 120 * SECOND;
    }
    if (config.ack == AckPolicy::FlowControl && !isPedantic) {
        config.flowControl = true;
        config.heartbeat   = config.heartbeat == 0 ? SECOND : config.heartbeat;
    }
}

void checkNames (const ConsumerConfig& config) {
    const auto isValid = [] (const std::string& name) {
        return name.find_first_of (" \t\r\n\f.*>\\/") == std::string::npos;
    };
    requireConfig (isValid (config.name),
    "consumer name can not contain '.', '*', '>', '\\', '/'");
    requireConfig (isValid (config.durable),
    "consumer durable name can not contain '.', '*', '>', '\\', '/'");
}

void checkFlowControlPolicy (const ConsumerConfig& config) {
    require (config.isPush (), 10218, "flow control ack policy requires a push based consumer");
    require (config.flowControl, 10219, "flow control ack policy requires flow control");
    requireConfig (config.heartbeat >= SECOND && config.heartbeat <= 60 * SECOND,
    "flow control ack policy heartbeat needs to be between 1s and 1m0s");
    require (config.maxAckPending > 0, 10220, "flow control ack policy requires max ack pending");
    require (config.ackWait == 0 && config.backoff.empty (), 10221,
    "flow control ack policy requires unset ack wait");
    require (config.maxDeliver <= 0, 10222, "flow control ack policy requires unset max deliver");
}

void checkPush (const ConsumerConfig& config, const StreamConfig& stream) {
    const auto& subject = config.deliverSubject;
    const auto tokens   = splitTokens (subject);
    require (std::ranges::none_of (tokens,
             [] (std::string_view token) { return token == "*" || token == ">"; }),
    10079, "consumer deliver subject has wildcards");
    // Longer ones could need more stack than there is.
    require (subject.size () <= MAX_SUBJECT && isPublishSubject (subject) &&
    subject.find_first_of (" \t\r\n\f") == std::string::npos &&
    !isReservedDestination (subject),
    10112, "invalid push consumer deliver subject");
    require (
    std::ranges::none_of (stream.subjects,
    [&subject] (const auto& pattern) { return isCoveredBy (subject, pattern); }),
    10081, "consumer deliver subject forms a cycle");
    require (config.maxWaiting == 0, 10080, "consumer in push mode can not set max waiting");
    require (config.maxAckPending <= 0 || config.ack != AckPolicy::None, 10082,
    "consumer requires ack policy for max ack pending");
    require (config.heartbeat == 0 || config.heartbeat >= 100 * MILLISECOND,
    10083, "consumer idle heartbeat needs to be >= 100ms");
}

void checkPull (const ConsumerConfig& config, const StreamConfig& stream) {
    require (stream.retention != StreamConfig::Retention::WorkQueue ||
    config.ack != AckPolicy::None,
    10084, "consumer in pull mode requires explicit ack policy on workqueue stream");
    require (config.rateLimit == 0, 10086, "consumer in pull mode can not have rate limit set");
    require (config.heartbeat == 0, 10088,
    "consumer idle heartbeat requires a push based consumer");
    require (!config.flowControl, 10089, "consumer flow control requires a push based consumer");
    require (config.maxExpires == 0 || config.maxExpires >= MILLISECOND, 10115,
    "consumer max request expires needs to be >= 1ms");
}

void checkLimits (const ConsumerConfig& config,
const StreamConfig& stream,
const JetStreamLimits& limits) {
    for (const int64_t limit : { limits.maxAckPending.value_or (0),
         stream.consumerLimits.value ("max_ack_pending", int64_t{}) }) {
        require (limit <= 0 || config.maxAckPending <= limit, 10121,
        fmt::format ("consumer max ack pending exceeds system limit of {}", limit));
    }
    const auto limit = stream.consumerLimits.value ("inactive_threshold", int64_t{});
    require (limit <= 0 || config.inactiveThreshold <= limit, 10153,
    "consumer inactive threshold exceeds system limit of " + formatDuration (limit));
}

void checkFilters (const ConsumerConfig& config) {
    require (config.filter.empty () || config.filters.empty (), 10136,
    "consumer cannot have both FilterSubject and FilterSubjects specified");
    require (!std::ranges::contains (config.filters, ""), 10139,
    "consumer filter in FilterSubjects cannot be empty");
    const auto filters = config.allFilters ();
    SubjectTree<const std::string*> all;
    for (const auto& filter : filters) {
        // Longer ones could need more stack than there is.
        requireConfig (filter.size () <= MAX_SUBJECT,
        fmt::format ("subject is too long, maximum allowed is {}", MAX_SUBJECT));
        requireConfig (filter.find_first_of (" \t\r\n\f") == std::string::npos &&
        all.insert (filter, &filter),
        "invalid subject");
    }
    for (const auto& filter : filters) {
        // Only when one is a part of another one, like in nats-server.
        all.matchCovering (filter, [&filter] (const std::string* other) {
            require (other == &filter, 10138, "consumer subject filters cannot overlap");
        });
    }
}

void checkStart (const ConsumerConfig& config) {
    constexpr std::array NAMES{ "all", "last", "last per subject", "new",
        "by start sequence", "by start time" };
    const auto check = [&config, &NAMES] (bool condition, const std::string& text) {
        require (condition, 10094,
        fmt::format ("consumer delivery policy is deliver {}, but optional {}",
        nameOf (NAMES, config.deliver), text));
    };
    const bool bySequence = config.deliver == ByStartSequence;
    const bool byTime     = config.deliver == ByStartTime;
    check (!bySequence || config.startSequence > 0, "start sequence is not set");
    check (!byTime || config.startTime, "start time is not set");
    check (bySequence || config.startSequence == 0,
    byTime ? "start start sequence is also set" : "start sequence is also set");
    check (byTime || !config.startTime, "start time is also set");
    check (config.deliver != LastPerSubject || !config.allFilters ().empty (),
    "filter subject is not set");
    // Counting would start again at 0 at some time.
    requireConfig (config.startSequence <= MAX_SEQUENCE, "start sequence is too high");
}

void checkPriority (const ConsumerConfig& config) {
    if (config.priority != ConsumerConfig::PriorityPolicy::None) {
        require (!config.isPush (), 10178, "priority groups can not be used with push consumers");
        require (!config.priorityGroups.empty (), 10159,
        "Setting PriorityPolicy requires at least one PriorityGroup to be set");
        for (const auto& group : config.priorityGroups) {
            require (!group.empty (), 10161, "Group name cannot be an empty string");
            checkPriorityGroup (group);
        }
        return;
    }
    require (config.priorityGroups.empty (), 10196,
    "consumer can not have priority groups when policy is none");
    require (config.priorityTimeout == 0, 10197,
    "PinnedTTL cannot be set when PriorityPolicy is none");
}

} // namespace

// In the order of nats-server, because clients see only the first error.
void validate (ConsumerConfig& config,
const StreamConfig& stream,
const JetStreamLimits& limits,
bool isPedantic) {
    constexpr size_t MAX_NAME = 255, MAX_DESCRIPTION = 4096, MAX_METADATA = 128 * 1024;
    fillInDefaults (config, stream, limits, isPedantic);
    checkNames (config);
    require (config.replicas >= 0, 10133, "replicas count cannot be negative");
    require (
    std::ranges::all_of (config.backoff, [] (int64_t wait) { return wait >= 0; }),
    10184, "consumer backoff needs to be positive");
    require (config.ackWait >= 0, 10183, "consumer ack wait needs to be positive");
    if (config.ack == AckPolicy::FlowControl) {
        checkFlowControlPolicy (config);
    }
    // Like in nats-server, they can be equal, whatever the text says.
    require (config.maxDeliver < 0 ||
    config.backoff.size () <= static_cast<size_t> (config.maxDeliver),
    10116, "max deliver is required to be > length of backoff values");
    require (config.description.size () <= MAX_DESCRIPTION, 10107,
    fmt::format ("consumer description is too long, maximum allowed is {}", MAX_DESCRIPTION));
    if (config.isPush ()) {
        checkPush (config, stream);
    } else {
        checkPull (config, stream);
    }
    checkLimits (config, stream, limits);
    require (!config.isDirect || config.isPush (), 10090,
    "consumer direct requires a push based consumer");
    require (!config.isDirect || config.durable.empty (), 10091,
    "consumer direct requires an ephemeral consumer");
    checkFilters (config);
    checkStart (config);
    require (config.sampleFrequency.empty () || parsePercent (config.sampleFrequency),
    10095, "failed to parse consumer sampling configuration: " + config.sampleFrequency);
    require (!config.flowControl || config.heartbeat > 0, 10108,
    "consumer with flow control also needs heartbeats");
    require (config.durable.empty () || config.name.empty () ||
    config.durable == config.name,
    10132, "Consumer Durable and Name have to be equal if both are provided");
    size_t size = 0;
    for (const auto& [key, value] : config.metadata) {
        size += key.size () + value.size ();
    }
    require (size <= MAX_METADATA, 10135, "consumer metadata exceeds maximum size of 128KB");
    checkPriority (config);
    // Like in nats-server, not for the name of a temporary one.
    require (config.durable.size () <= MAX_NAME, 10102,
    fmt::format ("consumer name is too long, maximum allowed is {}", MAX_NAME));

    if (!config.unsupported.empty ()) {
        // Must not look as if it worked.
        throw JetStreamError (500, 10012,
        "not supported by this server yet: " + config.unsupported.front ());
    }
    if (config.durable.empty () && config.inactiveThreshold == 0) {
        config.inactiveThreshold = 5 * SECOND;
    }
}

void validateUpdate (const ConsumerConfig& old, const ConsumerConfig& config) {
    const auto requireSame = [&old, &config] (auto field, const char* name) {
        if (old.*field != config.*field) {
            throw JetStreamError (500, 10012, std::string (name) + " can not be updated");
        }
    };
    requireSame (&ConsumerConfig::deliver, "deliver policy");
    requireSame (&ConsumerConfig::inMemory, "storage type");
    requireSame (&ConsumerConfig::startSequence, "start sequence");
    requireSame (&ConsumerConfig::startTime, "start time");
    requireSame (&ConsumerConfig::ack, "ack policy");
    requireSame (&ConsumerConfig::replay, "replay policy");
    requireSame (&ConsumerConfig::heartbeat, "heart beats");
    requireSame (&ConsumerConfig::flowControl, "flow control");
    if (old.isPush () != config.isPush ()) {
        throw JetStreamError (500, 10012,
        old.isPush () ? "can not update push consumer to pull based" :
                        "can not update pull consumer to push based");
    }
    requireSame (&ConsumerConfig::maxWaiting, "max waiting");
}

} // namespace stanxx
