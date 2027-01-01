#include "consumer_api.h"
#include "json_object.h"
#include "random_text.h"
#include <algorithm>
#include <utility>

namespace stanxx {

namespace {

using nlohmann::json;

JetStreamError notFound () {
    return { 404, 10014, "consumer not found" };
}

// In a work queue, each message is for exactly one consumer. `others` are those
// that are there already, without this one.
void checkPartition (const ConsumerConfig& config,
std::span<const ConsumerConfig* const> others) {
    const auto filters = config.allFilters ();
    if (filters.empty () && !others.empty ()) {
        throw JetStreamError (400, 10099,
        "multiple non-filtered consumers not allowed on workqueue stream");
    }
    for (const auto* other : others) {
        const auto theirs = other->allFilters ();
        if (theirs.empty () || std::ranges::any_of (filters, [&theirs] (const auto& filter) {
                return std::ranges::any_of (theirs, [&filter] (const auto& used) {
                    return intersect (filter, used).has_value ();
                });
            })) {
            throw JetStreamError (400, 10100, "filtered consumer not unique on workqueue stream");
        }
    }
}

json infoOfNew (Consumers& consumers, const std::string& name, Timestamp now) {
    json result            = consumers.info (name, true, now);
    const Consumer& actual = *consumers.find (name);
    // Like nats-server, also after an update that has nothing to do with it.
    if (actual.config ().isPaused (now)) {
        actual.sendPauseEvent (now);
    }
    return result;
}

} // namespace

std::string randomConsumerName () {
    return randomText (8);
}

ConsumerRequest readConsumerRequest (std::string_view body, bool strict) {
    const json parsed = parseRequest (body);
    JsonObject fields (parsed, "CreateConsumerRequest");
    ConsumerRequest result;
    std::string action;
    fields.read ("stream_name", result.stream);
    if (const auto* config = fields.take ("config")) {
        result.config = readConsumerConfig (*config, strict);
    }
    fields.read ("action", action);
    fields.read ("pedantic", result.isPedantic);
    fields.finish (strict);
    if (action == "create") {
        result.action = ConsumerRequest::Action::Create;
    } else if (action == "update") {
        result.action = ConsumerRequest::Action::Update;
    } else if (!action.empty ()) {
        throw JetStreamError::invalidJson ("unknown consumer action: \"" + action + "\"");
    }
    return result;
}

void checkSubject (ConsumerRequest& request, std::span<const std::string_view> tokens) {
    const bool isDurable = tokens[0] == "DURABLE";
    // Without a name in the subject, it can only be one that ends on its own.
    const bool hasName     = isDurable || tokens.size () > 2;
    ConsumerConfig& config = request.config;
    if (tokens[isDurable ? 2 : 1] != request.stream) {
        throw JetStreamError (400, 10056, "stream name in subject does not match request");
    }
    const std::string name =
    hasName ? std::string (tokens[isDurable ? 3 : 2]) : config.name;
    if (name.find_first_of ("\\/") != std::string::npos) {
        throw JetStreamError (400, 10127, "Consumer name can not contain path separators");
    }
    if (isDurable && config.durable.empty ()) {
        throw JetStreamError (400, 10018,
        "consumer expected to be durable but a durable name was not set");
    }
    if (hasName) {
        if (!config.durable.empty () && config.durable != name) {
            throw JetStreamError (400, 10017,
            "consumer name in subject does not match durable name in request");
        }
        config.name = name;
    } else if (!config.durable.empty ()) {
        throw JetStreamError (400,
        10020, "consumer expected to be ephemeral but a durable name was set in request");
    }
    if (!isDurable && tokens.size () > 3) {
        std::string filter;
        for (const auto token : tokens.subspan (3)) {
            filter += filter.empty () ? "" : ".";
            filter += token;
        }
        if (!config.filters.empty ()) {
            throw JetStreamError (400,
            10137, "consumer with multiple subject filters cannot use subject based API");
        }
        if (config.filter != filter) {
            throw JetStreamError (400,
            10131, "Consumer create request did not match filtered subject from create subject");
        }
    }
    if (config.replicas > 1) {
        throw JetStreamError (500, 10074, "replicas > 1 not supported in non-clustered mode");
    }
}

void checkNewConsumer (const ConsumerConfig& config,
const StreamConfig& stream,
const JetStreamLimits& limits,
std::span<const ConsumerConfig* const> others) {
    if (!config.isLimited ()) {
        return;
    }
    int64_t max         = stream.maxConsumers;
    const int64_t other = limits.maxConsumers.value_or (0);
    if (max <= 0 || (other > 0 && other < max)) {
        max = other;
    }
    if (max > 0 && others.size () >= static_cast<size_t> (max)) {
        throw JetStreamError (400, 10026, "maximum consumers limit reached");
    }
    if (stream.retention != StreamConfig::Retention::WorkQueue) {
        return;
    }
    if (config.ack != ConsumerConfig::AckPolicy::Explicit &&
    config.ack != ConsumerConfig::AckPolicy::FlowControl) {
        throw JetStreamError (400, 10098, "workqueue stream requires explicit ack");
    }
    if (config.deliver != ConsumerConfig::DeliverPolicy::All) {
        throw JetStreamError (400, 10101, "consumer must be deliver all on workqueue stream");
    }
    checkPartition (config, others);
}

bool prepareSourcing (ConsumerRequest& request,
const StreamConfig& stream,
const std::string& identity) {
    ConsumerConfig& config = request.config;
    if (config.isDirect && config.isSourcing && !config.name.empty ()) {
        if (stream.retention != StreamConfig::Retention::Limits) {
            // Messages must stay until the other stream has them.
            config.isDirect          = false;
            config.durable           = config.name;
            config.ack               = ConsumerConfig::AckPolicy::FlowControl;
            config.ackWait           = 0;
            config.maxDeliver        = 0;
            config.inactiveThreshold = 0;
        } else {
            // The last one can still be there.
            config.name += "-" + randomConsumerName ();
        }
    }
    if (config.isLimited ()) {
        return false;
    }
    if (!request.identity.empty () && request.identity != identity) {
        throw JetStreamError (
        400, 10225, "consumer's stream identity does not match: " + identity);
    }
    return true;
}

json createConsumer (Consumers& consumers,
const StreamConfig& stream,
const JetStreamLimits& limits,
ConsumerRequest request,
Timestamp now) {
    using Action           = ConsumerRequest::Action;
    ConsumerConfig& config = request.config;
    std::string name = config.durable.empty () ? config.name : config.durable;
    if (const Consumer* existing = name.empty () ? nullptr : consumers.find (name)) {
        // Only pauseConsumer () changes that.
        config.pauseUntil = existing->config ().pauseUntil;
        if (config.isSourcing && !config.durable.empty ()) {
            // It goes on where it is.
            config.deliver       = existing->config ().deliver;
            config.startSequence = existing->config ().startSequence;
            config.startTime     = existing->config ().startTime;
        }
    }
    setMetadata (config);
    validate (config, stream, limits, request.isPedantic);
    auto others              = consumers.limited ();
    const Consumer* existing = name.empty () ? nullptr : consumers.find (name);
    if (existing) {
        std::erase (others, &existing->config ());
        if (request.action == Action::Create && existing->config () != config) {
            throw JetStreamError (400, 10148, "consumer already exists");
        }
        if (stream.retention == StreamConfig::Retention::WorkQueue && config.isLimited ()) {
            checkPartition (config, others);
        }
        validateUpdate (existing->config (), config);
        const std::string& target = existing->config ().deliverSubject;
        if (config.deliverSubject != target && consumers.hasReader (target)) {
            // Somebody else would lose the messages.
            throw JetStreamError (400, 10013, "consumer name already in use");
        }
        if (existing->config () != config) {
            consumers.configure (name, std::move (config), now);
        }
        if (existing->config ().isSourcing) {
            // The other stream counts from the start.
            consumers.reset (name, 0);
        }
        return infoOfNew (consumers, name, now);
    }
    if (request.action == Action::Update) {
        throw JetStreamError (400, 10149, "consumer does not exist");
    }
    checkNewConsumer (config, stream, limits, others);
    while (name.empty () || consumers.find (name)) {
        name = randomConsumerName ();
    }
    consumers.add (name, std::move (config), now).sendActionEvent ("CREATED", "create");
    return infoOfNew (consumers, name, now);
}

json deleteConsumer (Consumers& consumers, std::string_view name) {
    if (!consumers.remove (name)) {
        throw notFound ();
    }
    return { { "success", true } };
}

json pauseConsumer (Consumers& consumers,
std::string_view name,
std::optional<Timestamp> until,
Timestamp now) {
    const Consumer* consumer = consumers.find (name);
    if (!consumer) {
        throw notFound ();
    }
    ConsumerConfig config = consumer->config ();
    config.pauseUntil     = until;
    setMetadata (config);
    if (config != consumer->config ()) {
        consumers.configure (consumer->name (), config, now);
    }
    const bool isPaused = config.isPaused (now);
    json result{ { "paused", isPaused },
        { "pause_until", until ? formatTime (*until) : NO_TIME } };
    if (isPaused) {
        result["pause_remaining"] = *until - now;
    }
    return result;
}

json unpinConsumer (Consumers& consumers, std::string_view name, const std::string& group) {
    const Consumer* consumer = consumers.find (name);
    if (!consumer) {
        throw notFound ();
    }
    if (!std::ranges::contains (consumer->config ().priorityGroups, group)) {
        throw JetStreamError (
        400, 10160, "Provided priority group does not exist for this consumer");
    }
    // Like nats-server, it does not matter which group the pinned client has,
    // or whether there is one.
    consumers.unpin (name, group);
    return json::object ();
}

json resetConsumer (Consumers& consumers, std::string_view name, std::string_view body, Timestamp now) {
    const json parsed = parseRequest (body);
    JsonObject fields (parsed, "JSApiConsumerResetRequest");
    uint64_t sequence = 0;
    // Ignores unknown fields, also when others must not, like nats-server.
    fields.read ("seq", sequence);
    sequence            = consumers.reset (name, sequence);
    json result         = consumers.info (name, true, now);
    result["reset_seq"] = sequence;
    return result;
}

json consumerInfo (Consumers& consumers, std::string_view name, Timestamp now) {
    if (!consumers.find (name)) {
        throw notFound ();
    }
    return consumers.info (name, true, now);
}

json listConsumers (Consumers& consumers, bool onlyNames, int64_t offset, Timestamp now) {
    const int64_t limit = onlyNames ? 1024 : 256;
    const auto names    = consumers.names ();
    const auto total    = static_cast<int64_t> (names.size ());
    offset              = std::clamp<int64_t> (offset, 0, total);
    json list           = json::array ();
    for (int64_t i = offset; i < total && i < offset + limit; i++) {
        list.push_back (
        onlyNames ? json (names[i]) : consumers.info (names[i], false, now));
    }
    return { { "total", total }, { "offset", offset }, { "limit", limit },
        { "consumers", std::move (list) } };
}

void checkConsumerLimits (const Consumers& consumers, const StreamConfig& stream) {
    const auto maxPending = stream.consumerLimits.value ("max_ack_pending", int64_t{});
    const auto maxThreshold =
    stream.consumerLimits.value ("inactive_threshold", int64_t{});
    std::string violating;
    for (const auto& name : consumers.names ()) {
        const auto& config = consumers.find (name)->config ();
        if (!config.isLimited ()) {
            continue;
        }
        if ((maxPending > 0 && config.maxAckPending > maxPending) ||
        (maxThreshold > 0 && config.inactiveThreshold > maxThreshold)) {
            violating += (violating.empty () ? "" : ", ") + name;
        }
    }
    if (!violating.empty ()) {
        throw JetStreamError (500, 10069, "change to limits violates consumers: " + violating);
    }
}

} // namespace stanxx
