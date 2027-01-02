#include "stream_config.h"
#include "info.h"
#include "json_object.h"
#include "message_headers.h"
#include "subject.h"
#include "subject_set.h"
#include <algorithm>
#include <array>
#include <charconv>
#include <fmt/format.h>

namespace stanxx {

namespace {

constexpr int64_t MILLISECOND  = 1'000'000;
constexpr int64_t SECOND       = 1000 * MILLISECOND;
constexpr int64_t MAX_REPLICAS = 5;

constexpr const char* LEVEL_KEY          = "_nats.req.level";
constexpr const char* SERVER_VERSION_KEY = "_nats.ver";
constexpr const char* SERVER_LEVEL_KEY   = "_nats.level";

constexpr std::array RETENTIONS{ "limits", "interest", "workqueue" };
constexpr std::array DISCARDS{ "old", "new" };
constexpr std::array STORAGES{ "file", "memory" };

void readPlacement (JsonObject& fields, StreamConfig& config, bool strict) {
    if (const auto* value = fields.take ("placement")) {
        JsonObject inner (*value, "Placement");
        std::string cluster, preferred;
        std::vector<std::string> tags;
        inner.read ("cluster", cluster);
        inner.read ("preferred", preferred);
        inner.read ("tags", tags);
        inner.finish (strict);
        if (!preferred.empty ()) {
            config.placement["preferred"] = preferred;
        }
        if (!cluster.empty ()) {
            config.placement["cluster"] = cluster;
        }
        if (!tags.empty ()) {
            config.placement["tags"] = tags;
        }
    }
}

void readConsumerLimits (JsonObject& fields, StreamConfig& config, bool strict) {
    if (const auto* value = fields.take ("consumer_limits")) {
        JsonObject inner (*value, "StreamConsumerLimits");
        for (const char* name : { "inactive_threshold", "max_ack_pending" }) {
            int64_t limit = 0;
            inner.read (name, limit);
            if (limit != 0) {
                config.consumerLimits[name] = limit;
            }
        }
        inner.finish (strict);
    }
}

std::optional<Renaming>
readRenaming (JsonObject& fields, std::string_view name, const char* type, bool strict) {
    const auto* value = fields.take (name);
    if (!value) {
        return std::nullopt;
    }
    JsonObject inner (*value, type);
    Renaming result;
    inner.read ("src", result.source);
    inner.read ("dest", result.destination);
    if (name == "republish") {
        inner.read ("headers_only", result.headersOnly);
    }
    inner.finish (strict);
    return result;
}

void readSources (JsonObject& fields, StreamConfig& config, bool strict) {
    if (const auto* mirror = fields.take ("mirror")) {
        config.mirror = readSource (*mirror, strict);
    }
    fields.read ("mirror_direct", config.mirrorDirect);
    if (const auto* sources = fields.take ("sources")) {
        if (!sources->is_array ()) {
            throw JetStreamError::invalidJson (
            "can not unmarshal the value of sources");
        }
        for (const auto& source : *sources) {
            // Without a name, so it is refused later, like in nats-server.
            config.sources.push_back (
            source.is_null () ? SourceConfig{} : readSource (source, strict));
        }
    }
}

bool readPersistMode (JsonObject& fields) {
    const auto* mode = fields.takeAny ("persist_mode");
    if (!mode || *mode == "default" || *mode == "") {
        return false;
    }
    if (*mode != "async") {
        throw JetStreamError::invalidJson (
        "can not unmarshal the value of persist_mode");
    }
    return true;
}

} // namespace

StreamConfig readStreamConfig (std::string_view request, bool strict) {
    const nlohmann::json json = parseRequest (request);
    JsonObject fields (json, "StreamConfigRequest");
    StreamConfig config;
    fields.read ("name", config.name);
    fields.read ("description", config.description);
    fields.read ("subjects", config.subjects);
    fields.read ("retention", RETENTIONS, config.retention);
    fields.read ("discard", DISCARDS, config.discard);
    fields.read ("storage", STORAGES, config.storage);
    fields.read ("max_consumers", config.maxConsumers);
    fields.read ("max_msgs", config.maxMessages);
    fields.read ("max_bytes", config.maxBytes);
    fields.read ("max_msgs_per_subject", config.maxMessagesPerSubject);
    fields.read ("max_msg_size", config.maxMessageSize);
    fields.read ("max_age", config.maxAge);
    fields.read ("duplicate_window", config.duplicateWindow);
    fields.read ("num_replicas", config.replicas);
    if (config.maxMessageSize < INT32_MIN || config.maxMessageSize > INT32_MAX) {
        throw JetStreamError::invalidJson ("json: cannot unmarshal number " +
        std::to_string (config.maxMessageSize) +
        " into Go struct field StreamConfigRequest.max_msg_size of type int32");
    }
    fields.read ("no_ack", config.noAck);
    fields.read ("discard_new_per_subject", config.discardNewPerSubject);
    fields.read ("sealed", config.sealed);
    fields.read ("deny_delete", config.denyDelete);
    fields.read ("deny_purge", config.denyPurge);
    fields.read ("allow_rollup_hdrs", config.allowsRollup);
    fields.read ("allow_msg_ttl", config.allowsTtl);
    fields.read ("allow_atomic", config.allowsAtomic);
    fields.read ("allow_msg_counter", config.allowsCounter);
    fields.read ("subject_delete_marker_ttl", config.deleteMarkerTtl);
    fields.read ("first_seq", config.firstSequence);
    fields.read ("metadata", config.metadata);
    if (const auto* value = fields.takeAny ("compression")) {
        config.compression = value->is_string () ? value->get<std::string> () : "";
        if (config.compression != "none" && config.compression != "s2") {
            throw JetStreamError::invalidJson ("unknown compression algorithm");
        }
    }
    fields.read ("pedantic", config.pedantic);
    readPlacement (fields, config, strict);
    readConsumerLimits (fields, config, strict);
    fields.read ("allow_direct", config.allowDirect);
    config.subjectTransform =
    readRenaming (fields, "subject_transform", "SubjectTransformConfig", strict);
    config.republish = readRenaming (fields, "republish", "RePublish", strict);
    readSources (fields, config, strict);
    fields.read ("allow_msg_schedules", config.allowsSchedules);
    fields.read ("allow_batched", config.allowsFastBatches);
    config.isAsync = readPersistMode (fields);
    fields.finish (strict);
    return config;
}

nlohmann::json toJson (const StreamConfig& config, bool serverMetadata) {
    nlohmann::json j{
        { "name", config.name },
        { "retention", nameOf (RETENTIONS, config.retention) },
        { "max_consumers", config.maxConsumers },
        { "max_msgs", config.maxMessages },
        { "max_bytes", config.maxBytes },
        { "max_age", config.maxAge },
        { "max_msgs_per_subject", config.maxMessagesPerSubject },
        { "max_msg_size", config.maxMessageSize },
        { "discard", nameOf (DISCARDS, config.discard) },
        { "storage", nameOf (STORAGES, config.storage) },
        { "num_replicas", config.replicas },
        { "compression", config.compression },
        { "allow_direct", config.allowDirect },
        { "mirror_direct", config.mirrorDirect },
        { "sealed", config.sealed },
        { "deny_delete", config.denyDelete },
        { "deny_purge", config.denyPurge },
        { "allow_rollup_hdrs", config.allowsRollup },
        { "allow_msg_ttl", config.allowsTtl },
        { "consumer_limits", config.consumerLimits },
        { "metadata", config.metadata },
    };
    // Left out when they are not set, like nats-server does.
    if (!config.subjects.empty ()) {
        j["subjects"] = config.subjects;
    }
    if (config.duplicateWindow > 0) {
        j["duplicate_window"] = config.duplicateWindow;
    }
    if (!config.description.empty ()) {
        j["description"] = config.description;
    }
    if (config.noAck) {
        j["no_ack"] = true;
    }
    if (config.discardNewPerSubject) {
        j["discard_new_per_subject"] = true;
    }
    if (config.allowsAtomic) {
        j["allow_atomic"] = true;
    }
    if (config.allowsCounter) {
        j["allow_msg_counter"] = true;
    }
    if (config.allowsSchedules) {
        j["allow_msg_schedules"] = true;
    }
    if (config.allowsFastBatches) {
        j["allow_batched"] = true;
    }
    if (config.isAsync) {
        j["persist_mode"] = "async";
    }
    if (config.deleteMarkerTtl > 0) {
        j["subject_delete_marker_ttl"] = config.deleteMarkerTtl;
    }
    if (config.firstSequence > 0) {
        j["first_seq"] = config.firstSequence;
    }
    if (const auto& transform = config.subjectTransform) {
        j["subject_transform"] = { { "src", transform->source },
            { "dest", transform->destination } };
    }
    if (const auto& republish = config.republish) {
        j["republish"] = { { "src", republish->source }, { "dest", republish->destination } };
        if (republish->headersOnly) {
            j["republish"]["headers_only"] = true;
        }
    }
    if (config.mirror) {
        j["mirror"] = toJson (*config.mirror);
    }
    for (const auto& source : config.sources) {
        j["sources"].push_back (toJson (source));
    }
    if (!config.placement.is_null ()) {
        j["placement"] = config.placement;
    }
    if (serverMetadata) {
        addServerMetadata (j["metadata"]);
    }
    return j;
}

namespace {

void require (bool condition, const std::string& error) {
    if (!condition) {
        throw JetStreamError::invalidConfig (error);
    }
}

void checkTexts (const StreamConfig& config) {
    constexpr size_t MAX_NAME = 255, MAX_DESCRIPTION = 4096, MAX_METADATA = 128 * 1024;
    require (isAssetName (config.name),
    "stream name is required and can not contain '.', '*', '>', '\\', '/'");
    require (config.name.size () <= MAX_NAME,
    fmt::format ("stream name is too long, maximum allowed is {}", MAX_NAME));
    require (config.description.size () <= MAX_DESCRIPTION,
    fmt::format ("stream description is too long, maximum allowed is {}", MAX_DESCRIPTION));
    size_t size = 0;
    for (const auto& [key, value] : config.metadata) {
        size += key.size () + value.size ();
    }
    require (size <= MAX_METADATA,
    fmt::format ("stream metadata exceeds maximum size of {} bytes", MAX_METADATA));
}

void fillInLimits (StreamConfig& config) {
    for (auto [name, value] : { std::pair ("max_msgs", &config.maxMessages),
         std::pair ("max_msgs_per_subject", &config.maxMessagesPerSubject),
         std::pair ("max_bytes", &config.maxBytes),
         std::pair ("max_msg_size", &config.maxMessageSize),
         std::pair ("max_consumers", &config.maxConsumers) }) {
        if (*value < -1 && config.pedantic) {
            throw JetStreamError::pedantic (std::string (name) + " must be set to -1");
        }
        *value = *value <= 0 ? -1 : *value;
    }
}

void checkTimes (StreamConfig& config, int64_t maxWindow) {
    constexpr int64_t SHORTEST = 100 * MILLISECOND;
    require (config.maxAge >= 0, "max age can not be negative");
    require (config.maxAge == 0 || config.maxAge >= SHORTEST, "max age needs to be >= 100ms");
    const bool hasOrigin = config.mirror || !config.sources.empty ();
    if (config.duplicateWindow == 0 && !hasOrigin) {
        int64_t window = 120 * SECOND;
        if (maxWindow > 0 && window > maxWindow) {
            if (config.pedantic) {
                throw JetStreamError::pedantic (
                "duplicate window limits are higher than current limits");
            }
            window = maxWindow;
        }
        if (config.maxAge != 0 && config.maxAge < window) {
            if (config.pedantic) {
                throw JetStreamError::pedantic (
                "duplicate window cannot be bigger than max age");
            }
            window = config.maxAge;
        }
        config.duplicateWindow = window;
    }
    require (config.duplicateWindow >= 0, "duplicates window can not be negative");
    require (config.maxAge == 0 || config.duplicateWindow <= config.maxAge,
    "duplicates window can not be larger then max age");
    require (maxWindow <= 0 || config.duplicateWindow <= maxWindow,
    fmt::format ("duplicates window can not be larger then server limit of {}s",
    static_cast<double> (maxWindow) / static_cast<double> (SECOND)));
    require (config.duplicateWindow >= SHORTEST || (hasOrigin && config.duplicateWindow == 0),
    "duplicates window needs to be >= 100ms");
}

void checkCounter (const StreamConfig& config) {
    if (!config.allowsCounter) {
        return;
    }
    require (config.discard == StreamConfig::Discard::Old,
    "counter stream cannot use discard new");
    require (!config.allowsTtl, "counter stream cannot use message TTLs");
    require (!config.allowsSchedules, "counter stream cannot use message schedules");
    require (config.retention == StreamConfig::Retention::Limits,
    "counter stream can only use limits retention");
}

void checkDeleteMarkers (StreamConfig& config) {
    require (config.deleteMarkerTtl >= 0, "subject delete marker TTL must not be negative");
    if (config.deleteMarkerTtl == 0) {
        return;
    }
    require (config.deleteMarkerTtl >= SECOND,
    "subject delete marker TTL must be at least 1 second");
    require (config.allowsTtl || !config.pedantic,
    "subject delete marker cannot be set if message TTLs are disabled");
    config.allowsTtl = true;
    if (!config.allowsRollup) {
        require (!config.pedantic, "subject delete marker cannot be set if roll-ups are disabled");
        config.allowsRollup = true;
        config.denyPurge    = false;
    }
}

void checkSchedules (StreamConfig& config) {
    if (!config.allowsSchedules) {
        return;
    }
    require (config.discard == StreamConfig::Discard::Old,
    "message scheduling cannot use discard new");
    if (!config.allowsRollup) {
        require (!config.pedantic, "message scheduling cannot be set if roll-ups are disabled");
        config.allowsRollup = true;
        config.denyPurge    = false;
    }
}

void checkPersistMode (const StreamConfig& config) {
    if (!config.isAsync) {
        return;
    }
    require (config.storage == StreamConfig::Storage::File,
    "async persist mode is only supported on file storage");
    require (config.replicas <= 1, "async persist mode is not supported on replicated streams");
    require (!config.allowsAtomic,
    "async persist mode is not supported with atomic batch publish");
}

// Longer ones could need more stack than there is.
void checkLength (std::string_view subject) {
    require (subject.size () <= MAX_SUBJECT,
    fmt::format ("subject is too long, maximum allowed is {}", MAX_SUBJECT));
}

void checkSubjects (StreamConfig& config) {
    // Others need none of their own.
    if (config.subjects.empty () && !config.mirror && config.sources.empty ()) {
        config.subjects.push_back (config.name);
    }
    const auto overlaps = [] (std::string_view a, std::string_view b) {
        return intersect (a, b).has_value ();
    };
    SubjectSet all;
    for (size_t i = 0; i < config.subjects.size (); i++) {
        const auto& subject = config.subjects[i];
        checkLength (subject);
        if (isSubscriptionSubject (subject)) {
            all.add (subject, i);
        }
    }
    for (size_t i = 0; i < config.subjects.size (); i++) {
        const auto& subject = config.subjects[i];
        require (isSubscriptionSubject (subject) &&
        subject.find_first_of (" \t\r\n\f") == std::string::npos,
        "invalid subject");
        require (subject != ">" || config.noAck,
        "capturing all subjects requires no-ack to be true");
        if (!config.noAck) {
            // The confirmations and answers would end up in the stream.
            const bool isEvent = isCoveredBy (subject, "$JS.EVENT.>");
            for (const char* space : { "$JS.>", "$JSC.>", "$NRG.>" }) {
                require (isEvent || !overlaps (subject, space),
                "subjects that overlap with jetstream api require no-ack to be "
                "true");
            }
            require (!overlaps (subject, "$SYS.>") || isCoveredBy (subject, "$SYS.ACCOUNT.>"),
            "subjects that overlap with system api require no-ack to be true");
        }
        if (const auto other = all.findOverlap (subject, i + 1)) {
            throw JetStreamError::invalidConfig (fmt::format (
            "subject {} overlaps with {}", nlohmann::json (subject).dump (),
            nlohmann::json (config.subjects[*other]).dump ()));
        }
    }
}

void checkTransform (const StreamConfig& config) {
    const auto& transform = config.subjectTransform;
    if (!transform) {
        return;
    }
    checkLength (transform->source);
    checkLength (transform->destination);
    if (!transform->source.empty () && !isSubscriptionSubject (transform->source)) {
        throw JetStreamError (400, 10155,
        "stream transform source: invalid subject " + transform->source);
    }
    try {
        makeTransform (*transform);
    } catch (const std::invalid_argument& error) {
        throw JetStreamError (
        400, 10156, std::string ("stream transform: ") + error.what ());
    }
}

void checkRepublish (StreamConfig& config) {
    if (!config.republish) {
        return;
    }
    auto& [source, destination, headersOnly] = *config.republish;
    checkLength (source);
    checkLength (destination);
    if (source.empty ()) {
        if (config.pedantic) {
            throw JetStreamError::pedantic (
            "republish source can not be empty");
        }
        source = ">";
    }
    const auto& transform = config.subjectTransform;
    if (source == ">" && destination == ">" && transform &&
    config.subjects.size () == 1 && transform->source == config.subjects[0]) {
        if (config.pedantic) {
            throw JetStreamError::pedantic (
            "implicit republish based on subject transform");
        }
        // Everything has another subject by then.
        source = destination = transform->destination;
    }
    require (std::ranges::none_of (config.subjects,
             [&destination] (const auto& subject) {
                 return intersect (destination, subject).has_value ();
             }),
    "stream configuration for republish destination forms a cycle");
    try {
        makeTransform (*config.republish);
    } catch (const std::invalid_argument&) {
        throw JetStreamError::invalidConfig (
        fmt::format ("stream configuration for republish with transform from "
                     "'{}' to '{}' not valid",
        source, destination));
    }
}

} // namespace

bool supportsRequiredLevel (std::string_view headers) {
    const auto level = findHeader (headers, "Nats-Required-Api-Level");
    if (level.empty ()) {
        return true;
    }
    int number{};
    const char* end          = level.data () + level.size ();
    const auto [stop, error] = std::from_chars (level.data (), end, number);
    return error == std::errc () && stop == end && number <= JETSTREAM_API_LEVEL;
}

void validate (StreamConfig& config,
const JetStreamLimits& limits,
int64_t maxDuplicateWindow,
const StreamLookup& find) {
    checkTexts (config);
    if (config.replicas == 0) {
        config.replicas = 1;
    }
    require (config.replicas <= MAX_REPLICAS,
    fmt::format ("maximum replicas is {}", MAX_REPLICAS));
    if (config.replicas < 0) {
        throw JetStreamError (400, 10133, "replicas count cannot be negative");
    }
    // Counting would start again at 0 at some time.
    require (config.firstSequence <= MAX_SEQUENCE, "first sequence is too high");
    fillInLimits (config);
    checkTimes (config, maxDuplicateWindow);
    require (!config.denyPurge || !config.allowsRollup, "roll-ups require the purge permission");
    checkCounter (config);
    if (config.discardNewPerSubject) {
        require (config.discard == StreamConfig::Discard::New,
        "discard new per subject requires discard new policy to be set");
        require (config.maxMessagesPerSubject > 0,
        "discard new per subject requires max msgs per subject > 0");
    }
    checkDeleteMarkers (config);
    checkSchedules (config);
    checkPersistMode (config);
    checkSources (config, find);
    checkSubjects (config);

    const auto& maxBytes = config.storage == StreamConfig::Storage::Memory ?
    limits.maxMemoryStreamBytes :
    limits.maxStorageStreamBytes;
    if (limits.maxBytesRequired && config.maxBytes <= 0) {
        throw JetStreamError (
        400, 10113, "account requires a stream config to have max bytes set");
    }
    if (maxBytes && config.maxBytes > *maxBytes) {
        throw JetStreamError (
        400, 10122, "stream max bytes exceeds account limit max stream bytes");
    }
    checkTransform (config);
    checkRepublish (config);
    require (!config.placement.contains ("preferred"),
    "preferred server not permitted in placement");

    // Has done its work, and must not make two streams different.
    config.pedantic = false;
}

void requireNoReplicas (const StreamConfig& config) {
    if (config.replicas > 1) {
        throw JetStreamError (500, 10074, "replicas > 1 not supported in non-clustered mode");
    }
}

void validateUpdate (const StreamConfig& old, StreamConfig& config) {
    requireNoReplicas (config);
    require (config.storage == old.storage,
    "stream configuration update can not change storage type");
    using enum StreamConfig::Retention;
    require (config.retention == old.retention ||
    (config.retention != WorkQueue && old.retention != WorkQueue),
    "stream configuration update can not change retention policy to/from "
    "workqueue");
    require (config.sealed || !old.sealed,
    "stream configuration update can not unseal a sealed stream");
    require (config.denyDelete || !old.denyDelete,
    "stream configuration update can not cancel deny message deletes");
    require (config.denyPurge || !old.denyPurge,
    "stream configuration update can not cancel deny purge");
    // Without it, the mirror becomes a normal stream.
    if (config.mirror && config.mirror != old.mirror) {
        throw JetStreamError (400, 10055, "stream mirror configuration can not be updated");
    }
    require (config.allowsTtl || !old.allowsTtl, "message TTL status can not be disabled");
    require (config.allowsCounter == old.allowsCounter,
    "stream configuration update can not change message counter setting");
    require (config.allowsSchedules || !old.allowsSchedules,
    "message schedules can not be disabled");
    require (config.isAsync == old.isAsync,
    "stream configuration update can not change persist mode");
    if (config.sealed) {
        config.maxAge     = 0;
        config.discard    = StreamConfig::Discard::New;
        config.denyDelete = config.denyPurge = true;
        config.allowsRollup                  = false;
    }
}

void setMetadata (std::map<std::string, std::string>& metadata, int level) {
    metadata.erase (SERVER_VERSION_KEY);
    metadata.erase (SERVER_LEVEL_KEY);
    metadata[LEVEL_KEY] = std::to_string (level);
}

void setMetadata (StreamConfig& config) {
    int level = config.allowsTtl ? 1 : 0;
    if (config.allowsAtomic || config.allowsCounter || config.allowsSchedules || config.isAsync) {
        level = 2;
    }
    if (config.allowsFastBatches) {
        level = 4;
    }
    setMetadata (config.metadata, level);
}

void addServerMetadata (nlohmann::json& metadata) {
    metadata[SERVER_VERSION_KEY] = Info{}.version;
    metadata[SERVER_LEVEL_KEY]   = std::to_string (JETSTREAM_API_LEVEL);
}

} // namespace stanxx
