#include "jetstream_error.h"
#include "stream_config.h"
#include <gtest/gtest.h>
#include <memory>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

StreamConfig make (json changes = json::object (),
const JetStreamLimits& limits   = {},
int64_t maxWindow               = 0) {
    json body{ { "name", "S" }, { "storage", "memory" }, { "subjects", { "a" } } };
    body.update (changes);
    StreamConfig config = readStreamConfig (body.dump (), true);
    validate (config, limits, maxWindow);
    return config;
}

// The code and text of the error, or "".
std::string
errorFor (json changes, const JetStreamLimits& limits = {}, int64_t maxWindow = 0) {
    try {
        make (std::move (changes), limits, maxWindow);
        return "";
    } catch (const JetStreamError& e) {
        return std::to_string (e.code) + " " + e.what ();
    }
}

std::string errorForUpdate (json before, json after) {
    try {
        const StreamConfig old = make (std::move (before));
        StreamConfig config    = make (std::move (after));
        validateUpdate (old, config);
        return "";
    } catch (const JetStreamError& e) {
        return e.what ();
    }
}

} // namespace

TEST (StreamConfig, FillsInDefaults) {
    StreamConfig config = readStreamConfig (R"({"name":"S","storage":"memory"})", true);
    validate (config, {}, 0);
    EXPECT_EQ (config.subjects, std::vector<std::string>{ "S" });
    EXPECT_EQ (config.maxMessages, -1);
    EXPECT_EQ (config.maxBytes, -1);
    EXPECT_EQ (config.maxMessagesPerSubject, -1);
    EXPECT_EQ (config.maxMessageSize, -1);
    EXPECT_EQ (config.maxConsumers, -1);
    EXPECT_EQ (config.replicas, 1);
    EXPECT_EQ (config.duplicateWindow, 120 * SECOND);
}

TEST (StreamConfig, ReturnsWhatItRead) {
    const json given{ { "description", "text" }, { "subjects", { "a", "b.*" } },
        { "retention", "limits" }, { "discard", "new" }, { "max_msgs", 5 },
        { "max_bytes", 1000 }, { "max_msgs_per_subject", 2 },
        { "max_msg_size", 100 }, { "max_consumers", 3 }, { "max_age", 60 * SECOND },
        { "duplicate_window", SECOND }, { "num_replicas", 1 },
        { "no_ack", true }, { "discard_new_per_subject", true },
        { "deny_delete", true }, { "deny_purge", true }, { "first_seq", 7 },
        { "compression", "s2" }, { "metadata", { { "k", "v" } } },
        { "placement", { { "cluster", "c" }, { "tags", { "t" } } } },
        { "consumer_limits", { { "max_ack_pending", 9 }, { "inactive_threshold", 0 } } } };
    json result = toJson (make (given), false);
    for (const auto& [key, value] : given.items ()) {
        if (key != "consumer_limits") {
            EXPECT_EQ (result[key], value) << key;
        }
    }
    EXPECT_EQ (result["consumer_limits"], (json{ { "max_ack_pending", 9 } }));
    EXPECT_EQ (result["storage"], "memory");
    EXPECT_FALSE (result.contains ("pedantic"));
}

TEST (StreamConfig, LeavesOutWhatIsNotSet) {
    const json result = toJson (make (), false);
    for (const char* key :
    { "description", "no_ack", "discard_new_per_subject", "first_seq", "placement" }) {
        EXPECT_FALSE (result.contains (key)) << key;
    }
}

TEST (StreamConfig, HasMetadataOfTheServer) {
    StreamConfig config = make (
    { { "metadata", { { "a", "b" }, { "_nats.ver", "x" }, { "_nats.level", "9" } } } });
    setMetadata (config.metadata);
    EXPECT_EQ (toJson (config, false)["metadata"],
    (json{ { "a", "b" }, { "_nats.req.level", "0" } }));
    const json metadata = toJson (config, true)["metadata"];
    EXPECT_EQ (metadata["_nats.level"], "4");
    EXPECT_EQ (metadata["_nats.ver"], "2.14.0-dev");
}

TEST (StreamConfig, RefusesWrongWords) {
    for (const json& changes : { json{ { "storage", "x" } }, json{ { "retention", 1 } },
         json{ { "discard", "x" } }, json{ { "compression", "x" } },
         json{ { "foo", 1 } }, json{ { "placement", { { "x", 1 } } } },
         json{ { "consumer_limits", { { "x", 1 } } } } }) {
        EXPECT_TRUE (errorFor (changes).starts_with ("10025 ")) << changes;
    }
    EXPECT_NO_THROW (readStreamConfig (R"({"foo":1})", false));
    for (const int64_t size :
    { INT64_MIN, int64_t{ INT32_MIN } - 1, int64_t{ INT32_MAX } + 1 }) {
        EXPECT_TRUE (errorFor ({ { "max_msg_size", size } }).ends_with ("of type int32"))
        << size;
    }
    EXPECT_EQ (make ({ { "max_msg_size", INT32_MIN } }).maxMessageSize, -1);
    EXPECT_EQ (make ({ { "max_msg_size", INT32_MAX } }).maxMessageSize, INT32_MAX);
    // For other fields that is the same as leaving them out.
    for (const char* field :
    { "storage", "discard", "retention", "compression", "persist_mode" }) {
        EXPECT_TRUE (errorFor ({ { field, nullptr } }).starts_with ("10025")) << field;
    }
    EXPECT_EQ (make ({ { "max_msgs", nullptr } }), make (json::object ()));
    EXPECT_TRUE (errorFor ({ { "sources", json::object () } }).starts_with ("10025"));
    EXPECT_EQ (make ({ { "sources", json::array () }, { "persist_mode", "default" } }),
    make (json::object ()));
    EXPECT_EQ (make ({ { "persist_mode", "" } }), make (json::object ()));
    // Must not need any stack for each level.
    const std::string deep = std::string (500000, '[') + std::string (500000, ']');
    for (const char* field : { "storage", "name", "subjects", "placement",
         "metadata", "sources", "max_msgs" }) {
        EXPECT_ANY_THROW (
        validate (*std::make_unique<StreamConfig> (readStreamConfig (
                  "{\"" + std::string (field) + "\":" + deep + "}", true)),
        {}, 0))
        << field;
    }
}

TEST (StreamConfig, ChecksValues) {
    const std::vector<std::pair<json, const char*>> cases{
        { { { "name", "a.b" } }, "10052 stream name is required and can not contain '.', '*', '>', '\\', '/'" },
        { { { "name", std::string (256, 'a') } },
        "10052 stream name is too long, maximum allowed is 255" },
        { { { "description", std::string (4097, 'a') } },
        "10052 stream description is too long, maximum allowed is 4096" },
        { { { "metadata", { { "a", std::string (131072, 'a') } } } },
        "10052 stream metadata exceeds maximum size of 131072 bytes" },
        { { { "num_replicas", 6 } }, "10052 maximum replicas is 5" },
        { { { "num_replicas", -1 } }, "10133 replicas count cannot be negative" },
        { { { "max_age", -1 } }, "10052 max age can not be negative" },
        { { { "max_age", 5 } }, "10052 max age needs to be >= 100ms" },
        { { { "duplicate_window", -1 } }, "10052 duplicates window can not be negative" },
        { { { "duplicate_window", 5 } }, "10052 duplicates window needs to be >= 100ms" },
        { { { "max_age", SECOND }, { "duplicate_window", 2 * SECOND } },
        "10052 duplicates window can not be larger then max age" },
        { { { "discard_new_per_subject", true } },
        "10052 discard new per subject requires discard new policy to be set" },
        { { { "discard_new_per_subject", true }, { "discard", "new" } },
        "10052 discard new per subject requires max msgs per subject > 0" },
        { { { "subjects", { "a..b" } } }, "10052 invalid subject" },
        { { { "subjects", { "a b" } } }, "10052 invalid subject" },
        { { { "subjects", { std::string (5000, 'a') } } },
        "10052 subject is too long, maximum allowed is 4096" },
        { { { "first_seq", UINT64_MAX } }, "10052 first sequence is too high" },
        { { { "subjects", { ">" } } }, "10052 capturing all subjects requires no-ack to be true" },
        { { { "subjects", { "$JS.API.x" } } }, "10052 subjects that overlap with jetstream api require no-ack to be true" },
        { { { "subjects", { "*.a" } } }, "10052 subjects that overlap with jetstream api require no-ack to be true" },
        { { { "subjects", { "$SYS.x" } } }, "10052 subjects that overlap with system api require no-ack to be true" },
        { { { "subjects", { "a.*", "a.b" } } }, "10052 subject \"a.*\" overlaps with \"a.b\"" },
        { { { "placement", { { "preferred", "x" } } } },
        "10052 preferred server not permitted in placement" },
        { { { "allow_rollup_hdrs", true }, { "deny_purge", true } },
        "10052 roll-ups require the purge permission" },
    };
    for (const auto& [changes, error] : cases) {
        EXPECT_EQ (errorFor (changes), error) << changes;
    }
    EXPECT_EQ (errorFor ({ { "subjects", { ">" } }, { "no_ack", true } }), "");
    EXPECT_EQ (
    errorFor ({ { "subjects", { "$JS.EVENT.ADVISORY.>", "$SYS.ACCOUNT.x" } } }), "");
}

TEST (StreamConfig, LimitsTheDuplicateWindow) {
    EXPECT_EQ (make ({ { "max_age", SECOND } }).duplicateWindow, SECOND);
    EXPECT_EQ (make (json::object (), {}, 5 * SECOND).duplicateWindow, 5 * SECOND);
    EXPECT_EQ (errorFor ({ { "duplicate_window", 9 * SECOND } }, {}, 5 * SECOND),
    "10052 duplicates window can not be larger then server limit of 5s");
}

TEST (StreamConfig, CorrectsNothingWhenPedantic) {
    EXPECT_EQ (errorFor ({ { "pedantic", true }, { "max_msgs", -5 } }),
    "10157 pedantic mode: max_msgs must be set to -1");
    EXPECT_EQ (errorFor ({ { "pedantic", true }, { "max_age", SECOND } }),
    "10157 pedantic mode: duplicate window cannot be bigger than max age");
    EXPECT_EQ (errorFor ({ { "pedantic", true } }, {}, SECOND),
    "10157 pedantic mode: duplicate window limits are higher than current "
    "limits");
}

TEST (StreamConfig, IsTheSameWithoutPedantic) {
    EXPECT_EQ (make ({ { "pedantic", true } }), make (json::object ()));
}

TEST (StreamConfig, KeepsTheLimitsOfTheAccount) {
    EXPECT_EQ (errorFor (json::object (), { .maxBytesRequired = true }),
    "10113 account requires a stream config to have max bytes set");
    EXPECT_EQ (errorFor ({ { "max_bytes", 11 } }, { .maxMemoryStreamBytes = 10 }),
    "10122 stream max bytes exceeds account limit max stream bytes");
    EXPECT_EQ (errorFor ({ { "max_bytes", 11 }, { "storage", "file" } },
               { .maxStorageStreamBytes = 10 }),
    "10122 stream max bytes exceeds account limit max stream bytes");
    EXPECT_EQ (errorFor ({ { "max_bytes", 10 } }, { .maxMemoryStreamBytes = 10 }), "");
}

std::string requiredLevel (const json& changes) {
    StreamConfig config = make (changes);
    setMetadata (config);
    return toJson (config, false)["metadata"]["_nats.req.level"];
}

TEST (StreamConfig, CanHaveSchedules) {
    const json result =
    toJson (make ({ { "allow_msg_schedules", true }, { "deny_purge", true } }), false);
    EXPECT_EQ (result["allow_msg_schedules"], true);
    EXPECT_EQ (result["allow_rollup_hdrs"], true);
    EXPECT_EQ (result["deny_purge"], false);
    EXPECT_EQ (requiredLevel ({ { "allow_msg_schedules", true } }), "2");
    EXPECT_EQ (errorFor ({ { "allow_msg_schedules", true }, { "discard", "new" } }),
    "10052 message scheduling cannot use discard new");
    EXPECT_EQ (errorFor ({ { "allow_msg_schedules", true }, { "pedantic", true } }),
    "10052 message scheduling cannot be set if roll-ups are disabled");
}

TEST (StreamConfig, CanHaveFastBatches) {
    const json result = toJson (make ({ { "allow_batched", true } }), false);
    EXPECT_EQ (result["allow_batched"], true);
    EXPECT_EQ (requiredLevel ({ { "allow_batched", true } }), "4");
    EXPECT_FALSE (toJson (make (json::object ()), false).contains ("allow_batched"));
}

TEST (StreamConfig, CanBeAsync) {
    const json file{ { "persist_mode", "async" }, { "storage", "file" } };
    EXPECT_EQ (toJson (make (file), false)["persist_mode"], "async");
    EXPECT_EQ (errorFor ({ { "persist_mode", "async" } }),
    "10052 async persist mode is only supported on file storage");
    json atomic            = file;
    atomic["allow_atomic"] = true;
    EXPECT_EQ (errorFor (atomic),
    "10052 async persist mode is not supported with atomic batch publish");
}

TEST (StreamConfig, HasOtherSubjects) {
    const auto shown = [] (const json& changes) {
        return toJson (make (changes), false);
    };
    json result = shown ({ { "allow_direct", true },
    { "subject_transform", { { "src", "a" }, { "dest", "b" } } },
    { "republish", { { "dest", "c.>" }, { "headers_only", true } } } });
    EXPECT_EQ (result["allow_direct"], true);
    EXPECT_EQ (result["subject_transform"], (json{ { "src", "a" }, { "dest", "b" } }));
    EXPECT_EQ (result["republish"],
    (json{ { "src", ">" }, { "dest", "c.>" }, { "headers_only", true } }));

    // Without a destination they do nothing, but stay in the settings.
    result = shown ({ { "subject_transform", json::object () },
    { "republish", { { "src", "a" } } } });
    EXPECT_EQ (result["subject_transform"], (json{ { "src", "" }, { "dest", "" } }));
    EXPECT_EQ (result["republish"], (json{ { "src", "a" }, { "dest", "" } }));
    result = shown (json::object ());
    EXPECT_EQ (result["allow_direct"], false);
    EXPECT_FALSE (result.contains ("subject_transform"));
    EXPECT_FALSE (result.contains ("republish"));

    // What is sent again has the new subject already.
    result = shown ({ { "subject_transform", { { "src", "a" }, { "dest", "b" } } },
    { "republish", { { "src", ">" }, { "dest", ">" } } } });
    EXPECT_EQ (result["republish"], (json{ { "src", "b" }, { "dest", "b" } }));
}

TEST (StreamConfig, ChecksOtherSubjects) {
    const auto transform = [] (const std::string& from, const std::string& to) {
        return errorFor ({ { "subject_transform", { { "src", from }, { "dest", to } } } });
    };
    EXPECT_EQ (transform ("a..b", "x"), "10155 stream transform source: invalid subject a..b");
    EXPECT_TRUE (transform ("a.*", "b.$2").starts_with ("10156 stream transform: "));
    EXPECT_EQ (transform ("a.*", "b.$1"), "");
    EXPECT_EQ (transform ("", ">"), "");
    EXPECT_TRUE (
    errorFor ({ { "subject_transform", { { "from", "a" } } } }).starts_with ("10025 "));

    const auto republish = [] (const std::string& from, const std::string& to,
                           bool pedantic = false) {
        return errorFor ({ { "republish", { { "src", from }, { "dest", to } } },
        { "pedantic", pedantic } });
    };
    const std::string longest (4096, 'x');
    const std::string tooLong =
    "10052 subject is too long, maximum allowed is 4096";
    EXPECT_EQ (transform (longest, longest), "");
    EXPECT_EQ (transform ("a", longest + "x"), tooLong);
    EXPECT_EQ (transform (longest + "x", "a"), tooLong);
    EXPECT_EQ (republish (longest, longest), "");
    EXPECT_EQ (republish ("a", longest + "x"), tooLong);
    EXPECT_EQ (republish (longest + "x", "a"), tooLong);

    EXPECT_EQ (republish ("a", "a"),
    "10052 stream configuration for republish destination forms a cycle");
    EXPECT_EQ (republish (">", ">"),
    "10052 stream configuration for republish destination forms a cycle");
    EXPECT_EQ (republish ("a.*", "b.$2"), "10052 stream configuration for republish with transform from 'a.*' to 'b.$2' not valid");
    EXPECT_EQ (republish ("", "b.>", true),
    "10157 pedantic mode: republish source can not be empty");
    EXPECT_EQ (republish (">", "b.>", true), "");
    EXPECT_EQ (
    errorFor ({ { "subject_transform", { { "src", "a" }, { "dest", "b" } } },
    { "republish", { { "src", ">" }, { "dest", ">" } } }, { "pedantic", true } }),
    "10157 pedantic mode: implicit republish based on subject transform");
}

TEST (StreamConfig, ChecksUpdates) {
    EXPECT_EQ (
    errorForUpdate (json::object (), { { "max_msgs", 5 }, { "subjects", { "b" } } }), "");
    EXPECT_EQ (errorForUpdate (json::object (), { { "storage", "file" } }),
    "stream configuration update can not change storage type");
    EXPECT_EQ (errorForUpdate ({ { "sealed", true } }, json::object ()),
    "stream configuration update can not unseal a sealed stream");
    EXPECT_EQ (errorForUpdate ({ { "deny_delete", true } }, json::object ()),
    "stream configuration update can not cancel deny message deletes");
    EXPECT_EQ (errorForUpdate ({ { "deny_purge", true } }, json::object ()),
    "stream configuration update can not cancel deny purge");
    EXPECT_EQ (errorForUpdate (json::object (), { { "num_replicas", 3 } }),
    "replicas > 1 not supported in non-clustered mode");
}

TEST (StreamConfig, SealingStopsEveryChange) {
    StreamConfig config = make ({ { "sealed", true }, { "max_age", SECOND } });
    validateUpdate (make (), config);
    EXPECT_EQ (config.maxAge, 0);
    EXPECT_EQ (config.discard, StreamConfig::Discard::New);
    EXPECT_TRUE (config.denyDelete);
    EXPECT_TRUE (config.denyPurge);
}

TEST (StreamConfig, MarkersNeedTtlAndRollups) {
    StreamConfig config = readStreamConfig (
    R"({"name":"S","subject_delete_marker_ttl":1500000000,"deny_purge":true})", true);
    validate (config, {}, 0);
    setMetadata (config);
    const json shown = toJson (config, false);
    EXPECT_EQ (shown["subject_delete_marker_ttl"], 1'500'000'000);
    EXPECT_EQ (shown["allow_msg_ttl"], true);
    EXPECT_EQ (shown["allow_rollup_hdrs"], true);
    EXPECT_EQ (shown["deny_purge"], false);
    EXPECT_EQ (shown["metadata"]["_nats.req.level"], "1");

    EXPECT_EQ (errorFor ({ { "subject_delete_marker_ttl", -1 } }),
    "10052 subject delete marker TTL must not be negative");
    EXPECT_EQ (errorFor ({ { "subject_delete_marker_ttl", 1 } }),
    "10052 subject delete marker TTL must be at least 1 second");
    EXPECT_EQ (errorFor ({ { "subject_delete_marker_ttl", SECOND }, { "pedantic", true },
               { "max_msgs", -1 }, { "max_msgs_per_subject", -1 }, { "max_bytes", -1 },
               { "max_msg_size", -1 }, { "max_consumers", -1 } }),
    "10052 subject delete marker cannot be set if message TTLs are disabled");
    EXPECT_EQ (
    errorFor ({ { "subject_delete_marker_ttl", SECOND }, { "pedantic", true },
    { "allow_msg_ttl", true }, { "max_msgs", -1 }, { "max_msgs_per_subject", -1 },
    { "max_bytes", -1 }, { "max_msg_size", -1 }, { "max_consumers", -1 } }),
    "10052 subject delete marker cannot be set if roll-ups are disabled");
}

TEST (StreamConfig, KeepsTtlWhenUpdating) {
    StreamConfig old, config;
    old.allowsTtl = true;
    try {
        validateUpdate (old, config);
        FAIL ();
    } catch (const JetStreamError& error) {
        EXPECT_STREQ (error.what (), "message TTL status can not be disabled");
    }
    config.allowsTtl = config.allowsRollup = config.sealed = true;
    validateUpdate (old, config);
    EXPECT_FALSE (config.allowsRollup);
}

TEST (StreamConfig, ChecksCounters) {
    const json counter{ { "allow_msg_counter", true } };
    const auto errorWith = [&counter] (json changes) {
        changes.update (counter);
        return errorFor (changes);
    };
    EXPECT_EQ (errorWith ({ { "allow_atomic", true } }), "");
    EXPECT_EQ (errorWith ({ { "discard", "new" } }),
    "10052 counter stream cannot use discard new");
    EXPECT_EQ (errorWith ({ { "allow_msg_ttl", true } }),
    "10052 counter stream cannot use message TTLs");
    EXPECT_EQ (errorWith ({ { "allow_msg_schedules", true } }),
    "10052 counter stream cannot use message schedules");
    for (const char* retention : { "interest", "workqueue" }) {
        EXPECT_EQ (errorWith ({ { "retention", retention } }),
        "10052 counter stream can only use limits retention");
    }
    const json mirror{ { "mirror", { { "name", "O" } } }, { "subjects", json::array () } };
    EXPECT_EQ (errorWith (mirror), "10173 stream mirrors can not also calculate counters");
    json atomic            = mirror;
    atomic["allow_atomic"] = true;
    EXPECT_EQ (errorFor (atomic), "10198 stream mirrors can not also use atomic publishing");

    StreamConfig before = make (counter), after = make (json::object ());
    EXPECT_THROW (validateUpdate (before, after), JetStreamError);
    after  = make ({ { "allow_atomic", true } });
    before = make (json::object ());
    validateUpdate (before, after);
    validateUpdate (after, before);
    setMetadata (after);
    const json shown = toJson (after, false);
    EXPECT_EQ (shown["allow_atomic"], true);
    EXPECT_EQ (shown["metadata"]["_nats.req.level"], "2");
    EXPECT_EQ (readStreamConfig (shown.dump (), true), after);
    EXPECT_EQ (toJson (make (counter), false)["allow_msg_counter"], true);
    EXPECT_FALSE (toJson (before, false).contains ("allow_atomic"));
}
