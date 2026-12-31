#include "consumer_config.h"
#include "jetstream_error.h"
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

StreamConfig streamWith (json changes = json::object ()) {
    json body{ { "name", "S" }, { "storage", "memory" } };
    body.update (changes);
    StreamConfig result = readStreamConfig (body.dump (), true);
    validate (result, {}, 0);
    return result;
}

ConsumerConfig make (const json& body,
bool isPedantic               = false,
const JetStreamLimits& limits = {},
const StreamConfig& stream    = streamWith ()) {
    ConsumerConfig config = readConsumerConfig (json::parse (body.dump ()), true);
    validate (config, stream, limits, isPedantic);
    return config;
}

// The code of the error, or 0.
template <typename... Args> int codeFor (const json& body, Args&&... args) {
    try {
        make (body, std::forward<Args> (args)...);
        return 0;
    } catch (const JetStreamError& error) {
        return error.code;
    }
}

std::string textFor (const json& body) {
    try {
        make (body);
        return "";
    } catch (const JetStreamError& error) {
        return error.what ();
    }
}

std::string errorForUpdate (const json& before, const json& after) {
    try {
        validateUpdate (make (before), make (after));
        return "";
    } catch (const JetStreamError& error) {
        return error.what ();
    }
}

} // namespace

TEST (ConsumerConfig, FillsInDefaults) {
    auto config = make ({ { "durable_name", "d" } });
    EXPECT_EQ (config.ack, ConsumerConfig::AckPolicy::None);
    EXPECT_EQ (config.maxDeliver, -1);
    EXPECT_EQ (config.maxWaiting, 512);
    EXPECT_EQ (config.ackWait, 0);
    EXPECT_EQ (config.maxAckPending, 0);
    EXPECT_EQ (config.inactiveThreshold, 0);

    config = make ({ { "ack_policy", "explicit" } });
    EXPECT_EQ (config.ackWait, 30 * SECOND);
    EXPECT_EQ (config.maxAckPending, 1000);
    EXPECT_EQ (config.inactiveThreshold, 5 * SECOND);

    config = make ({ { "ack_policy", "all" }, { "backoff", { 5, 6 } }, { "ack_wait", 7 },
    { "max_waiting", -1 }, { "max_batch", -1 }, { "max_ack_pending", -5 } });
    EXPECT_EQ (config.ackWait, 5);
    EXPECT_EQ (config.maxWaiting, 512);
    EXPECT_EQ (config.maxBatch, 0);
    EXPECT_EQ (config.maxAckPending, -1);
}

TEST (ConsumerConfig, UsesTheLimitsOfTheStreamAndAccount) {
    const auto stream = streamWith ({ { "consumer_limits",
    { { "max_ack_pending", 10 }, { "inactive_threshold", 3 * SECOND } } } });
    auto config = make ({ { "ack_policy", "explicit" } }, false, {}, stream);
    EXPECT_EQ (config.maxAckPending, 10);
    EXPECT_EQ (config.inactiveThreshold, 3 * SECOND);
    EXPECT_EQ (
    codeFor ({ { "max_ack_pending", 11 } }, false, JetStreamLimits{}, stream), 10121);
    EXPECT_EQ (
    codeFor ({ { "inactive_threshold", 4 * SECOND } }, false, JetStreamLimits{}, stream), 10153);
    // Then it must say so.
    EXPECT_EQ (codeFor (json::object (), true, JetStreamLimits{}, stream), 10157);

    JetStreamLimits limits;
    limits.maxAckPending = 20;
    EXPECT_EQ (make ({ { "ack_policy", "explicit" } }, false, limits).maxAckPending, 20);
    EXPECT_EQ (codeFor ({ { "max_ack_pending", 21 } }, false, limits), 10121);
}

TEST (ConsumerConfig, ReturnsWhatItRead) {
    const json body{ { "name", "n" }, { "durable_name", "n" },
        { "description", "d" }, { "deliver_policy", "by_start_time" },
        { "opt_start_time", "2026-01-31T12:00:00Z" }, { "ack_policy", "explicit" },
        { "ack_wait", 5 }, { "backoff", { 5, 6 } }, { "max_deliver", 3 },
        { "filter_subjects", { "a", "b" } }, { "replay_policy", "original" },
        { "max_waiting", 7 }, { "max_ack_pending", 8 }, { "max_batch", 9 },
        { "max_expires", 1'000'000 }, { "max_bytes", 10 }, { "headers_only", true },
        { "inactive_threshold", 11 }, { "num_replicas", 1 },
        { "mem_storage", true }, { "metadata", { { "a", "b" } } },
        { "deliver_group", "g" }, { "sample_freq", "0%" } };
    EXPECT_EQ (toJson (make (body), false), body);
    EXPECT_TRUE (toJson (make (body), true)["metadata"].contains ("_nats.ver"));
}

TEST (ConsumerConfig, LeavesOutWhatIsNotSet) {
    const json expected{ { "deliver_policy", "all" }, { "ack_policy", "none" },
        { "replay_policy", "instant" }, { "num_replicas", 0 }, { "max_deliver", -1 },
        { "max_waiting", 512 }, { "inactive_threshold", 5 * SECOND } };
    EXPECT_EQ (toJson (make ({ { "deliver_policy", "undefined" } }), false), expected);
}

TEST (ConsumerConfig, FindsMistakes) {
    const std::pair<json, int> cases[]{
        { { { "name", "a.b" } }, 10052 },
        { { { "durable_name", "a b" } }, 10052 },
        { { { "durable_name", "a" }, { "name", "b" } }, 10132 },
        { { { "durable_name", std::string (256, 'a') } }, 10102 },
        { { { "description", std::string (4097, 'a') } }, 10107 },
        { { { "num_replicas", -1 } }, 10133 },
        { { { "ack_wait", -1 } }, 10183 },
        { { { "backoff", { -1 } } }, 10184 },
        { { { "backoff", { 1, 2 } }, { "max_deliver", 1 } }, 10116 },
        { { { "ack_policy", "flow_control" } }, 10218 },
        { { { "ack_policy", "x" } }, 10025 },
        { { { "max_expires", 5 } }, 10115 },
        { { { "idle_heartbeat", 5 } }, 10088 },
        { { { "flow_control", true } }, 10089 },
        { { { "rate_limit_bps", 5 } }, 10086 },
        { { { "direct", true } }, 10090 },
        { { { "filter_subject", "a" }, { "filter_subjects", { "b" } } }, 10136 },
        { { { "filter_subjects", { "a", "" } } }, 10139 },
        { { { "filter_subjects", { "a.*", "a.b" } } }, 10138 },
        { { { "filter_subject", "a..b" } }, 10052 },
        { { { "filter_subject", "a b" } }, 10052 },
        { { { "filter_subject", std::string (5000, 'a') } }, 10052 },
        { { { "opt_start_seq", 5 } }, 10094 },
        { { { "opt_start_time", "2026-01-31T12:00:00Z" } }, 10094 },
        { { { "deliver_policy", "by_start_sequence" } }, 10094 },
        { { { "deliver_policy", "by_start_time" } }, 10094 },
        { { { "deliver_policy", "last_per_subject" } }, 10094 },
        { { { "deliver_policy", "by_start_sequence" }, { "opt_start_seq", UINT64_MAX } }, 10052 },
        { { { "sample_freq", "x" } }, 10095 },
        { { { "metadata", { { "a", std::string (200'000, 'a') } } } }, 10135 },
        { { { "priority_policy", "overflow" } }, 10159 },
        { { { "priority_policy", "overflow" }, { "priority_groups", { "a", "" } } }, 10161 },
        { { { "priority_policy", "overflow" }, { "priority_groups", { "a b" } } }, 10162 },
        { { { "priority_policy", "overflow" }, { "priority_groups", { "12345678901234567" } } }, 10162 },
        { { { "priority_groups", { "a" } } }, 10196 },
        { { { "priority_timeout", 5 } }, 10197 },
        { { { "foo", 5 } }, 10025 },
    };
    for (const auto& [body, code] : cases) {
        EXPECT_EQ (codeFor (body), code) << body.dump ().substr (0, 100);
    }
    // nats-server accepts these as well.
    EXPECT_EQ (codeFor ({ { "name", std::string (256, 'a') } }), 0);
    EXPECT_EQ (codeFor ({ { "backoff", { 1, 2 } }, { "max_deliver", 2 } }), 0);
    // Neither is a part of the other one.
    EXPECT_EQ (codeFor ({ { "filter_subjects", { "a.*", "*.b" } } }), 0);
}

TEST (ConsumerConfig, ChecksPushConsumers) {
    const auto with = [] (json changes) {
        json body{ { "deliver_subject", "d" }, { "ack_policy", "explicit" } };
        body.update (changes);
        return codeFor (body);
    };
    const std::pair<json, int> cases[]{
        { json::object (), 0 },
        { { { "deliver_group", "g" }, { "rate_limit_bps", 5 } }, 0 },
        { { { "flow_control", true }, { "idle_heartbeat", 100'000'000 } }, 0 },
        { { { "deliver_subject", "d.*" } }, 10079 },
        { { { "deliver_subject", "d..e" } }, 10112 },
        { { { "deliver_subject", "d e" } }, 10112 },
        { { { "deliver_subject", "$JS.API.INFO" } }, 10112 },
        { { { "deliver_subject", std::string (5000, 'a') } }, 10112 },
        { { { "max_waiting", 5 } }, 10080 },
        { { { "ack_policy", "none" }, { "max_ack_pending", 5 } }, 10082 },
        { { { "idle_heartbeat", 5 } }, 10083 },
        { { { "flow_control", true } }, 10108 },
        { { { "direct", true }, { "durable_name", "c" } }, 10091 },
        { { { "priority_policy", "overflow" }, { "priority_groups", { "a" } } }, 10178 },
        // The defaults fit.
        { { { "ack_policy", "flow_control" } }, 0 },
        { { { "ack_policy", "flow_control" }, { "idle_heartbeat", 5 } }, 10052 },
        { { { "ack_policy", "flow_control" }, { "max_ack_pending", -1 } }, 10220 },
        { { { "ack_policy", "flow_control" }, { "ack_wait", 5 } }, 10221 },
        { { { "ack_policy", "flow_control" }, { "max_deliver", 5 } }, 10222 },
    };
    for (const auto& [changes, code] : cases) {
        EXPECT_EQ (with (changes), code) << changes.dump ().substr (0, 100);
    }
}

TEST (ConsumerConfig, SaysWhatIsMissing) {
    const std::pair<json, const char*> cases[]{
        { { { "deliver_subject", "a" }, { "direct", true } }, "direct" },
        { { { "sourcing", true } }, "sourcing" },
    };
    for (const auto& [body, name] : cases) {
        EXPECT_EQ (textFor (body), std::string ("not supported by this server yet: ") + name);
    }
}

TEST (ConsumerConfig, ReadsPausesAndPriorities) {
    const json body{ { "pause_until", "2026-01-31T12:00:00Z" },
        { "priority_policy", "pinned_client" }, { "priority_groups", { "a/b_=-1" } } };
    ConsumerConfig config = make (body);
    EXPECT_EQ (config.priorityTimeout, 120 * SECOND);
    EXPECT_TRUE (config.isPaused (0));
    EXPECT_FALSE (config.isPaused (INT64_MAX));
    const json result = toJson (config, false);
    for (const auto& [name, value] : body.items ()) {
        EXPECT_EQ (result[name], value);
    }
    EXPECT_EQ (make (result), config);
    // Go sends that when it is not set.
    EXPECT_FALSE (make ({ { "pause_until", "0001-01-01T00:00:00Z" } }).pauseUntil);

    const auto levelOf = [] (const json& changes) {
        ConsumerConfig config = make (changes);
        setMetadata (config);
        return config.metadata["_nats.req.level"];
    };
    EXPECT_EQ (levelOf (json::object ()), "0");
    EXPECT_EQ (levelOf (body), "1");
    EXPECT_EQ (
    levelOf ({ { "deliver_subject", "d" }, { "ack_policy", "flow_control" } }), "4");
    EXPECT_EQ (make ({ { "sample_freq", "10%" } }).samplePercent (), 10);
    EXPECT_EQ (make (json::object ()).samplePercent (), 0);
    // nats-server accepts it as well.
    EXPECT_EQ (make ({ { "sample_freq", "150%" } }).samplePercent (), 150);
}

TEST (ConsumerConfig, PedanticClientsGetErrorsInsteadOfCorrections) {
    for (const json& body : { json{ { "max_deliver", -2 } },
         json{ { "max_waiting", -1 } }, json{ { "max_ack_pending", -2 } },
         json{ { "max_batch", -1 } }, json{ { "max_expires", -1 } },
         json{ { "backoff", { 5 } } }, json{ { "inactive_threshold", -1 } } }) {
        EXPECT_EQ (codeFor (body, true), 10157) << body;
        EXPECT_EQ (codeFor (body), 0) << body;
    }
}

TEST (ConsumerConfig, OnlySomeSettingsCanChange) {
    const json explicitly{ { "ack_policy", "explicit" } };
    const auto with = [] (json base, const json& changes) {
        base.update (changes);
        return base;
    };
    const std::pair<json, const char*> cases[]{
        { { { "ack_policy", "all" } }, "ack policy can not be updated" },
        { { { "deliver_policy", "new" } }, "deliver policy can not be updated" },
        { { { "replay_policy", "original" } }, "replay policy can not be updated" },
        { { { "max_waiting", 5 } }, "max waiting can not be updated" },
        { { { "mem_storage", true } }, "storage type can not be updated" },
        { { { "max_deliver", 5 }, { "ack_wait", 5 }, { "filter_subject", "a" },
          { "description", "x" } },
        "" },
    };
    for (const auto& [changes, text] : cases) {
        EXPECT_EQ (errorForUpdate (explicitly, with (explicitly, changes)), text);
    }
    const auto from = [] (int sequence) {
        return json{ { "deliver_policy", "by_start_sequence" },
            { "opt_start_seq", sequence } };
    };
    EXPECT_EQ (errorForUpdate (from (1), from (2)), "start sequence can not be updated");
    const auto since = [] (const char* time) {
        return json{ { "deliver_policy", "by_start_time" }, { "opt_start_time", time } };
    };
    EXPECT_EQ (errorForUpdate (since ("2026-01-31T12:00:00Z"), since ("2026-01-31T13:00:00Z")),
    "start time can not be updated");
}
