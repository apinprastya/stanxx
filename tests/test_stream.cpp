#include "stream.h"
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

struct TestStream {
    MemoryUsage account{};
    MemoryUsage server{};
    Stream stream;

    explicit TestStream (json changes = json::object ())
    : stream (config (std::move (changes)), account, server) {
    }

    static StreamConfig config (const json& changes) {
        json body{ { "name", "S" }, { "storage", "memory" }, { "subjects", { "a.*" } } };
        body.update (changes);
        StreamConfig result = readStreamConfig (body.dump (), true);
        validate (result, {}, 0);
        return result;
    }

    // "<sequence>", "<sequence> again", or the code and text of the error.
    std::string publish (const std::string& headers = "",
    std::string_view subject                        = "a.b",
    std::string_view data                           = "x",
    Timestamp now                                   = SECOND) {
        const std::string all = headers.empty () ? "" : "NATS/1.0\r\n" + headers + "\r\n\r\n";
        const auto result = stream.publish (subject, all, data, now);
        if (!result) {
            return std::to_string (result.error ().code) + " " + result.error ().what ();
        }
        return std::to_string (result->sequence) + (result->isDuplicate ? " again" : "");
    }
    json state () const {
        return stream.info (false, 0)["state"];
    }
};

template <typename Work> std::string errorOf (Work&& work) {
    try {
        work ();
        return "";
    } catch (const JetStreamError& e) {
        return std::to_string (e.code) + " " + e.what ();
    }
}

} // namespace

TEST (Stream, StoresMessages) {
    TestStream test;
    EXPECT_EQ (test.publish (), "1");
    EXPECT_EQ (test.publish ("X: y"), "2");
    EXPECT_EQ (test.stream.get ({ .sequence = 2 }).headers, "NATS/1.0\r\nX: y\r\n\r\n");
    EXPECT_EQ (test.state ()["messages"], 2);
}

TEST (Stream, IgnoresDuplicates) {
    TestStream test;
    EXPECT_EQ (test.publish ("Nats-Msg-Id: 1"), "1");
    EXPECT_EQ (test.publish ("Nats-Msg-Id: 1"), "1 again");
    EXPECT_EQ (test.publish ("Nats-Msg-Id: 2"), "2");
    // Only for as long as the window says.
    EXPECT_EQ (test.publish ("Nats-Msg-Id: 1", "a.b", "x", 200 * SECOND), "3");
}

TEST (Stream, ChecksWhatThePublisherExpects) {
    TestStream test;
    EXPECT_EQ (test.publish ("Nats-Msg-Id: first"), "1");
    EXPECT_EQ (test.publish ("Nats-Expected-Stream: T"), "10060 expected stream does not match");
    EXPECT_EQ (test.publish ("Nats-Expected-Last-Msg-Id: x"), "10070 wrong last msg ID: first");
    EXPECT_EQ (test.publish ("Nats-Expected-Last-Sequence: 5"), "10071 wrong last sequence: 1");
    EXPECT_EQ (test.publish ("Nats-Expected-Last-Sequence: x"), "10071 wrong last sequence: 1");
    EXPECT_EQ (test.publish ("Nats-Expected-Last-Subject-Sequence: 1", "a.c"),
    "10071 wrong last sequence: 0");
    EXPECT_EQ (
    test.publish ("Nats-Expected-Last-Subject-Sequence-Subject: a.b"),
    "10193 missing sequence for expected last sequence per subject");
    EXPECT_EQ (
    test.publish (
    "Nats-Expected-Stream: S\r\nNats-Expected-Last-Msg-Id: first\r\n"
    "Nats-Expected-Last-Sequence: 1\r\nNats-Expected-Last-Subject-Sequence: 1"),
    "2");
    EXPECT_EQ (test.publish ("Nats-Expected-Last-Subject-Sequence: 2\r\n"
                             "Nats-Expected-Last-Subject-Sequence-Subject: a.*",
               "a.new"),
    "3");
}

// These must never look as if they worked.
TEST (Stream, RefusesHeadersOfMissingFeatures) {
    TestStream test;
    const std::vector<std::pair<const char*, const char*>> cases{
        { "Nats-Batch-Id: 1", "10174 atomic publish is disabled" },
        { "Nats-Incr: +1", "10168 message counters is disabled" },
        { "Nats-Incr: x", "10171 message counter increment is invalid" },
        { "Nats-TTL: 5", "10166 per-message TTL is disabled" },
        { "Nats-TTL: Never", "10166 per-message TTL is disabled" },
        { "Nats-TTL: 1h1.5m", "10166 per-message TTL is disabled" },
        { "Nats-TTL: 10ms", "10165 invalid per-message TTL" },
        { "Nats-TTL: 1x", "10165 invalid per-message TTL" },
        { "Nats-TTL: x", "10165 invalid per-message TTL" },
        { "Nats-Rollup: sub", "10111 rollup not permitted" },
        { "Nats-Schedule: @at x", "10188 message schedules is disabled" },
        { "Nats-Schedule-Next: purge", "10212 message schedules invalid scheduler" },
        { "Nats-Schedule-Next: purge\r\nNats-Scheduler: b", "10188 message schedules is disabled" },
        { "Nats-Stream-Source: x", "10227 message stream source header is not allowed" },
    };
    for (const auto& [headers, error] : cases) {
        EXPECT_EQ (test.publish (headers), error) << headers;
    }
    EXPECT_EQ (test.state ()["messages"], 0);
}

TEST (Stream, LimitsTheSizeOfMessages) {
    TestStream test ({ { "max_msg_size", 30 } });
    EXPECT_EQ (test.publish ("", "a.b", std::string (31, 'x')),
    "10054 message size exceeds maximum allowed");
    EXPECT_EQ (test.publish ("X: y", "a.b", std::string (13, 'x')),
    "10054 message size exceeds maximum allowed");
    EXPECT_EQ (test.publish ("", "a.b", std::string (30, 'x')), "1");
    TestStream other;
    EXPECT_EQ (other.publish ("X: " + std::string (70000, 'x')),
    "10097 header size exceeds maximum allowed of 64k");
}

TEST (Stream, SaysWhichLimitWasReached) {
    TestStream messages ({ { "discard", "new" }, { "max_msgs", 1 } });
    messages.publish ();
    EXPECT_EQ (messages.publish (), "10077 maximum messages exceeded");
    TestStream bytes ({ { "discard", "new" }, { "max_bytes", 25 } });
    bytes.publish ();
    EXPECT_EQ (bytes.publish (), "10077 maximum bytes exceeded");
    TestStream perSubject ({ { "discard", "new" },
    { "discard_new_per_subject", true }, { "max_msgs_per_subject", 1 } });
    perSubject.publish ();
    EXPECT_EQ (perSubject.publish (), "10077 maximum messages per subject exceeded");
}

TEST (Stream, CountsItsMemory) {
    TestStream test;
    test.publish ();
    test.publish ();
    EXPECT_EQ (test.account.used, 40);
    EXPECT_EQ (test.server.used, 40);
    test.stream.remove (1);
    EXPECT_EQ (test.account.used, 20);

    test.account.max = 30;
    EXPECT_EQ (test.publish (), "10002 resource limits exceeded for account");
    test.server.max = 10;
    EXPECT_EQ (test.publish (), "10023 insufficient resources");
    test.stream.purge ({});
    EXPECT_EQ (test.server.used, 0);
    test.publish ();
    test.stream.releaseUsage ();
    EXPECT_EQ (test.account.used, 0);
}

TEST (Stream, DoesNotStoreWhoSentARequest) {
    TestStream test;
    test.publish ("Nats-Request-Info: {}\r\nX: y");
    test.publish ("Nats-Request-Info: {}");
    EXPECT_EQ (test.stream.get ({ .sequence = 1 }).headers, "NATS/1.0\r\nX: y\r\n\r\n");
    EXPECT_EQ (test.stream.get ({ .sequence = 2 }).headers, "");
}

TEST (Stream, FindsMessages) {
    TestStream test;
    test.publish ("", "a.b", "x", 1);
    test.publish ("", "a.c", "x", 2);
    test.publish ("", "a.b", "x", 3);
    EXPECT_EQ (test.stream.get ({ .lastFor = "a.b" }).sequence, 3);
    EXPECT_EQ (test.stream.get ({ .sequence = 2, .nextFor = "a.b" }).sequence, 3);
    EXPECT_EQ (test.stream.get ({ .since = 2 }).sequence, 2);
    EXPECT_EQ (test.stream.get ({ .nextFor = "a.*", .since = 3 }).sequence, 3);
    EXPECT_EQ (errorOf ([&] { test.stream.get ({ .sequence = 9 }); }), "10037 no message found");
}

TEST (Stream, ProtectsMessages) {
    TestStream denied ({ { "deny_delete", true }, { "deny_purge", true } });
    denied.publish ();
    EXPECT_EQ (errorOf ([&] { denied.stream.remove (1); }), "10057 message delete not permitted");
    EXPECT_EQ (errorOf ([&] { denied.stream.purge ({}); }), "10110 stream purge not permitted");

    TestStream sealed ({ { "sealed", true } });
    EXPECT_EQ (sealed.publish (), "10109 invalid operation on sealed stream");
    EXPECT_EQ (errorOf ([&] { sealed.stream.remove (1); }),
    "10109 invalid operation on sealed stream");
    EXPECT_EQ (errorOf ([&] { sealed.stream.purge ({}); }),
    "10109 invalid operation on sealed stream");

    TestStream open;
    EXPECT_EQ (errorOf ([&] { open.stream.remove (1); }), "10043 sequence 1 not found");
}

TEST (Stream, RemovesOldMessages) {
    TestStream test ({ { "max_age", 10 * SECOND } });
    EXPECT_FALSE (test.stream.expire (0));
    test.publish ("", "a.b", "x", SECOND);
    test.publish ("Nats-Msg-Id: 1", "a.b", "x", 5 * SECOND);
    EXPECT_EQ (test.stream.expire (5 * SECOND), 11 * SECOND);
    EXPECT_EQ (test.stream.expire (11 * SECOND), 15 * SECOND);
    EXPECT_EQ (test.account.used.load (), test.state ()["bytes"]);
    EXPECT_FALSE (test.stream.expire (15 * SECOND));
    EXPECT_EQ (test.state ()["messages"], 0);
}

TEST (Stream, SurvivesVeryLongTimes) {
    TestStream test ({ { "max_age", INT64_MAX }, { "duplicate_window", INT64_MAX } });
    const Timestamp now = currentTime ();
    test.publish ("Nats-Msg-Id: 1", "a.b", "x", now);
    EXPECT_EQ (test.stream.expire (now), INT64_MAX);
}

TEST (Stream, TakesNewSettings) {
    TestStream test;
    test.publish ();
    test.publish ();
    test.stream.configure (TestStream::config ({ { "max_msgs", 1 } }), SECOND);
    EXPECT_EQ (test.state ()["first_seq"], 2);
    EXPECT_EQ (test.account.used, 20);
    EXPECT_EQ (test.stream.config ().maxMessages, 1);
}

TEST (Stream, DescribesItself) {
    TestStream test;
    const json empty = test.state ();
    EXPECT_EQ (empty["first_ts"], NO_TIME);
    EXPECT_FALSE (empty.contains ("num_subjects"));
    for (const char* subject : { "a.b", "a.c", "a.b", "a.d" }) {
        test.publish ("", subject);
    }
    test.stream.remove (2);
    json info = test.stream.info ({ .deletedDetails = true }, 0);
    EXPECT_EQ (info["state"]["num_deleted"], 1);
    EXPECT_EQ (info["state"]["deleted"], json ({ 2 }));
    EXPECT_EQ (info["state"]["num_subjects"], 2);
    EXPECT_EQ (info["total"], 0);

    info = test.stream.info ({ .subjectsFilter = ">" }, 0);
    EXPECT_FALSE (info["state"].contains ("deleted"));
    EXPECT_EQ (info["state"]["subjects"], (json{ { "a.b", 2 }, { "a.d", 1 } }));
    EXPECT_EQ (info["total"], 2);
    info = test.stream.info ({ .subjectsFilter = ">", .offset = 1 }, 0);
    EXPECT_EQ (info["state"]["subjects"], (json{ { "a.d", 1 } }));
    info = test.stream.info ({ .subjectsFilter = ">", .offset = 9 }, 0);
    EXPECT_FALSE (info["state"].contains ("subjects"));
    EXPECT_EQ (test.stream.info ({ .subjectsFilter = "x" }, 0)["total"], 0);
}
