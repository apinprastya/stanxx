#include "file.h"
#include "file_size_limit.h"
#include "message_headers.h"
#include "stream.h"
#include "temporary_directory.h"
#include <fstream>
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

struct TestStream {
    StorageUsage account{};
    StorageUsage server{};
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

// A stream in files, which can be loaded again.
struct FileStream {
    TemporaryDirectory directory;
    StorageUsage account{};
    StorageUsage server{};
    const Stream::Files files{ directory.path / "account" / "S", false,
        [] (const std::function<void ()>& work) { work (); } };
    std::unique_ptr<Stream> stream;

    explicit FileStream (json changes = json::object ()) {
        changes["storage"] = "file";
        stream             = std::make_unique<Stream> (
        TestStream::config (changes), account, server, files);
    }

    void load (Timestamp now = SECOND) {
        stream.reset ();
        EXPECT_EQ (account.used, 0);
        stream = Stream::load (account, server, files, now);
    }
    std::string loadError () {
        stream.reset ();
        try {
            Stream::load (account, server, files, SECOND);
            return "";
        } catch (const std::exception& error) {
            return error.what ();
        }
    }
    // Without flush ().
    std::string publish (const std::string& id = "", Timestamp now = SECOND) {
        const auto result = stream->publish ("a.b",
        id.empty () ? "" : "NATS/1.0\r\nNats-Msg-Id: " + id + "\r\n\r\n", "data", now);
        if (!result) {
            return std::to_string (result.error ().code) + " " + result.error ().what ();
        }
        return std::to_string (result->sequence) + (result->isDuplicate ? " again" : "");
    }
    std::string publishSafely (const std::string& id = "", Timestamp now = SECOND) {
        std::string result = publish (id, now);
        EXPECT_FALSE (stream->flush ());
        return result;
    }
    json info () const {
        return stream->info ({ .deletedDetails = true }, 0);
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

TEST (Stream, IsTheSameAfterLoading) {
    FileStream test (
    { { "max_msgs", 5 }, { "description", "d" }, { "metadata", { { "a", "b" } } } });
    EXPECT_TRUE (test.stream->needsFlush ());
    for (int i = 0; i < 8; i++) {
        test.publishSafely (i % 2 == 0 ? "id" + std::to_string (i) : "");
    }
    test.stream->remove (5);
    json before = test.info ();
    test.load ();
    EXPECT_EQ (test.info (), before);
    EXPECT_EQ (test.account.used, before["state"]["bytes"].get<int64_t> ());
    EXPECT_EQ (test.server.used, before["state"]["bytes"].get<int64_t> ());

    test.stream->configure (
    TestStream::config ({ { "storage", "file" }, { "max_msgs", 2 } }), SECOND);
    before = test.info ();
    test.load ();
    EXPECT_EQ (test.info (), before);
    EXPECT_EQ (test.stream->config ().maxMessages, 2);
    test.stream->purge ({});
    test.load ();
    EXPECT_EQ (test.info ()["state"]["first_seq"], 9);
}

// So that clients can try again when they got no answer.
TEST (Stream, KnowsDuplicatesAfterLoading) {
    FileStream test;
    EXPECT_EQ (test.publishSafely ("a"), "1");
    EXPECT_EQ (test.publishSafely ("b", 100 * SECOND), "2");
    test.load (110 * SECOND);
    EXPECT_EQ (test.publishSafely ("a", 110 * SECOND), "1 again");
    EXPECT_EQ (test.publishSafely ("b", 110 * SECOND), "2 again");
    test.load (130 * SECOND);
    EXPECT_EQ (test.publishSafely ("a", 130 * SECOND), "3");
    EXPECT_EQ (test.publishSafely ("b", 130 * SECOND), "2 again");
    test.load (130 * SECOND);
    const auto result = test.stream->publish (
    "a.b", "NATS/1.0\r\nNats-Expected-Last-Msg-Id: x\r\n\r\n", "", 130 * SECOND);
    EXPECT_EQ (std::string (result.error ().what ()), "wrong last msg ID: a");
}

TEST (Stream, RemovesOldMessagesWhenLoading) {
    FileStream test ({ { "max_age", SECOND }, { "duplicate_window", SECOND } });
    test.publishSafely ();
    test.publishSafely ("", 2 * SECOND);
    test.load (2 * SECOND);
    EXPECT_EQ (test.info ()["state"]["first_seq"], 2);
    test.load (9 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 0);
}

TEST (Stream, LosesMessagesThatCanNotBeWritten) {
    FileStream test ({ { "max_msgs", 2 } });
    test.publishSafely ("a");
    test.publishSafely ("b");
    const json before = test.info ();
    {
        const FileSizeLimit limit (10);
        EXPECT_EQ (test.publish ("a"), "1 again");
        EXPECT_EQ (test.publish ("c"), "3");
        EXPECT_EQ (test.publish ("c"), "3 again");
        EXPECT_EQ (test.publish ("d"), "4");
        const auto failure = test.stream->flush ();
        ASSERT_TRUE (failure);
        EXPECT_EQ (failure->sequence, 3);
        EXPECT_EQ (failure->error.code, 10077);
        EXPECT_EQ (std::string (failure->error.what ()), "file too large");

        EXPECT_EQ (errorOf ([&] {
            test.stream->configure (TestStream::config ({ { "storage", "file" } }), SECOND);
        }),
        "10069 file too large");
        EXPECT_EQ (test.stream->config ().maxMessages, 2);
    }
    EXPECT_EQ (test.info ()["state"]["last_seq"], 2);
    // Must not look like a duplicate.
    EXPECT_EQ (test.publishSafely ("c"), "3");
    EXPECT_EQ (test.publishSafely ("c"), "3 again");
    const json after = test.info ();
    test.load ();
    EXPECT_EQ (test.info (), after);
}

TEST (Stream, RefusesMessagesWithoutSpace) {
    FileStream test ({ { "max_msgs", 1 } });
    test.publishSafely ("a");
    test.stream->prepare (uint64_t{ 1 } << 62);
    EXPECT_EQ (test.publish ("a"), "1 again");
    EXPECT_TRUE (test.publish ("b").starts_with ("10077 "));
    EXPECT_FALSE (test.stream->flush ());
    // The old one is still there.
    EXPECT_EQ (test.info ()["state"]["first_seq"], 1);
    test.stream->prepare (100);
    EXPECT_EQ (test.publishSafely ("b"), "2");
}

TEST (Stream, HasOtherErrorsForFiles) {
    FileStream test;
    const auto remove = [&test] (uint64_t sequence) {
        return errorOf ([&] { test.stream->remove (sequence, true); });
    };
    EXPECT_EQ (remove (1), "10057 stream store EOF");
    EXPECT_EQ (remove (0), "10057 no message found");
    for (int i = 0; i < 4; i++) {
        test.publishSafely ();
    }
    EXPECT_EQ (remove (1), "");
    EXPECT_EQ (remove (3), "");
    EXPECT_EQ (remove (1), "10057 no message found");
    EXPECT_EQ (remove (3), "10043 sequence 3 not found");
    EXPECT_EQ (remove (5), "10057 stream store EOF");
    {
        const FileSizeLimit limit (1);
        EXPECT_EQ (remove (2), "10057 file too large");
        EXPECT_EQ (errorOf ([&] { test.stream->purge ({ .filter = "a.b" }); }),
        "10110 file too large");
    }
}

TEST (Stream, RefusesDamagedSettings) {
    FileStream test;
    const auto path        = test.files.directory / "stream.json";
    const std::string good = *readFile (path);
    const auto errorWith   = [&] (const std::string& content) {
        replaceFile (path, content);
        return test.loadError ();
    };
    EXPECT_EQ (errorWith (good), "");
    EXPECT_NE (errorWith (""), "");
    EXPECT_NE (errorWith ("{}"), "");
    std::string changed = good;
    changed.replace (changed.find ("a.*"), 3, "b.*");
    EXPECT_TRUE (errorWith (changed).ends_with ("stream.json is damaged"));
    std::filesystem::remove (path);
    EXPECT_TRUE (test.loadError ().ends_with ("No such file or directory"));
    // The messages could still be of use to somebody.
    EXPECT_FALSE (Stream::isUnfinished (test.files.directory));
    std::filesystem::remove (test.files.directory / "0000000001.log");
    EXPECT_TRUE (Stream::isUnfinished (test.files.directory));
}

TEST (Stream, CanBeMovedAway) {
    FileStream test;
    test.publishSafely ();
    const auto target = test.directory.path / "trash";
    test.stream->moveFiles (target);
    EXPECT_FALSE (std::filesystem::exists (test.files.directory));
    // The place is free again, also while the old one is still there.
    Stream again (TestStream::config ({ { "storage", "file" } }), test.account,
    test.server, test.files);
    test.stream.reset ();
    EXPECT_TRUE (std::filesystem::exists (target / "0000000001.log"));
    EXPECT_THROW (Stream (TestStream::config ({ { "storage", "file" } }),
                  test.account, test.server, test.files),
    std::system_error);
}

TEST (Stream, RenamesSubjects) {
    TestStream test ({ { "subjects", { "a.*", "c" } },
    { "subject_transform", { { "src", "a.*" }, { "dest", "b.$1" } } } });
    EXPECT_EQ (test.publish ("", "a.x"), "1");
    EXPECT_EQ (test.publish ("", "c"), "2");
    EXPECT_EQ (test.stream.get ({ .sequence = 1 }).subject, "b.x");
    EXPECT_EQ (test.stream.get ({ .sequence = 2 }).subject, "c");
    // Comes before all checks.
    EXPECT_EQ (test.publish ("Nats-Expected-Last-Subject-Sequence: 1", "a.x"), "3");
    test.stream.configure (TestStream::config ({ { "subjects", { "a.*", "c" } },
                           { "subject_transform", { { "dest", "all.>" } } } }),
    0);
    EXPECT_EQ (test.publish ("", "c"), "4");
    EXPECT_EQ (test.stream.get ({ .sequence = 4 }).subject, "all.c");
    test.stream.configure (TestStream::config ({ { "subjects", { "a.*", "c" } },
                           { "subject_transform", { { "src", "a.*" } } } }),
    0);
    EXPECT_EQ (test.publish ("", "a.x"), "5");
    EXPECT_EQ (test.stream.get ({ .sequence = 5 }).subject, "a.x");
}

TEST (Stream, LimitsNewSubjects) {
    std::string many = "$1";
    while (many.size () < 4000) {
        many += ".$1";
    }
    const std::string half (2048, 'x');
    TestStream test ({ { "subjects", { "s.*", "a.*" } },
    { "subject_transform", { { "src", "s.*" }, { "dest", "$1.$1" } } } });
    EXPECT_EQ (test.publish ("", "s." + half.substr (1)), "1");
    const std::string tooLong =
    "10054 subject size exceeds maximum allowed of 4096";
    EXPECT_EQ (test.publish ("", "s." + half), tooLong);
    EXPECT_EQ (test.publish ("", "a." + half + half), tooLong);

    // The message is stored, but there is no copy.
    test.stream.configure (TestStream::config ({ { "subjects", { "a.*" } },
                           { "republish", { { "src", "a.*" }, { "dest", many } } } }),
    0);
    const auto copyOf = [&test] (const std::string& subject) {
        return test.stream.publish (subject, "", "x", SECOND)->republication != nullptr;
    };
    EXPECT_TRUE (copyOf ("a.x"));
    EXPECT_FALSE (copyOf ("a." + half));
    EXPECT_EQ (test.stream.messages ().state ().messages, 3);
}

TEST (Stream, SendsCopiesToOthers) {
    TestStream test ({ { "subjects", { "a.>" } },
    { "republish", { { "src", "a.*" }, { "dest", "b.$1" } } } });
    const auto copyOf = [&test] (std::string_view subject, std::string_view headers = "") {
        return std::move (
        test.stream.publish (subject, headers, "data", SECOND)->republication);
    };
    auto copy = copyOf ("a.x");
    ASSERT_TRUE (copy);
    EXPECT_EQ (copy->subject, "b.x");
    EXPECT_EQ (copy->content.substr (copy->headerSize), "data");
    EXPECT_EQ (copy->content.substr (0, copy->headerSize),
    "NATS/1.0\r\nNats-Stream: S\r\nNats-Subject: a.x\r\nNats-Sequence: 1\r\n"
    "Nats-Time-Stamp: 1970-01-01T00:00:01Z\r\nNats-Last-Sequence: 0\r\n\r\n");
    copy = copyOf ("a.x", "NATS/1.0\r\nNats-Msg-Id: i\r\n\r\n");
    ASSERT_TRUE (copy);
    EXPECT_TRUE (copy->content.starts_with (
    "NATS/1.0\r\nNats-Msg-Id: i\r\nNats-Stream: S\r\n"));
    EXPECT_NE (copy->content.find ("Nats-Last-Sequence: 1\r\n"), std::string::npos);
    EXPECT_FALSE (copyOf ("a.x", "NATS/1.0\r\nNats-Msg-Id: i\r\n\r\n"));
    EXPECT_FALSE (copyOf ("a.x.y"));

    test.stream.configure (
    TestStream::config ({ { "subjects", { "a.>" } },
    { "republish", { { "dest", "b.>" }, { "headers_only", true } } } }),
    0);
    copy = copyOf ("a.x");
    ASSERT_TRUE (copy);
    EXPECT_EQ (copy->subject, "b.a.x");
    EXPECT_EQ (copy->headerSize, copy->content.size ());
    EXPECT_TRUE (copy->content.ends_with ("Nats-Msg-Size: 4\r\n\r\n"));

    // Nobody can make the server send these.
    test.stream.configure (TestStream::config ({ { "subjects", { "a.>" } },
                           { "republish", { { "src", "a.>" }, { "dest", "$JS.>" } } } }),
    0);
    EXPECT_FALSE (copyOf ("a.API.x"));
}

// Messages that nobody wants use a number, but are not stored.
TEST (StreamInFiles, SkipsWhatNobodyWants) {
    FileStream test ({ { "retention", "interest" } });
    bool isWanted = false;
    test.stream->setInterest ([&isWanted] (std::string_view) { return isWanted; });
    EXPECT_EQ (test.publishSafely ("x"), "1");
    EXPECT_EQ (test.publishSafely ("x"), "1 again");
    isWanted = true;
    EXPECT_EQ (test.publishSafely (), "2");
    isWanted = false;
    {
        const FileSizeLimit limit (0);
        EXPECT_EQ (test.publish ("y"), "3");
        const auto failure = test.stream->flush ();
        ASSERT_TRUE (failure);
        EXPECT_EQ (failure->sequence, 3);
    }
    EXPECT_EQ (test.stream->messages ().state ().lastSequence, 2);
    EXPECT_EQ (test.publishSafely ("y"), "3");
    EXPECT_EQ (test.publishSafely ("z"), "4");
    test.load ();
    EXPECT_EQ (test.stream->messages ().state ().lastSequence, 4);
    EXPECT_EQ (test.stream->messages ().state ().messages, 1);
    test.stream->release (std::vector<uint64_t>{ 2 });
    test.load ();
    EXPECT_EQ (test.stream->messages ().state ().messages, 0);
    EXPECT_EQ (test.stream->messages ().state ().lastSequence, 4);
}

// They need no room, so nats-server accepts them too.
TEST (StreamInFiles, AcceptsWhatNobodyWantsWhenItIsFull) {
    for (const json& limit : { json{ { "max_msgs", 1 } }, json{ { "max_bytes", 60 } } }) {
        json config{ { "retention", "interest" }, { "discard", "new" } };
        config.update (limit);
        FileStream test (config);
        test.stream->setInterest (
        [] (std::string_view subject) { return subject == "a"; });
        std::vector<bool> accepted;
        for (const char* subject : { "a", "b", "a", "a", "b" }) {
            accepted.push_back (
            test.stream->publish (subject, "", std::string (20, 'x'), 1).has_value ());
        }
        EXPECT_EQ (accepted, (std::vector<bool>{ true, true, false, false, true })) << limit;
        EXPECT_EQ (test.stream->messages ().state ().messages, 1);
        EXPECT_EQ (test.stream->messages ().state ().lastSequence, 3);
    }
}

TEST (Stream, RollsUp) {
    TestStream test ({ { "allow_rollup_hdrs", true },
    { "max_msgs_per_subject", 1 }, { "discard", "new" },
    { "discard_new_per_subject", true }, { "subjects", { "a.*", "b" } } });
    EXPECT_EQ (test.publish (), "1");
    EXPECT_EQ (test.publish ("", "b"), "2");
    EXPECT_EQ (test.publish (), "10077 maximum messages per subject exceeded");
    EXPECT_EQ (test.publish ("Nats-Rollup: x\"Y"), "10111 rollup value invalid: \"x\\\"y\"");
    EXPECT_EQ (test.publish ("Nats-Rollup: SUB"), "3");
    EXPECT_EQ (test.state ()["messages"], 2);
    EXPECT_EQ (test.stream.get ({ .lastFor = "a.b" }).sequence, 3);
    EXPECT_EQ (test.publish ("Nats-Rollup: all"), "4");
    EXPECT_EQ (test.state ()["messages"], 1);
}

TEST (Stream, RollsUpAlsoWhatNobodyWants) {
    TestStream test ({ { "allow_rollup_hdrs", true }, { "retention", "interest" } });
    test.stream.setInterest ([] (std::string_view) { return true; });
    EXPECT_EQ (test.publish (), "1");
    test.stream.setInterest ({});
    EXPECT_EQ (test.publish ("Nats-Rollup: sub"), "2");
    EXPECT_EQ (test.state ()["messages"], 0);
    EXPECT_EQ (test.account.used, 0);
}

// The same as in nats-server.
TEST (Stream, ChecksTheTimeToLiveOnlyOfWantedMessages) {
    TestStream test ({ { "allow_msg_ttl", true }, { "retention", "interest" } });
    EXPECT_EQ (test.publish ("Nats-TTL: x"), "1");
    test.stream.setInterest ([] (std::string_view) { return true; });
    EXPECT_EQ (test.publish ("Nats-TTL: x"), "10165 invalid per-message TTL");
}

TEST (Stream, EndsMessagesWithATimeToLive) {
    TestStream test ({ { "allow_msg_ttl", true }, { "max_age", 10 * SECOND } });
    EXPECT_EQ (test.publish ("Nats-TTL: 1ms"), "10165 invalid per-message TTL");
    EXPECT_EQ (test.publish ("Nats-TTL: never"), "1");
    EXPECT_EQ (test.publish ("Nats-TTL: 5s"), "2");
    EXPECT_EQ (test.publish (), "3");
    EXPECT_EQ (test.stream.nextExpiry (), 6 * SECOND);
    EXPECT_EQ (test.stream.expire (6 * SECOND), 11 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 2);
    test.stream.expire (11 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 1);
    EXPECT_EQ (test.stream.get ({ .sequence = 1 }).sequence, 1);
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
}

TEST (Stream, LeavesMarkers) {
    TestStream test ({ { "subject_delete_marker_ttl", 90 * SECOND },
    { "max_age", 200 * SECOND }, { "duplicate_window", SECOND }, { "max_msgs", 3 },
    { "discard", "new" }, { "republish", { { "src", ">" }, { "dest", "copy.>" } } } });
    // Not shorter than the marker.
    EXPECT_EQ (test.publish ("Nats-TTL: 5s\r\nX: y"), "1");
    EXPECT_EQ (test.stream.get ({ .sequence = 1 }).headers,
    "NATS/1.0\r\nX: y\r\nNats-TTL: 90\r\n\r\n");
    EXPECT_EQ (test.publish ("Nats-TTL: 5s"), "2");
    EXPECT_EQ (test.publish ("Nats-TTL: 90\r\nKV-Operation: PURGE", "a.c"), "3");
    // Also when the stream is full.
    test.stream.expire (91 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 1);
    const auto marker = test.stream.get ({ .lastFor = "a.b" });
    EXPECT_EQ (marker.sequence, 4);
    EXPECT_EQ (marker.data, "");
    EXPECT_EQ (marker.headers, "NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\nNats-TTL: 1m30s\r\nNats-Rollup: sub\r\n\r\n");
    const auto copies = test.stream.takeRepublications ();
    ASSERT_EQ (copies.size (), 1);
    EXPECT_EQ (copies[0]->subject, "copy.a.b");
    EXPECT_TRUE (copies[0]->content.contains ("Nats-Last-Sequence: 2\r\n"));
    // It has no marker of its own.
    test.stream.expire (181 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 0);
    EXPECT_EQ (test.state ()["last_seq"], 4);
    EXPECT_EQ (test.account.used, 0);
}

TEST (Stream, LeavesNoMarkersForNobody) {
    TestStream test (
    { { "subject_delete_marker_ttl", SECOND }, { "retention", "interest" } });
    test.stream.setInterest ([] (std::string_view) { return true; });
    EXPECT_EQ (test.publish ("Nats-TTL: 1"), "1");
    test.stream.setInterest ({});
    test.stream.expire (2 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 0);
    EXPECT_EQ (test.state ()["last_seq"], 2);
}

TEST (Stream, KnowsTheTimeToLiveAfterLoading) {
    FileStream test ({ { "allow_msg_ttl", true }, { "max_age", 20 * SECOND } });
    for (const char* timeToLive : { "never", "5s", "15s" }) {
        ASSERT_TRUE (test.stream->publish ("a.b",
        std::string ("NATS/1.0\r\nNats-TTL: ") + timeToLive + "\r\n\r\n", "", SECOND));
    }
    EXPECT_FALSE (test.stream->flush ());
    test.load (6 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 2);
    EXPECT_EQ (test.stream->nextExpiry (), 16 * SECOND);
    test.load (100 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 1);
    EXPECT_EQ (test.stream->get ({ .sequence = 1 }).sequence, 1);
}

TEST (Stream, TakesBackRollupsThatCanNotBeWritten) {
    FileStream test ({ { "allow_msg_ttl", true }, { "allow_rollup_hdrs", true },
    { "max_age", 50 * SECOND } });
    for (const char* timeToLive : { "never", "5s" }) {
        ASSERT_TRUE (test.stream->publish ("a.b",
        std::string ("NATS/1.0\r\nNats-TTL: ") + timeToLive + "\r\n\r\n", "", SECOND));
    }
    EXPECT_FALSE (test.stream->flush ());
    {
        const FileSizeLimit limit (0);
        ASSERT_TRUE (test.stream->publish ("a.b",
        "NATS/1.0\r\nNats-Rollup: all\r\nNats-TTL: 1\r\n\r\n", "", SECOND));
        EXPECT_EQ (test.info ()["state"]["messages"], 1);
        EXPECT_TRUE (test.stream->flush ());
    }
    EXPECT_EQ (test.info ()["state"]["messages"], 2);
    // Still the same as before, and not that of the lost one.
    EXPECT_EQ (test.stream->nextExpiry (), 6 * SECOND);
    EXPECT_EQ (test.publishSafely (), "3");
    test.stream->expire (6 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 2);
    test.stream->expire (60 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 1);
}

TEST (Stream, WaitsWithMarkersUntilThereIsSpace) {
    FileStream test ({ { "subject_delete_marker_ttl", SECOND } });
    ASSERT_TRUE (
    test.stream->publish ("a.b", "NATS/1.0\r\nNats-TTL: 1\r\n\r\n", "", SECOND));
    EXPECT_FALSE (test.stream->flush ());
    {
        const FileSizeLimit limit (0);
        EXPECT_EQ (test.stream->expire (2 * SECOND), 3 * SECOND);
        EXPECT_EQ (test.stream->nextExpiry (), 3 * SECOND);
    }
    EXPECT_EQ (test.stream->get ({ .lastFor = "a.b" }).sequence, 1);
    EXPECT_EQ (test.stream->expire (3 * SECOND), 4 * SECOND);
    EXPECT_EQ (test.stream->get ({ .lastFor = "a.b" }).sequence, 2);
    test.load (3 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 1);
    test.load (4 * SECOND);
    EXPECT_EQ (test.info ()["state"]["messages"], 0);
}

TEST (Stream, RestoresOnlyWhatIsNotOver) {
    TestStream test ({ { "allow_msg_ttl", true } });
    test.stream.startRestore (1);
    const Timestamp now = currentTime ();
    test.stream.restore ({ 1, 1, "a.b", "NATS/1.0\r\nNats-TTL: 1\r\n\r\n", "" });
    test.stream.restore ({ 2, now, "a.b", "NATS/1.0\r\nNats-TTL: 1h\r\n\r\n", "" });
    EXPECT_EQ (errorOf ([&] {
        test.stream.restore ({ 3, now, "a.b", "NATS/1.0\r\nNats-TTL: x\r\n\r\n", "" });
    }),
    "10062 restore failed: invalid per-message TTL");
    test.stream.finishRestore (2, now, now);
    EXPECT_EQ (test.state ()["messages"], 1);
    EXPECT_EQ (test.stream.nextExpiry (), now + 3600 * SECOND);
}

TEST (Stream, MirrorsAnotherOne) {
    TestStream test ({ { "subjects", json::array () }, { "mirror", { { "name", "O" } } } });
    const auto store = [&test] (uint64_t sequence, const char* headers = "") {
        const auto result = test.stream.mirror (
        { sequence, SECOND * static_cast<int64_t> (sequence), "a", headers, "x" },
        100 * SECOND);
        return result ? std::to_string (result->sequence) :
                        std::to_string (result.error ().code);
    };
    // Nothing of this is for a mirror, and there are no duplicates.
    EXPECT_EQ (
    store (5, "NATS/1.0\r\nNats-Expected-Stream: O\r\nNats-Batch-Id: 1\r\n\r\n"), "5");
    EXPECT_EQ (test.stream.get ({ .sequence = 5 }).headers, "");
    EXPECT_EQ (store (6, "NATS/1.0\r\nNats-Msg-Id: 1\r\n\r\n"), "6");
    EXPECT_EQ (store (9, "NATS/1.0\r\nNats-Msg-Id: 1\r\nNats-TTL: 1h\r\n\r\n"), "9");
    EXPECT_EQ (test.stream.get ({ .sequence = 9 }).time, 9 * SECOND);
    EXPECT_EQ (test.stream.get ({ .sequence = 9 }).headers,
    "NATS/1.0\r\nNats-Msg-Id: 1\r\nNats-TTL: 1h\r\n\r\n");
    test.stream.skipMirrored (12);
    test.stream.skipMirrored (3);
    const json state =
    test.stream.info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["first_seq"], 5);
    EXPECT_EQ (state["last_seq"], 12);
    EXPECT_EQ (state["deleted"], json::parse ("[7,8,10,11,12]"));
    // Clients can skip messages that are not there yet.
    test.stream.purge ({ .sequence = 20 });
    EXPECT_EQ (store (19), "19");
    EXPECT_EQ (test.state ()["messages"], 0);
    EXPECT_EQ (store (20), "20");
    EXPECT_EQ (test.stream.get ({ .sequence = 20 }).subject, "a");
}

TEST (StreamInFiles, KeepsTheGapsOfAMirror) {
    FileStream test ({ { "subjects", json::array () }, { "mirror", { { "name", "O" } } } });
    test.stream->skipMirrored (4);
    ASSERT_TRUE (test.stream->mirror ({ 5, 7, "a", "", "x" }, SECOND));
    test.stream->skipMirrored (9);
    ASSERT_FALSE (test.stream->flush ());
    const json before = test.info ()["state"];
    EXPECT_EQ (before["last_seq"], 9);
    test.load ();
    EXPECT_EQ (test.info ()["state"], before);
}

TEST (Stream, MarksMessagesOfSources) {
    TestStream test ({ { "sources", { { { "name", "O" } } } } });
    const auto store = [&test] (uint64_t sequence, const std::string& headers) {
        return test.stream
        .source ("O > >", { sequence, "id" }, "old", "a.b",
        headers.empty () ? "" : "NATS/1.0\r\n" + headers + "\r\n\r\n", "x", SECOND)
        .value ();
    };
    EXPECT_EQ (store (3, "").sequence, 1);
    EXPECT_EQ (test.stream.get ({ .sequence = 1 }).headers,
    "NATS/1.0\r\nNats-Stream-Source: O 3 > > old id\r\n\r\n");
    EXPECT_EQ (store (4, "Nats-Stream-Source: X 1 > > y\r\nNats-Msg-Id: 1\r\nNats-Expected-Stream: O")
               .sequence,
    2);
    EXPECT_EQ (test.stream.get ({ .sequence = 2 }).headers,
    "NATS/1.0\r\nNats-Msg-Id: 1\r\nNats-Stream-Source: O 4 > > old id\r\n\r\n");
    EXPECT_EQ (test.stream.sourcePosition ("O > >"), (SourcePosition{ 4, "id" }));
    EXPECT_EQ (test.stream.sourcePosition ("P > >"), SourcePosition{});
    const json info = test.stream.info (false, 0);
    EXPECT_EQ (info["sources"], json::parse (R"([{"name":"O","lag":0,"active":-1,"seq":4}])"));
    // Rollups have no effect without the setting, and others are still errors.
    EXPECT_EQ (store (5, "Nats-Rollup: all").sequence, 3);
    EXPECT_EQ (test.state ()["messages"], 3);
}

TEST (Stream, SkipsDuplicatesOfSources) {
    TestStream test (
    { { "sources", { { { "name", "O" } } } }, { "duplicate_window", SECOND } });
    const std::string headers = "NATS/1.0\r\nNats-Msg-Id: 1\r\n\r\n";
    EXPECT_FALSE (
    test.stream.source ("O > >", { 1, "" }, "a", "a", headers, "", 1)->isDuplicate);
    EXPECT_TRUE (
    test.stream.source ("O > >", { 2, "" }, "a", "a", headers, "", 1)->isDuplicate);
    EXPECT_EQ (test.stream.sourcePosition ("O > >").sequence, 2);
    EXPECT_EQ (test.state ()["messages"], 1);
}

TEST (StreamInFiles, KeepsThePositionsOfSources) {
    FileStream test ({ { "sources", { { { "name", "O" } }, { { "name", "P" } } } } });
    const auto store = [&test] (const char* name, uint64_t sequence, const char* id = "i") {
        return test.stream
        ->source (name, { sequence, id }, "a", "a.b", "", "x", SECOND)
        .has_value ();
    };
    ASSERT_TRUE (store ("O > >", 5) && store ("P > >", 7) && store ("O > >", 6));
    ASSERT_FALSE (test.stream->flush ());
    test.load ();
    EXPECT_EQ (test.stream->sourcePosition ("O > >"), (SourcePosition{ 6, "i" }));
    EXPECT_EQ (test.stream->sourcePosition ("P > >"), (SourcePosition{ 7, "i" }));
    // Also without the messages, and lower ones of a new stream.
    ASSERT_TRUE (store ("P > >", 2, "j"));
    test.stream->purge ({});
    test.load ();
    EXPECT_EQ (test.stream->sourcePosition ("O > >"), (SourcePosition{ 6, "i" }));
    EXPECT_EQ (test.stream->sourcePosition ("P > >"), (SourcePosition{ 2, "j" }));

    // What can not be written comes again.
    test.stream->prepare (1000);
    {
        const FileSizeLimit limit (0);
        EXPECT_TRUE (store ("O > >", 8));
        EXPECT_EQ (test.stream->sourcePosition ("O > >").sequence, 8);
        EXPECT_TRUE (test.stream->flush ());
    }
    EXPECT_EQ (test.stream->sourcePosition ("O > >").sequence, 6);
    // Somebody may want that source again later.
    test.stream->configure (TestStream::config ({ { "storage", "file" } }), SECOND);
    test.load ();
    test.load ();
    EXPECT_EQ (test.stream->sourcePosition ("O > >").sequence, 6);
}

TEST (Stream, FindsPositionsInABackup) {
    TestStream test ({ { "sources",
    { { { "name", "O" } }, { { "name", "P" }, { "filter_subject", "p" } } } } });
    test.stream.startRestore (1);
    uint64_t sequence = 0;
    for (const std::string mark : { "O 5 > > a", "P 9 p > p old", "O 6 > > a",
         "P 2 p > p new", "X 7 > > a", "nonsense", "$JS.ACK.O.C.1.8.1.1.0" }) {
        const std::string headers = "NATS/1.0\r\nNats-Stream-Source: " + mark + "\r\n\r\n";
        test.stream.restore ({ ++sequence, 1, "a", headers, "" });
    }
    test.stream.finishRestore (sequence, 1, SECOND);
    EXPECT_EQ (test.stream.sourcePosition ("O > >").sequence, 8);
    EXPECT_EQ (test.stream.sourcePosition ("P p >"), (SourcePosition{ 2, "new" }));
}

namespace {

// Sends a batch with these headers and subjects. Returns the last answer.
struct BatchMessage {
    std::string headers{};
    std::string subject = "a.b";
    std::string data    = "x";
};
std::string publishBatch (Stream& stream,
const std::vector<BatchMessage>& messages,
const std::string& id = "b") {
    std::string result;
    for (size_t i = 0; i < messages.size (); i++) {
        const auto& [headers, subject, data] = messages[i];
        const auto answer                    = stream.publish (subject,
                           "NATS/1.0\r\nNats-Batch-Id: " + id + "\r\nNats-Batch-Sequence: " +
                           std::to_string (i + 1) + "\r\n" + (headers.empty () ? "" : headers + "\r\n") +
                           (i + 1 == messages.size () ? "Nats-Batch-Commit: 1\r\n" : "") + "\r\n",
                           data, SECOND);
        if (!answer) {
            result =
            std::to_string (answer.error ().code) + " " + answer.error ().what ();
        } else {
            EXPECT_EQ (answer->isStaged, i + 1 < messages.size ());
            result = std::to_string (answer->sequence) +
            (answer->details ? *answer->details : "");
        }
    }
    return result;
}

const std::string DONE = ",\"batch\":\"b\",\"count\":";

} // namespace

TEST (StreamBatches, AreStoredTogether) {
    TestStream test ({ { "allow_atomic", true }, { "republish", { { "dest", "c.>" } } } });
    test.publish ();
    EXPECT_EQ (publishBatch (test.stream, { { "Nats-Msg-Id: 1" }, { "", "a.c" }, {} }),
    "4" + DONE + "3");
    EXPECT_EQ (test.stream.messages ().state ().messages, 4);
    EXPECT_EQ (test.stream.takeRepublications ().size (), 3);
    EXPECT_EQ (test.publish ("Nats-Msg-Id: 1"), "2 again");
    // All or nothing.
    EXPECT_EQ (publishBatch (test.stream, { {}, { "Nats-Msg-Id: 1" } }),
    "10201 atomic publish batch contains duplicate message id");
    EXPECT_EQ (test.stream.messages ().state ().messages, 4);
    EXPECT_TRUE (test.stream.takeRepublications ().empty ());
    // The settings are for what is open as well.
    const std::string open =
    "NATS/1.0\r\nNats-Batch-Id: o\r\nNats-Batch-Sequence: 1\r\n\r\n";
    EXPECT_TRUE (test.stream.publish ("a.b", open, "", SECOND)->isStaged);
    EXPECT_EQ (test.stream.nextExpiry (), 11 * SECOND);
    EXPECT_EQ (test.stream.expire (2 * SECOND), 11 * SECOND);
    test.stream.configure (TestStream::config (json::object ()), SECOND);
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
    EXPECT_TRUE (test.stream.takeAbandoned ().empty ());
}

// Everything that one message alone can have as well.
TEST (StreamBatches, AreCheckedCompletely) {
    TestStream test ({ { "allow_atomic", true }, { "max_msg_size", 200 } });
    const std::string SAME = "Nats-Expected-Last-Subject-Sequence-Subject: a.c";
    const std::vector<std::pair<std::vector<BatchMessage>, const char*>> cases{
        { { { "Nats-Expected-Last-Msg-Id: 1" } }, "10177 atomic publish unsupported header used: Nats-Expected-Last-Msg-Id" },
        { { {}, { "Nats-Incr: 1" } }, "10168 message counters is disabled" },
        { { {}, { "Nats-Expected-Stream: T" } }, "10060 expected stream does not match" },
        { { { "Nats-TTL: 5" } }, "10166 per-message TTL is disabled" },
        { { { "Nats-TTL: x" } }, "10166 per-message TTL is disabled" },
        { { { "Nats-Msg-Id: 1" }, { "Nats-Msg-Id: 1" } },
        "10201 atomic publish batch contains duplicate message id" },
        { { { "Nats-Stream-Source: x" } }, "10227 message stream source header is not allowed" },
        { { {}, { "Nats-Expected-Last-Sequence: 5" } }, "10071 wrong last sequence: 1" },
        { { {}, { "Nats-Expected-Last-Sequence: 1" } }, "10164 wrong last sequence" },
        { { { "Nats-Expected-Last-Subject-Sequence: 1" } }, "10071 wrong last sequence: 0" },
        { { { "", "a.c" }, { "Nats-Expected-Last-Subject-Sequence: 0\r\n" + SAME } },
        "10164 wrong last sequence" },
        { { { SAME } }, "10193 missing sequence for expected last sequence per subject" },
        { { { "Nats-Schedule: x" } }, "10188 message schedules is disabled" },
        { { { "Nats-Rollup: sub" } }, "10111 rollup not permitted" },
        { { { "", "a.b", std::string (201, 'x') } }, "10054 message size exceeds maximum allowed" },
    };
    for (const auto& [messages, error] : cases) {
        EXPECT_EQ (publishBatch (test.stream, messages), error);
        test.stream.expire (100 * SECOND);
    }
    EXPECT_EQ (test.stream.messages ().state ().lastSequence, 0);
    EXPECT_EQ (
    publishBatch (test.stream,
    { { "Nats-Expected-Last-Sequence: 0\r\nNats-Expected-Stream: S" },
    { "Nats-Expected-Last-Subject-Sequence: 0", "a.c" } }),
    "2" + DONE + "2");
    EXPECT_EQ (test.publish ("Nats-Batch-Id: 1"), "10175 atomic publish sequence is missing");

    TestStream large ({ { "allow_atomic", true } });
    EXPECT_EQ (publishBatch (large.stream, { { "X: " + std::string (65536, 'x') } }),
    "10097 header size exceeds maximum allowed of 64k");
    TestStream ttl ({ { "allow_atomic", true }, { "allow_msg_ttl", true },
    { "subject_delete_marker_ttl", 5 * SECOND } });
    EXPECT_EQ (publishBatch (ttl.stream, { { "Nats-TTL: x" } }), "10165 invalid per-message TTL");
    EXPECT_EQ (publishBatch (ttl.stream, { { "Nats-TTL: 1s\r\nNats-Msg-Id: 7" }, {} }),
    "2" + DONE + "2");
    EXPECT_EQ (findHeader (ttl.stream.get ({ .sequence = 1 }).headers, "Nats-TTL"), "5");
    EXPECT_EQ (ttl.publish ("Nats-Msg-Id: 7"), "1 again");
}

TEST (StreamBatches, CanReplaceMessages) {
    TestStream test ({ { "allow_atomic", true }, { "allow_rollup_hdrs", true } });
    test.publish ();
    test.publish ("", "a.c");
    const BatchMessage subject{ "Nats-Rollup: sub" }, all{ "Nats-Rollup: all" };
    EXPECT_EQ (publishBatch (test.stream, { {}, subject }), "10111 batch rollup sub invalid");
    EXPECT_EQ (publishBatch (test.stream, { { "", "a.d" }, all }),
    "10111 batch rollup all invalid");
    EXPECT_EQ (publishBatch (test.stream, { { "", "a.d" }, subject, {} }), "5" + DONE + "3");
    EXPECT_EQ (test.stream.messages ().state ().messages, 4);
    EXPECT_EQ (publishBatch (test.stream, { all, {} }), "7" + DONE + "2");
    EXPECT_EQ (test.stream.messages ().state ().messages, 2);
}

TEST (StreamBatches, NeedRoomForAll) {
    TestStream test ({ { "allow_atomic", true }, { "discard", "new" }, { "max_msgs", 3 },
    { "max_msgs_per_subject", 2 }, { "discard_new_per_subject", true } });
    const std::vector<BatchMessage> two (2), three (3);
    EXPECT_EQ (publishBatch (test.stream, three), "10077 maximum messages per subject exceeded");
    EXPECT_EQ (publishBatch (test.stream, two), "2" + DONE + "2");
    EXPECT_EQ (publishBatch (test.stream, { { "", "a.c" }, { "", "a.d" } }),
    "10077 maximum messages exceeded");
    EXPECT_EQ (publishBatch (test.stream, { { "", "a.c" } }), "3" + DONE + "1");

    TestStream bytes (
    { { "allow_atomic", true }, { "discard", "new" }, { "max_bytes", 150 } });
    EXPECT_EQ (publishBatch (bytes.stream, two), "10077 maximum bytes exceeded");
    TestStream account ({ { "allow_atomic", true } });
    account.account.max = 150;
    EXPECT_EQ (publishBatch (account.stream, two), "10002 resource limits exceeded for account");
    EXPECT_EQ (publishBatch (account.stream, { { "", "a.b", std::string (200, 'x') } }),
    "10002 resource limits exceeded for account");
    account.server.max = -1;
    EXPECT_EQ (publishBatch (account.stream, two), "10023 insufficient resources");
}

TEST (StreamBatches, SkipWhatNobodyWants) {
    FileStream test ({ { "allow_atomic", true }, { "retention", "interest" },
    { "subjects", { "a.>" } }, { "discard", "new" }, { "max_msgs", 1 } });
    test.stream->setInterest (
    [] (std::string_view subject) { return subject == "a.b"; });
    EXPECT_EQ (publishBatch (*test.stream, { { "", "a.c" }, {}, { "", "a.c" } }),
    "3" + DONE + "3");
    EXPECT_FALSE (test.stream->flush ());
    test.load ();
    const auto state = test.stream->messages ().state ();
    EXPECT_EQ (state.lastSequence, 3);
    EXPECT_EQ (state.messages, 1);
}

TEST (StreamBatches, AreLostTogether) {
    FileStream test ({ { "allow_atomic", true }, { "allow_rollup_hdrs", true },
    { "republish", { { "dest", "c.>" } } } });
    test.publishSafely ("old");
    const json before = test.info ();
    const std::vector<BatchMessage> batch{
        { "Nats-Rollup: all\r\nNats-Msg-Id: new" }, {}
    };
    {
        // Too large for what is reserved already.
        const FileSizeLimit limit (400);
        const auto answer =
        publishBatch (*test.stream, { { "", "a.b", std::string (5'000'000, 'x') } });
        // Not every file system can reserve space. Then only writing fails.
        if (answer != "10077 file too large") {
            EXPECT_TRUE (test.stream->flush ());
        }
    }
    {
        // The reserved space is not there after all.
        test.stream->prepare (5000);
        const FileSizeLimit limit (300);
        EXPECT_EQ (publishBatch (*test.stream, batch), "3" + DONE + "2");
        const auto failure = test.stream->flush ();
        ASSERT_TRUE (failure);
        EXPECT_EQ (failure->sequence, 2);
    }
    EXPECT_EQ (test.info (), before);
    EXPECT_TRUE (test.stream->takeRepublications ().empty ());
    EXPECT_EQ (publishBatch (*test.stream, batch), "3" + DONE + "2");
    EXPECT_FALSE (test.stream->flush ());

    // Killed in the middle of the next one.
    const json complete = test.info ();
    EXPECT_EQ (publishBatch (*test.stream, { { "Nats-Rollup: all" }, {} }), "5" + DONE + "2");
    const auto path = test.files.directory / "0000000001.log";
    const auto size = test.stream->messages ().locate (4)->place.offset;
    EXPECT_FALSE (test.stream->flush ());
    test.stream.reset ();
    std::filesystem::resize_file (path, size + 200);
    test.load ();
    EXPECT_EQ (test.info (), complete);
    EXPECT_EQ (test.publish ("new"), "2 again");
}

TEST (StreamCounters, AddUp) {
    TestStream test ({ { "allow_msg_counter", true }, { "max_msg_size", 100 },
    { "allow_atomic", true } });
    const auto add = [&test] (const std::string& headers, const std::string& data = "",
                     const std::string& subject = "a.b") {
        const auto result = test.stream.publish (subject,
        headers.empty () ? "" : "NATS/1.0\r\n" + headers + "\r\n\r\n", data, SECOND);
        return result ?
        std::to_string (result->sequence) + (result->details ? *result->details : "") :
        std::to_string (result.error ().code);
    };
    EXPECT_EQ (add ("Nats-Incr: 5"), "1,\"val\":\"5\"");
    EXPECT_EQ (add ("Nats-Incr: -7"), "2,\"val\":\"-2\"");
    EXPECT_EQ (add ("Nats-Incr: +1", "", "a.c"), "3,\"val\":\"1\"");
    EXPECT_EQ (test.stream.get ({ .sequence = 2 }).data, R"({"val":"-2"})");
    EXPECT_EQ (add (""), "10169");
    EXPECT_EQ (add ("A: 1", "x"), "10169");
    EXPECT_EQ (add ("Nats-Incr: 1", "x"), "10170");
    EXPECT_EQ (add ("Nats-Incr: x"), "10171");
    for (const char* other : { "Nats-Rollup: sub", "Nats-Expected-Stream: S",
         "Nats-Expected-Last-Msg-Id: 1", "Nats-Expected-Last-Sequence: 3",
         "Nats-Expected-Last-Subject-Sequence: 2",
         "Nats-Expected-Last-Subject-Sequence-Subject: a.b" }) {
        EXPECT_EQ (add (std::string ("Nats-Incr: 1\r\n") + other), "10171") << other;
    }
    // It fits, but the message that it becomes does not.
    EXPECT_EQ (add ("Nats-Incr: " + std::string (60, '9'), "", "a.d"), "10054");
    EXPECT_EQ (add ("Nats-Incr: 1\r\nNats-Msg-Id: 1"), "4,\"val\":\"-1\"");
    EXPECT_EQ (add ("Nats-Incr: 1\r\nNats-Msg-Id: 1"), "4");

    test.stream.configure (
    TestStream::config ({ { "allow_msg_counter", true }, { "allow_atomic", true } }), SECOND);
    EXPECT_EQ (publishBatch (test.stream,
               { { "Nats-Incr: 10", "a.b", "" }, { "Nats-Incr: 2", "a.c", "" },
               { "Nats-Incr: 3", "a.b", "" } }),
    "7" + DONE + "3");
    EXPECT_EQ (test.stream.get ({ .sequence = 5 }).data, R"({"val":"9"})");
    EXPECT_EQ (test.stream.get ({ .sequence = 6 }).data, R"({"val":"3"})");
    EXPECT_EQ (test.stream.get ({ .sequence = 7 }).data, R"({"val":"12"})");
    EXPECT_EQ (publishBatch (test.stream, { { "Nats-Incr: 1", "a.b", "" }, {} }),
    "10169 message counter increment is missing");
    EXPECT_EQ (add ("Nats-Incr: 0"), "8,\"val\":\"12\"");
    test.stream.setBatches (std::make_shared<SharedBatches> (), 30);
    EXPECT_EQ (add ("Nats-Incr: 0"), "10054");
}

TEST (StreamCounters, FollowTheirSources) {
    TestStream test ({ { "allow_msg_counter", true }, { "subjects", { "a.*" } },
    { "sources", { { { "name", "O" } }, { { "name", "P" } } } } });
    const auto add = [&test] (const std::string& name, uint64_t sequence,
                     const std::string& increment, const std::string& value) {
        EXPECT_TRUE (test.stream.source (name + " > >", { sequence, "" }, "o",
        "a.b", "NATS/1.0\r\nNats-Incr: " + increment + "\r\n\r\n",
        "{\"val\":\"" + value + "\"}", SECOND));
        return test.stream.get ({ .lastFor = "a.b" });
    };
    EXPECT_EQ (add ("O", 1, "5", "5").data, R"({"val":"5"})");
    EXPECT_EQ (add ("P", 1, "1", "100").data, R"({"val":"105"})");
    // Some of them were lost, but the value is right again.
    const auto message = add ("O", 9, "1", "50");
    EXPECT_EQ (message.data, R"({"val":"150"})");
    EXPECT_EQ (findHeader (message.headers, "Nats-Incr"), "45");
    EXPECT_EQ (findHeader (message.headers, "Nats-Counter-Sources"),
    R"({"O":{"o":"50"},"P":{"o":"100"}})");
    EXPECT_TRUE (
    test.stream.publish ("a.b", "NATS/1.0\r\nNats-Incr: -50\r\n\r\n", "", SECOND));
    EXPECT_EQ (test.stream.get ({ .lastFor = "a.b" }).data, R"({"val":"100"})");
    EXPECT_EQ (add ("O", 10, "1", "51").data, R"({"val":"101"})");

    // Others only keep what they get.
    TestStream plain ({ { "sources", { { { "name", "O" } } } } });
    EXPECT_TRUE (plain.stream.source ("O > >", { 1, "" }, "o", "a.b",
    "NATS/1.0\r\nNats-Incr: 5\r\n\r\n", "anything", SECOND));
    EXPECT_EQ (plain.stream.get ({ .sequence = 1 }).data, "anything");
}

namespace {

constexpr const char* DAILY =
"Nats-Schedule: @daily\r\nNats-Schedule-Target: a.t";

std::string once (int64_t second, const std::string& more = "") {
    return "Nats-Schedule: @at " + formatTime (second * SECOND) +
    "\r\nNats-Schedule-Target: a.t" + (more.empty () ? "" : "\r\n" + more);
}
// "<subject> <data>" of all messages.
std::vector<std::string> contents (const Stream& stream) {
    std::vector<std::string> result;
    for (auto message = stream.messages ().findNext (">", 0); message;
         message = stream.messages ().findNext (">", message->sequence + 1)) {
        result.push_back (
        std::string (message->subject) + " " + std::string (message->data));
    }
    return result;
}
using Lines = std::vector<std::string>;

} // namespace

TEST (StreamSchedules, AreChecked) {
    TestStream test ({ { "allow_msg_schedules", true } });
    const std::string target = "\r\nNats-Schedule-Target: a.t";
    for (const auto& [headers, error] :
    std::vector<std::pair<std::string, std::string>>{
    { "Nats-Schedule: x" + target, "10189 message schedules pattern is invalid" },
    { "Nats-Schedule: 0 0 0 30 2 *" + target, "10189 message schedules pattern is invalid" },
    { "Nats-Schedule: @daily\r\nNats-Schedule-Time-Zone: x" + target,
    "10223 message schedules time zone is invalid" },
    { "Nats-Schedule: @daily", "10190 message schedules target is invalid" },
    { "Nats-Schedule: @daily\r\nNats-Schedule-Target: a.b", "10190 message schedules target is invalid" },
    { "Nats-Schedule: @daily\r\nNats-Schedule-Target: a.*", "10190 message schedules target is invalid" },
    { "Nats-Schedule: @daily\r\nNats-Schedule-Target: b.b", "10190 message schedules target is invalid" },
    { std::string (DAILY) + "\r\nNats-Schedule-Source: a.t", "10203 message schedules source is invalid" },
    { std::string (DAILY) + "\r\nNats-Schedule-Source: b.b", "10203 message schedules source is invalid" },
    { std::string (DAILY) + "\r\nNats-Schedule-TTL: x", "10191 message schedules invalid per-message TTL" },
    { std::string (DAILY) + "\r\nNats-Schedule-TTL: 1h", "10166 per-message TTL is disabled" },
    { std::string (DAILY) + "\r\nNats-Schedule-Rollup: all", "10192 message schedules invalid rollup" },
    { std::string (DAILY) + "\r\nNats-Rollup: all", "10192 message schedules invalid rollup" },
    { "Nats-Schedule-Next: x\r\nNats-Scheduler: a.c", "10212 message schedules invalid scheduler" },
    { "Nats-Schedule-Next: purge\r\nNats-Scheduler: a.b",
    "10212 message schedules invalid scheduler" } }) {
        EXPECT_EQ (test.publish (headers), error) << headers;
    }
    EXPECT_EQ (test.publish (DAILY), "1");
    EXPECT_TRUE (test.stream.get ({ .sequence = 1 }).headers.ends_with ("\r\nNats-Rollup: sub\r\n\r\n"));
    // Each subject has only one.
    EXPECT_EQ (test.publish (DAILY), "2");
    EXPECT_EQ (test.state ()["messages"], 1);
    test.publish ("", "a.c");
    EXPECT_EQ (test.publish ("Nats-Schedule-Next: purge\r\nNats-Scheduler: a.c", "a.d"),
    "10212 message schedules invalid scheduler");
    EXPECT_EQ (test.publish ("Nats-Schedule-Next: purge\r\nNats-Scheduler: a.b", "a.d"), "4");
    EXPECT_EQ (contents (test.stream), (Lines{ "a.c x", "a.d x" }));
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
}

TEST (StreamSchedules, SendMessages) {
    TestStream test ({ { "allow_msg_schedules", true }, { "allow_msg_ttl", true },
    { "republish", { { "src", "a.t" }, { "dest", "copy" } } } });
    test.publish (once (10,
    "X: y\r\nNats-Msg-Id: 1\r\nNats-Expected-Last-Sequence: 0\r\n"
    "Nats-TTL: 1h\r\nNats-Schedule-TTL: 5s\r\nNats-Schedule-Rollup: sub"));
    EXPECT_EQ (test.stream.nextExpiry (), 10 * SECOND);
    test.stream.runSchedules (9 * SECOND);
    EXPECT_EQ (test.state ()["last_seq"], 1);
    test.stream.runSchedules (10 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 1);
    EXPECT_EQ (test.stream.get ({ .sequence = 2 }).headers,
    "NATS/1.0\r\nX: y\r\nNats-Scheduler: a.b\r\nNats-Schedule-Next: purge\r\n"
    "Nats-TTL: 5s\r\nNats-Rollup: sub\r\n\r\n");
    EXPECT_EQ (test.stream.takeRepublications ().size (), 1);
    test.stream.runSchedules (100 * SECOND);
    EXPECT_EQ (test.state ()["last_seq"], 2);
}

TEST (StreamSchedules, CanRepeat) {
    TestStream test ({ { "allow_msg_schedules", true } });
    test.publish ("Nats-Schedule: @every 10s\r\nNats-Schedule-Target: "
                  "a.t\r\nNats-Schedule-Source: a.s",
    "a.b", "own", SECOND);
    test.stream.runSchedules (11 * SECOND);
    test.publish ("A: b", "a.s", "other");
    test.stream.runSchedules (21 * SECOND);
    // Is late, but that is no reason to send it several times.
    test.stream.runSchedules (1000 * SECOND);
    EXPECT_EQ (contents (test.stream),
    (Lines{ "a.b own", "a.t own", "a.s other", "a.t other", "a.t other" }));
    EXPECT_EQ (test.stream.get ({ .sequence = 4 }).headers,
    "NATS/1.0\r\nA: b\r\nNats-Scheduler: a.b\r\nNats-Schedule-Next: "
    "1970-01-01T00:00:31Z\r\n\r\n");
    EXPECT_GT (test.stream.nextExpiry (), 1000 * SECOND);
    // Anything else ends it.
    test.publish ();
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
    test.publish ("Nats-Schedule: @every 10s\r\nNats-Schedule-Target: a.t");
    test.stream.purge ({ .filter = "a.b" });
    test.stream.runSchedules (5000 * SECOND);
    EXPECT_EQ (test.state ()["last_seq"], 7);
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
}

TEST (StreamSchedules, WaitForRoom) {
    TestStream test ({ { "allow_msg_schedules", true } });
    test.publish (once (5), "a.b", "one");
    test.publish (once (6), "a.c", "two");
    test.server.max = test.server.used - 1;
    test.stream.runSchedules (10 * SECOND);
    EXPECT_EQ (contents (test.stream), (Lines{ "a.b one", "a.c two" }));
    EXPECT_EQ (test.stream.nextExpiry (), 11 * SECOND);
    test.server.max = std::nullopt;
    test.stream.runSchedules (11 * SECOND);
    EXPECT_EQ (contents (test.stream), (Lines{ "a.t one", "a.t two" }));
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
}

TEST (StreamSchedules, LeaveOutWhatIsTooLarge) {
    TestStream test ({ { "allow_msg_schedules", true }, { "max_msg_size", 150 } });
    test.publish ("Nats-Schedule: @every 10s\r\nNats-Schedule-Target: "
                  "a.t\r\nNats-Schedule-Source: a.s");
    test.publish ("", "a.s", std::string (140, 'x'));
    test.stream.runSchedules (12 * SECOND);
    EXPECT_EQ (test.state ()["last_seq"], 2);
    EXPECT_EQ (test.stream.nextExpiry (), 21 * SECOND);
}

TEST (StreamSchedules, TakeTurnsWithOthers) {
    TestStream test ({ { "allow_msg_schedules", true } });
    for (int i = 0; i < 5; i++) {
        test.publish (once (5), "a.n" + std::to_string (i), std::string (400'000, 'x'));
    }
    test.stream.runSchedules (5 * SECOND);
    EXPECT_EQ (test.state ()["last_seq"], 8);
    EXPECT_EQ (test.stream.nextExpiry (), 5 * SECOND);
    test.stream.runSchedules (5 * SECOND);
    EXPECT_EQ (test.state ()["last_seq"], 10);
}

TEST (StreamSchedules, WorkInBatches) {
    TestStream test ({ { "allow_msg_schedules", true }, { "allow_atomic", true } });
    const auto add = [&test] (int sequence, const std::string& headers,
                     const std::string& subject, bool isLast) {
        return test.publish (
        "Nats-Batch-Id: b\r\nNats-Batch-Sequence: " + std::to_string (sequence) +
        "\r\n" + headers + (isLast ? "\r\nNats-Batch-Commit: 1" : ""),
        subject);
    };
    const std::string end = "Nats-Schedule-Next: purge\r\nNats-Scheduler: a.b";
    add (1, "X: y", "a.b", false);
    EXPECT_EQ (add (2, end, "a.c", true), "10212 message schedules invalid scheduler");
    add (1, DAILY, "a.b", false);
    EXPECT_EQ (add (2, end, "a.c", true), "2");
    EXPECT_EQ (contents (test.stream), Lines{ "a.c x" });
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
}

TEST (StreamSchedules, GoOnWhenNobodyWantsTheMessages) {
    TestStream test ({ { "allow_msg_schedules", true }, { "retention", "interest" } });
    test.stream.setInterest (
    [] (std::string_view subject) { return subject == "a.b"; });
    test.publish ("Nats-Schedule: @every 10s\r\nNats-Schedule-Target: a.t");
    test.stream.runSchedules (11 * SECOND);
    EXPECT_EQ (contents (test.stream), Lines{ "a.b x" });
    EXPECT_EQ (test.stream.nextExpiry (), 21 * SECOND);
}

TEST (StreamInFiles, KnowsSchedulesAfterLoading) {
    FileStream test ({ { "allow_msg_schedules", true } });
    const auto publish = [&test] (const std::string& subject, const std::string& headers) {
        ASSERT_TRUE (test.stream->publish (
        subject, "NATS/1.0\r\n" + headers + "\r\n\r\n", "x", SECOND));
    };
    publish ("a.once", once (100));
    publish ("a.gone", once (100));
    publish ("a.every", "Nats-Schedule: @every 10s\r\nNats-Schedule-Target: a.t");
    publish ("a.ends", "Nats-Schedule: @every 10s\r\nNats-Schedule-Target: a.t");
    test.stream->runSchedules (11 * SECOND);
    EXPECT_FALSE (test.stream->flush ());
    publish ("a.gone", "X: y");
    publish ("a.ends", "X: y");
    EXPECT_FALSE (test.stream->flush ());
    for (int i = 0; i < 2; i++) {
        test.load ();
        // That of @every goes on from its last one.
        EXPECT_EQ (test.stream->nextExpiry (), 21 * SECOND);
    }
    test.stream->runSchedules (100 * SECOND);
    EXPECT_FALSE (test.stream->flush ());
    EXPECT_EQ (test.info ()["state"]["last_seq"], 10);
    test.load ();
    EXPECT_GT (test.stream->nextExpiry (), 100 * SECOND);
    test.stream->runSchedules (100 * SECOND);
    EXPECT_EQ (test.info ()["state"]["last_seq"], 10);
    // Without the index, which is only a copy.
    for (const auto& file :
    std::filesystem::recursive_directory_iterator (test.files.directory)) {
        if (file.path ().extension () == ".index") {
            std::filesystem::remove (file.path ());
        }
    }
    test.load ();
    EXPECT_LT (test.stream->nextExpiry (), INT64_MAX);
}

TEST (StreamInFiles, SendsMissedMessagesOnce) {
    FileStream test ({ { "allow_msg_schedules", true } });
    test.stream->publish ("a.b", "NATS/1.0\r\nNats-Schedule: @every 10s\r\nNats-Schedule-Target: a.t\r\n\r\n",
    "x", SECOND);
    EXPECT_FALSE (test.stream->flush ());
    test.load (1000 * SECOND);
    test.stream->runSchedules (1000 * SECOND);
    test.stream->runSchedules (1000 * SECOND);
    EXPECT_EQ (test.info ()["state"]["last_seq"], 2);
}

TEST (StreamInFiles, TriesSchedulesAgainWithoutSpace) {
    FileStream test ({ { "allow_msg_schedules", true } });
    test.stream->publish ("a.b", "NATS/1.0\r\n" + once (5) + "\r\n\r\n", "x", SECOND);
    EXPECT_FALSE (test.stream->flush ());
    {
        const FileSizeLimit limit (1);
        test.stream->runSchedules (10 * SECOND);
        test.stream->flush ();
    }
    EXPECT_EQ (contents (*test.stream), Lines{ "a.b x" });
    const Timestamp next = test.stream->nextExpiry ();
    ASSERT_LT (next, INT64_MAX);
    EXPECT_GT (next, 10 * SECOND);
    test.stream->runSchedules (next);
    EXPECT_FALSE (test.stream->flush ());
    EXPECT_EQ (contents (*test.stream), Lines{ "a.t x" });
    test.load ();
    EXPECT_EQ (test.stream->nextExpiry (), INT64_MAX);
}

// A mirror has the schedules of its origin, but they do nothing there.
TEST (StreamSchedules, StartWithTheSetting) {
    TestStream test ({ { "mirror", { { "name", "O" } } }, { "subjects", json::array () } });
    const std::string headers = "NATS/1.0\r\n" + once (5) + "\r\n\r\n";
    ASSERT_TRUE (test.stream.mirror ({ 1, SECOND, "a.b", headers, "x" }, SECOND));
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
    test.stream.configure (TestStream::config ({ { "allow_msg_schedules", true } }), SECOND);
    EXPECT_EQ (test.stream.nextExpiry (), 5 * SECOND);
    test.stream.configure (
    TestStream::config ({ { "allow_msg_schedules", true }, { "sealed", true } }), SECOND);
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
    test.stream.runSchedules (10 * SECOND);
    EXPECT_EQ (test.state ()["messages"], 1);
}

namespace {

Lines publishFast (Stream& stream,
int sequence,
int operation,
const std::string& headers = "",
const std::string& gaps    = "fail") {
    const auto result = stream.publish ("a.b",
    headers.empty () ? "" : "NATS/1.0\r\n" + headers + "\r\n\r\n", "x", SECOND,
    "r.b.10." + gaps + "." + std::to_string (sequence) + "." +
    std::to_string (operation) + ".$FI");
    if (!result) {
        return { std::to_string (result.error ().code) };
    }
    EXPECT_TRUE (result->isAnswered);
    Lines answers;
    if (!stream.needsFlush ()) {
        for (const auto& answer : stream.takeAnswers ()) {
            answers.push_back (answer.content);
        }
    }
    return answers;
}
Lines flushFast (Stream& stream) {
    stream.flush ();
    Lines answers;
    for (const auto& answer : stream.takeAnswers ()) {
        answers.push_back (answer.content);
    }
    return answers;
}

} // namespace

TEST (StreamFastBatches, AreStored) {
    TestStream test;
    EXPECT_EQ (publishFast (test.stream, 1, 0), Lines{ "10205" });
    test.stream.configure (TestStream::config ({ { "allow_batched", true } }), SECOND);
    EXPECT_EQ (publishFast (test.stream, 2, 0), Lines{ "10206" });
    EXPECT_EQ (publishFast (test.stream, 1, 0),
    Lines{ R"({"type":"ack","seq":0,"msgs":10})" });
    EXPECT_EQ (test.stream.nextExpiry (), 11 * SECOND);
    EXPECT_EQ (publishFast (test.stream, 2, 1, "Nats-Msg-Id: 1"), Lines{});
    EXPECT_EQ (publishFast (test.stream, 3, 1, "Nats-Msg-Id: 1"), Lines{});
    EXPECT_EQ (publishFast (test.stream, 4, 2, "Nats-Expected-Last-Msg-Id: 1"),
    Lines{ R"({"stream":"S","seq":3,"batch":"b","count":4})" });
    EXPECT_EQ (publishFast (test.stream, 1, 2, "Nats-Expected-Last-Msg-Id: 1"),
    Lines{ R"({"error":{"code":400,"description":"wrong last msg ID: ","err_code":10070},"seq":0,"stream":"S"})" });
    // Ends the batch.
    publishFast (test.stream, 1, 0);
    EXPECT_EQ (publishFast (test.stream, 2, 1, "Nats-Required-Api-Level: 99"),
    Lines{ "10185" });
    EXPECT_EQ (publishFast (test.stream, 2, 1), Lines{ "10208" });
    publishFast (test.stream, 1, 0);
    test.stream.configure (TestStream::config (json::object ()), SECOND);
    EXPECT_EQ (test.stream.nextExpiry (), INT64_MAX);
}

TEST (StreamFastBatches, AreSafeBeforeTheAnswer) {
    FileStream test ({ { "allow_batched", true } });
    publishFast (*test.stream, 1, 0);
    EXPECT_EQ (flushFast (*test.stream).size (), 1);
    publishFast (*test.stream, 2, 1);
    {
        const FileSizeLimit limit (1);
        publishFast (*test.stream, 3, 2);
        const Lines answers = flushFast (*test.stream);
        ASSERT_EQ (answers.size (), 2);
        EXPECT_TRUE (answers[0].starts_with (R"({"type":"err","seq":2,"error":{"code":503)"));
        EXPECT_EQ (answers[1], R"({"stream":"S","seq":1,"batch":"b","count":1})");
    }
    EXPECT_EQ (test.info ()["state"]["last_seq"], 1);
}
