#include "file_size_limit.h"
#include "jetstream_client.h"
#include <chrono>
#include <fstream>
#include <gtest/gtest.h>

TEST (JetStream, IsOnlyThereWhenTurnedOn) {
    RunningServer without;
    JetStreamClient client (without.port);
    EXPECT_EQ (client.socket.info.find ("jetstream"), std::string::npos);
    EXPECT_TRUE (client.request ("$JS.API.INFO").headers.starts_with ("NATS/1.0 503"));

    JetStreamServer with;
    JetStreamClient other (with.port);
    EXPECT_NE (other.socket.info.find ("\"jetstream\":true"), std::string::npos);
    const json info = other.api ("INFO");
    EXPECT_EQ (info["type"], "io.nats.jetstream.api.v1.account_info_response");
    EXPECT_EQ (info["limits"]["max_memory"], -1);
}

TEST (JetStream, StoresPublishedMessages) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    const json created = client.create ("S", { "a.*" });
    EXPECT_EQ (created["did_create"], true);
    EXPECT_EQ (created["config"]["subjects"], json ({ "a.*" }));
    EXPECT_EQ (client.request ("a.b", "hello").data, R"({"stream":"S","seq":1})");
    EXPECT_EQ (client.request ("a.c", "Nats-Msg-Id: 1", "x").data, R"({"stream":"S","seq":2})");
    EXPECT_EQ (client.request ("a.c", "Nats-Msg-Id: 1", "x").data,
    R"({"stream":"S","seq":2,"duplicate": true})");
    const json refused = client.request ("a.c", "Nats-Expected-Stream: T", "x").body ();
    EXPECT_EQ (errorCode (refused), 10060);
    EXPECT_EQ (refused["seq"], 0);

    json message = client.api ("STREAM.MSG.GET.S", { { "seq", 1 } })["message"];
    EXPECT_EQ (message["subject"], "a.b");
    EXPECT_EQ (message["data"], "aGVsbG8=");
    EXPECT_FALSE (message.contains ("hdrs"));
    message =
    client.api ("STREAM.MSG.GET.S", { { "last_by_subj", "a.c" } })["message"];
    EXPECT_EQ (message["hdrs"], "TkFUUy8xLjANCk5hdHMtTXNnLUlkOiAxDQoNCg==");
    message = client.api ("STREAM.MSG.GET.S",
    { { "last_by_subj", "a.c" }, { "no_hdr", true } })["message"];
    EXPECT_FALSE (message.contains ("hdrs"));

    const json info = client.api ("STREAM.INFO.S", { { "subjects_filter", ">" } });
    EXPECT_EQ (info["state"]["messages"], 2);
    EXPECT_EQ (info["state"]["subjects"]["a.b"], 1);
    EXPECT_EQ (info["cluster"]["leader"], "me");
}

// Much more than fits into one read, from several threads.
TEST (JetStream, StoresFastPublishers) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a.*" });
    constexpr int COUNT = 20000;
    std::vector<std::jthread> threads;
    for (int i = 0; i < 3; i++) {
        threads.emplace_back ([&server, i] {
            TestSocket socket (server.port);
            std::string data;
            for (int j = 0; j < COUNT; j++) {
                data += "PUB a." + std::to_string (i) + " 5\r\nhello\r\n";
            }
            socket.send (data);
            socket.sync ();
        });
    }
    threads.clear ();
    const json state = client.waitForState ("S", "messages", 3 * COUNT);
    EXPECT_EQ (state["last_seq"], 3 * COUNT);
    EXPECT_EQ (state["num_subjects"], 3);
}

// Most useful with the thread sanitizer.
TEST (JetStream, SurvivesChangesWhilePublishing) {
    JetStreamServer server;
    std::atomic<bool> stopping{};
    std::vector<std::jthread> publishers;
    for (int i = 0; i < 3; i++) {
        publishers.emplace_back ([&server, &stopping] {
            JetStreamClient client (server.port);
            std::string data;
            for (int j = 0; j < 1000; j++) {
                data += "PUB a.1 5\r\nhello\r\nPUB b.1 5\r\nhello\r\n";
            }
            while (!stopping) {
                client.socket.send (data);
                // Answered after the messages. Otherwise a slow machine has more and
                // more of them waiting, and every change below waits for them.
                client.api ("STREAM.INFO.A");
                client.api ("STREAM.INFO.B");
            }
        });
    }
    JetStreamClient client (server.port);
    for (int i = 0; i < 40; i++) {
        EXPECT_EQ (
        errorCode (client.create ("A", { "a.*" }, { { "max_msgs", 1000 } })), 0);
        EXPECT_EQ (
        errorCode (client.create ("B", { "b.*" }, { { "max_age", 100'000'000 } })), 0);
        EXPECT_EQ (
        errorCode (client.update ("A", { "a.*", "c" }, { { "max_msgs", 10 } })), 0);
        EXPECT_EQ (errorCode (client.api ("STREAM.PURGE.B")), 0);
        EXPECT_EQ (client.api ("STREAM.LIST")["total"], 2);
        EXPECT_EQ (errorCode (client.api ("STREAM.DELETE.A")), 0);
        EXPECT_EQ (errorCode (client.api ("STREAM.DELETE.B")), 0);
    }
    stopping = true;
    publishers.clear ();
    EXPECT_EQ (client.api ("INFO")["memory"], 0);
}

TEST (JetStream, AlsoGivesMessagesToSubscribers) {
    JetStreamServer server;
    JetStreamClient client (server.port), other (server.port);
    client.create ("S", { "a.*" });
    other.socket.send ("SUB a.b 2\r\n");
    other.socket.sync ();
    EXPECT_EQ (client.request ("a.b", "x").data, R"({"stream":"S","seq":1})");
    EXPECT_EQ (other.read ().data, "x");
}

TEST (JetStream, DoesNotConfirmWithoutAcks) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a.*" }, { { "no_ack", true } });
    client.publish ("a.b", "x");
    client.waitForState ("S", "messages", 1);
}

TEST (JetStream, CreatesOnlyOnce) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a.*" });
    EXPECT_EQ (client.create ("S", { "a.*" })["did_create"], true);
    EXPECT_EQ (errorCode (client.create ("S", { "b" })), 10058);
    EXPECT_EQ (errorCode (client.create ("T", { "a.b" })), 10065);
    EXPECT_EQ (errorCode (client.api ("STREAM.CREATE.X", { { "name", "Y" } })), 10056);
    EXPECT_EQ (errorCode (client.api ("STREAM.CREATE.x/y", { { "name", "x/y" } })), 10128);
    EXPECT_EQ (errorCode (client.create ("T", { "t" }, { { "sealed", true } })), 10052);
    EXPECT_EQ (
    errorCode (client.create ("T", { "t" }, { { "mirror_direct", true } })), 10052);
    EXPECT_EQ (errorCode (client.create ("T", { "t" }, { { "num_replicas", 3 } })), 10074);
    EXPECT_EQ (errorCode (client.request ("$JS.API.STREAM.CREATE.T", "{").body ()), 10025);
    EXPECT_EQ (client.api ("INFO")["streams"], 1);
}

TEST (JetStream, UpdatesStreams) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a", "b" });
    client.create ("T", { "t" });
    client.request ("a", "1");
    client.request ("a", "2");
    const json updated = client.update ("S", { "a", "c" }, { { "max_msgs", 1 } });
    EXPECT_EQ (updated["config"]["max_msgs"], 1);
    EXPECT_EQ (updated["state"]["messages"], 1);
    EXPECT_FALSE (updated.contains ("did_create"));
    EXPECT_TRUE (
    client.request ("b", "x").headers.starts_with ("NATS/1.0 503"));
    EXPECT_EQ (client.request ("c", "x").data, R"({"stream":"S","seq":3})");

    EXPECT_EQ (errorCode (client.update ("S", { "t" })), 10065);
    EXPECT_EQ (errorCode (client.update ("X", { "x" })), 10059);
    EXPECT_EQ (errorCode (client.api (
               "STREAM.UPDATE.S", { { "name", "T" }, { "storage", "memory" } })),
    10056);
    // Must not look as if it worked.
    EXPECT_EQ (
    errorCode (client.update ("S", { "a" }, { { "mirror_direct", true } })), 10052);
}

TEST (JetStream, DeletesStreams) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "max_age", 3600'000'000'000 } });
    client.request ("a", "x");
    EXPECT_EQ (client.api ("INFO")["memory"], 18);
    EXPECT_EQ (errorCode (client.api ("STREAM.DELETE.S", { { "x", 1 } })), 10038);
    EXPECT_EQ (client.api ("STREAM.DELETE.S")["success"], true);
    EXPECT_EQ (errorCode (client.api ("STREAM.DELETE.S")), 10059);
    EXPECT_EQ (errorCode (client.api ("STREAM.INFO.S")), 10059);
    EXPECT_EQ (client.api ("INFO")["memory"], 0);
    EXPECT_TRUE (
    client.request ("a", "x").headers.starts_with ("NATS/1.0 503"));
    client.create ("S", { "a" });
    EXPECT_EQ (client.request ("a", "x").data, R"({"stream":"S","seq":1})");
}

TEST (JetStream, PurgesAndDeletesMessages) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a.*" });
    for (const char* subject : { "a.1", "a.2", "a.1", "a.2" }) {
        client.request (subject, "x");
    }
    EXPECT_EQ (client.api ("STREAM.MSG.DELETE.S", { { "seq", 2 } })["success"], true);
    EXPECT_EQ (errorCode (client.api ("STREAM.MSG.DELETE.S", { { "seq", 2 } })), 10043);
    EXPECT_EQ (errorCode (client.api ("STREAM.MSG.DELETE.S")), 10003);
    EXPECT_EQ (client.api ("STREAM.INFO.S",
               { { "deleted_details", true } })["state"]["deleted"],
    json ({ 2 }));
    EXPECT_EQ (client.api ("STREAM.PURGE.S", { { "filter", "a.1" } })["purged"], 2);
    EXPECT_EQ (
    errorCode (client.api ("STREAM.PURGE.S", { { "seq", 1 }, { "keep", 1 } })), 10003);
    EXPECT_EQ (errorCode (client.api ("STREAM.PURGE.S", { { "seq", UINT64_MAX } })), 10003);
    // Not even JSON, so it means nothing.
    EXPECT_EQ (client.request ("$JS.API.STREAM.PURGE.S", "x").body ()["purged"], 1);
    const json missing = client.api ("STREAM.PURGE.T");
    EXPECT_EQ (errorCode (missing), 10059);
    EXPECT_EQ (missing["purged"], 0);
}

TEST (JetStream, ChecksRequestsForMessages) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    client.request ("a", "x");
    for (const json& body : { json (), json{ { "seq", 1 }, { "last_by_subj", "a" } },
         json{ { "seq", 0 } }, json{ { "seq", 1 }, { "batch", 2 } },
         json{ { "last_by_subj", "a" }, { "next_by_subj", "a" } } }) {
        EXPECT_EQ (errorCode (client.api ("STREAM.MSG.GET.S", body)), 10003) << body;
    }
    for (const json& time : { json ("x"), json (""), json (5) }) {
        for (const char* field : { "start_time", "up_to_time" }) {
            EXPECT_EQ (
            errorCode (client.api ("STREAM.MSG.GET.S", { { "seq", 1 }, { field, time } })), 10025)
            << field << time;
        }
    }
    EXPECT_EQ (client.api ("STREAM.MSG.GET.S",
               { { "start_time", "2000-01-01T00:00:00Z" } })["message"]["seq"],
    1);
    EXPECT_EQ (errorCode (client.api ("STREAM.MSG.GET.S", { { "seq", 2 } })), 10037);
}

TEST (JetStream, ListsStreams) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    EXPECT_TRUE (client.api ("STREAM.NAMES")["streams"].is_null ());
    EXPECT_EQ (client.api ("STREAM.LIST")["streams"], json::array ());
    client.create ("B", { "b.*" });
    client.create ("A", { "a.*" });
    client.create ("C", { "c.*" });
    EXPECT_EQ (client.api ("STREAM.NAMES")["streams"], json ({ "A", "B", "C" }));
    EXPECT_EQ (client.api ("STREAM.NAMES", { { "offset", 2 } })["streams"], json ({ "C" }));
    EXPECT_EQ (client.api ("STREAM.NAMES", { { "offset", 9 } })["offset"], 3);
    EXPECT_EQ (client.api ("STREAM.NAMES", { { "subject", "b.x" } })["streams"],
    json ({ "B" }));
    EXPECT_EQ (client.api ("STREAM.NAMES", { { "subject", "a.>.b" } })["total"], 0);
    const json list = client.api ("STREAM.LIST", { { "subject", "*.x" } });
    EXPECT_EQ (list["total"], 3);
    EXPECT_EQ (list["streams"][0]["config"]["name"], "A");
}

TEST (JetStream, RemovesMessagesInTime) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "max_age", 200'000'000 } });
    client.request ("a", "x");
    EXPECT_EQ (client.waitForState ("S", "messages", 0)["first_seq"], 2);
    // An update can make it earlier.
    client.update ("S", { "a" });
    client.request ("a", "x");
    client.update ("S", { "a" }, { { "max_age", 100'000'000 } });
    client.waitForState ("S", "messages", 0);
}

// The timer for the maximum age comes much later.
TEST (JetStream, EndsMessagesWithATimeToLive) {
    const TemporaryDirectory directory;
    JetStreamServer server ({ .directory = directory.path });
    JetStreamClient client (server.port);
    client.socket.send ("SUB copy.a 2\r\n");
    for (const char* storage : { "memory", "file" }) {
        EXPECT_EQ (errorCode (client.create ("S", { "a" },
                   { { "storage", storage }, { "max_age", 3600'000'000'000 },
                   { "subject_delete_marker_ttl", 1'000'000'000 },
                   { "republish", { { "src", ">" }, { "dest", "copy.>" } } } })),
        0);
        client.publish ("a", "x");
        EXPECT_EQ (client.read ().subject, "copy.a");
        client.read ();
        client.sendAll (
        "HPUB a @ 25 26\r\nNATS/1.0\r\nNats-TTL: 1\r\n\r\nx\r\n");
        EXPECT_EQ (client.read ().subject, "copy.a");
        EXPECT_EQ (client.read ().body ()["seq"], 2);
        // No marker, because there is another message.
        client.waitForState ("S", "messages", 1);
        EXPECT_EQ (errorCode (client.api ("STREAM.PURGE.S")), 0);
        client.sendAll (
        "HPUB a @ 25 26\r\nNATS/1.0\r\nNats-TTL: 1\r\n\r\nx\r\n");
        client.read ();
        client.read ();
        const Reply marker = client.read ();
        EXPECT_EQ (marker.subject, "copy.a");
        EXPECT_TRUE (
        marker.headers.contains ("Nats-Marker-Reason: MaxAge\r\n"));
        EXPECT_EQ (client.waitForState ("S", "messages", 0)["last_seq"], 4);
        EXPECT_EQ (client.api ("STREAM.DELETE.S")["success"], true);
    }
}

TEST (JetStream, CanHaveManySubjects) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    std::vector<std::string> subjects;
    // As deep as possible, and too many to compare each of them with all others.
    std::string deep = "deep";
    for (int i = 0; i < 2000; i++) {
        deep += ".a";
    }
    subjects.push_back (deep);
    for (int i = 0; i < 20000; i++) {
        subjects.push_back ("many." + std::to_string (i));
    }
    EXPECT_EQ (errorCode (client.create ("S", subjects)), 0);
    EXPECT_EQ (errorCode (client.create ("T", { "many.19999" })), 10065);
    EXPECT_EQ (client.request (deep, "x").data, R"({"stream":"S","seq":1})");
    EXPECT_EQ (errorCode (client.update ("S", { "other" })), 0);
    EXPECT_EQ (errorCode (client.create ("T", subjects)), 0);
    EXPECT_EQ (client.request (deep, "x").data, R"({"stream":"T","seq":1})");
    EXPECT_EQ (errorCode (client.api ("STREAM.DELETE.T")), 0);
}

TEST (JetStream, RefusesMoreThanCanWait) {
    JetStreamServer server ({ .maxQueued = 200 });
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    const Reply reply = client.request ("a", std::string (300, 'x'));
    EXPECT_EQ (reply.headers, "NATS/1.0 429 Too Many Requests\r\n\r\n");
    EXPECT_EQ (errorCode (reply.body ()), 10167);
    client.publish ("a", std::string (300, 'x'), "");
    client.socket.sync ();
    EXPECT_EQ (client.request ("a", "x").data, R"({"stream":"S","seq":1})");
}

TEST (JetStream, RefusesRequestsWithoutRoom) {
    JetStreamServer server ({ .maxQueuedRequests = 2000 });
    JetStreamClient client (server.port);
    const Reply reply = client.request ("$JS.API.STREAM.NAMES", std::string (3000, ' '));
    EXPECT_EQ (reply.headers, "NATS/1.0 429 Too Many Requests\r\n\r\n");
    EXPECT_EQ (errorCode (reply.body ()), 10167);
    // Nobody would get an answer.
    client.publish ("$JS.API.STREAM.NAMES", std::string (3000, ' '), "");
    EXPECT_EQ (client.api ("STREAM.NAMES")["total"], 0);
}

// The same as in nats-server, so that clients see the same errors.
TEST (JetStream, NeedsRoomToCreateAStreamAgain) {
    JetStreamServer server ({ .maxMemory = 100 });
    JetStreamClient client (server.port);
    const json half{ { "max_bytes", 50 } }, more{ { "max_bytes", 60 } };
    EXPECT_EQ (errorCode (client.create ("S", { "s" }, half)), 0);
    EXPECT_EQ (errorCode (client.create ("S", { "s" }, half)), 0);
    client.api ("STREAM.DELETE.S");
    EXPECT_EQ (errorCode (client.create ("S", { "s" }, more)), 0);
    EXPECT_EQ (errorCode (client.create ("S", { "s" }, more)), 10028);
    EXPECT_EQ (errorCode (client.update ("S", { "s" }, more)), 0);
}

// Also when the client does not wait in between, and on every storage thread.
TEST (JetStream, HandlesRequestsInLineWithMessages) {
    RunningServer server ({}, 16, {}, "me", {}, {}, JetStreamSettings{});
    JetStreamClient client (server.port);
    for (const std::string name : { "A", "B", "C", "D" }) {
        client.create (name, { "s." + name });
        const std::string publish = "PUB s." + name + " 1\r\nx\r\n";
        const auto request = [&name] (const std::string& subject, const std::string& body) {
            return "PUB $JS.API.STREAM." + subject + "." + name + " " + "@ " +
            std::to_string (body.size ()) + "\r\n" + body + "\r\n";
        };
        for (int i = 1; i <= 300; i += 3) {
            const auto sequence = [i] (int more) {
                return json{ { "seq", i + more } }.dump ();
            };
            client.sendAll (publish + request ("MSG.GET", sequence (0)) +
            publish + request ("MSG.DELETE", sequence (1)) +
            request ("PURGE", "") + publish + request ("INFO", ""));
            EXPECT_EQ (client.read ().body ()["message"]["seq"], i);
            EXPECT_EQ (client.read ().body ()["success"], true);
            // The last message of the round before is still there.
            EXPECT_EQ (client.read ().body ()["purged"], i == 1 ? 1 : 2);
            const json state = client.read ().body ()["state"];
            EXPECT_EQ (state["messages"], 1);
            EXPECT_EQ (state["last_seq"], i + 2);
        }
    }
}

TEST (JetStream, AnswersRequestsWhileStreamsAreDeleted) {
    RunningServer server ({}, 16, {}, "me", {}, {}, JetStreamSettings{});
    std::atomic<bool> stop{};
    std::thread changes ([&server, &stop] {
        JetStreamClient client (server.port);
        while (!stop) {
            client.create ("S", { "s" });
            client.api ("STREAM.DELETE.S");
        }
    });
    JetStreamClient client (server.port);
    int found = 0, missing = 0;
    for (int i = 0; i < 3000; i++) {
        const int code = errorCode (client.api ("STREAM.INFO.S"));
        EXPECT_TRUE (code == 0 || code == 10059) << code;
        (code == 0 ? found : missing)++;
    }
    stop = true;
    changes.join ();
    EXPECT_GT (found, 0);
    EXPECT_GT (missing, 0);
}

TEST (JetStream, BacksUpWhileStreamsChange) {
    RunningServer server ({}, 16, {}, "me", {}, {}, JetStreamSettings{});
    std::atomic<bool> stop{};
    std::jthread changes ([&server, &stop] {
        JetStreamClient client (server.port);
        for (int i = 0; !stop; i++) {
            client.create ("S", { "s" });
            client.update ("S", { "s", "t" + std::to_string (i) });
            client.api ("STREAM.DELETE.S");
        }
    });
    JetStreamClient client (server.port);
    int started = 0;
    for (int i = 0; i < 3000; i++) {
        const int code = errorCode (
        client.api ("STREAM.SNAPSHOT.S", { { "deliver_subject", "nobody" } }));
        EXPECT_TRUE (code == 0 || code == 10059) << code;
        started += code == 0;
    }
    stop = true;
    EXPECT_GT (started, 0);
}

TEST (JetStream, CountsUnfinishedRestores) {
    AccountSettings a{ .name = "A" };
    a.jetStream = JetStreamLimits{ .maxStreams = 2 };
    JetStreamServer server ({}, { a, { .name = "B" } }, twoUsers ());
    JetStreamClient client (server.port, loginAs ("a"));
    const auto start = [&client] (const std::string& name) {
        const json config{ { "name", name }, { "subjects", { name } },
            { "storage", "memory" } };
        return client.api ("STREAM.RESTORE." + name, { { "config", config } });
    };
    const std::string first  = start ("R")["deliver_subject"];
    const std::string second = start ("R")["deliver_subject"];
    EXPECT_EQ (errorCode (start ("S")), 10027);
    // An error in the data does not end it.
    client.request (first, "not a backup");
    EXPECT_EQ (errorCode (start ("S")), 10027);
    EXPECT_EQ (errorCode (client.request (first, "").body ()), 10062);
    const json third = start ("S");
    EXPECT_EQ (errorCode (third), 0);
    EXPECT_EQ (errorCode (start ("T")), 10027);

    // Streams are created nevertheless, and count as well.
    EXPECT_EQ (errorCode (client.create ("T", { "t" })), 0);
    client.request (second, "");
    client.request (third["deliver_subject"], "");
    EXPECT_EQ (errorCode (client.create ("U", { "u" })), 0);
    EXPECT_EQ (errorCode (start ("S")), 10027);
}

TEST (JetStream, AnswersOnlyWhatItKnows) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    for (const char* subject : { "$JS.API.FOO", "$JS.API.STREAM.INFO",
         "$JS.API.STREAM.FOO.S", "$JS.API.CONSUMER.FOO.S", "$JS.API.STREAM" }) {
        client.publish (subject, "");
    }
    client.socket.sync ();
    EXPECT_EQ (client.api ("INFO")["type"], "io.nats.jetstream.api.v1.account_info_response");
}

TEST (JetStream, SaysWhatIsMissing) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    EXPECT_EQ (errorCode (client.api ("STREAM.LEADER.STEPDOWN.S")), 10010);
    EXPECT_EQ (errorCode (client.api ("STREAM.PEER.REMOVE.S")), 10010);
}

TEST (JetStream, ChecksTheApiLevel) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    const auto request = [&client] (const std::string& subject, const std::string& level) {
        return errorCode (
        client
        .request ("$JS.API." + subject, "Nats-Required-Api-Level: " + level, "")
        .body ());
    };
    EXPECT_EQ (request ("INFO", "4"), 0);
    EXPECT_EQ (request ("INFO", "5"), 10185);
    EXPECT_EQ (request ("STREAM.INFO.S", "x"), 10185);
}

TEST (JetStream, TellsAboutChanges) {
    JetStreamServer server;
    JetStreamClient client (server.port), watcher (server.port);
    watcher.socket.send ("SUB $JS.EVENT.ADVISORY.> 2\r\n");
    watcher.socket.sync ();
    client.create ("S", { "a" });
    client.update ("S", { "a", "b" });
    client.request ("a", "x");
    // Reading a message is no event.
    client.api ("STREAM.MSG.GET.S", { { "seq", 1 } });
    client.api ("STREAM.DELETE.S");

    const auto expectAudit = [&watcher] (const char* subject) {
        const Reply event = watcher.read ();
        EXPECT_EQ (event.subject, "$JS.EVENT.ADVISORY.API");
        const json body = event.body ();
        EXPECT_EQ (body["type"], "io.nats.jetstream.advisory.v1.api_audit");
        EXPECT_EQ (body["subject"], subject);
        EXPECT_EQ (body["server"], "me");
        EXPECT_EQ (body["client"]["name"], "me");
        EXPECT_EQ (body["client"]["acc"], "$G");
        EXPECT_TRUE (json::parse (body["response"].get<std::string> ()).contains ("type"));
    };
    const auto expectAction = [&watcher] (const char* subject, const char* action) {
        const Reply event = watcher.read ();
        EXPECT_EQ (event.subject, subject);
        EXPECT_EQ (event.body ()["action"], action);
        EXPECT_EQ (event.body ()["stream"], "S");
    };
    expectAction ("$JS.EVENT.ADVISORY.STREAM.CREATED.S", "create");
    expectAudit ("$JS.API.STREAM.CREATE.S");
    expectAudit ("$JS.API.STREAM.UPDATE.S");
    expectAction ("$JS.EVENT.ADVISORY.STREAM.UPDATED.S", "modify");
    expectAction ("$JS.EVENT.ADVISORY.STREAM.DELETED.S", "delete");
    expectAudit ("$JS.API.STREAM.DELETE.S");
}

TEST (JetStream, KeepsAccountsApart) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" };
    a.jetStream = JetStreamLimits{ .maxMemory = 100, .maxStreams = 2, .maxConsumers = 5 };
    JetStreamServer server ({}, { a, b }, twoUsers ());
    JetStreamClient inA (server.port, loginAs ("a")), inB (server.port, loginAs ("b"));
    EXPECT_EQ (errorCode (inB.api ("INFO")), 10039);
    EXPECT_EQ (errorCode (inB.create ("S", { "s" })), 10039);
    EXPECT_EQ (errorCode (inB.api ("STREAM.INFO.S")), 10039);

    EXPECT_EQ (inA.create ("S", { "s" }, { { "max_bytes", 60 } })["did_create"], true);
    EXPECT_EQ (errorCode (inA.create ("T", { "t" }, { { "max_bytes", 60 } })), 10028);
    EXPECT_EQ (errorCode (inA.create ("T", { "t" }, { { "max_consumers", 6 } })), 10026);
    EXPECT_EQ (inA.create ("T", { "t" }, { { "max_bytes", 40 } })["did_create"], true);
    EXPECT_EQ (errorCode (inA.create ("U", { "u" })), 10027);
    EXPECT_EQ (errorCode (inA.update ("T", { "t" }, { { "max_bytes", 41 } })), 10028);
    EXPECT_EQ (
    inA.update ("T", { "t" }, { { "max_bytes", 30 } })["config"]["max_bytes"], 30);
    const json info = inA.api ("INFO");
    EXPECT_EQ (info["reserved_memory"], 90);
    EXPECT_EQ (info["limits"]["max_streams"], 2);
    EXPECT_GT (info["api"]["errors"], 0);
    inB.publish ("s", "x");
    EXPECT_TRUE (inB.read ().headers.starts_with ("NATS/1.0 503"));
}

TEST (JetStream, CanBeSharedBetweenAccounts) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" };
    a.jetStream = JetStreamLimits{};
    a.exports   = { { .subject = "$JS.API.>", .isService = true },
          { .subject = "ord.*", .isService = true } };
    b.imports = { { .account = "A", .subject = "$JS.API.>", .isService = true },
        { .account = "A", .subject = "ord.*", .isService = true } };
    JetStreamServer server ({}, { a, b }, twoUsers ());
    JetStreamClient inA (server.port, loginAs ("a")), inB (server.port, loginAs ("b"));
    inA.socket.send ("SUB $JS.EVENT.ADVISORY.API 2\r\n");
    inA.socket.sync ();
    // There is one answer, and not also one from its own account.
    EXPECT_EQ (inB.create ("O", { "ord.*" })["did_create"], true);
    EXPECT_EQ (inA.read ().body ()["client"]["acc"], "B");
    EXPECT_EQ (inB.request ("ord.1", "x").data, R"({"stream":"O","seq":1})");
    const json message =
    inB.api ("STREAM.MSG.GET.O", { { "seq", 1 } })["message"];
    EXPECT_EQ (message["subject"], "ord.1");
    EXPECT_FALSE (message.contains ("hdrs"));
}

TEST (JetStream, KeepsTheLimitOfTheServer) {
    JetStreamServer server ({ .maxMemory = 100 });
    JetStreamClient client (server.port);
    EXPECT_EQ (errorCode (client.create ("S", { "s" }, { { "max_bytes", 101 } })), 10028);
    client.create ("S", { "s" });
    EXPECT_EQ (client.request ("s", std::string (100, 'x')).data, R"({"stream":"S","seq":1})");
    EXPECT_EQ (errorCode (client.request ("s", "x").body ()), 10023);
}

TEST (JetStream, StopsWithWaitingWork) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "max_age", 3600'000'000'000 } });
    client.create ("T", { "b" });
    client.request ("a", "x");
    std::string data;
    for (int i = 0; i < 10000; i++) {
        data += "PUB b answer.1 5\r\nhello\r\n";
    }
    client.publish ("$JS.API.STREAM.DELETE.T", "");
    client.socket.send (data);
    server.stop ();
}

TEST (JetStream, AnswersDirectly) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a.*" }, { { "allow_direct", true } });
    client.request ("a.b", "x");
    const Reply reply = client.request ("$JS.API.DIRECT.GET.S.a.b");
    EXPECT_EQ (reply.data, "x");
    EXPECT_NE (reply.headers.find ("\r\nNats-Subject: a.b\r\n"), std::string::npos);
    // In line with the messages before.
    client.sendAll (
    "PUB a.b 1\r\ny\r\nPUB $JS.API.DIRECT.GET.S @ 9\r\n{\"seq\":2}\r\n");
    EXPECT_EQ (client.read ().data, "y");
    client.publish ("$JS.API.DIRECT.GET.S", R"({"seq":1,"batch":5})");
    EXPECT_EQ (client.read ().data, "x");
    EXPECT_EQ (client.read ().data, "y");
    EXPECT_TRUE (client.read ().headers.starts_with ("NATS/1.0 204 EOB\r\n"));
    // Without a subject for the answer, nothing happens.
    client.socket.send ("PUB $JS.API.DIRECT.GET.S 0\r\n\r\n");

    // As if nobody was there.
    const auto nobodyFor = [] (const std::string& subject) {
        return "NATS/1.0 503\r\nNats-Subject: $JS.API.DIRECT.GET" + subject + "\r\n\r\n";
    };
    EXPECT_EQ (client.request ("$JS.API.DIRECT.GET.T", R"({"seq":1})").headers,
    nobodyFor (".T"));
    EXPECT_EQ (client.request ("$JS.API.DIRECT.GET").headers, nobodyFor (""));
    client.update ("S", { "a.*" });
    EXPECT_EQ (client.request ("$JS.API.DIRECT.GET.S", R"({"seq":1})").headers,
    nobodyFor (".S"));
    client.update ("S", { "a.*" }, { { "allow_direct", true } });
    EXPECT_EQ (client.request ("$JS.API.DIRECT.GET.S", R"({"seq":1})").data, "x");
    // None of these counts as a request to the API.
    EXPECT_EQ (client.api ("INFO")["api"]["total"], 3);
}

TEST (JetStream, SharesDirectGets) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" };
    a.jetStream = JetStreamLimits{};
    a.exports   = { { .subject = "$JS.API.>", .isService = true } };
    b.imports = { { .account = "A", .subject = "$JS.API.>", .isService = true } };
    JetStreamServer server ({}, { a, b }, twoUsers ());
    JetStreamClient inA (server.port, loginAs ("a")), inB (server.port, loginAs ("b"));
    inA.create ("S", { "a" }, { { "allow_direct", true } });
    inA.request ("a", "x");
    EXPECT_EQ (inB.request ("$JS.API.DIRECT.GET.S.a").data, "x");
}

TEST (JetStream, SendsMessagesToOthers) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a.*" },
    { { "subject_transform", { { "src", "a.*" }, { "dest", "b.$1" } } },
    { "republish", { { "src", "b.*" }, { "dest", "c.$1" } } } });
    client.socket.send ("SUB c.* 2\r\n");
    client.publish ("a.x", "data");
    // Comes first, also without a confirmation.
    const Reply copy = client.read ();
    EXPECT_EQ (copy.subject, "c.x");
    EXPECT_EQ (copy.data, "data");
    EXPECT_NE (copy.headers.find ("\r\nNats-Subject: b.x\r\n"), std::string::npos);
    EXPECT_EQ (client.read ().data, R"({"stream":"S","seq":1})");
    client.socket.send ("PUB a.y 1\r\nx\r\n");
    EXPECT_EQ (client.read ().subject, "c.y");
}

namespace {

// Everything of a backup up to the empty message, with confirmations.
std::string receiveBackup (JetStreamClient& client, std::string* end = nullptr) {
    std::string result;
    while (true) {
        std::istringstream line (client.socket.readLine ());
        const std::vector<std::string> words{ std::istream_iterator<std::string> (line), {} };
        if (words.size () < 4) {
            ADD_FAILURE () << "no message";
            return result;
        }
        const size_t size      = std::stoul (words.back ());
        const std::string data = client.socket.read (size + 2).substr (0, size);
        if (words[0] == "HMSG" || size == 0) {
            if (end) {
                *end = data;
            }
            return result;
        }
        result += data;
        if (words.size () > 4) {
            client.socket.send ("PUB " + words[3] + " 0\r\n\r\n");
        }
    }
}

std::string makeBackup (JetStreamClient& client,
const std::string& stream,
json settings = json::object ()) {
    client.socket.send ("SUB backup 7\r\n");
    settings["deliver_subject"] = "backup";
    EXPECT_EQ (errorCode (client.api ("STREAM.SNAPSHOT." + stream, settings)), 0);
    std::string result = receiveBackup (client);
    client.socket.send ("UNSUB 7\r\n");
    return result;
}

std::string startRestore (JetStreamClient& client,
const std::string& stream,
const json& changes = json::object ()) {
    json config{ { "name", stream }, { "storage", "memory" }, { "subjects", { "r.*" } } };
    config.update (changes);
    const json response = client.api ("STREAM.RESTORE." + stream,
    { { "config", config }, { "state", json::object () } });
    EXPECT_EQ (errorCode (response), 0) << response;
    return response["deliver_subject"];
}

json finishRestore (JetStreamClient& client, const std::string& subject, const std::string& data) {
    for (size_t i = 0; i < data.size (); i += 1000) {
        EXPECT_EQ (client.request (subject, data.substr (i, 1000)).data, "");
    }
    return client.request (subject, "").body ();
}

void fill (JetStreamClient& client, const std::string& subject, int count) {
    for (int i = 0; i < count; i++) {
        std::string data;
        for (int j = 0; j < 100; j++) {
            data += std::to_string (i * 7919 + j * j * 31);
        }
        client.request (subject, data);
    }
}

json stateWithoutTime (json info) {
    info["state"].erase ("consumer_count");
    return info["state"];
}

} // namespace

TEST (JetStream, MakesBackups) {
    JetStreamServer server;
    JetStreamClient client (server.port), events (server.port);
    events.socket.send ("SUB $JS.EVENT.ADVISORY.STREAM.*.* 2\r\n");
    events.socket.sync ();
    client.create ("S", { "r.*" });
    fill (client, "r.a", 100);
    // The smallest chunks, and one at a time.
    const std::string data =
    makeBackup (client, "S", { { "chunk_size", 1 }, { "window_size", 1 } });
    EXPECT_GT (data.size (), 1024);
    const json before = client.api ("STREAM.INFO.S");
    client.api ("STREAM.DELETE.S");

    const std::string subject = startRestore (client, "S");
    // Nobody sees it yet.
    EXPECT_EQ (errorCode (client.api ("STREAM.INFO.S")), 10059);
    const json response = finishRestore (client, subject, data);
    EXPECT_EQ (response["type"], "io.nats.jetstream.api.v1.stream_create_response");
    EXPECT_EQ (stateWithoutTime (response), stateWithoutTime (before));
    EXPECT_EQ (client.request ("r.b", "x").data, R"({"stream":"S","seq":101})");
    EXPECT_TRUE (client.request (subject, "").headers.starts_with ("NATS/1.0 503"));

    std::vector<std::string> seen;
    for (int i = 0; i < 7; i++) {
        const Reply event = events.read ();
        seen.push_back (event.subject.substr (26));
        EXPECT_FALSE (event.body ().contains ("error"));
        if (i == 6) {
            EXPECT_EQ (event.body ()["bytes"], data.size ());
        }
    }
    EXPECT_EQ (seen,
    (std::vector<std::string>{ "CREATED.S", "SNAPSHOT_CREATE.S", "SNAPSHOT_COMPLETE.S",
    "DELETED.S", "RESTORE_CREATE.S", "CREATED.S", "RESTORE_COMPLETE.S" }));
}

TEST (JetStream, ChecksBackups) {
    JetStreamServer server ({ .maxPause = std::chrono::milliseconds (200) });
    JetStreamClient client (server.port), events (server.port);
    client.create ("S", { "r.*" });
    EXPECT_EQ (
    errorCode (client.api ("STREAM.SNAPSHOT.T", { { "deliver_subject", "x" } })), 10059);
    EXPECT_EQ (errorCode (client.api ("STREAM.SNAPSHOT.S")), 10003);
    EXPECT_EQ (errorCode (client.api ("STREAM.SNAPSHOT.S",
               { { "deliver_subject", "x" }, { "foo", 1 } })),
    10025);
    for (const char* subject : { "", "a.*", "a b", "$JS.API.INFO", "_R_.x" }) {
        EXPECT_EQ (
        errorCode (client.api ("STREAM.SNAPSHOT.S", { { "deliver_subject", subject } })), 10015)
        << subject;
    }

    events.socket.send (
    "SUB $JS.EVENT.ADVISORY.STREAM.SNAPSHOT_COMPLETE.S 2\r\n");
    events.socket.sync ();
    const auto start = [&client] (const char* subject) {
        EXPECT_EQ (errorCode (client.api ("STREAM.SNAPSHOT.S",
                   { { "deliver_subject", subject }, { "chunk_size", 1024 },
                   { "window_size", 2048 } })),
        0);
    };
    start ("nobody");
    EXPECT_EQ (events.read ().body ()["error"], "no interest");

    // Stops when nobody confirms.
    fill (client, "r.a", 100);
    client.socket.send ("SUB backup 7\r\n");
    start ("backup");
    EXPECT_EQ (client.read ().data.size (), 1024);
    EXPECT_EQ (client.read ().data.size (), 1024);
    EXPECT_EQ (client.read ().headers, "NATS/1.0 408 No Flow Response\r\n\r\n");
    EXPECT_EQ (events.read ().body ()["error"], "no flow response");

    // The stream can be deleted meanwhile.
    start ("backup");
    client.read ();
    client.read ();
    client.api ("STREAM.DELETE.S");
    client.socket.send ("PUB backup 0\r\n\r\n");
    client.read ();
}

TEST (JetStream, ChecksRestores) {
    JetStreamServer server ({ .maxPause = std::chrono::milliseconds (300) });
    JetStreamClient client (server.port), events (server.port);
    const auto restore = [&client] (const std::string& name, const json& body) {
        const json response = client.api ("STREAM.RESTORE." + name, body);
        EXPECT_EQ (response["deliver_subject"], "");
        return errorCode (response);
    };
    EXPECT_EQ (restore ("R", nullptr), 10003);
    EXPECT_EQ (restore ("R", { { "config", { { "name", "X" } } } }), 10056);
    EXPECT_EQ (restore ("a\\b", { { "config", json::object () } }), 10128);
    EXPECT_EQ (restore ("R", { { "config", { { "foo", 1 } } } }), 10025);
    EXPECT_EQ (restore ("R", { { "state", { { "foo", 1 } } } }), 10025);
    EXPECT_EQ (restore ("R", { { "foo", 1 } }), 10025);
    EXPECT_EQ (restore ("R", { { "config", { { "subjects", { "a..b" } } } } }), 10052);

    client.create ("S", { "r.*" });
    fill (client, "r.a", 3);
    EXPECT_EQ (restore ("S", { { "config", { { "name", "S" } } } }), 10130);
    const std::string data = makeBackup (client, "S");

    // Damaged ones fail at the end.
    json response = finishRestore (client,
    startRestore (client, "R", { { "subjects", { "x" } } }), "not a backup");
    EXPECT_EQ (response["error"]["description"], "restore failed: the compressed data is damaged");
    EXPECT_EQ (errorCode (response), 10062);
    // Others can use the subjects or the name first.
    EXPECT_EQ (errorCode (finishRestore (client, startRestore (client, "R"), data)), 10065);
    const std::string subject = startRestore (client, "T");
    client.create ("T", { "t" });
    EXPECT_EQ (errorCode (finishRestore (client, subject, data)), 10130);

    events.socket.send (
    "SUB $JS.EVENT.ADVISORY.STREAM.RESTORE_COMPLETE.R 2\r\n");
    events.socket.sync ();
    // Nobody could tell which parts arrive.
    std::string other = startRestore (client, "R");
    client.socket.send ("PUB " + other + " 1\r\nx\r\n");
    EXPECT_EQ (events.read ().body ()["bytes"], 0);
    // A client that stops.
    other = startRestore (client, "R");
    client.request (other, data.substr (0, 10));
    EXPECT_EQ (events.read ().body ()["bytes"], 10);
    EXPECT_TRUE (
    client.request (other, "").headers.starts_with ("NATS/1.0 503"));
    EXPECT_EQ (client.api ("STREAM.NAMES")["streams"], json::array ({ "S", "T" }));
}

TEST (JetStream, StopsWhileBackupsRun) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "r.*" });
    fill (client, "r.a", 50);
    const std::string data = makeBackup (client, "S");
    for (const char* storage : { "memory", "file" }) {
        const std::string subject = startRestore (client, storage,
        { { "storage", storage }, { "subjects", { storage } } });
        client.request (subject, data.substr (0, data.size () / 2));
    }
    client.socket.send ("SUB backup 7\r\n");
    client.api ("STREAM.SNAPSHOT.S",
    { { "deliver_subject", "backup" }, { "chunk_size", 1024 }, { "window_size", 1024 } });
    client.read ();
    server.stop ();
}

namespace {

const json IN_FILES{ { "storage", "file" } };

// A server that can start again with the same streams.
struct FileServer {
    TemporaryDirectory directory;
    JetStreamSettings settings;
    std::vector<AccountSettings> accounts;
    Credentials credentials;
    std::optional<JetStreamServer> server;
    std::optional<JetStreamClient> client;

    explicit FileServer (JetStreamSettings settings = {})
    : settings (std::move (settings)) {
        this->settings.directory = directory.path;
        start ();
    }
    void start (const std::string& options = OPTIONS) {
        server.emplace (settings, accounts, credentials);
        client.emplace (server->port, options);
    }
    void stop () {
        client.reset ();
        server.reset ();
    }
    void restart () {
        stop ();
        start ();
    }
    std::filesystem::path streams (const std::string& account = "$G") const {
        return directory.path / "stanxx" / account;
    }
};

} // namespace

TEST (JetStreamFiles, SurviveARestart) {
    FileServer test;
    test.client->create ("S", { "a.*" }, IN_FILES);
    test.client->create ("T", { "t" }, IN_FILES);
    test.client->create ("M", { "m" });
    // Clients can use any letters for the name.
    test.client->create ("%\u00e4", { "p" }, IN_FILES);
    for (int i = 1; i <= 100; i++) {
        EXPECT_EQ (
        test.client->request ("a.b", "Nats-Msg-Id: " + std::to_string (i), "x").data,
        R"({"stream":"S","seq":)" + std::to_string (i) + "}");
    }
    EXPECT_EQ (
    test.client->api ("STREAM.MSG.DELETE.S", { { "seq", 5 } })["success"], true);
    test.client->api ("STREAM.PURGE.S", { { "seq", 3 } });
    json before = test.client->api ("STREAM.INFO.S", { { "deleted_details", true } });
    const json space = test.client->api ("INFO")["storage"];
    test.restart ();
    json after = test.client->api ("STREAM.INFO.S", { { "deleted_details", true } });
    before.erase ("ts");
    after.erase ("ts");
    EXPECT_EQ (after, before);
    EXPECT_EQ (after["state"]["deleted"], json ({ 5 }));
    EXPECT_EQ (test.client->api ("INFO")["storage"], space);
    // Those in memory are gone.
    EXPECT_EQ (test.client->api ("STREAM.NAMES")["streams"],
    json ({ "%\u00e4", "S", "T" }));
    EXPECT_EQ (test.client->request ("a.b", "Nats-Msg-Id: 100", "x").data,
    R"({"stream":"S","seq":100,"duplicate": true})");
    EXPECT_EQ (test.client->request ("a.b", "x").data, R"({"stream":"S","seq":101})");
    EXPECT_EQ (test.client->request ("t", "x").data, R"({"stream":"T","seq":1})");
}

TEST (JetStreamFiles, CanBeDeleted) {
    FileServer test;
    test.client->create ("S", { "a" }, IN_FILES);
    test.client->request ("a", "old");
    EXPECT_EQ (test.client->api ("STREAM.DELETE.S")["success"], true);
    EXPECT_FALSE (std::filesystem::exists (test.streams () / "S"));
    test.client->create ("S", { "b" }, IN_FILES);
    EXPECT_EQ (test.client->request ("b", "new").data, R"({"stream":"S","seq":1})");
    test.restart ();
    EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["messages"], 1);
    // Nothing is left of the first one.
    test.stop ();
    const std::filesystem::directory_iterator entries (test.directory.path / "stanxx");
    EXPECT_EQ (std::distance (begin (entries), end (entries)), 2);
}

TEST (JetStreamFiles, WipesDeletedMessages) {
    FileServer test;
    test.client->create ("S", { "a" }, IN_FILES);
    for (const char* data : { "secret1", "secret2" }) {
        test.client->request ("a", data);
    }
    test.client->api ("STREAM.MSG.DELETE.S", { { "seq", 1 } });
    test.client->api ("STREAM.MSG.DELETE.S", { { "seq", 2 }, { "no_erase", true } });
    const auto content = readFile (test.streams () / "S" / "0000000001.log");
    EXPECT_FALSE (content->contains ("secret1"));
    EXPECT_TRUE (content->contains ("secret2"));
}

TEST (JetStreamFiles, NeverConfirmWhatIsLost) {
    FileServer test;
    test.client->create ("S", { "a" }, IN_FILES);
    test.client->create ("M", { "m" });
    test.client->request ("a", "1");
    {
        const FileSizeLimit limit (100);
        const json answer = test.client->request ("a", std::string (100, 'x')).body ();
        EXPECT_EQ (errorCode (answer), 10077);
        EXPECT_EQ (answer["error"]["code"], 503);
        EXPECT_EQ (answer["seq"], 0);
        // Says why, and everything else still works.
        EXPECT_EQ (answer["error"]["description"], "file too large");
        EXPECT_EQ (test.client->request ("m", "x").data, R"({"stream":"M","seq":1})");
        EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["last_seq"], 1);
        EXPECT_EQ (errorCode (test.client->create ("T", { "t" }, IN_FILES)), 10049);
        EXPECT_FALSE (std::filesystem::exists (test.streams () / "T"));
    }
    EXPECT_EQ (test.client->request ("a", "x").data, R"({"stream":"S","seq":2})");
    test.client->create ("T", { "t" }, IN_FILES);
    test.restart ();
    EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["messages"], 2);
    EXPECT_EQ (test.client->api ("INFO")["streams"], 2);
}

TEST (JetStreamFiles, StayAfterCreatingThemHasFailedBefore) {
    FileServer test;
    test.stop ();
    // Deleting this keeps the background busy for a while.
    const auto trash = test.directory.path / "stanxx" / "~deleted-1";
    std::filesystem::create_directory (trash);
    for (int i = 0; i < 10'000; i++) {
        std::ofstream (trash / std::to_string (i));
    }
    test.start ();
    {
        const FileSizeLimit limit (100);
        EXPECT_EQ (errorCode (test.client->create ("T", { "t" }, IN_FILES)), 10049);
    }
    EXPECT_EQ (errorCode (test.client->create ("T", { "t" }, IN_FILES)), 0);
    // Waits for the background.
    test.restart ();
    EXPECT_EQ (test.client->api ("INFO")["streams"], 1);
}

TEST (JetStreamFiles, StayWhenTheyAreDamaged) {
    FileServer test;
    test.client->create ("S", { "a" }, IN_FILES);
    test.client->create ("T", { "t" }, IN_FILES);
    test.client->request ("a", "1");
    test.stop ();
    std::ofstream (test.streams () / "S" / "stream.json") << "x";
    // Was just being created, or deleted.
    std::filesystem::create_directory (test.streams () / "U");
    std::filesystem::create_directories (test.directory.path / "stanxx" / "~deleted-1" / "x");
    std::filesystem::create_directory (test.directory.path / "stanxx" / "nobody");
    std::ofstream (test.streams () / "file") << "x";
    // Two of the same name.
    std::filesystem::copy (test.streams () / "T", test.streams () / "copy");
    test.start ();
    EXPECT_EQ (test.client->api ("STREAM.NAMES")["streams"], json ({ "T" }));
    // Must not overwrite it.
    EXPECT_EQ (errorCode (test.client->create ("S", { "a" }, IN_FILES)), 10049);
    test.stop ();
    EXPECT_TRUE (std::filesystem::exists (test.streams () / "S" / "0000000001.log"));
    EXPECT_FALSE (std::filesystem::exists (test.streams () / "U"));
    EXPECT_FALSE (std::filesystem::exists (test.directory.path / "stanxx" / "~deleted-1"));
    EXPECT_TRUE (std::filesystem::exists (test.directory.path / "stanxx" / "nobody"));
}

TEST (JetStreamFiles, BelongToOneServer) {
    FileServer test;
    EXPECT_THROW (JetStreamServer (test.settings), std::runtime_error);
    test.settings.directory = "/dev/null";
    EXPECT_THROW (JetStreamServer (test.settings), std::exception);
}

TEST (JetStreamFiles, KeepTheirLimits) {
    FileServer test ({ .maxStorage = 1000 });
    EXPECT_EQ (errorCode (test.client->create (
               "S", { "a" }, { { "storage", "file" }, { "max_bytes", 1001 } })),
    10047);
    test.client->create ("S", { "a" }, { { "storage", "file" }, { "max_bytes", 600 } });
    test.restart ();
    EXPECT_EQ (test.client->api ("INFO")["reserved_storage"], 600);
    EXPECT_EQ (errorCode (test.client->create (
               "T", { "t" }, { { "storage", "file" }, { "max_bytes", 401 } })),
    10047);
    // Memory has its own limit.
    EXPECT_EQ (
    errorCode (test.client->create ("M", { "m" }, { { "max_bytes", 5000 } })), 0);
}

TEST (JetStreamFiles, BelongToAccounts) {
    FileServer test;
    test.stop ();
    test.accounts = { { .name = "A", .jetStream = JetStreamLimits{ .maxStorage = 100 } },
        { .name = "B", .jetStream = JetStreamLimits{} } };
    test.credentials = twoUsers ();
    for (const char* user : { "a", "b" }) {
        test.start (loginAs (user));
        EXPECT_EQ (errorCode (test.client->create ("S", { "s" }, IN_FILES)), 0);
        test.client->request ("s", user);
        test.stop ();
    }
    test.start (loginAs ("a"));
    EXPECT_EQ (
    test.client->api ("STREAM.MSG.GET.S", { { "seq", 1 } })["message"]["data"], "YQ==");
    EXPECT_EQ (test.client->api ("INFO")["streams"], 1);
    EXPECT_EQ (errorCode (test.client->request ("s", std::string (90, 'x')).body ()), 10002);
}

TEST (JetStreamFiles, CanBeSafeAllTheTime) {
    for (const bool always : { true, false }) {
        FileServer test (
        { .syncInterval = std::chrono::milliseconds (1), .syncAlways = always });
        test.client->create ("S", { "a" }, IN_FILES);
        for (int i = 0; i < 50; i++) {
            test.client->request ("a", "x");
        }
        test.restart ();
        EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["messages"], 50);
    }
}

TEST (JetStreamFiles, StoreFastPublishers) {
    FileServer test;
    test.client->create (
    "S", { "a" }, { { "storage", "file" }, { "max_bytes", 2'000'000 } });
    std::string commands;
    for (int i = 0; i < 1000; i++) {
        commands += "PUB a 1000\r\n" +
        std::string (1000, static_cast<char> ('a' + i % 26)) + "\r\n";
    }
    for (int i = 0; i < 20; i++) {
        test.client->socket.send (commands);
    }
    const json state = test.client->waitForState ("S", "last_seq", 20'000);
    EXPECT_GT (state["messages"], 1900);
    test.restart ();
    EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"], state);
}

TEST (JetStreamFiles, CanBeRestored) {
    FileServer test;
    test.client->create ("S", { "r.*" }, IN_FILES);
    fill (*test.client, "r.a", 50);
    const json before      = test.client->api ("STREAM.INFO.S");
    const std::string data = makeBackup (*test.client, "S");
    test.client->api ("STREAM.DELETE.S");

    const json response =
    finishRestore (*test.client, startRestore (*test.client, "S", IN_FILES), data);
    EXPECT_EQ (stateWithoutTime (response), stateWithoutTime (before));
    test.client->request ("r.b", "new");
    test.restart ();
    EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["last_seq"], 51);

    // Nothing stays of one that fails.
    const std::string subject = startRestore (*test.client, "T", IN_FILES);
    EXPECT_EQ (
    errorCode (finishRestore (*test.client, subject, data.substr (0, data.size () - 5))), 10062);
    test.restart ();
    for (const auto& entry :
    std::filesystem::directory_iterator (test.directory.path / "stanxx")) {
        EXPECT_FALSE (entry.path ().filename ().string ().starts_with ("~"))
        << entry.path ();
    }
    EXPECT_EQ (test.client->api ("STREAM.NAMES")["streams"], json::array ({ "S" }));
}

TEST (JetStreamFiles, AreDeletedWhenARestoreFails) {
    FileServer test;
    JetStreamClient& client = *test.client;
    client.create ("S", { "r.*" });
    fill (client, "r.a", 300);
    const std::string data = makeBackup (client, "S");
    client.api ("STREAM.DELETE.S");
    const auto count = [&test] {
        using Files = std::filesystem::directory_iterator;
        return std::ranges::count_if (Files (test.directory.path / "stanxx"),
        Files (), [] (const auto& entry) { return entry.is_directory (); });
    };
    const auto before         = count ();
    const std::string subject = startRestore (client, "R", IN_FILES);
    // All but the end, which would be a damaged block.
    client.request (subject, data.substr (0, data.size () / 2));
    client.request (subject, std::string (data.size (), 'x'));
    // The client has not come to the end yet.
    for (int i = 0; i < 500 && count () > before; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    EXPECT_EQ (count (), before);
    EXPECT_EQ (client.request (subject, "more").data, "");
    EXPECT_EQ (errorCode (client.request (subject, "").body ()), 10062);
}

// The parts are only handled after others had their turn.
TEST (JetStream, RestoresManyPartsAtOnce) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "r.*" });
    fill (client, "r.a", 500);
    const std::string data = makeBackup (client, "S");
    client.api ("STREAM.DELETE.S");
    const std::string subject = startRestore (client, "S");
    int parts                 = 0;
    for (size_t i = 0; i < data.size (); i += 100, parts++) {
        client.publish (subject, data.substr (i, 100));
    }
    client.publish (subject, "");
    for (int i = 0; i < parts; i++) {
        ASSERT_EQ (client.read ().data, "");
    }
    EXPECT_EQ (client.read ().body ()["state"]["messages"], 500);
}

TEST (JetStreamFiles, OnlySendSafeMessagesToOthers) {
    FileServer test;
    json settings         = IN_FILES;
    settings["republish"] = { { "dest", "copy.>" } };
    test.client->create ("S", { "a" }, settings);
    test.client->socket.send ("SUB copy.> 2\r\n");
    test.client->publish ("a", "x");
    EXPECT_EQ (test.client->read ().subject, "copy.a");
    EXPECT_EQ (test.client->read ().data, R"({"stream":"S","seq":1})");
    {
        const FileSizeLimit limit (1000);
        EXPECT_NE (
        errorCode (test.client->request ("a", std::string (5000, 'x')).body ()), 0);
    }
    test.restart ();
    // The settings are still there.
    test.client->socket.send ("SUB copy.> 2\r\n");
    test.client->publish ("a", "y");
    EXPECT_NE (test.client->read ().headers.find ("Nats-Last-Sequence: 1"),
    std::string::npos);
}

namespace {

std::string batchHeaders (const std::string& id, int sequence, const std::string& commit = "") {
    return "Nats-Batch-Id: " + id +
    "\r\nNats-Batch-Sequence: " + std::to_string (sequence) +
    (commit.empty () ? "" : "\r\nNats-Batch-Commit: " + commit);
}

} // namespace

TEST (JetStream, StoresBatches) {
    for (const bool isInFiles : { false, true }) {
        FileServer test;
        json settings{ { "allow_atomic", true }, { "republish", { { "dest", "copy.>" } } } };
        settings["storage"] = isInFiles ? "file" : "memory";
        test.client->create ("S", { "a" }, settings);
        JetStreamClient others (test.server->port);
        others.socket.send (
        "SUB copy.> 2\r\nSUB $JS.EVENT.ADVISORY.STREAM.BATCH_ABANDONED.S "
        "3\r\n");
        others.socket.sync ();
        EXPECT_EQ (test.client->request ("a", batchHeaders ("x", 1), "1").data, "");
        EXPECT_EQ (test.client->request ("a", "between").data, R"({"stream":"S","seq":1})");
        EXPECT_EQ (test.client->request ("a", batchHeaders ("x", 2), "2").data, "");
        EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["messages"], 1);
        EXPECT_EQ (test.client->request ("a", batchHeaders ("x", 3, "eob"), "").data,
        R"({"stream":"S","seq":3,"batch":"x","count":2})");
        for (const char* data : { "between", "1", "2" }) {
            EXPECT_EQ (others.read ().data, data);
        }
        EXPECT_EQ (
        errorCode (test.client->request ("a", batchHeaders ("y", 2), "").body ()), 10176);
        EXPECT_EQ (test.client->request ("a", batchHeaders ("y", 1), "").data, "");
        EXPECT_EQ (
        errorCode (test.client->request ("a", batchHeaders ("y", 3), "").body ()), 10176);
        const json event = others.read ().body ();
        EXPECT_EQ (event["type"], "io.nats.jetstream.advisory.v1.stream_batch_abandoned");
        EXPECT_EQ (event["stream"], "S");
        EXPECT_EQ (event["batch"], "y");
        EXPECT_EQ (event["reason"], "incomplete");
        if (!isInFiles) {
            continue;
        }
        {
            const FileSizeLimit limit (500);
            test.client->request ("a", batchHeaders ("z", 1), std::string (200, 'x'));
            EXPECT_EQ (
            errorCode (test.client
                       ->request ("a", batchHeaders ("z", 2, "1"), std::string (200, 'x'))
                       .body ()),
            10077);
        }
        EXPECT_EQ (test.client->request ("a", "x").data, R"({"stream":"S","seq":4})");
        test.restart ();
        EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["messages"], 4);
    }
}

// Each with its own batches, and others in between.
TEST (JetStreamFiles, StoreManyBatchesAtOnce) {
    FileServer test;
    json settings            = IN_FILES;
    settings["allow_atomic"] = true;
    test.client->create ("S", { "a.*" }, settings);
    constexpr int CLIENTS = 4, BATCHES = 40, SIZE = 25;
    std::vector<std::jthread> threads;
    for (int i = 0; i < CLIENTS; i++) {
        threads.emplace_back ([&test, i, SIZE] {
            JetStreamClient client (test.server->port);
            const std::string subject = "a." + std::to_string (i);
            for (int batch = 0; batch < BATCHES; batch++) {
                std::string commands;
                for (int j = 1; j <= SIZE; j++) {
                    const std::string headers = "NATS/1.0\r\n" +
                    batchHeaders (std::to_string (i), j, j == SIZE ? "1" : "") + "\r\n\r\n";
                    commands += "HPUB " + subject + (j == SIZE ? " @ " : " ") +
                    std::to_string (headers.size ()) + " " +
                    std::to_string (headers.size ()) + "\r\n" + headers +
                    "\r\nPUB a.x 1\r\nx\r\n";
                }
                client.sendAll (commands);
                EXPECT_EQ (client.read ().body ()["count"], SIZE);
            }
        });
    }
    threads.clear ();
    test.restart ();
    const json state =
    test.client->api ("STREAM.INFO.S", { { "subjects_filter", ">" } })["state"];
    EXPECT_EQ (state["messages"], 2 * CLIENTS * BATCHES * SIZE);
    // No other message is inside of one.
    std::string id;
    int expected = 1;
    for (int i = 1; i <= 2 * CLIENTS * BATCHES * SIZE; i++) {
        const json message =
        test.client->api ("STREAM.MSG.GET.S", { { "seq", i } })["message"];
        const std::string subject = message["subject"];
        if (expected > 1) {
            ASSERT_EQ (subject, id) << i;
        }
        id       = subject;
        expected = subject == "a.x" ? 1 : expected % SIZE + 1;
    }
}

TEST (JetStream, ForgetsBatchesAfterAWhile) {
    JetStreamSettings settings;
    settings.batches.timeout = 50'000'000;
    JetStreamServer server (settings);
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "allow_atomic", true } });
    client.socket.send (
    "SUB $JS.EVENT.ADVISORY.STREAM.BATCH_ABANDONED.S 3\r\n");
    client.request ("a", batchHeaders ("x", 1), "");
    EXPECT_EQ (client.read ().body ()["reason"], "timeout");
    EXPECT_EQ (
    errorCode (client.request ("a", batchHeaders ("x", 2, "1"), "").body ()), 10176);
}

TEST (JetStream, CountsMessages) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "allow_msg_counter", true } });
    EXPECT_EQ (client.request ("a", "Nats-Incr: 40", "").data,
    R"({"stream":"S","seq":1,"val":"40"})");
    client.create ("T", json::array (),
    { { "allow_msg_counter", true }, { "sources", { { { "name", "S" } } } } });
    client.waitForState ("T", "messages", 1);
    EXPECT_EQ (client.request ("a", "Nats-Incr: 2", "").data,
    R"({"stream":"S","seq":2,"val":"42"})");
    client.waitForState ("T", "messages", 2);
    const json message =
    client.api ("STREAM.MSG.GET.T", { { "seq", 2 } })["message"];
    EXPECT_EQ (message["data"], "eyJ2YWwiOiI0MiJ9");
}

TEST (JetStreamFiles, GoOnCountingAfterARestore) {
    FileServer test;
    json settings                 = IN_FILES;
    settings["allow_msg_counter"] = true;
    settings["allow_atomic"]      = true;
    test.client->create ("S", { "r.*" }, settings);
    test.client->request ("r.a", "Nats-Incr: 40", "");
    test.client->request ("r.a", batchHeaders ("x", 1) + "\r\nNats-Incr: 1", "");
    const std::string last = batchHeaders ("x", 2, "1") + "\r\nNats-Incr: 1";
    EXPECT_EQ (test.client->request ("r.a", last, "").data,
    R"({"stream":"S","seq":3,"batch":"x","count":2})");
    const std::string data = makeBackup (*test.client, "S");
    test.client->api ("STREAM.DELETE.S");
    EXPECT_EQ (finishRestore (*test.client, startRestore (*test.client, "S", settings),
               data)["state"]["messages"],
    3);
    test.restart ();
    EXPECT_EQ (test.client->request ("r.a", "Nats-Incr: 8", "").data,
    R"({"stream":"S","seq":4,"val":"50"})");
}

// Otherwise others would be lost together with it.
TEST (JetStreamFiles, WriteBatchesAlone) {
    FileServer test;
    json settings            = IN_FILES;
    settings["allow_atomic"] = true;
    test.client->create ("S", { "a" }, settings);
    std::string commands = "PUB a 6\r\nbefore\r\n";
    for (const std::string& headers :
    { batchHeaders ("x", 1), batchHeaders ("x", 2, "1") }) {
        const std::string all = "NATS/1.0\r\n" + headers + "\r\n\r\n";
        commands += "HPUB a " + std::to_string (all.size ()) + " " +
        std::to_string (all.size ()) + "\r\n" + all + "\r\n";
    }
    test.client->sendAll (commands + "PUB a @ 5\r\nafter\r\n");
    EXPECT_EQ (test.client->read ().body ()["seq"], 4);
    const auto path = test.streams () / "S" / "0000000001.log";
    const auto content = readFile (path)->substr (0, readFile (path)->rfind ("after"));
    test.client->api ("STREAM.INFO.S");
    test.client.reset ();
    test.server.reset ();
    std::filesystem::resize_file (path, content.size ());
    test.restart ();
    EXPECT_EQ (test.client->api ("STREAM.INFO.S")["state"]["messages"], 3);
}

TEST (JetStream, SendsMessagesFromSchedules) {
    for (const bool isInFiles : { false, true }) {
        FileServer test;
        json settings{ { "allow_msg_schedules", true },
            { "republish", { { "src", "a.t" }, { "dest", "copy" } } } };
        settings["storage"] = isInFiles ? "file" : "memory";
        EXPECT_EQ (errorCode (test.client->create ("S", { "a.*" }, settings)), 0);
        EXPECT_EQ (
        errorCode (test.client->api ("CONSUMER.CREATE.S.c",
        { { "stream_name", "S" },
        { "config", { { "name", "c" }, { "ack_policy", "none" }, { "filter_subject", "a.t" } } } })),
        0);
        JetStreamClient others (test.server->port);
        others.socket.send ("SUB copy 2\r\n");
        others.socket.sync ();
        others.publish ("$JS.API.CONSUMER.MSG.NEXT.S.c", "");
        const auto schedule = [] (const std::string& pattern) {
            return "Nats-Schedule: " + pattern + "\r\nNats-Schedule-Target: a.t";
        };
        EXPECT_EQ (
        test.client->request ("a.b", schedule ("@at 2020-01-01T00:00:00Z"), "x").data,
        R"({"stream":"S","seq":1})");
        // Both the consumer and the copy, in any order.
        EXPECT_EQ (others.read ().data, "x");
        EXPECT_EQ (others.read ().data, "x");
        test.client->waitForState ("S", "messages", 1);
        test.client->request ("a.b", schedule ("@every 1s"), "y");
        EXPECT_EQ (others.read ().data, "y");
        if (isInFiles) {
            test.restart ();
            test.client->waitForState ("S", "last_seq", 5);
        }
    }
}

namespace {

std::string fastReply (const std::string& id, int sequence, int operation) {
    return "fast." + id + ".10.fail." + std::to_string (sequence) + "." +
    std::to_string (operation) + ".$FI";
}

} // namespace

TEST (JetStream, StoresFastBatches) {
    for (const bool isInFiles : { false, true }) {
        FileServer test;
        auto& client = *test.client;
        json settings{ { "allow_batched", true },
            { "republish", { { "dest", "copy.>" } } } };
        settings["storage"] = isInFiles ? "file" : "memory";
        client.create ("S", { "a" }, settings);
        client.socket.send ("SUB fast.> 2\r\nSUB copy.> 3\r\n");
        client.publish ("a", "1", fastReply ("x", 1, 0));
        // The one that says that it begins, and the copy.
        std::vector<std::string> first{ client.read ().data, client.read ().data };
        std::ranges::sort (first);
        EXPECT_EQ (first,
        (std::vector<std::string>{ "1", R"({"type":"ack","seq":0,"msgs":10})" }));
        client.publish ("a", "", fastReply ("x", 2, 3));
        const auto result = client.read ();
        EXPECT_EQ (result.subject, fastReply ("x", 2, 3));
        EXPECT_EQ (result.data, R"({"stream":"S","seq":1,"batch":"x","count":1})");
        client.publish ("a", "", fastReply ("x", 2, 3));
        EXPECT_EQ (errorCode (client.read ().body ()), 10208);
        if (isInFiles) {
            const FileSizeLimit limit (10);
            client.publish ("a", "2", fastReply ("y", 1, 2));
            EXPECT_EQ (errorCode (client.read ().body ()), 10077);
        }
    }
}

TEST (JetStream, StoresFastBatchesOfOtherAccounts) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" }, c{ .name = "C" };
    a.jetStream = JetStreamLimits{};
    a.exports = { { .subject = "s", .isService = true, .service = { .manyAnswers = true } } };
    c.exports = a.exports;
    // Through another account.
    c.imports = { { .account = "A", .subject = "s", .isService = true } };
    b.imports = { { .account = "C", .subject = "s", .isService = true } };
    JetStreamServer server ({}, { a, b, c }, twoUsers ());
    JetStreamClient inA (server.port, loginAs ("a")), inB (server.port, loginAs ("b"));
    inA.create ("S", { "s" }, { { "allow_batched", true } });
    inB.socket.send ("SUB fast.> 2\r\n");
    inB.publish ("s", "1", fastReply ("x", 1, 0));
    auto answer = inB.read ();
    EXPECT_EQ (answer.subject, fastReply ("x", 1, 0));
    EXPECT_EQ (answer.data, R"({"type":"ack","seq":0,"msgs":10})");
    inB.publish ("s", "2", fastReply ("x", 2, 2));
    EXPECT_EQ (inB.read ().data, R"({"stream":"S","seq":2,"batch":"x","count":2})");
    EXPECT_FALSE (inA.api ("STREAM.MSG.GET.S", { { "seq", 2 } })["message"].contains ("hdrs"));
}

TEST (JetStreamFiles, CanBeAsync) {
    FileServer test ({ .syncAlways = true });
    test.client->create (
    "S", { "a" }, { { "storage", "file" }, { "persist_mode", "async" } });
    EXPECT_EQ (test.client->request ("a", "x").data, R"({"stream":"S","seq":1})");
    test.restart ();
    const json info = test.client->api ("STREAM.INFO.S");
    EXPECT_EQ (info["config"]["persist_mode"], "async");
    EXPECT_EQ (info["state"]["messages"], 1);
    EXPECT_EQ (errorCode (test.client->update ("S", { "a" }, IN_FILES)), 10052);
}
