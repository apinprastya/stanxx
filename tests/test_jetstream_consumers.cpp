#include "jetstream_client.h"
#include "message_headers.h"
#include <gtest/gtest.h>
#include <set>

namespace {

// Creates one that expects confirmations.
json createConsumer (JetStreamClient& client,
const std::string& name,
json changes              = json::object (),
const std::string& stream = "S") {
    json config{ { "durable_name", name }, { "ack_policy", "explicit" },
        { "mem_storage", true } };
    config.update (changes);
    return client.api ("CONSUMER.CREATE." + stream + "." + name,
    { { "stream_name", stream }, { "config", config } });
}

std::string next (const std::string& consumer) {
    return "$JS.API.CONSUMER.MSG.NEXT.S." + consumer;
}

} // namespace

TEST (JetStreamConsumers, DeliverMessages) {
    JetStreamServer server;
    JetStreamClient client (server.port), worker (server.port);
    client.create ("S", { "a.*" });
    const json created = createConsumer (client, "C");
    EXPECT_EQ (created["type"], "io.nats.jetstream.api.v1.consumer_create_response");
    EXPECT_EQ (created["name"], "C");
    client.request ("a.1", "A: b", "one");

    worker.publish (next ("C"), R"({"batch":2})");
    Reply message = worker.read ();
    EXPECT_EQ (message.subject, "a.1");
    EXPECT_EQ (message.headers, "NATS/1.0\r\nA: b\r\n\r\n");
    EXPECT_EQ (message.data, "one");
    EXPECT_TRUE (message.reply.starts_with ("$JS.ACK.S.C.1.1.1.")) << message.reply;
    EXPECT_EQ (worker.request (message.reply, "+ACK").data, "");

    // Those who already wait get new ones without asking again.
    client.request ("a.2", "two");
    message = worker.read ();
    EXPECT_EQ (message.data, "two");
    const json info = client.api ("CONSUMER.INFO.S.C");
    EXPECT_EQ (info["num_ack_pending"], 1);
    EXPECT_EQ (info["ack_floor"]["stream_seq"], 1);
    EXPECT_EQ (info["num_waiting"], 0);
    EXPECT_EQ (client.api ("INFO")["consumers"], 1);
    EXPECT_EQ (client.api ("STREAM.INFO.S")["state"]["consumer_count"], 1);
}

TEST (JetStreamConsumers, AnswerWithStatusMessages) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    createConsumer (client, "C", { { "max_batch", 5 } });
    const auto status = [&client] (const std::string& request) {
        return client.request (next ("C"), request).headers;
    };
    EXPECT_EQ (status (R"({"no_wait":true})"), "NATS/1.0 404 No Messages\r\n\r\n");
    EXPECT_EQ (status (R"({"batch":6})"), "NATS/1.0 409 Exceeded MaxRequestBatch of 5\r\n\r\n");
    EXPECT_EQ (status (R"({"expires":20000000})"),
    "NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: "
    "0\r\nNats-Pending-Bytes: 0\r\n\r\n");
    EXPECT_TRUE (
    status (R"({"expires":10000000000,"idle_heartbeat":20000000})").starts_with ("NATS/1.0 100 Idle Heartbeat\r\n"));
    // Deleting it ends the open request.
    client.publish ("$JS.API.CONSUMER.DELETE.S.C", "");
    std::string all;
    for (int i = 0; i < 1000 && !all.contains ("409 Consumer Deleted"); i++) {
        all += client.read ().headers;
    }
    EXPECT_TRUE (all.contains ("409 Consumer Deleted"));
    // Nobody is there any more, or never was.
    JetStreamClient other (server.port);
    EXPECT_TRUE (other.request (next ("C")).headers.starts_with ("NATS/1.0 503"));
    EXPECT_TRUE (
    other.request ("$JS.API.CONSUMER.MSG.NEXT.T.C").headers.starts_with ("NATS/1.0 503"));
}

TEST (JetStreamConsumers, SendMessagesAgainInTime) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    client.request ("a", "x");
    createConsumer (client, "C", { { "ack_wait", 50'000'000 } });
    client.publish (next ("C"), R"({"batch":3})");
    EXPECT_TRUE (client.read ().reply.starts_with ("$JS.ACK.S.C.1.1.1."));
    const auto start = std::chrono::steady_clock::now ();
    EXPECT_TRUE (client.read ().reply.starts_with ("$JS.ACK.S.C.2.1.2."));
    EXPECT_GE (std::chrono::steady_clock::now () - start, std::chrono::milliseconds (40));
}

TEST (JetStreamConsumers, EndByThemselves) {
    JetStreamServer server;
    JetStreamClient client (server.port), watcher (server.port);
    watcher.socket.send ("SUB $JS.EVENT.ADVISORY.CONSUMER.> 2\r\n");
    watcher.socket.sync ();
    client.create ("S", { "a" });
    createConsumer (client, "C", { { "inactive_threshold", 30'000'000 } });
    const Reply created = watcher.read (), deleted = watcher.read ();
    EXPECT_EQ (created.subject, "$JS.EVENT.ADVISORY.CONSUMER.CREATED.S.C");
    EXPECT_EQ (created.body ()["action"], "create");
    EXPECT_EQ (deleted.subject, "$JS.EVENT.ADVISORY.CONSUMER.DELETED.S.C");
    EXPECT_EQ (errorCode (client.api ("CONSUMER.INFO.S.C")), 10014);
}

TEST (JetStreamConsumers, AreListedAndDeleted) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    EXPECT_EQ (errorCode (createConsumer (client, "C")), 10059);
    EXPECT_EQ (errorCode (client.api ("CONSUMER.INFO.S.C")), 10059);
    client.create ("S", { "a" }, { { "max_consumers", 2 } });
    EXPECT_EQ (errorCode (client.api ("CONSUMER.INFO.S.C")), 10014);
    EXPECT_EQ (errorCode (client.api ("CONSUMER.DELETE.S.C")), 10014);
    EXPECT_EQ (client.api ("CONSUMER.NAMES.S")["consumers"], json::array ());
    EXPECT_EQ (client.api ("CONSUMER.LIST.S")["limit"], 256);
    createConsumer (client, "D");
    createConsumer (client, "C");
    EXPECT_EQ (errorCode (createConsumer (client, "E")), 10026);
    EXPECT_EQ (client.api ("CONSUMER.NAMES.S")["consumers"], json ({ "C", "D" }));
    EXPECT_EQ (
    client.api ("CONSUMER.LIST.S", { { "offset", 1 } })["consumers"][0]["name"], "D");
    EXPECT_EQ (errorCode (client.api ("CONSUMER.INFO.S.C", { { "a", 1 } })), 10038);
    EXPECT_EQ (client.api ("CONSUMER.DELETE.S.C")["success"], true);
    // Changing the stream must fit to what is left.
    createConsumer (client, "D", { { "max_ack_pending", 10 } });
    EXPECT_EQ (
    errorCode (client.update ("S", { "a" },
    { { "max_consumers", 2 }, { "consumer_limits", { { "max_ack_pending", 5 } } } })),
    10069);
    // All of them end with the stream.
    client.publish (next ("D"), "", "x");
    EXPECT_EQ (client.api ("STREAM.DELETE.S")["success"], true);
    EXPECT_EQ (client.api ("INFO")["consumers"], 0);
}

TEST (JetStreamConsumers, SayWhatIsMissing) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    EXPECT_EQ (errorCode (client.api ("CONSUMER.LEADER.STEPDOWN.S.C")), 10010);
    EXPECT_EQ (errorCode (client
                          .request ("$JS.API.CONSUMER.CREATE.S.C",
                          "Nats-Required-Api-Level: 99", R"({"stream_name":"S","config":{}})")
                          .body ()),
    10185);
}

TEST (JetStreamConsumers, PauseAndGoOn) {
    JetStreamServer server;
    JetStreamClient client (server.port), worker (server.port);
    client.create ("S", { "a" });
    createConsumer (client, "C");
    client.request ("a", "one");
    json answer =
    client.api ("CONSUMER.PAUSE.S.C", { { "pause_until", "2200-01-01T00:00:00Z" } });
    EXPECT_EQ (answer["type"], "io.nats.jetstream.api.v1.consumer_pause_response");
    EXPECT_EQ (answer["paused"], true);
    EXPECT_GT (answer["pause_remaining"], 0);
    EXPECT_EQ (client.api ("CONSUMER.INFO.S.C")["paused"], true);
    worker.publish (next ("C"), "1");
    // Without a time it goes on, whatever else is in the request.
    answer = client.request ("$JS.API.CONSUMER.PAUSE.S.C", "x").body ();
    EXPECT_EQ (answer["pause_until"], "0001-01-01T00:00:00Z");
    EXPECT_EQ (worker.read ().data, "one");

    answer =
    client.request ("$JS.API.CONSUMER.PAUSE.S.C", R"({"pause_until":1})").body ();
    EXPECT_EQ (errorCode (answer), 10025);
    EXPECT_EQ (answer["paused"], false);
    EXPECT_EQ (errorCode (client.api ("CONSUMER.PAUSE.S.x")), 10014);
    EXPECT_EQ (errorCode (client.api ("CONSUMER.PAUSE.x.C")), 10059);
}

TEST (JetStreamConsumers, StartAgainWhereAClientWants) {
    JetStreamServer server;
    JetStreamClient client (server.port), worker (server.port);
    client.create ("S", { "a" }, { { "retention", "workqueue" } });
    createConsumer (client, "C");
    client.request ("a", "one");
    client.request ("a", "two");
    worker.publish (next ("C"), "2");
    const Reply one = worker.read ();
    worker.read ();
    // Everything that was sent before the reset counts.
    client.socket.send ("PUB " + one.reply + " 4\r\n+ACK\r\n");
    json answer = client.api ("CONSUMER.RESET.S.C");
    EXPECT_EQ (answer["type"], "io.nats.jetstream.api.v1.consumer_reset_response");
    EXPECT_EQ (answer["reset_seq"], 2);
    EXPECT_EQ (answer["num_pending"], 1);
    worker.publish (next ("C"), "1");
    EXPECT_EQ (worker.read ().data, "two");

    answer = client.request ("$JS.API.CONSUMER.RESET.S.C", "{x").body ();
    EXPECT_EQ (errorCode (answer), 10025);
    EXPECT_EQ (answer["reset_seq"], 0);
    EXPECT_EQ (errorCode (client
                          .request ("$JS.API.CONSUMER.RESET.S.C", "Nats-Required-Api-Level: 99", "")
                          .body ()),
    10185);
    // Nobody answers for others, and without an answer nothing happens.
    client.publish ("$JS.API.CONSUMER.RESET.S.x", "");
    client.socket.send ("PUB $JS.API.CONSUMER.RESET.S.C 0\r\n\r\n");
    EXPECT_EQ (client.api ("CONSUMER.INFO.S.C")["num_ack_pending"], 1);
}

TEST (JetStreamConsumers, HaveAPinnedClient) {
    JetStreamServer server;
    JetStreamClient client (server.port), worker (server.port), events (server.port);
    events.socket.send ("SUB $JS.EVENT.> 2\r\n");
    events.socket.sync ();
    client.create ("S", { "a" });
    createConsumer (client, "C",
    { { "priority_policy", "pinned_client" }, { "priority_groups", { "g" } },
    { "sample_freq", "100" } });
    client.request ("a", "one");
    worker.publish (next ("C"), R"({"group":"g"})");
    const Reply message = worker.read ();
    EXPECT_NE (message.headers.find ("Nats-Pin-Id: "), std::string::npos);
    EXPECT_EQ (message.data, "one");
    worker.request (message.reply, "+ACK");
    const auto unpin = [&client] (const char* body) {
        return errorCode (client.request ("$JS.API.CONSUMER.UNPIN.S.C", body).body ());
    };
    EXPECT_EQ (unpin (""), 10025);
    EXPECT_EQ (unpin (R"({"group":"a b"})"), 10162);
    EXPECT_EQ (unpin (R"({"group":"x"})"), 10160);
    EXPECT_EQ (unpin (R"({"group":"g","unknown":1})"), 0);

    std::set<std::string> types;
    while (
    !types.contains ("io.nats.jetstream.advisory.v1.consumer_group_unpinned")) {
        const json event = events.read ().body ();
        types.insert (event["type"]);
        if (event.contains ("group")) {
            EXPECT_EQ (event["account"], "$G");
        }
    }
    EXPECT_TRUE (
    types.contains ("io.nats.jetstream.advisory.v1.consumer_group_pinned"));
    EXPECT_TRUE (types.contains ("io.nats.jetstream.metric.v1.consumer_ack"));
}

TEST (JetStreamConsumers, WorkWithStreamsInFiles) {
    TemporaryDirectory directory;
    JetStreamServer server ({ .directory = directory.path });
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "storage", "file" } });
    createConsumer (client, "C", { { "mem_storage", false } });
    client.publish (next ("C"), "2");
    JetStreamClient publisher (server.port);
    publisher.request ("a", "one");
    publisher.request ("a", "two");
    EXPECT_EQ (client.read ().data, "one");
    EXPECT_EQ (client.read ().data, "two");
}

TEST (JetStreamConsumers, AreThereAfterARestart) {
    TemporaryDirectory directory;
    std::string confirmed, open;
    {
        JetStreamServer server ({ .directory = directory.path });
        JetStreamClient client (server.port);
        client.create (
        "S", { "a" }, { { "storage", "file" }, { "retention", "workqueue" } });
        createConsumer (
        client, "C", { { "mem_storage", false }, { "ack_wait", 200'000'000 } });
        for (const char* text : { "one", "two", "three" }) {
            client.request ("a", text);
        }
        confirmed = client.request (next ("C")).reply;
        open      = client.request (next ("C")).reply;
        EXPECT_EQ (client.request (confirmed, "+ACK").data, "");
        // Is gone now.
        EXPECT_EQ (client.api ("STREAM.INFO.S")["state"]["first_seq"], 2);
    }
    JetStreamServer server ({ .directory = directory.path });
    JetStreamClient client (server.port);
    const json info = client.api ("CONSUMER.INFO.S.C");
    EXPECT_EQ (info["delivered"]["stream_seq"], 2);
    EXPECT_EQ (info["ack_floor"]["stream_seq"], 1);
    EXPECT_EQ (info["num_ack_pending"], 1);
    // An answer from before still counts.
    EXPECT_EQ (client.request (open, "+ACK").data, "");
    const Reply last = client.request (next ("C"));
    EXPECT_EQ (last.data, "three");
    // Comes again, because nobody confirms it.
    EXPECT_TRUE (client.request (next ("C")).reply.starts_with ("$JS.ACK.S.C.2.3.4."));
    EXPECT_EQ (client.api ("STREAM.INFO.S")["state"]["messages"], 1);
}

TEST (JetStreamConsumers, AreInBackups) {
    JetStreamServer server;
    JetStreamClient client (server.port), receiver (server.port);
    client.create ("S", { "a" });
    createConsumer (client, "C");
    client.request ("a", "one");
    client.request ("a", "two");
    client.request (client.request (next ("C")).reply, "+ACK");
    createConsumer (client, "P", { { "deliver_subject", "pushed" } });
    receiver.socket.send ("SUB backup 2\r\n");
    receiver.socket.sync ();
    const auto backUp = [&client, &receiver] (const json& options) {
        json body{ { "deliver_subject", "backup" } };
        body.update (options);
        EXPECT_EQ (errorCode (client.api ("STREAM.SNAPSHOT.S", body)), 0);
        std::string all;
        while (true) {
            const Reply chunk = receiver.read ();
            if (chunk.data.empty ()) {
                return all;
            }
            all += chunk.data;
            if (!chunk.reply.empty ()) {
                receiver.publish (chunk.reply, "", "x");
            }
        }
    };
    const auto restore = [&client] (const std::string& data) {
        client.api ("STREAM.DELETE.S");
        const json start          = client.api ("STREAM.RESTORE.S",
                 { { "config", { { "name", "S" }, { "storage", "memory" }, { "subjects", { "a" } } } },
                 { "state", json::object () } });
        const std::string subject = start["deliver_subject"];
        client.request (subject, data);
        const json result = client.request (subject).body ();
        EXPECT_EQ (errorCode (result), 0) << result;
        return result["state"]["consumer_count"].get<int> ();
    };
    const std::string with    = backUp (json::object ());
    const std::string without = backUp ({ { "no_consumers", true } });
    EXPECT_EQ (restore (without), 0);
    EXPECT_EQ (restore (with), 2);
    EXPECT_EQ (client.request (next ("C")).data, "two");
    receiver.socket.send ("SUB pushed 3\r\n");
    EXPECT_EQ (receiver.read ().data, "one");
    EXPECT_EQ (receiver.read ().data, "two");
}

TEST (JetStreamConsumers, CanEmptyTheStream) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "retention", "interest" } });
    // Nobody wants it, but the publisher does not notice.
    EXPECT_EQ (client.request ("a", "x").body ()["seq"], 1);
    createConsumer (client, "C");
    createConsumer (client, "D");
    client.request ("a", "x");
    EXPECT_EQ (client.request (client.request (next ("C")).reply, "+ACK").data, "");
    EXPECT_EQ (client.api ("STREAM.INFO.S")["state"]["messages"], 1);
    client.api ("CONSUMER.DELETE.S.D");
    const json state = client.api ("STREAM.INFO.S")["state"];
    EXPECT_EQ (state["messages"], 0);
    EXPECT_EQ (state["last_seq"], 2);
}

TEST (JetStreamConsumers, BelongToOneAccount) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" };
    a.jetStream = b.jetStream = JetStreamLimits{};
    JetStreamServer server ({}, { a, b }, twoUsers ());
    JetStreamClient inA (server.port, loginAs ("a")), inB (server.port, loginAs ("b"));
    inA.create ("S", { "a" });
    inB.create ("S", { "a" });
    createConsumer (inA, "C");
    EXPECT_EQ (errorCode (inB.api ("CONSUMER.INFO.S.C")), 10014);
    EXPECT_TRUE (inB.request (next ("C")).headers.starts_with ("NATS/1.0 503"));
    inA.request ("a", "x");
    const Reply message = inA.request (next ("C"));
    // Looks right, but is for another stream of that name.
    inB.publish (message.reply, "", "");
    inB.socket.sync ();
    EXPECT_EQ (inA.api ("CONSUMER.INFO.S.C")["num_ack_pending"], 1);
}

TEST (JetStreamConsumers, CanBeSharedWithAnotherAccount) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" };
    a.jetStream = JetStreamLimits{};
    for (const char* subject : { "$JS.API.>", "$JS.ACK.>" }) {
        a.exports.push_back ({ .subject = subject, .isService = true });
        b.imports.push_back ({ .account = "A", .subject = subject, .isService = true });
    }
    JetStreamServer server ({}, { a, b }, twoUsers ());
    JetStreamClient inA (server.port, loginAs ("a")), inB (server.port, loginAs ("b"));
    inA.create ("S", { "a" });
    inA.request ("a", "x");
    EXPECT_EQ (createConsumer (inB, "C")["name"], "C");
    const Reply message = inB.request (next ("C"));
    EXPECT_EQ (message.subject, "a");
    // Clients read the numbers in it.
    EXPECT_TRUE (message.reply.starts_with ("$JS.ACK.S.C.1.1.1.")) << message.reply;
    inB.request (message.reply, "+ACK");
    EXPECT_EQ (inA.api ("CONSUMER.INFO.S.C")["ack_floor"]["stream_seq"], 1);
}

// Many clients share the work: everything arrives, and in the end nothing is open.
TEST (JetStreamConsumers, ShareTheWork) {
    constexpr int MESSAGES = 3000;
    constexpr int WORKERS  = 4;
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    createConsumer (client, "C", { { "max_ack_pending", 100 } });
    std::atomic<int> received{};
    std::vector<std::thread> threads;
    for (int i = 0; i < WORKERS; i++) {
        threads.emplace_back ([&server, &received] {
            JetStreamClient worker (server.port);
            while (received < MESSAGES) {
                worker.publish (next ("C"), R"({"batch":20,"expires":200000000})");
                for (int left = 20; left > 0; left--) {
                    const Reply message = worker.read ();
                    if (message.reply.empty ()) {
                        break;
                    }
                    received++;
                    worker.publish (message.reply, "", "");
                }
            }
            worker.socket.sync ();
        });
    }
    std::string all;
    for (int i = 0; i < MESSAGES; i++) {
        all += "PUB a 1\r\nx\r\n";
    }
    client.socket.send (all);
    for (auto& thread : threads) {
        thread.join ();
    }
    EXPECT_EQ (received, MESSAGES);
    json info;
    for (int i = 0; i < 500; i++) {
        info = client.api ("CONSUMER.INFO.S.C");
        if (info["num_ack_pending"] == 0) {
            break;
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    EXPECT_EQ (info["ack_floor"]["stream_seq"], MESSAGES);
    EXPECT_EQ (info["num_pending"], 0);
    EXPECT_EQ (info["num_redelivered"], 0);
}

TEST (JetStreamConsumers, PushToThoseWhoListen) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    EXPECT_EQ (errorCode (createConsumer (client, "C",
               { { "deliver_subject", "d" }, { "deliver_group", "g" } })),
    0);
    client.request ("a", "one");
    const auto waitForBinding = [&client] (bool isBound) {
        for (int i = 0; i < 500; i++) {
            if (client.api ("CONSUMER.INFO.S.C").contains ("push_bound") == isBound) {
                return true;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (10));
        }
        return false;
    };
    {
        JetStreamClient worker (server.port);
        worker.socket.send ("SUB d g 2\r\n");
        const Reply message = worker.read ();
        EXPECT_EQ (message.data, "one");
        EXPECT_EQ (message.subject, "a");
        EXPECT_EQ (worker.request (message.reply, "+ACK").data, "");
        EXPECT_TRUE (waitForBinding (true));
        client.request ("a", "two");
        EXPECT_EQ (worker.read ().data, "two");
    }
    EXPECT_TRUE (waitForBinding (false));
    client.request ("a", "three");
    EXPECT_EQ (client.api ("CONSUMER.INFO.S.C")["num_pending"], 1);
    JetStreamClient worker (server.port);
    worker.socket.send ("SUB d g 2\r\n");
    EXPECT_EQ (worker.read ().data, "three");
    EXPECT_TRUE (worker.request (next ("C")).headers.starts_with ("NATS/1.0 409"));
    EXPECT_EQ (client.api ("CONSUMER.INFO.S.C")["ack_floor"]["stream_seq"], 1);
}

TEST (JetStreamConsumers, HearAnswersRightAfterARestore) {
    // With several storage threads: the first one adds the stream while another
    // one can already send its messages.
    RunningServer server ({}, 16, {}, "me", {}, {}, JetStreamSettings{});
    JetStreamClient client (server.port), receiver (server.port), worker (server.port);
    client.create ("S", { "a" });
    createConsumer (client, "P", { { "deliver_subject", "pushed" } });
    client.request ("a", "one");
    receiver.socket.send ("SUB backup 2\r\n");
    receiver.socket.sync ();
    client.api ("STREAM.SNAPSHOT.S", { { "deliver_subject", "backup" } });
    std::string backup;
    for (Reply chunk; !(chunk = receiver.read ()).data.empty ();) {
        backup += chunk.data;
        if (!chunk.reply.empty ()) {
            receiver.publish (chunk.reply, "", "x");
        }
    }
    // Is already there, so it gets the message as soon as possible.
    worker.socket.send ("SUB pushed 3\r\n");
    EXPECT_EQ (worker.read ().data, "one");
    for (int i = 0; i < 20; i++) {
        client.api ("STREAM.DELETE.S");
        const std::string subject = client.api ("STREAM.RESTORE.S",
        { { "config", { { "name", "S" }, { "storage", "memory" }, { "subjects", { "a" } } } },
        { "state", json::object () } })["deliver_subject"];
        client.request (subject, backup);
        client.publish (subject, "");
        const Reply answer = worker.request (worker.read ().reply, "+ACK");
        EXPECT_EQ (answer.headers, "");
        EXPECT_EQ (errorCode (client.read ().body ()), 0);
    }
}

TEST (JetStreamConsumers, PushWithFlowControl) {
    JetStreamServer server;
    JetStreamClient client (server.port), reader (server.port);
    client.create ("S", { "a" });
    constexpr int COUNT = 300;
    const std::string data (50'000, 'x');
    for (int i = 0; i < COUNT; i++) {
        client.request ("a", data);
    }
    reader.socket.send ("SUB d 2\r\n");
    reader.socket.sync ();
    createConsumer (client, "C",
    { { "deliver_subject", "d" }, { "ack_policy", "none" },
    { "flow_control", true }, { "idle_heartbeat", 1'000'000'000 } });
    int received = 0, requests = 0;
    std::string last;
    while (received < COUNT) {
        const Reply message = reader.read ();
        if (message.data.empty ()) {
            if (message.headers.starts_with (
                "NATS/1.0 100 FlowControl Request")) {
                requests++;
                last = message.reply;
                reader.publish (message.reply, "", "x");
            }
            continue;
        }
        received++;
    }
    EXPECT_GT (requests, 1);
    // Only the consumers that need them have answers.
    EXPECT_TRUE (client.request ("$JS.FC.S.D.abcd").headers.starts_with ("NATS/1.0 503"));
    client.api ("CONSUMER.DELETE.S.C");
    EXPECT_TRUE (client.request (last).headers.starts_with ("NATS/1.0 503"));
}

TEST (JetStreamConsumers, PushWhileOthersComeAndGo) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" });
    createConsumer (
    client, "C", { { "deliver_subject", "d" }, { "ack_wait", 300'000'000 } });
    constexpr int COUNT = 2000;
    std::string all;
    for (int i = 0; i < COUNT; i++) {
        all += "PUB a 1\r\nx\r\n";
    }
    std::atomic<bool> isDone{};
    std::vector<std::thread> threads;
    for (int i = 0; i < 3; i++) {
        threads.emplace_back ([&server, &isDone] {
            while (!isDone) {
                JetStreamClient worker (server.port);
                worker.socket.send ("SUB d 2\r\n");
                for (int j = 0; j < 100 && !isDone; j++) {
                    worker.socket.send ("UNSUB 2\r\nSUB d 2\r\nPING\r\n");
                    while (worker.socket.readLine () != "PONG\r\n") {
                    }
                }
            }
        });
    }
    client.socket.send (all);
    JetStreamClient reader (server.port);
    reader.socket.send ("SUB d 2\r\n");
    // Each arrives once at least.
    std::set<std::string> found;
    while (found.size () < COUNT) {
        const Reply message = reader.read ();
        std::istringstream tokens (message.reply);
        std::string token;
        for (int i = 0; i < 6; i++) {
            std::getline (tokens, token, '.');
        }
        found.insert (token);
        reader.publish (message.reply, "", "");
    }
    isDone = true;
    for (auto& thread : threads) {
        thread.join ();
    }
    EXPECT_EQ (client.api ("CONSUMER.INFO.S.C")["num_pending"], 0);
}

TEST (JetStreamConsumers, PushAgainAfterARestart) {
    TemporaryDirectory directory;
    const JetStreamSettings settings{ .directory = directory.path };
    {
        JetStreamServer server (settings);
        JetStreamClient client (server.port);
        client.create ("S", { "a" }, { { "storage", "file" } });
        createConsumer (
        client, "C", { { "deliver_subject", "d" }, { "mem_storage", false } });
        client.request ("a", "one");
    }
    JetStreamServer server (settings);
    JetStreamClient client (server.port);
    client.socket.send ("SUB d 2\r\n");
    EXPECT_EQ (client.read ().data, "one");
}

TEST (JetStreamConsumers, FeedOtherStreams) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("S", { "a" }, { { "max_consumers", 1 } });
    client.create ("W", { "w" }, { { "retention", "workqueue" } });
    const auto make = [&client] (const std::string& stream, const std::string& identity = "") {
        const json body{ { "stream_name", stream },
            { "config",
            { { "name", "C" }, { "deliver_subject", "d" }, { "direct", true },
            { "sourcing", true }, { "ack_policy", "none" }, { "max_deliver", 1 },
            { "flow_control", true }, { "idle_heartbeat", 1000000000 } } } };
        return client.request ("$JS.API.CONSUMER.CREATE." + stream,
        "Nats-Stream-Identity: " + identity, body.dump ());
    };
    // They have no limits, and nobody sees them.
    createConsumer (client, "normal");
    std::string identity;
    for (int i = 0; i < 2; i++) {
        const Reply reply = make ("S");
        EXPECT_TRUE (
        reply.body ()["name"].get<std::string> ().starts_with ("C-"));
        identity = findHeader (reply.headers, "Nats-Stream-Identity");
        EXPECT_EQ (identity.size (), 8);
    }
    EXPECT_EQ (client.api ("CONSUMER.NAMES.S")["total"], 1);
    EXPECT_EQ (client.api ("STREAM.INFO.S")["state"]["consumer_count"], 1);
    EXPECT_EQ (errorCode (make ("S", identity).body ()), 0);
    const Reply refused = make ("S", "other");
    EXPECT_EQ (errorCode (refused.body ()), 10225);
    EXPECT_EQ (refused.headers, "");

    // Streams that wait for confirmations need one that stays.
    const json durable = make ("W").body ();
    EXPECT_EQ (durable["name"], "C");
    EXPECT_EQ (durable["config"]["durable_name"], "C");
    EXPECT_EQ (durable["config"]["ack_policy"], "flow_control");
    EXPECT_EQ (errorCode (make ("W").body ()), 0);
    EXPECT_EQ (client.api ("CONSUMER.NAMES.W")["total"], 1);

    // Also an empty header asks for it.
    for (const char* header :
    { "Nats-Stream-Identity: ", "Nats-Stream-Identity: x", "X: y" }) {
        const Reply reply = client.request ("$JS.API.CONSUMER.RESET.W.C", header, "");
        EXPECT_EQ (errorCode (reply.body ()), 0);
        EXPECT_EQ (findHeader (reply.headers, "Nats-Stream-Identity").size (),
        header[0] == 'X' ? 0 : 8);
    }
}
