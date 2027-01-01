#include "file_size_limit.h"
#include "jetstream_client.h"
#include "message_headers.h"

namespace {

json fromStream (const std::string& name, const json& changes = json::object ()) {
    json result{ { "name", name } };
    result.update (changes);
    return result;
}

// Streams on disk, which survive a restart.
struct Restarts {
    TemporaryDirectory directory;
    std::optional<JetStreamServer> server;
    std::optional<JetStreamClient> client;

    Restarts () {
        restart ();
    }
    void restart () {
        client.reset ();
        server.reset ();
        JetStreamSettings settings;
        settings.directory = directory.path;
        server.emplace (settings);
        client.emplace (server->port);
    }
    json create (const std::string& name, const json& changes) {
        json body{ { "storage", "file" } };
        body.update (changes);
        return client->create (name, json::array (), body);
    }
    void publish (const std::string& subject, int count) {
        for (int i = 0; i < count; i++) {
            ASSERT_EQ (
            errorCode (client->request (subject, std::to_string (i)).body ()), 0);
        }
    }
};

std::vector<std::string> subjectsOf (JetStreamClient& client, const std::string& stream) {
    std::vector<std::string> result;
    const auto last =
    client.api ("STREAM.INFO." + stream)["state"]["last_seq"].get<int> ();
    for (int i = 1; i <= last; i++) {
        const json message = client.api ("STREAM.MSG.GET." + stream, { { "seq", i } });
        result.push_back (
        message.contains ("message") ? message["message"]["subject"] : json ("-"));
    }
    return result;
}

} // namespace

TEST (JetStreamSources, KeepAMirrorUpToDate) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("O", { "a.>" });
    client.request ("a.1", "x");
    client.request ("a.2", "x");
    client.request ("a.3", "x");
    client.api ("STREAM.MSG.DELETE.O", { { "seq", 2 } });
    const json created =
    client.create ("M", json::array (), { { "mirror", fromStream ("O") } });
    EXPECT_EQ (created["mirror"], json::parse (R"({"name":"O","lag":0,"active":-1})"));
    client.waitForState ("M", "last_seq", 3);
    client.request ("a.4", "x");
    client.waitForState ("M", "last_seq", 4);
    EXPECT_EQ (subjectsOf (client, "M"),
    (std::vector<std::string>{ "a.1", "-", "a.3", "a.4" }));
    EXPECT_GE (client.api ("STREAM.INFO.M")["mirror"]["active"], 0);
    // Its consumer is hidden.
    EXPECT_EQ (client.api ("CONSUMER.NAMES.O")["consumers"], json::array ());
    EXPECT_EQ (client.api ("STREAM.INFO.O")["state"]["consumer_count"], 0);

    EXPECT_EQ (
    errorCode (client.update ("M", json::array (), { { "mirror", fromStream ("P") } })), 10055);
    // It becomes a stream of its own.
    client.update ("M", { "m" });
    EXPECT_EQ (client.request ("m", "x").body ()["seq"], 5);
    EXPECT_FALSE (client.api ("STREAM.INFO.M").contains ("mirror"));
    client.request ("a.5", "x");
    client.waitForState ("O", "messages", 4);
    client.waitForState ("M", "messages", 4);
}

TEST (JetStreamSources, AnswerForTheirOrigin) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("O", { "a" }, { { "allow_direct", true } });
    client.request ("a", "x");
    client.create ("M", json::array (), { { "mirror", fromStream ("O") } });
    client.waitForState ("M", "last_seq", 1);
    const auto streamOf = [&client] {
        const auto reply = client.request ("$JS.API.DIRECT.GET.O.a");
        return std::string (findHeader (reply.headers, "Nats-Stream"));
    };
    EXPECT_EQ (streamOf (), "O");
    // Also when that is gone.
    client.api ("STREAM.DELETE.O");
    EXPECT_EQ (streamOf (), "M");
    EXPECT_EQ (client.request ("$JS.API.DIRECT.GET.O", R"({"seq":1})").data, "x");
    client.update ("M", json::array (),
    { { "mirror", fromStream ("O") }, { "mirror_direct", false } });
    for (int i = 0; i < 500 && !streamOf ().empty (); i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    EXPECT_EQ (streamOf (), "");
    client.api ("STREAM.DELETE.M");
    EXPECT_TRUE (client.request ("$JS.API.DIRECT.GET.O.a").headers.starts_with ("NATS/1.0 503"));
}

TEST (JetStreamSources, CollectSeveralStreams) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("A", { "a.>" });
    client.create ("B", { "b.>" });
    const json fromA = fromStream ("A",
    { { "subject_transforms", { { { "src", "a.*" }, { "dest", "x.$1" } } } } });
    client.create ("S", { "s" }, { { "sources", { fromA, fromStream ("B") } } });
    client.request ("a.1", "");
    client.waitForState ("S", "messages", 1);
    client.request ("b.1", "");
    client.waitForState ("S", "messages", 2);
    client.request ("s", "");
    EXPECT_EQ (subjectsOf (client, "S"), (std::vector<std::string>{ "x.1", "b.1", "s" }));
    const json info = client.api ("STREAM.INFO.S")["sources"];
    EXPECT_EQ (info[0]["subject_transforms"][0]["dest"], "x.$1");
    EXPECT_EQ (info[0]["seq"], 1);

    // One of them is gone for a while, and comes back.
    client.update ("S", { "s" }, { { "sources", { fromStream ("B") } } });
    client.request ("a.2", "");
    client.request ("b.2", "");
    client.waitForState ("S", "messages", 4);
    client.update ("S", { "s" }, { { "sources", { fromA, fromStream ("B") } } });
    client.waitForState ("S", "messages", 5);
    EXPECT_EQ (subjectsOf (client, "S"),
    (std::vector<std::string>{ "x.1", "b.1", "s", "b.2", "x.2" }));
}

TEST (JetStreamSources, FindCircles) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("A", { "a" });
    client.create ("B", { "b" }, { { "sources", { fromStream ("A") } } });
    EXPECT_EQ (
    errorCode (client.update ("A", { "a" }, { { "sources", { fromStream ("B") } } })), 10052);
}

TEST (JetStreamSources, EmptyAWorkQueue) {
    Restarts test;
    JetStreamClient& first = *test.client;
    first.create ("W", { "w" }, { { "storage", "file" }, { "retention", "workqueue" } });
    test.publish ("w", 5);
    test.create ("S", { { "sources", { fromStream ("W") } } });
    first.waitForState ("S", "messages", 5);
    // Only what is stored here ends there.
    first.waitForState ("W", "messages", 0);
    const json names = first.api ("CONSUMER.NAMES.W")["consumers"];
    ASSERT_EQ (names.size (), 1);
    const json consumer = first.api ("CONSUMER.INFO.W." + names[0].get<std::string> ());
    EXPECT_EQ (consumer["config"]["ack_policy"], "flow_control");

    test.restart ();
    test.publish ("w", 3);
    test.client->waitForState ("S", "messages", 8);
    test.client->waitForState ("W", "messages", 0);
    EXPECT_EQ (test.client->api ("CONSUMER.NAMES.W")["consumers"], names);
    test.client->api ("STREAM.DELETE.S");
    test.client->waitForState ("W", "consumer_count", 0);
}

TEST (JetStreamSources, CanChangeTheirSettings) {
    for (const char* retention : { "limits", "workqueue", "interest" }) {
        Restarts test;
        JetStreamClient& client = *test.client;
        client.create (
        "W", { "w.*" }, { { "storage", "file" }, { "retention", retention } });
        json source       = fromStream ("W");
        const auto change = [&] (const std::string& filter) {
            source["filter_subject"] = filter;
            const json body{ { "name", "S" }, { "storage", "file" },
                { "sources", { source } } };
            EXPECT_EQ (errorCode (client.api ("STREAM.UPDATE.S", body)), 0);
        };
        // With "interest", nobody keeps what comes before it.
        const auto waitForConsumer = [&client] {
            const auto end =
            std::chrono::steady_clock::now () + std::chrono::seconds (10);
            while (client.api ("STREAM.INFO.S")["sources"][0]["active"] == -1) {
                ASSERT_LT (std::chrono::steady_clock::now (), end);
            }
        };
        source["filter_subject"] = "w.a";
        test.create ("S", { { "sources", { source } } });
        waitForConsumer ();
        test.publish ("w.a", 2);
        client.waitForState ("S", "messages", 2);
        // The consumer keeps its name, but gets another filter.
        change ("w.b");
        waitForConsumer ();
        test.publish ("w.b", 3);
        client.waitForState ("S", "messages", 5);
        EXPECT_FALSE (
        client.api ("STREAM.INFO.S")["sources"][0].contains ("error"));
        if (std::string (retention) != "limits") {
            EXPECT_EQ (client.api ("CONSUMER.NAMES.W")["total"], 1) << retention;
        }
    }
}

TEST (JetStreamSources, GoOnAfterARestart) {
    Restarts test;
    test.create ("O", { { "subjects", { "a" } } });
    test.create ("M", { { "mirror", fromStream ("O") } });
    test.create ("S", { { "sources", { fromStream ("O") } } });
    for (int i = 1; i <= 3; i++) {
        test.publish ("a", 50);
        if (i == 2) {
            // Nothing in the messages says where it was.
            test.client->waitForState ("S", "last_seq", 100);
            test.client->api ("STREAM.PURGE.S");
        }
        test.restart ();
    }
    test.client->waitForState ("M", "messages", 150);
    const json state = test.client->waitForState ("S", "last_seq", 150);
    EXPECT_EQ (state["messages"], 50);
    EXPECT_EQ (test.client->api ("STREAM.INFO.S")["sources"][0]["seq"], 150);
}

TEST (JetStreamSources, NoticeANewStream) {
    Restarts test;
    test.create ("O", { { "subjects", { "a" } } });
    test.create ("S", { { "sources", { fromStream ("O") } } });
    test.publish ("a", 3);
    test.client->waitForState ("S", "messages", 3);
    test.client->api ("STREAM.DELETE.O");
    test.create ("O", { { "subjects", { "a" } } });
    test.publish ("a", 2);
    test.restart ();
    test.client->waitForState ("S", "messages", 5);
}

TEST (JetStreamSources, LoseNothingOnAFullDisk) {
    Restarts test;
    test.client->create ("O", { "a" });
    test.create ("M", { { "mirror", fromStream ("O") } });
    test.create ("S", { { "sources", { fromStream ("O") } } });
    test.publish ("a", 1);
    test.client->waitForState ("M", "messages", 1);
    test.client->waitForState ("S", "messages", 1);
    {
        const FileSizeLimit limit (100);
        test.publish ("a", 20);
        std::this_thread::sleep_for (std::chrono::milliseconds (200));
        EXPECT_EQ (test.client->api ("STREAM.INFO.M")["state"]["messages"], 1);
    }
    test.client->waitForState ("M", "messages", 21);
    EXPECT_EQ (test.client->waitForState ("S", "messages", 21)["last_seq"], 21);
}

TEST (JetStreamSources, ReadFromAnotherAccount) {
    AccountSettings a{ .name = "A" }, b{ .name = "B" };
    a.jetStream = b.jetStream = JetStreamLimits{};
    a.exports                 = { { .subject = "$JS.API.>", .isService = true },
                        { .subject = "$JS.FC.>", .isService = true }, { .subject = "toB.>" } };
    b.imports = { { .account = "A", .subject = "$JS.API.>", .localSubject = "JS.A.API.>", .isService = true },
        { .account = "A", .subject = "$JS.FC.>", .isService = true },
        { .account = "A", .subject = "toB.>" } };
    JetStreamServer server ({}, { a, b }, twoUsers ());
    JetStreamClient first (server.port, loginAs ("a")),
    second (server.port, loginAs ("b"));
    first.create ("O", { "x" });
    first.request ("x", "1");
    const json external{ { "external", { { "api", "JS.A.API" }, { "deliver", "toB" } } } };
    second.create ("M", json::array (), { { "mirror", fromStream ("O", external) } });
    second.create ("S", json::array (), { { "sources", { fromStream ("O", external) } } });
    second.waitForState ("M", "messages", 1);
    first.request ("x", "2");
    second.waitForState ("M", "messages", 2);
    second.waitForState ("S", "messages", 2);
}

TEST (JetStreamSources, UseAConsumerThatIsThere) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("O", { "a" }, { { "retention", "interest" } });
    EXPECT_EQ (errorCode (client.api ("CONSUMER.CREATE.O.C",
               { { "stream_name", "O" },
               { "config",
               { { "name", "C" }, { "durable_name", "C" },
               { "deliver_subject", "d" }, { "ack_policy", "flow_control" },
               { "flow_control", true }, { "idle_heartbeat", 1000000000 } } } })),
    0);
    client.request ("a", "1");
    client.create ("S", json::array (),
    { { "sources",
    { fromStream ("O", { { "consumer", { { "name", "C" }, { "deliver_subject", "d" } } } }) } } });
    client.waitForState ("S", "messages", 1);
    client.waitForState ("O", "messages", 0);
    client.api ("STREAM.DELETE.S");
    EXPECT_EQ (client.api ("CONSUMER.NAMES.O")["total"], 1);
}

TEST (JetStreamSources, SayWhatIsWrong) {
    JetStreamServer server;
    JetStreamClient client (server.port);
    client.create ("M", json::array (), { { "mirror", fromStream ("O") } });
    json info;
    for (int i = 0; i < 500 && !info.contains ("error"); i++) {
        info = client.api ("STREAM.INFO.M")["mirror"];
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    EXPECT_EQ (info["error"]["err_code"], 10059);
}

TEST (JetStreamSources, GoOnAfterARestore) {
    Restarts test;
    JetStreamClient& client = *test.client;
    test.create ("O", { { "subjects", { "a" } } });
    test.create ("M", { { "mirror", fromStream ("O") } });
    test.create ("S", { { "sources", { fromStream ("O") } } });
    test.publish ("a", 5);
    for (const auto& [name, count] : { std::pair ("M", 5), std::pair ("S", 6) }) {
        client.waitForState (name, "messages", count);
        JetStreamClient backup (test.server->port);
        backup.socket.send ("SUB backup 2\r\n");
        const json start = backup.api (std::string ("STREAM.SNAPSHOT.") + name,
        { { "deliver_subject", "backup" } });
        ASSERT_EQ (errorCode (start), 0);
        std::vector<std::string> parts;
        for (Reply part = backup.read (); !part.data.empty (); part = backup.read ()) {
            parts.push_back (part.data);
            if (!part.reply.empty ()) {
                backup.socket.send ("PUB " + part.reply + " 0\r\n\r\n");
            }
        }
        client.api (std::string ("STREAM.DELETE.") + name);
        const std::string subject =
        client.api (std::string ("STREAM.RESTORE.") + name,
        { { "config", start["config"] },
        { "state", start["state"] } })["deliver_subject"];
        test.publish ("a", 1);
        for (const auto& part : parts) {
            EXPECT_EQ (client.request (subject, part).data, "");
        }
        EXPECT_EQ (errorCode (client.request (subject).body ()), 0);
    }
    // Everything is there once, although nothing but the messages says where it was.
    EXPECT_EQ (client.waitForState ("M", "messages", 7)["last_seq"], 7);
    EXPECT_EQ (client.waitForState ("S", "messages", 7)["last_seq"], 7);
}
