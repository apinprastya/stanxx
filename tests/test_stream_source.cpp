#include "stream_source.h"
#include <fmt/format.h>
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

struct Sent {
    std::string subject;
    std::string headers;
    std::string data;
    std::string reply;
};

struct TestOutput : SourceOutput {
    std::vector<std::string> subjects;
    std::vector<Sent> sent;
    size_t storedCount{};

    void listen (const std::string& subject) override {
        subjects.push_back (subject);
    }
    void disconnect () override {
        subjects.clear ();
    }
    void send (const std::string& subject,
    std::string_view headers,
    std::string_view data,
    const std::string& reply) override {
        sent.push_back ({ subject, std::string (headers), std::string (data), reply });
    }
    void stored (PublishResult) override {
        storedCount++;
    }
};

// A stream with one source, whose other side is the test.
struct Bench {
    StorageUsage account{};
    StorageUsage server{};
    TestOutput output;
    Timestamp now = 1000 * SECOND;
    std::unique_ptr<Stream> stream;
    std::optional<StreamSource> source;
    std::string consumer = "C";

    explicit Bench (const json& changes) {
        json body{ { "name", "S" }, { "storage", "memory" } };
        body.update (changes);
        StreamConfig config = readStreamConfig (body.dump (), true);
        validate (config, {}, 0);
        stream = std::make_unique<Stream> (config, account, server);
        source.emplace (*stream, "A",
        config.mirror ? *config.mirror : config.sources.at (0), output, now);
    }

    // The next request, which must come right now.
    Sent request () {
        output.sent.clear ();
        source->wake (now);
        if (output.sent.size () != 1) {
            ADD_FAILURE () << output.sent.size () << " requests";
            return {};
        }
        return output.sent.back ();
    }
    json config () {
        return json::parse (request ().data)["config"];
    }
    void answer (const json& body, const std::string& identity = "") {
        source->receive (
        { output.subjects.at (0), "",
        identity.empty () ? "" : "NATS/1.0\r\nNats-Stream-Identity: " + identity + "\r\n\r\n",
        body.dump () },
        now);
    }
    static json consumerInfo (uint64_t delivered = 0, const char* ack = "none") {
        return { { "name", "C" }, { "num_pending", 50 },
            { "delivered", { { "stream_seq", delivered } } },
            { "config", { { "ack_policy", ack }, { "idle_heartbeat", SECOND } } } };
    }
    // Starts with a consumer that has sent these already.
    void connect (uint64_t delivered = 0, const std::string& identity = "") {
        request ();
        answer (consumerInfo (delivered), identity);
        ASSERT_EQ (output.subjects.size (), 2);
        output.sent.clear ();
    }
    void deliver (uint64_t sequence,
    uint64_t number,
    const std::string& subject = "a",
    uint64_t pending           = 20,
    int deliveries             = 1) {
        source->receive ({ subject,
                         fmt::format ("$JS.ACK.O.{}.{}.{}.{}.{}.{}", consumer,
                         deliveries, sequence, number, 7 * SECOND, pending),
                         "", "x" },
        now);
    }
    void control (const std::string& headers, const std::string& reply = "") {
        source->receive (
        { "d", reply, "NATS/1.0 100 Idle Heartbeat\r\n" + headers + "\r\n", "" }, now);
        source->flushed (true, now);
    }
    bool isConnected () const {
        return !output.subjects.empty ();
    }
    json info () const {
        return stream->info ({ .deletedDetails = true }, 0)["state"];
    }
    json error () const {
        const auto status = source->status (now);
        return status.error.is_null () ? json (0) : status.error["err_code"];
    }
};

json mirror (const json& changes = json::object ()) {
    json result{ { "name", "O" } };
    result.update (changes);
    return { { "mirror", result } };
}
json sources (const json& changes = json::object ()) {
    json result{ { "name", "O" } };
    result.update (changes);
    return { { "sources", { result } } };
}

} // namespace

TEST (StreamSource, AsksForAConsumer) {
    Bench bench (mirror ({ { "filter_subject", "a.>" } }));
    const Sent sent = bench.request ();
    // The same names as in nats-server.
    const std::string name = "JS_MIRROR_" + hashText ("S A");
    EXPECT_EQ (sent.subject, "$JS.API.CONSUMER.CREATE.O." + name + ".a.>");
    EXPECT_EQ (sent.headers, "");
    EXPECT_EQ (sent.reply, bench.output.subjects.at (0));
    const json body = json::parse (sent.data);
    EXPECT_EQ (body["stream_name"], "O");
    json config = body["config"];
    EXPECT_TRUE (
    config["deliver_subject"].get<std::string> ().starts_with ("$JS.M."));
    config.erase ("deliver_subject");
    EXPECT_EQ (config,
    (json{ { "name", name }, { "ack_policy", "none" }, { "ack_wait", 79200 * SECOND },
    { "max_deliver", 1 }, { "replay_policy", "instant" },
    { "idle_heartbeat", SECOND }, { "flow_control", true }, { "direct", true },
    { "sourcing", true }, { "inactive_threshold", 10 * SECOND },
    { "filter_subject", "a.>" }, { "deliver_policy", "all" },
    { "metadata", { { "_nats.mirror.stream", "S" }, { "_nats.mirror.acc", "A" } } } }));

    Bench other (sources ({ { "external", { { "api", "JS.B.API" }, { "deliver", "in" } } },
    { "subject_transforms",
    { { { "src", "a" }, { "dest", "b" } }, { { "src", "c" }, { "dest", "" } } } } }));
    const Sent second = other.request ();
    EXPECT_EQ (second.subject, "JS.B.API.CONSUMER.CREATE.O");
    EXPECT_EQ (second.headers, "NATS/1.0\r\nNats-Stream-Identity: \r\n\r\n");
    config = json::parse (second.data)["config"];
    EXPECT_EQ (config["name"], "JS_SRC_" + hashText (hashText ("S A")));
    EXPECT_TRUE (
    config["deliver_subject"].get<std::string> ().starts_with ("in.S."));
    EXPECT_EQ (config["filter_subjects"], json::parse (R"(["a","c"])"));
}

TEST (StreamSource, NamesConsumersOfTheSameStream) {
    StreamConfig config;
    config.name     = "S";
    config.sources  = { { .name = "O", .filter = "a" },
         { .name = "O", .filter = "b" }, { .name = "P" } };
    const auto name = [&config] (size_t i) {
        return StreamSource::consumerName (config, "A", config.sources[i]);
    };
    const std::string hash = hashText ("S A");
    EXPECT_EQ (name (0), "JS_SRC_" + hashText (hash + " O a >"));
    EXPECT_NE (name (0), name (1));
    EXPECT_EQ (name (2), "JS_SRC_" + hashText (hash));
}

TEST (StreamSource, KnowsWhereToStart) {
    const auto startOf = [] (const json& config) {
        return config["deliver_policy"].get<std::string> () + " " +
        config.value ("opt_start_time", "") +
        std::to_string (config.value ("opt_start_seq", 0));
    };
    const char* time = "1970-01-01T00:00:05Z";
    EXPECT_EQ (startOf (Bench (mirror ({ { "opt_start_seq", 7 } })).config ()),
    "by_start_sequence 7");
    EXPECT_EQ (startOf (Bench (mirror ({ { "opt_start_time", time } })).config ()),
    std::string ("by_start_time ") + time + "0");
    EXPECT_EQ (startOf (Bench (sources ({ { "opt_start_seq", 7 } })).config ()),
    "by_start_sequence 7");

    Bench begun (mirror ({ { "opt_start_seq", 7 } }));
    begun.stream->skipMirrored (30);
    EXPECT_EQ (startOf (begun.config ()), "by_start_sequence 31");
    Bench known (sources ({ { "opt_start_seq", 7 } }));
    known.stream->setSourcePosition ("O > >", { 8, "i" });
    const Sent sent = known.request ();
    EXPECT_EQ (startOf (json::parse (sent.data)["config"]), "by_start_sequence 9");
    EXPECT_EQ (sent.headers, "NATS/1.0\r\nNats-Stream-Identity: i\r\n\r\n");

    // Some may have come from there already.
    Bench later (sources ({ { "opt_start_time", time } }));
    ASSERT_TRUE (later.stream->publish ("S", "", "", 9 * SECOND));
    EXPECT_EQ (startOf (later.config ()), "by_start_time 1970-01-01T00:00:09Z0");
    Bench used (sources ());
    ASSERT_TRUE (used.stream->publish ("S", "", "", 9 * SECOND));
    used.stream->purge ({});
    EXPECT_EQ (startOf (used.config ()), "by_start_time 1970-01-01T00:00:09Z0");
}

TEST (StreamSource, MirrorsMessages) {
    Bench bench (mirror (
    { { "subject_transforms", { { { "src", "a.*" }, { "dest", "b.$1" } } } } }));
    bench.connect (3);
    EXPECT_FALSE (bench.source->isCaughtUp ());
    bench.deliver (4, 1, "a.x");
    // Deleted ones are missing there, too.
    bench.deliver (7, 2, "c");
    bench.source->flushed (true, bench.now);
    EXPECT_EQ (bench.output.storedCount, 2);
    EXPECT_EQ (bench.stream->get ({ .sequence = 4 }).subject, "b.x");
    EXPECT_EQ (bench.stream->get ({ .sequence = 4 }).time, 7 * SECOND);
    EXPECT_EQ (bench.stream->get ({ .sequence = 7 }).subject, "c");
    EXPECT_EQ (bench.info ()["first_seq"], 4);
    EXPECT_EQ (bench.source->status (bench.now).lag, 19);
    // Not for this consumer, or not new.
    bench.consumer = "D";
    bench.deliver (8, 3);
    bench.consumer = "C";
    bench.deliver (8, 3, "a", 20, 2);
    bench.deliver (7, 2);
    EXPECT_EQ (bench.info ()["last_seq"], 7);
    bench.deliver (8, 3, "a", 0);
    EXPECT_TRUE (bench.source->isCaughtUp ());
    EXPECT_EQ (bench.source->status (bench.now).lag, 0);
    EXPECT_TRUE (bench.isConnected ());
    // Something is missing.
    bench.deliver (12, 5);
    EXPECT_FALSE (bench.isConnected ());
    EXPECT_EQ (bench.info ()["last_seq"], 8);
    // But not again at once.
    bench.output.sent.clear ();
    EXPECT_EQ (bench.source->wake (bench.now), bench.now + 2 * SECOND);
    EXPECT_TRUE (bench.output.sent.empty ());
    bench.now += 2 * SECOND;
    EXPECT_EQ (bench.config ()["opt_start_seq"], 9);
}

TEST (StreamSource, CountsWhatItHasAlready) {
    Bench bench (sources ());
    bench.stream->setSourcePosition ("O > >", { 5, "" });
    // A work queue sends again what was not confirmed.
    bench.connect (2);
    bench.deliver (3, 1);
    bench.deliver (5, 2);
    EXPECT_EQ (bench.info ()["messages"], 0);
    bench.deliver (6, 3);
    EXPECT_EQ (bench.info ()["messages"], 1);
    bench.control ("", "$JS.FC.O.C.x");
    ASSERT_EQ (bench.output.sent.size (), 1);
    EXPECT_EQ (bench.output.sent[0].subject, "$JS.FC.O.C.x");
    EXPECT_EQ (bench.output.sent[0].headers,
    "NATS/1.0\r\nNats-Last-Consumer: 3\r\nNats-Last-Stream: 6\r\n\r\n");
    // A message that came too early.
    bench.deliver (9, 5);
    EXPECT_FALSE (bench.isConnected ());
}

TEST (StreamSource, StartsAgainWhenMessagesAreLost) {
    Bench bench (sources ());
    bench.connect ();
    bench.deliver (1, 1);
    bench.control ("Nats-Last-Consumer: 1\r\n");
    EXPECT_TRUE (bench.isConnected ());
    bench.control ("Nats-Last-Consumer: 2\r\n");
    EXPECT_FALSE (bench.isConnected ());

    Bench dropped (sources ());
    dropped.connect ();
    dropped.source->receive (
    { .subject = "a", .reply = "$JS.ACK.O.C.1.1.1.0.0", .isDropped = true },
    dropped.now);
    EXPECT_FALSE (dropped.isConnected ());

    // Or when nothing comes for a while.
    Bench silent (sources ());
    silent.connect ();
    silent.now += 9 * SECOND;
    silent.control ("");
    EXPECT_EQ (silent.source->status (silent.now).active, 0);
    EXPECT_EQ (silent.source->wake (silent.now), silent.now + 10 * SECOND);
    silent.now += 10 * SECOND;
    silent.source->wake (silent.now);
    EXPECT_EQ (silent.output.subjects.size (), 1);
    EXPECT_EQ (silent.output.sent.size (), 1);
}

TEST (StreamSource, TriesAgainLater) {
    Bench bench (mirror ());
    bench.request ();
    EXPECT_EQ (bench.source->status (bench.now).active, std::nullopt);
    bench.answer ({ { "error", JetStreamError::streamNotFound () } });
    EXPECT_EQ (bench.error (), 10059);
    EXPECT_FALSE (bench.isConnected ());
    // Waits longer each time.
    EXPECT_EQ (bench.source->wake (bench.now), bench.now + 12 * SECOND);
    bench.now += 12 * SECOND;
    bench.request ();
    bench.answer ("nonsense");
    EXPECT_EQ (bench.error (), 10029);
    EXPECT_EQ (bench.source->wake (bench.now), bench.now + 22 * SECOND);
    bench.now += 22 * SECOND;
    bench.request ();
    // Nobody answers.
    bench.now += 30 * SECOND;
    EXPECT_EQ (bench.source->wake (bench.now), bench.now + 30 * SECOND);
    for (int i = 0; i < 200; i++) {
        bench.now = bench.source->wake (bench.now);
    }
    EXPECT_LE (bench.source->wake (bench.now), bench.now + 122 * SECOND);
    while (bench.output.subjects.empty ()) {
        bench.now = bench.source->wake (bench.now);
    }
    bench.answer (Bench::consumerInfo ());
    EXPECT_EQ (bench.error (), 0);
}

TEST (StreamSource, StartsFromTheBeginningOfANewStream) {
    Bench bench (sources ());
    bench.stream->setSourcePosition ("O > >", { 50, "old" });
    bench.request ();
    bench.answer ({ { "error", JetStreamError (400, 10225, "other identity") } });
    EXPECT_EQ (bench.error (), 0);
    EXPECT_TRUE (bench.source->status (bench.now).isRecreated);
    EXPECT_EQ (bench.source->wake (bench.now), bench.now + 2 * SECOND);
    bench.now += 2 * SECOND;
    const Sent sent = bench.request ();
    EXPECT_EQ (json::parse (sent.data)["config"]["deliver_policy"], "all");
    EXPECT_EQ (sent.headers, "NATS/1.0\r\nNats-Stream-Identity: \r\n\r\n");
    bench.answer (Bench::consumerInfo (), "new");
    bench.deliver (1, 1);
    EXPECT_EQ (bench.stream->sourcePosition ("O > >"), (SourcePosition{ 1, "new" }));
    EXPECT_FALSE (bench.source->status (bench.now).isRecreated);

    // Some servers only tell it afterwards.
    Bench other (sources ());
    other.stream->setSourcePosition ("O > >", { 50, "old" });
    other.connect (0, "new");
    EXPECT_TRUE (other.source->status (other.now).isRecreated);
    other.deliver (1, 1);
    EXPECT_EQ (other.stream->sourcePosition ("O > >"), (SourcePosition{ 1, "new" }));
}

TEST (StreamSource, WaitsForRoom) {
    for (const bool isMirror : { true, false }) {
        json config = isMirror ? mirror () : sources ();
        config.update ({ { "max_msgs", 1 }, { "discard", "new" } });
        Bench bench (config);
        bench.connect ();
        bench.deliver (1, 1);
        bench.deliver (2, 2);
        bench.deliver (3, 3);
        bench.control ("", "$JS.FC.O.C.x");
        // Says nothing about what is not stored.
        EXPECT_TRUE (bench.output.sent.empty ());
        EXPECT_EQ (bench.info ()["last_seq"], 1);
        EXPECT_FALSE (bench.isConnected ());
        bench.now += 2 * SECOND;
        EXPECT_EQ (bench.config ()["opt_start_seq"], 2);
    }
}

TEST (StreamSource, LeavesOutWhatAMirrorCanNotStore) {
    json config            = mirror ();
    config["max_msg_size"] = 0;
    config["max_msg_size"] = 1;
    Bench bench (config);
    bench.connect ();
    bench.source->receive (
    { "a", "$JS.ACK.O.C.1.1.1.5.9", "", "too large" }, bench.now);
    bench.deliver (2, 2);
    bench.source->flushed (true, bench.now);
    EXPECT_TRUE (bench.isConnected ());
    EXPECT_EQ (bench.info ()["last_seq"], 2);
    EXPECT_EQ (bench.info ()["messages"], 1);
}

TEST (StreamSource, LeavesOutSubjectsThatGetTooLong) {
    const std::string longer (100, 'x');
    std::string destination = "$1";
    for (int i = 0; i < 50; i++) {
        destination += ".$1";
    }
    const json renaming{ { "subject_transforms",
    { { { "src", "*" }, { "dest", destination } } } } };
    for (const bool isMirror : { true, false }) {
        Bench bench (isMirror ? mirror (renaming) : sources (renaming));
        bench.connect ();
        bench.deliver (1, 1, longer);
        bench.deliver (2, 2, "a");
        bench.deliver (3, 3, longer);
        bench.source->flushed (true, bench.now);
        // The others still come, and it does not ask for this one again.
        EXPECT_TRUE (bench.isConnected ());
        EXPECT_EQ (bench.info ()["messages"], 1);
        if (isMirror) {
            EXPECT_EQ (bench.info ()["last_seq"], 3);
        } else {
            EXPECT_EQ (bench.stream
                       ->sourcePosition (bench.stream->config ().sources[0].indexName ())
                       .sequence,
            3);
        }
    }
}

TEST (StreamSource, LeavesOutWhatIsNoCounter) {
    json config                 = sources ();
    config["allow_msg_counter"] = true;
    Bench bench (config);
    bench.connect ();
    const auto deliver = [&bench] (int sequence, const std::string& headers,
                         const std::string& data) {
        bench.source->receive (
        { "a", fmt::format ("$JS.ACK.O.C.1.{}.{}.5.9", sequence, sequence),
        headers.empty () ? "" : "NATS/1.0\r\n" + headers + "\r\n\r\n", data },
        bench.now);
    };
    deliver (1, "", "x");
    deliver (2, "Nats-Incr: x", "");
    deliver (3, "Nats-Incr: 1", "broken");
    deliver (4, "Nats-Incr: 1", R"({"val":"7"})");
    bench.source->flushed (true, bench.now);
    EXPECT_TRUE (bench.isConnected ());
    EXPECT_EQ (bench.info ()["messages"], 1);
    EXPECT_EQ (bench.stream->get ({ .sequence = 1 }).data, R"({"val":"7"})");
}

TEST (StreamSource, StartsAgainWhenTheStreamCanNotWrite) {
    Bench bench (sources ());
    bench.connect ();
    bench.source->receive (
    { "d", "$JS.FC.O.C.x", "NATS/1.0 100 FlowControl Request\r\n\r\n", "" },
    bench.now);
    bench.source->flushed (false, bench.now);
    EXPECT_TRUE (bench.output.sent.empty ());
    EXPECT_FALSE (bench.isConnected ());
}

TEST (StreamSource, AnswersStalledConsumers) {
    Bench bench (mirror ());
    bench.connect ();
    for (int i = 1; i <= 3; i++) {
        EXPECT_EQ (bench.error (), 0);
        bench.control ("Nats-Consumer-Stalled: $JS.FC.O.C.x\r\n");
        EXPECT_EQ (bench.output.sent.size (), i);
    }
    EXPECT_EQ (bench.error (), 10228);
    bench.control ("");
    EXPECT_EQ (bench.error (), 0);
    // Nobody can make it send something elsewhere.
    bench.output.sent.clear ();
    bench.control ("Nats-Consumer-Stalled: other\r\n");
    bench.control ("", "other");
    bench.source->receive ({ "d", "", "", "" }, bench.now);
    bench.source->receive ({ "d", "$JS.ACK.O.C.1.x.1.1.1", "", "" }, bench.now);
    bench.source->receive ({ "d", "$JS.ACK.O.C.1", "", "" }, bench.now);
    bench.source->receive ({ .subject = "d", .isDropped = true }, bench.now);
    EXPECT_TRUE (bench.output.sent.empty ());
    EXPECT_TRUE (bench.isConnected ());
}

TEST (StreamSource, UnderstandsLongerReplySubjects) {
    Bench bench (sources ());
    bench.connect ();
    bench.source->receive (
    { "a", "$JS.ACK.hub.hash.O.C.1.4.1.5.9.random", "", "x" }, bench.now);
    EXPECT_EQ (bench.stream->sourcePosition ("O > >").sequence, 4);
}

TEST (StreamSource, UsesAConsumerThatIsThere) {
    const json consumer{ { "consumer", { { "name", "C" }, { "deliver_subject", "d" } } } };
    for (const bool isMirror : { true, false }) {
        Bench bench (isMirror ? mirror (consumer) : sources (consumer));
        const Sent sent = bench.request ();
        EXPECT_EQ (sent.subject, "$JS.API.CONSUMER.RESET.O.C");
        EXPECT_EQ (sent.data, "");
        bench.answer (Bench::consumerInfo (0, "explicit"));
        EXPECT_EQ (bench.error (), isMirror ? 10214 : 10217);
        bench.now += 12 * SECOND;
        bench.request ();
        // Without an answer, it waits for a sign of it.
        bench.now += 5 * SECOND;
        EXPECT_EQ (bench.source->wake (bench.now), bench.now + 20 * SECOND);
        EXPECT_EQ (bench.output.subjects, std::vector<std::string>{ "d" });
        bench.deliver (1, 1);
        EXPECT_EQ (bench.info ()["messages"], 0);
        bench.request ();
        bench.answer (Bench::consumerInfo (0, "flow_control"));
        EXPECT_EQ (bench.output.subjects.back (), "d");
        bench.deliver (1, 1);
        EXPECT_EQ (bench.info ()["messages"], 1);
        bench.output.sent.clear ();
        bench.source->stop (true);
        EXPECT_TRUE (bench.output.sent.empty ());
    }
}

TEST (StreamSource, DeletesItsConsumer) {
    Bench bench (mirror ());
    bench.connect ();
    bench.source->stop (false);
    EXPECT_TRUE (bench.output.sent.empty ());
    bench.source->stop (true);
    ASSERT_EQ (bench.output.sent.size (), 1);
    EXPECT_EQ (bench.output.sent[0].subject, "$JS.API.CONSUMER.DELETE.O.C");
    EXPECT_FALSE (bench.isConnected ());
}
