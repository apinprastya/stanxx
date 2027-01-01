#include "consumer_api.h"
#include "consumers.h"
#include "stream.h"
#include "subject_filter.h"
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <random>
#include <set>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t MS     = 1'000'000;
constexpr int64_t SECOND = 1000 * MS;

using Lines = std::vector<std::string>;

struct TestOutput : ConsumerOutput {
    // Everybody else is there and reads.
    std::set<std::string, std::less<>> gone;
    std::set<std::string, std::less<>> slow;
    // Reads, but does not get the next message.
    std::string leaving;
    Lines sent;
    std::string lastHeaders;

    Reader findReader (std::string_view subject) override {
        return gone.contains (subject) ? Reader::None :
        slow.contains (subject)        ? Reader::Slow :
                                         Reader::Ready;
    }
    // "<to>: <subject> <deliveries>.<sequence>.<delivery> <left>"
    bool deliver (std::string_view to, const StoredMessage& message, std::string_view reply) override {
        if (to == leaving) {
            gone.emplace (to);
            return false;
        }
        const auto tokens = splitTokens (reply);
        sent.push_back (fmt::format ("{}: {} {}.{}.{} {}", to, message.subject,
        tokens[4], tokens[5], tokens[6], tokens[8]));
        lastHeaders = message.headers;
        return true;
    }
    // Who listens to subjects, as "<subject>" or "<subject> <group>".
    std::set<std::string> listeners;
    std::string lastReply;
    json lastEvent;
    bool hasListener (std::string_view subject, std::string_view group) const override {
        return listeners.contains (
        group.empty () ? std::string (subject) : fmt::format ("{} {}", subject, group));
    }
    size_t maxPayload () const override {
        return 1000;
    }
    // "<to>: <first line>"
    void sendStatus (std::string_view to, std::string_view headers, std::string_view reply) override {
        lastReply       = reply;
        const auto line = headers.substr (0, headers.find ("\r\n"));
        sent.push_back (fmt::format ("{}: {}", to, line.empty () ? "" : line.substr (9)));
        lastHeaders = headers;
    }
    // "<kind> <sequence> <deliveries>"
    std::string account = "me";
    const std::string& accountName () const override {
        return account;
    }
    void sendEvent (std::string_view subject, const std::string&, json fields) override {
        const auto tokens = splitTokens (subject);
        lastEvent         = fields;
        sent.push_back (fmt::format ("{} {} {}", tokens[4],
        fields.value ("stream_seq", 0), fields.value ("deliveries", 0)));
    }
};

class Bench {
    public:
    StorageUsage account{};
    StorageUsage server{};
    Stream stream;
    TestOutput output;
    Consumers consumers;
    Timestamp now = 1000 * SECOND;

    explicit Bench (json changes = json::object ())
    : stream (config (std::move (changes)), account, server),
      consumers (stream, output, 1000 * SECOND) {
    }

    // As from a client: a number in C++ has a sign, one in a text does not.
    static ConsumerConfig read (const json& body) {
        return readConsumerConfig (json::parse (body.dump ()), true);
    }
    static StreamConfig config (const json& changes) {
        json body{ { "name", "S" }, { "storage", "memory" },
            { "subjects", { ">" } }, { "no_ack", true } };
        body.update (changes);
        StreamConfig result = readStreamConfig (body.dump (), true);
        validate (result, {}, 0);
        return result;
    }
    void publish (std::initializer_list<const char*> subjects) {
        for (const char* subject : subjects) {
            ASSERT_TRUE (stream.publish (subject, "", "x", now));
        }
    }
    json create (json changes = json::object (), const std::string& name = "c") {
        json body{ { "ack_policy", "explicit" }, { "durable_name", name } };
        body.update (changes);
        ConsumerRequest request{ .stream = "S", .config = read (body) };
        request.config.name = name;
        const json result =
        createConsumer (consumers, stream.config (), {}, request, now);
        output.sent.clear ();
        return result;
    }
    // Each returns what came of it.
    Lines pull (const std::string& body = "",
    const std::string& reply            = "r",
    const std::string& name             = "c") {
        consumers.pull (name, reply, body, now);
        return run ();
    }
    Lines acknowledge (uint64_t deliveries,
    uint64_t sequence,
    uint64_t delivery,
    const std::string& content = "",
    const std::string& reply   = "") {
        consumers.acknowledge ("c",
        fmt::format ("$JS.ACK.S.c.{}.{}.{}.5.0", deliveries, sequence, delivery),
        reply, content, now);
        return run ();
    }
    Lines run () {
        while (consumers.run (now) || consumers.settle (now)) {
        }
        consumers.settle (now);
        return std::exchange (output.sent, {});
    }
    // Wakes them exactly when they want to.
    Lines wait (int64_t time) {
        const Timestamp end = now + time;
        while (consumers.nextWake () <= end) {
            now = std::max (now, consumers.nextWake ());
            for (const auto& name : consumers.wake (now)) {
                consumers.remove (name);
            }
            while (consumers.run (now) || consumers.settle (now)) {
            }
            now++;
        }
        now = end;
        return run ();
    }
    json info (const std::string& name = "c") {
        return consumers.info (name, false, now);
    }
    // "<delivered> <floor> <unread> <waiting for a confirmation>", where the
    // first two are "<delivery>/<sequence>".
    std::string state (const std::string& name = "c") {
        const json i        = info (name);
        const auto position = [&i] (const char* key) {
            return fmt::format ("{}/{}", i[key]["consumer_seq"].get<uint64_t> (),
            i[key]["stream_seq"].get<uint64_t> ());
        };
        return fmt::format ("{} {} {} {}", position ("delivered"), position ("ack_floor"),
        i["num_pending"].get<int> (), i["num_ack_pending"].get<int> ());
    }
};

} // namespace

TEST (SubjectFilter, MatchesAnyOfItsSubjects) {
    EXPECT_TRUE (SubjectFilter ().matches ("a.b"));
    EXPECT_TRUE (SubjectFilter ({ "x", ">" }).isEverything ());
    const SubjectFilter names ({ "a", "b.c" });
    EXPECT_TRUE (names.isWithoutWildcards ());
    EXPECT_TRUE (names.matches ("b.c"));
    EXPECT_FALSE (names.matches ("b"));
    // Few and many patterns are not looked up in the same way.
    for (std::vector<std::string> subjects : { std::vector<std::string>{ "a.*", "c" },
         { "a.*", "c", "d.>", "e.*", "f.*", "g.*" } }) {
        const SubjectFilter filter (subjects);
        EXPECT_FALSE (filter.isWithoutWildcards ());
        EXPECT_TRUE (filter.matches ("a.b"));
        EXPECT_TRUE (filter.matches ("c"));
        EXPECT_FALSE (filter.matches ("a.b.c"));
    }
}

TEST (Consumer, SendsMessagesToThoseWhoAsk) {
    Bench b;
    b.create ();
    b.publish ({ "a", "b", "c" });
    EXPECT_EQ (b.run (), Lines{});
    EXPECT_EQ (b.state (), "0/0 0/0 3 0");
    EXPECT_EQ (b.pull (), (Lines{ "r: a 1.1.1 2" }));
    EXPECT_EQ (b.pull (R"({"batch":5})"), (Lines{ "r: b 1.2.2 1", "r: c 1.3.3 0" }));
    EXPECT_EQ (b.state (), "3/3 0/0 0 3");
    // Still waits for three.
    b.publish ({ "d" });
    EXPECT_EQ (b.run (), (Lines{ "r: d 1.4.4 0" }));
    EXPECT_EQ (b.info ()["num_waiting"], 1);
}

TEST (Consumer, ReadsRequests) {
    Bench b;
    b.create ({ { "max_batch", 10 }, { "max_expires", 2 * SECOND }, { "max_bytes", 1000 } });
    const std::pair<const char*, const char*> cases[]{
        { R"({"batch":11})", "409 Exceeded MaxRequestBatch of 10" },
        { "11", "409 Exceeded MaxRequestBatch of 10" },
        { R"({"expires":3000000000})", "409 Exceeded MaxRequestExpires of 2s" },
        { R"({"max_bytes":1001})", "409 Exceeded MaxRequestMaxBytes of 1000" },
        { R"({"idle_heartbeat":600000000,"expires":1000000000})",
        "400 Bad Request - heartbeat value too large" },
        { R"({"min_pending":1})", "400 Bad Request - Not a Overflow Priority consumer" },
        { R"({"min_ack_pending":1})", "400 Bad Request - Not a Overflow Priority consumer" },
        { R"({"id":"a"})", "400 Bad Request - Not a Pinned Client Priority consumer" },
        { R"({"priority":10})", "400 Bad Request - Priority must be between 0 and 9" },
        { R"({"no_wait":true})", "404 No Messages" },
        { R"({"expires":-1})", "408 Request Timeout" },
    };
    for (const auto& [request, status] : cases) {
        EXPECT_EQ (b.pull (request), Lines{ std::string ("r: ") + status }) << request;
    }
    EXPECT_TRUE (b.pull ("{x")[0].starts_with ("r: 400 Bad Request - "));
    // Nobody could get the answer.
    EXPECT_EQ (b.pull ("{x", ""), Lines{});
    EXPECT_EQ (b.info ()["num_waiting"], 0);
    // Anything else is a request for one message.
    b.publish ({ "a", "a", "a" });
    EXPECT_EQ (b.pull ("abc").size (), 1);
    EXPECT_EQ (b.pull (" 2 ").size (), 2);
    // Of an unknown consumer.
    EXPECT_EQ (b.pull ("", "r", "x"), Lines{});
}

TEST (Consumer, RequestsTakeTurns) {
    Bench b;
    b.create ();
    b.pull (R"({"batch":2})", "r1");
    b.pull (R"({"batch":2})", "r2");
    b.publish ({ "a", "a", "a", "a" });
    EXPECT_EQ (b.run (),
    (Lines{ "r1: a 1.1.1 3", "r2: a 1.2.2 2", "r1: a 1.3.3 1", "r2: a 1.4.4 0" }));
}

TEST (Consumer, RequestsEnd) {
    Bench b;
    b.create ({ { "max_waiting", 2 } });
    b.pull (R"({"batch":3,"expires":1000000000})", "r1");
    b.pull (R"({"batch":3,"expires":2000000000,"idle_heartbeat":900000000})", "r2");
    EXPECT_EQ (b.pull ("", "r3"), (Lines{ "r3: 409 Exceeded MaxWaiting" }));
    // This client knows how to wait.
    EXPECT_EQ (b.pull (R"({"idle_heartbeat":1,"expires":10})", "r3"), Lines{});
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), (Lines{ "r1: a 1.1.1 0" }));
    EXPECT_EQ (b.wait (SECOND),
    (Lines{ "r2: 100 Idle Heartbeat", "r1: 408 Request Timeout" }));
    EXPECT_NE (b.output.lastHeaders.find ("Nats-Pending-Messages: 2\r\n"), std::string::npos);
    EXPECT_EQ (b.wait (SECOND),
    (Lines{ "r2: 100 Idle Heartbeat", "r2: 408 Request Timeout" }));
    EXPECT_EQ (b.info ()["num_waiting"], 0);
}

TEST (Consumer, HeartbeatsSayHowFarItIs) {
    Bench b;
    b.create ();
    b.publish ({ "a", "a" });
    b.pull ("2");
    b.pull (R"({"expires":10000000000,"idle_heartbeat":1000000000})");
    EXPECT_EQ (b.wait (SECOND + MS), Lines{ "r: 100 Idle Heartbeat" });
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 2\r\nNats-Last-Stream: 2\r\n\r\n");
}

TEST (Consumer, RequestsWithoutWaitingEndWithTheMessages) {
    Bench b;
    b.create ();
    b.publish ({ "a", "a" });
    EXPECT_EQ (b.pull (R"({"batch":5,"no_wait":true})"),
    (Lines{ "r: a 1.1.1 1", "r: a 1.2.2 0", "r: 404 No Messages" }));
    // Waits for the first message at least.
    const char* both = R"({"batch":5,"no_wait":true,"expires":1000000000})";
    EXPECT_EQ (b.pull (both), Lines{});
    b.publish ({ "b" });
    EXPECT_EQ (b.run (), (Lines{ "r: b 1.3.3 0", "r: 404 No Messages" }));
    b.pull (both);
    EXPECT_EQ (b.wait (SECOND), Lines{ "r: 408 Request Timeout" });
    // Others have asked for more than there is already.
    b.create ({ { "max_ack_pending", 1 } }, "full");
    b.pull ("5", "r1", "full");
    EXPECT_EQ (b.pull (R"({"no_wait":true})", "r2", "full"),
    Lines{ "r2: 408 Requests Pending" });
}

TEST (Consumer, CountsBytes) {
    Bench b;
    b.create ();
    b.publish ({ "a", "a", "a" });
    // Even the first one does not fit.
    EXPECT_EQ (b.pull (R"({"batch":5,"max_bytes":10})"),
    Lines{ "r: 409 Message Size Exceeds MaxBytes" });
    const auto lines = b.pull (R"({"batch":5,"max_bytes":100})");
    ASSERT_EQ (lines.size (), 3);
    EXPECT_EQ (lines[2], "r: 409 Message Size Exceeds MaxBytes");
    EXPECT_NE (b.output.lastHeaders.find ("Nats-Pending-Messages: 3\r\n"), std::string::npos);
    EXPECT_EQ (b.pull (R"({"batch":1,"max_bytes":100})"),
    (Lines{ "r: a 1.3.3 0", "r: 409 Batch Completed" }));
}

TEST (Consumer, SkipsClientsThatAreGoneOrSlow) {
    Bench b;
    b.create ();
    b.pull ("5", "gone");
    b.pull ("5", "slow");
    b.pull ("1", "r");
    b.output.gone.insert ("gone");
    b.output.slow.insert ("slow");
    b.publish ({ "a", "b", "c" });
    EXPECT_EQ (b.run (), Lines{ "r: a 1.1.1 2" });
    EXPECT_EQ (b.info ()["num_waiting"], 1);
    // Tries again soon.
    EXPECT_LE (b.consumers.nextWake (), b.now + 2 * MS);
    EXPECT_EQ (b.wait (10 * MS), Lines{});
    b.output.slow.clear ();
    EXPECT_EQ (b.wait (10 * MS), (Lines{ "slow: b 1.2.2 1", "slow: c 1.3.3 0" }));
    // It looked as if it was there.
    b.output.leaving = "slow";
    b.publish ({ "d" });
    EXPECT_EQ (b.run (), Lines{});
    EXPECT_EQ (b.pull (), Lines{ "r: d 1.4.4 0" });
}

TEST (Consumer, FindsPlacesForNewRequests) {
    Bench b;
    b.create ({ { "max_waiting", 1 } });
    b.pull ("", "gone");
    b.output.gone.insert ("gone");
    EXPECT_EQ (b.pull ("", "r"), Lines{});
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), Lines{ "r: a 1.1.1 0" });
}

TEST (Consumer, StartsWhereItShould) {
    const auto first = [] (const json& config) {
        Bench b;
        b.publish ({ "a", "b", "a", "c" });
        b.now += SECOND;
        b.publish ({ "b", "a" });
        b.create (config);
        const auto left = b.info ()["num_pending"].get<int> ();
        const auto sent = b.pull (R"({"no_wait":true})");
        return fmt::format ("{} of {}", sent.at (0), left);
    };
    EXPECT_EQ (first (json::object ()), "r: a 1.1.1 5 of 6");
    EXPECT_EQ (first ({ { "deliver_policy", "last" } }), "r: a 1.6.1 0 of 1");
    EXPECT_EQ (first ({ { "deliver_policy", "last" }, { "filter_subject", "c" } }),
    "r: c 1.4.1 0 of 1");
    EXPECT_EQ (first ({ { "deliver_policy", "last" }, { "filter_subjects", { "c", "b" } } }),
    "r: b 1.5.1 0 of 1");
    EXPECT_EQ (first ({ { "deliver_policy", "new" } }), "r: 404 No Messages of 0");
    EXPECT_EQ (
    first ({ { "deliver_policy", "by_start_sequence" }, { "opt_start_seq", 4 } }),
    "r: c 1.4.1 2 of 3");
    EXPECT_EQ (first ({ { "deliver_policy", "by_start_time" },
               { "opt_start_time", "1970-01-01T00:16:40.5Z" } }),
    "r: b 1.5.1 1 of 2");
    EXPECT_EQ (first ({ { "deliver_policy", "by_start_time" },
               { "opt_start_time", "1970-01-01T00:00:00Z" }, { "filter_subject", "c" } }),
    "r: c 1.4.1 0 of 1");
    EXPECT_EQ (
    first ({ { "deliver_policy", "last_per_subject" }, { "filter_subject", ">" } }),
    "r: c 1.4.1 2 of 3");
}

TEST (Consumer, CanStartWithMessagesThatAreFarAway) {
    for (const char* filter : { "", "a" }) {
        Bench b;
        b.publish ({ "a" });
        b.create ({ { "deliver_policy", "by_start_sequence" },
        { "opt_start_seq", 4 }, { "filter_subject", filter } });
        EXPECT_EQ (b.state (), "0/3 0/3 0 0");
        EXPECT_EQ (b.pull (R"({"no_wait":true})"), Lines{ "r: 404 No Messages" });
        b.pull ("5");
        b.publish ({ "a", "a" });
        EXPECT_EQ (b.run (), Lines{});
        EXPECT_EQ (b.info ()["num_pending"], 0);
        b.publish ({ "a", "a" });
        EXPECT_EQ (b.run (), (Lines{ "r: a 1.4.1 1", "r: a 1.5.2 0" }));
    }
}

TEST (Consumer, SendsOnlyTheLastOfEachSubject) {
    Bench b;
    b.publish ({ "a.1", "a.2", "b", "a.1", "a.3", "a.2" });
    b.create ({ { "deliver_policy", "last_per_subject" }, { "filter_subject", "a.*" } });
    EXPECT_EQ (b.info ()["num_pending"], 3);
    EXPECT_EQ (b.pull (), Lines{ "r: a.1 1.4.1 2" });
    // New ones all come, and removed ones do not count any more.
    b.publish ({ "a.1", "a.1" });
    b.stream.remove (5, false);
    // Would not have been sent anyway.
    b.stream.remove (1, false);
    EXPECT_EQ (b.info ()["num_pending"], 3);
    EXPECT_EQ (b.pull ("9"),
    (Lines{ "r: a.2 1.6.2 2", "r: a.1 1.7.3 1", "r: a.1 1.8.4 0" }));
}

TEST (Consumer, ChangesTheFilterOfTheLastOfEachSubject) {
    Bench b;
    b.publish ({ "a.1", "a.2", "a.1" });
    json config{ { "deliver_policy", "last_per_subject" }, { "filter_subject", "a.*" } };
    b.create (config);
    config["filter_subject"] = "a.2";
    b.create (config);
    b.publish ({ "a.1", "a.2" });
    EXPECT_EQ (b.pull ("9").back (), "r: a.2 1.5.2 0");
}

TEST (Consumer, ConfirmsMessages) {
    Bench b;
    b.create ();
    b.publish ({ "a", "a", "a", "a" });
    b.pull ("3");
    EXPECT_EQ (b.acknowledge (1, 2, 2, "+ACK", "x"), Lines{ "x: " });
    EXPECT_EQ (b.state (), "3/3 0/0 1 2");
    EXPECT_EQ (b.acknowledge (1, 1, 1), Lines{});
    EXPECT_EQ (b.state (), "3/3 2/2 1 1");
    // Again, and something unknown.
    EXPECT_EQ (b.acknowledge (1, 1, 1, "", "x"), Lines{ "x: " });
    EXPECT_EQ (b.acknowledge (1, 3, 3, "foo", "x"), Lines{ "x: " });
    EXPECT_EQ (b.state (), "3/3 2/2 1 1");
    b.acknowledge (1, 3, 3);
    EXPECT_EQ (b.state (), "3/3 3/3 1 0");
    // Was never sent.
    EXPECT_EQ (b.acknowledge (1, 4, 4, "", "x"), Lines{});
    EXPECT_EQ (b.acknowledge (1, 0, 0, "", "x"), Lines{ "x: " });
    b.consumers.acknowledge ("c", "$JS.ACK.S.c.1.x.1.1.1", "x", "", b.now);
    b.consumers.acknowledge ("c", "$JS.ACK.S.c.1.1", "x", "", b.now);
    b.consumers.acknowledge ("no", "$JS.ACK.S.no.1.1.1.1.1", "x", "", b.now);
    EXPECT_EQ (b.run (), Lines{});
}

TEST (Consumer, ConfirmsAllUpToAMessage) {
    Bench b;
    b.create ({ { "ack_policy", "all" } });
    b.publish ({ "a", "a", "a", "a" });
    b.pull ("4");
    EXPECT_EQ (b.acknowledge (1, 3, 3, "", "x"), Lines{ "x: " });
    EXPECT_EQ (b.state (), "4/4 3/3 0 1");
    EXPECT_EQ (b.acknowledge (1, 2, 2, "", "x"), Lines{ "x: " });
    EXPECT_EQ (b.state (), "4/4 3/3 0 1");
    b.acknowledge (1, 4, 4);
    EXPECT_EQ (b.state (), "4/4 4/4 0 0");
}

TEST (Consumer, NeedsNoConfirmationWithoutThem) {
    Bench b;
    b.create ({ { "ack_policy", "none" } });
    b.publish ({ "a", "a" });
    b.pull ("1");
    EXPECT_EQ (b.state (), "1/1 1/1 1 0");
    EXPECT_EQ (b.acknowledge (1, 1, 1, "", "x"), Lines{});
}

TEST (Consumer, LimitsOpenMessages) {
    Bench b;
    b.create ({ { "max_ack_pending", 2 } });
    b.publish ({ "a", "a", "a" });
    EXPECT_EQ (b.pull ("5").size (), 2);
    EXPECT_EQ (b.acknowledge (1, 1, 1), Lines{ "r: a 1.3.3 0" });
}

TEST (Consumer, SendsMessagesAgain) {
    Bench b;
    b.create ({ { "ack_wait", SECOND } });
    b.publish ({ "a", "b" });
    b.pull ("9");
    EXPECT_EQ (b.wait (SECOND + 10 * MS), (Lines{ "r: a 2.1.3 0", "r: b 2.2.4 0" }));
    EXPECT_EQ (b.info ()["num_redelivered"], 2);
    // Somebody still works on it.
    b.wait (SECOND / 2);
    b.acknowledge (2, 1, 3, "+WPI");
    EXPECT_EQ (b.wait (SECOND * 6 / 10), Lines{ "r: b 3.2.5 0" });
    b.acknowledge (2, 1, 3);
    EXPECT_EQ (b.wait (SECOND / 10), Lines{});
    // The first confirmation is as good as the last one.
    b.acknowledge (1, 2, 2);
    EXPECT_EQ (b.state (), "5/2 5/2 0 0");
    EXPECT_EQ (b.info ()["num_redelivered"], 0);
    EXPECT_EQ (b.wait (10 * SECOND), Lines{});
}

TEST (Consumer, KeepsMessagesUntilSomebodyAsks) {
    Bench b;
    b.create ({ { "ack_wait", SECOND } });
    b.publish ({ "a", "b", "c" });
    b.pull ("2");
    b.wait (5 * SECOND);
    // Old ones come first, in their order.
    EXPECT_EQ (b.pull ("3"), (Lines{ "r: a 2.1.3 1", "r: b 2.2.4 1", "r: c 1.3.5 0" }));
}

TEST (Consumer, SendsRefusedMessagesAgain) {
    Bench b;
    b.create ();
    b.publish ({ "a", "b" });
    b.pull ("2");
    EXPECT_EQ (b.acknowledge (1, 2, 2, "-NAK", "x"), (Lines{ "MSG_NAKED 2 1", "x: " }));
    // Twice is the same as once.
    b.acknowledge (1, 2, 2, "-NAK");
    EXPECT_EQ (b.pull ("5"), Lines{ "r: b 2.2.3 0" });
    b.output.sent.clear ();
    b.acknowledge (1, 1, 1, R"(-NAK {"delay":2000000000})");
    EXPECT_EQ (b.wait (SECOND * 19 / 10), Lines{});
    EXPECT_EQ (b.wait (SECOND / 5), Lines{ "r: a 2.1.4 0" });
    b.acknowledge (2, 1, 4, "-NAK 1s");
    EXPECT_EQ (b.wait (SECOND * 11 / 10), Lines{ "r: a 3.1.5 0" });
    // At once, when the time makes no sense.
    EXPECT_EQ (b.acknowledge (3, 1, 5, "-NAK {x"),
    (Lines{ "MSG_NAKED 1 3", "r: a 4.1.6 0" }));
    // Not open.
    EXPECT_EQ (b.acknowledge (1, 7, 7, "-NAK", "x"), Lines{ "x: " });
    b.acknowledge (4, 1, 6, "-NAK 2000000h");
    EXPECT_EQ (b.wait (1000 * SECOND), (Lines{ "r: b 3.2.7 0" }));
}

TEST (Consumer, ForgetsMessagesForGood) {
    Bench b;
    b.create ();
    b.publish ({ "a" });
    b.pull ("2");
    EXPECT_EQ (b.acknowledge (1, 1, 1, "+TERM no use", "x"),
    (Lines{ "MSG_TERMINATED 1 1", "x: " }));
    EXPECT_EQ (b.state (), "1/1 1/1 0 0");
}

TEST (Consumer, ConfirmsAndAsksForMore) {
    Bench b;
    b.create ();
    b.publish ({ "a", "b", "c", "d" });
    b.pull ("1");
    EXPECT_EQ (b.acknowledge (1, 1, 1, "+NXT", "x"), Lines{ "x: b 1.2.2 2" });
    EXPECT_EQ (b.acknowledge (1, 2, 2, R"(+NXT {"batch":2})", "x"),
    (Lines{ "x: c 1.3.3 1", "x: d 1.4.4 0" }));
    EXPECT_EQ (b.state (), "4/4 2/2 0 2");
}

TEST (Consumer, GivesUpAtSomeTime) {
    Bench b;
    b.create ({ { "ack_wait", SECOND }, { "max_deliver", 2 } });
    b.publish ({ "a" });
    b.pull ("9");
    EXPECT_EQ (b.wait (SECOND * 11 / 10), Lines{ "r: a 2.1.2 0" });
    EXPECT_EQ (b.wait (SECOND * 11 / 10), Lines{ "MAX_DELIVERIES 1 2" });
    EXPECT_EQ (b.state (), "2/1 2/1 0 0");
    EXPECT_EQ (b.wait (10 * SECOND), Lines{});
    // After a refusal, as soon as somebody asks.
    b.publish ({ "b" });
    b.run ();
    b.wait (SECOND * 11 / 10);
    EXPECT_EQ (b.acknowledge (2, 2, 4, "-NAK"),
    (Lines{ "MSG_NAKED 2 2", "MAX_DELIVERIES 2 2" }));
}

TEST (Consumer, WaitsLongerEachTime) {
    Bench b;
    b.create ({ { "backoff", { SECOND, 3 * SECOND } } });
    b.publish ({ "a" });
    b.pull ("9");
    EXPECT_EQ (b.wait (SECOND * 11 / 10), Lines{ "r: a 2.1.2 0" });
    EXPECT_EQ (b.wait (SECOND * 28 / 10), Lines{});
    EXPECT_EQ (b.wait (SECOND * 3 / 10), Lines{ "r: a 3.1.3 0" });
    EXPECT_EQ (b.wait (SECOND * 28 / 10), Lines{});
}

TEST (Consumer, CanWaitForever) {
    Bench b;
    b.create ({ { "ack_wait", INT64_MAX } });
    b.publish ({ "a" });
    b.pull ("9");
    b.acknowledge (1, 1, 1, "-NAK 1s");
    EXPECT_EQ (b.wait (2 * SECOND), Lines{ "r: a 2.1.2 0" });
    EXPECT_EQ (b.wait (1000 * SECOND), Lines{});
}

TEST (Consumer, NoticesRemovedMessages) {
    Bench b;
    b.create ({ { "ack_wait", SECOND } });
    b.publish ({ "a", "b", "c", "d" });
    b.pull ("2");
    b.stream.remove (1, false);
    EXPECT_EQ (b.run (), Lines{ "MSG_TERMINATED 1 1" });
    b.stream.remove (3, false);
    EXPECT_EQ (b.state (), "2/2 1/1 1 1");
    b.pull ("2");
    // Sent again and removed at the same time.
    b.wait (SECOND - MS);
    b.stream.remove (2, false);
    b.wait (SECOND);
    // Sent again once more, as nobody has confirmed it.
    EXPECT_EQ (b.state (), "4/4 2/3 0 1");
    // Was given up before.
    b.create ({ { "ack_wait", SECOND }, { "max_deliver", 1 } }, "once");
    b.pull ("1", "r", "once");
    b.wait (SECOND * 2);
    b.stream.remove (4, false);
    EXPECT_EQ (b.info ("once")["num_redelivered"], 0);
}

TEST (Consumer, FollowsPurges) {
    const auto purged = [] (const json& config, const PurgeRequest& request) {
        Bench b;
        b.create (config);
        b.publish ({ "a.1", "b.1", "a.1", "b.1", "a.1", "b.1" });
        b.pull ("2");
        b.stream.purge (request);
        b.run ();
        return b.state ();
    };
    EXPECT_EQ (purged (json::object (), {}), "2/6 2/6 0 0");
    EXPECT_EQ (purged (json::object (), { .sequence = 2 }), "2/2 1/1 4 1");
    EXPECT_EQ (purged (json::object (), { .keep = 1 }), "2/5 2/5 1 0");
    EXPECT_EQ (purged (json::object (), { .filter = "a.*" }), "2/2 1/1 2 1");
    EXPECT_EQ (purged ({ { "filter_subject", "a.*" } }, { .filter = "a.*" }), "2/6 2/6 0 0");
    EXPECT_EQ (purged ({ { "filter_subject", "a.*" } }, { .filter = "b.*" }), "2/3 0/0 1 2");
    EXPECT_EQ (purged ({ { "filter_subjects", { "a.*", "b.*" } } }, { .filter = "b.*" }),
    "2/2 0/0 2 1");
    EXPECT_EQ (purged ({ { "filter_subject", "a.*" } }, { .filter = ">", .keep = 1 }),
    "2/5 2/5 0 0");

    Bench empty;
    empty.create ();
    empty.stream.purge ({});
    EXPECT_EQ (empty.state (), "0/0 0/0 0 0");
}

TEST (Consumer, SendsOnlyHeaders) {
    Bench b;
    b.create ({ { "headers_only", true } });
    b.publish ({ "a" });
    b.pull ();
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0\r\nNats-Msg-Size: 1\r\n\r\n");
    ASSERT_TRUE (b.stream.publish ("a", "NATS/1.0\r\nA: b\r\n\r\n", "data", b.now));
    b.pull ();
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0\r\nA: b\r\nNats-Msg-Size: 4\r\n\r\n");
}

TEST (Consumer, RepeatsTheOriginalSpeed) {
    Bench b;
    b.publish ({ "a" });
    b.now += SECOND;
    b.publish ({ "b", "c" });
    b.now += 5 * SECOND;
    b.create ({ { "replay_policy", "original" } });
    b.publish ({ "d" });
    EXPECT_EQ (b.pull ("9"), Lines{ "r: a 1.1.1 3" });
    EXPECT_EQ (b.wait (SECOND * 9 / 10), Lines{});
    // Those that came later do not have to wait.
    EXPECT_EQ (b.wait (SECOND / 5),
    (Lines{ "r: b 1.2.2 2", "r: c 1.3.3 1", "r: d 1.4.4 0" }));
}

TEST (Consumer, EndsWhenNobodyUsesIt) {
    Bench b;
    b.create ({ { "inactive_threshold", SECOND }, { "ack_wait", 3 * SECOND } });
    b.publish ({ "a" });
    // Not while somebody waits, or works on a message.
    b.pull ("2");
    EXPECT_EQ (b.wait (5 * SECOND).size (), 1);
    b.output.gone.insert ("r");
    b.wait (3 * SECOND);
    EXPECT_EQ (b.consumers.size (), 1);
    b.output.gone.clear ();
    EXPECT_EQ (b.wait (20 * SECOND), Lines{ "DELETED 0 0" });
    EXPECT_EQ (b.consumers.size (), 0);

    b.create ({ { "inactive_threshold", SECOND } });
    b.wait (SECOND * 9 / 10);
    // Starts to count again.
    b.create ({ { "inactive_threshold", 2 * SECOND } });
    b.wait (SECOND * 15 / 10);
    EXPECT_EQ (b.consumers.size (), 1);
    b.wait (SECOND);
    EXPECT_EQ (b.consumers.size (), 0);
}

TEST (Consumer, ChangesItsSettings) {
    Bench b;
    b.create ({ { "max_ack_pending", 1 }, { "filter_subject", "a" },
    { "ack_wait", 30 * SECOND } });
    b.publish ({ "a", "b", "a" });
    EXPECT_EQ (b.pull ("9"), Lines{ "r: a 1.1.1 1" });
    b.create ({ { "max_ack_pending", 5 }, { "filter_subject", ">" }, { "ack_wait", SECOND } });
    EXPECT_EQ (b.info ()["num_pending"], 2);
    EXPECT_EQ (b.run (), (Lines{ "r: b 1.2.2 1", "r: a 1.3.3 0" }));
    EXPECT_EQ (b.wait (SECOND * 12 / 10).size (), 3);
}

TEST (Consumer, TellsClientsWhenItIsDeleted) {
    Bench b;
    b.create ();
    b.create (json::object (), "d");
    b.pull ("9", "r1");
    b.pull ("9", "r2");
    EXPECT_TRUE (b.consumers.remove ("c"));
    EXPECT_FALSE (b.consumers.remove ("c"));
    EXPECT_EQ (b.run (),
    (Lines{ "DELETED 0 0", "r1: 409 Consumer Deleted", "r2: 409 Consumer Deleted" }));
    EXPECT_EQ (b.consumers.takeChanges (), (Lines{ "c", "d", "c" }));
    b.pull ("9", "r3", "d");
    b.consumers.removeAll ();
    EXPECT_EQ (b.run (), (Lines{ "DELETED 0 0", "r3: 409 Consumer Deleted" }));
    // Nobody listens to the event.
    b.create ();
    b.output.gone.insert ("$JS.EVENT.ADVISORY.CONSUMER.DELETED.S.c");
    b.consumers.removeAll ();
    EXPECT_EQ (b.run (), Lines{});
}

TEST (Consumers, TakeTurns) {
    Bench b;
    for (const char* name : { "c", "d" }) {
        b.create ({ { "ack_policy", "none" } }, name);
        b.consumers.pull (name, name, "1000", b.now);
    }
    for (int i = 0; i < 1000; i++) {
        b.publish ({ "a" });
    }
    b.run ();
    b.create ({ { "ack_policy", "none" } }, "e");
    b.create ({ { "ack_policy", "none" } }, "f");
    b.consumers.pull ("e", "e", "1000", b.now);
    b.consumers.pull ("f", "f", "1000", b.now);
    const auto lines = b.run ();
    ASSERT_EQ (lines.size (), 2000);
    // The second one does not wait for the end of the first one.
    const auto second = std::ranges::find_if (
    lines, [] (const auto& l) { return l.starts_with ("f"); });
    EXPECT_LT (second - lines.begin (), 200);
    EXPECT_EQ (b.state ("e"), "1000/1000 1000/1000 0 0");
}

TEST (Consumers, FindRareMessages) {
    Bench b;
    for (int i = 0; i < 40'000; i++) {
        ASSERT_TRUE (b.stream.publish (
        i % 20'000 == 5 ? "rare.a" : "many." + std::to_string (i % 9000), "",
        "", b.now));
    }
    b.create ({ { "filter_subjects", { "rare.*", "rare.a.b" } } });
    EXPECT_EQ (b.pull ("9"), (Lines{ "r: rare.a 1.6.1 1", "r: rare.a 1.20006.2 0" }));
    // The first match is far away, which takes several turns.
    b.create ({ { "filter_subjects", { "many.*", "none.*" } },
              { "deliver_policy", "by_start_sequence" }, { "opt_start_seq", 39'999 } },
    "d");
    EXPECT_EQ (b.pull ("1", "r", "d"), Lines{ "r: many.3998 1.39999.1 1" });
}

// Everything a consumer counts must be the same as when it is counted at the
// end, whatever happens on the way.
TEST (Consumers, CountLikeTheStream) {
    std::mt19937 random (7);
    const auto pick = [&random] (auto list) {
        return *(list.begin () + random () % list.size ());
    };
    const std::initializer_list<const char*> subjects{ "a", "a.b", "a.c", "b", "b.c" };
    for (int round = 0; round < 60; round++) {
        Bench b (round % 2 ? json{ { "max_msgs", 15 }, { "max_msgs_per_subject", 4 } } :
                             json::object ());
        const std::vector<std::vector<std::string>> filters{ {}, { "a.*" },
            { "a.*", "*.c" }, { "b" }, { ">" }, { "a", "b" },
            { "a.b", "a.c", "b", "b.*", "x.*", "y.*", "z.*" } };
        std::vector<const char*> policies;
        for (size_t i = 0; i < filters.size (); i++) {
            policies.push_back (random () % 2 && i > 0 ? "last_per_subject" : "all");
            b.create (
            { { "filter_subjects", filters[i] }, { "deliver_policy", policies[i] } },
            std::to_string (i));
        }
        std::vector<uint64_t> next (filters.size (), 0);
        for (int step = 0; step < 80; step++) {
            const auto last = b.stream.messages ().state ().lastSequence;
            const auto name = std::to_string (random () % filters.size ());
            switch (random () % 9) {
            case 0:
                b.stream.purge (
                { .filter = pick (std::initializer_list<const char*>{ "", "a.*", "b", "*.c" }),
                .keep = random () % 3 });
                break;
            case 1:
            case 2:
                if (const auto sequence = last - random () % (last + 1);
                    b.stream.messages ().contains (sequence)) {
                    b.stream.remove (sequence, false);
                }
                break;
            case 3: b.pull (R"({"no_wait":true,"batch":3})", "r", name); break;
            case 4:
                if (const size_t i = random () % filters.size (); i > 0) {
                    const auto& filter = filters[1 + random () % (filters.size () - 1)];
                    b.create ({ { "filter_subjects", filter },
                              { "deliver_policy", policies[i] } },
                    std::to_string (i));
                }
                break;
            default: b.publish ({ pick (subjects) });
            }
            // Often there are several changes at once.
            if (random () % 3 == 0) {
                b.run ();
            }
        }
        // What is left must be what it still sends.
        for (size_t i = 0; i < filters.size (); i++) {
            const auto name = std::to_string (i);
            const auto left = b.info (name)["num_pending"].get<size_t> ();
            const auto lines = b.pull (R"({"no_wait":true,"batch":1000})", "r", name);
            const auto sent = std::ranges::count_if (
            lines, [] (const auto& l) { return l.contains (" 1."); });
            EXPECT_EQ (left, sent) << round << " " << name;
            EXPECT_EQ (b.info (name)["num_pending"], 0);
        }
    }
}

TEST (ConsumerApi, ChecksTheSubjectOfARequest) {
    const auto check = [] (const json& body, const std::string& subject) {
        try {
            auto request = readConsumerRequest (body.dump (), true);
            checkSubject (request, splitTokens (subject));
            return request.config.name;
        } catch (const JetStreamError& error) {
            return std::to_string (error.code);
        }
    };
    const auto body = [] (const json& config) {
        return json{ { "stream_name", "S" }, { "config", config } };
    };
    EXPECT_EQ (check (body (json::object ()), "CREATE.S.a"), "a");
    EXPECT_EQ (check (body ({ { "name", "b" } }), "CREATE.S"), "b");
    EXPECT_EQ (check (body ({ { "durable_name", "a" } }), "DURABLE.CREATE.S.a"), "a");
    EXPECT_EQ (check (body ({ { "filter_subject", "x.*" } }), "CREATE.S.a.x.*"), "a");
    EXPECT_EQ (check (body (json::object ()), "CREATE.T.a"), "10056");
    EXPECT_EQ (check (body (json::object ()), "CREATE.S.a/b"), "10127");
    EXPECT_EQ (check (body (json::object ()), "DURABLE.CREATE.S.a"), "10018");
    EXPECT_EQ (check (body ({ { "durable_name", "b" } }), "CREATE.S.a"), "10017");
    EXPECT_EQ (check (body ({ { "durable_name", "b" } }), "CREATE.S"), "10020");
    EXPECT_EQ (check (body ({ { "filter_subject", "y" } }), "CREATE.S.a.x"), "10131");
    EXPECT_EQ (check (body ({ { "filter_subjects", { "x" } } }), "CREATE.S.a.x"), "10137");
    EXPECT_EQ (check (body ({ { "num_replicas", 3 } }), "CREATE.S.a"), "10074");
    EXPECT_EQ (check ({ { "action", "foo" } }, "CREATE.S.a"), "10025");
}

TEST (ConsumerApi, CreatesAndChanges) {
    Bench b (json{ { "max_consumers", 2 } });
    using Action = ConsumerRequest::Action;
    const auto create = [&b] (const std::string& name, Action action, const json& config) {
        try {
            ConsumerRequest request{ "S", Bench::read (config), action, false };
            request.config.name = name;
            return createConsumer (
            b.consumers, b.stream.config (), {}, request, b.now)["name"]
            .get<std::string> ();
        } catch (const JetStreamError& error) {
            return std::to_string (error.code);
        }
    };
    EXPECT_EQ (create ("a", Action::Update, json::object ()), "10149");
    EXPECT_EQ (create ("a", Action::Create, json::object ()), "a");
    EXPECT_EQ (b.run (), Lines{ "CREATED 0 0" });
    EXPECT_EQ (create ("a", Action::Create, json::object ()), "a");
    EXPECT_EQ (create ("a", Action::Create, { { "description", "x" } }), "10148");
    EXPECT_EQ (create ("a", Action::Update, { { "description", "x" } }), "a");
    EXPECT_EQ (create ("a", Action::CreateOrUpdate, { { "ack_policy", "all" } }), "10012");
    EXPECT_EQ (create ("", Action::CreateOrUpdate, json::object ()).size (), 8);
    EXPECT_EQ (create ("c", Action::CreateOrUpdate, json::object ()), "10026");
    EXPECT_EQ (b.stream.consumerCount, 2);

    EXPECT_EQ (consumerInfo (b.consumers, "a", b.now)["config"]["description"], "x");
    EXPECT_THROW (consumerInfo (b.consumers, "b", b.now), JetStreamError);
    EXPECT_EQ (listConsumers (b.consumers, true, 1, b.now)["consumers"].size (), 1);
    EXPECT_EQ (listConsumers (b.consumers, false, -5, b.now)["consumers"].size (), 2);
    EXPECT_EQ (listConsumers (b.consumers, true, 9, b.now)["offset"], 2);
    EXPECT_EQ (deleteConsumer (b.consumers, "a")["success"], true);
    EXPECT_THROW (deleteConsumer (b.consumers, "a"), JetStreamError);
}

TEST (ConsumerApi, NewLimitsOfTheStreamMustFit) {
    Bench b;
    b.create ({ { "max_ack_pending", 5 } });
    b.create ({ { "inactive_threshold", 5 } }, "d");
    const auto check = [&b] (const json& limits) {
        try {
            checkConsumerLimits (
            b.consumers, Bench::config ({ { "consumer_limits", limits } }));
            return std::string ();
        } catch (const JetStreamError& error) {
            return std::string (error.what ());
        }
    };
    EXPECT_EQ (check ({ { "max_ack_pending", 1000 } }), "");
    EXPECT_EQ (check ({ { "max_ack_pending", 5 } }), "change to limits violates consumers: d");
    EXPECT_EQ (check ({ { "max_ack_pending", 4 }, { "inactive_threshold", 4 } }),
    "change to limits violates consumers: c, d");
}

TEST (Consumers, CountManyMessagesThatEndTogether) {
    Bench b ({ { "max_age", SECOND } });
    b.create ();
    b.create ({ { "filter_subject", "a" } }, "a");
    b.publish ({ "a", "b", "a" });
    EXPECT_EQ (b.pull ("2").size (), 2u);
    for (int i = 0; i < 5000; i++) {
        b.publish ({ "a", "b" });
    }
    b.now += SECOND / 2;
    b.publish ({ "a", "b" });
    b.now += SECOND / 2;
    b.stream.expire (b.now);
    EXPECT_EQ (b.stream.messages ().state ().messages, 2u);
    EXPECT_EQ (b.info ()["num_pending"], 2);
    EXPECT_EQ (b.info ("a")["num_pending"], 1);
    // Those that were sent are gone as well.
    EXPECT_EQ (b.pull (R"({"no_wait":true})"),
    (Lines{ "MSG_TERMINATED 1 1", "MSG_TERMINATED 2 1", "r: a 1.10004.3 1" }));
    EXPECT_EQ (b.info ()["num_ack_pending"], 1);
}

TEST (Consumer, SendsOnlyWhatANewFilterMatches) {
    Bench b;
    const auto filter = [] (const char* subject) {
        return json{ { "deliver_policy", "last_per_subject" }, { "filter_subject", subject } };
    };
    b.publish ({ "a.1", "a.2", "a.1", "a.3", "a.2" });
    b.create (filter ("a.*"));
    b.create (filter ("a.2"));
    b.publish ({ "a.2", "a.1" });
    EXPECT_EQ (b.info ()["num_pending"], 2);
    EXPECT_EQ (b.pull (R"({"batch":9,"no_wait":true})"),
    (Lines{ "r: a.2 1.5.1 1", "r: a.2 1.6.2 0", "r: 404 No Messages" }));
}

TEST (Consumer, AcceptsAnyBatch) {
    Bench b;
    b.create ();
    b.publish ({ "a", "b", "c" });
    // One message, like in nats-server.
    for (const char* batch : { "{}", R"({"batch":0})", "-5" }) {
        EXPECT_EQ (b.pull (batch).size (), 1u) << batch;
    }
    b.publish ({ "a", "b", "c" });
    EXPECT_EQ (b.pull (R"({"batch":-9223372036854775808})").size (), 3u);
}

TEST (Consumer, FindsTheLastOfEachForANewFilter) {
    const auto filter = [] (const char* subject) {
        return json{ { "deliver_policy", "last_per_subject" }, { "filter_subject", subject } };
    };
    Bench b;
    b.publish ({ "b.1", "a.1", "b.2", "a.2", "b.1", "b.3" });
    b.create (filter ("a.*"));
    b.publish ({ "b.2" });
    // As if it had been like this from the start.
    b.create (filter ("b.*"));
    EXPECT_EQ (b.info ()["num_pending"], 4);
    EXPECT_EQ (b.pull ("2"), (Lines{ "r: b.2 1.3.1 3", "r: b.1 1.5.2 2" }));
    // What is before the current position does not come any more.
    b.create (filter ("*.*"));
    EXPECT_EQ (b.pull ("9"), (Lines{ "r: b.3 1.6.3 1", "r: b.2 1.7.4 0" }));
}

TEST (Consumer, ForgetsWhatAnyPurgeRemoves) {
    for (const char* filter : { "*.b", "a.b", "*.*" }) {
        Bench b;
        b.create ({ { "filter_subject", "a.*" }, { "max_ack_pending", 2 } });
        b.publish ({ "a.b", "a.b", "c", "a.c" });
        EXPECT_EQ (b.pull ("9").size (), 2u);
        b.stream.purge ({ .filter = filter, .sequence = 4 });
        // Otherwise it would have to wait until the time of the others is over.
        EXPECT_EQ (b.run (), Lines{ "r: a.c 1.4.3 0" }) << filter;
        EXPECT_EQ (b.info ()["num_ack_pending"], 1) << filter;
    }
}

TEST (Consumer, SendsAgainInTheOrderInWhichTheTimeWasOver) {
    Bench b;
    b.create ({ { "ack_wait", 10 * SECOND } });
    b.publish ({ "a", "b", "c", "d" });
    EXPECT_EQ (b.pull ("4").size (), 4u);
    b.acknowledge (1, 2, 2, R"(-NAK {"delay":3000000000})");
    b.acknowledge (1, 4, 4, R"(-NAK {"delay":1000000000})");
    // All of them are too late when it looks for the first time.
    b.now += 20 * SECOND;
    b.consumers.wake (b.now);
    EXPECT_EQ (b.pull ("4"),
    (Lines{ "r: d 2.4.5 0", "r: b 2.2.6 0", "r: a 2.1.7 0", "r: c 2.3.8 0" }));
}

TEST (Consumer, PurgesAfterANewFilterForgetOnlyWhatIsGone) {
    const auto check = [] (const char* purged, const char* ack) {
        Bench b;
        const json config{ { "ack_policy", ack }, { "max_ack_pending", 2 } };
        const auto filter = [&] (const char* subject) {
            json changes              = config;
            changes["filter_subject"] = subject;
            b.create (changes);
        };
        filter ("a.*");
        b.publish ({ "a.b", "a.c", "b", "c.d", "c.e" });
        EXPECT_EQ (b.pull ("2").size (), 2u);
        filter ("c.*");
        EXPECT_EQ (b.pull ("9"), Lines{});
        b.stream.purge ({ .filter = purged });
        Lines result = b.run ();
        result.push_back (b.state ());
        // Those that are left are sent again.
        for (const auto& line : b.wait (31 * SECOND)) {
            result.push_back (line);
        }
        return result;
    };
    for (const char* ack : { "explicit", "all" }) {
        // There is room for another one at once.
        EXPECT_EQ (check ("a.b", ack),
        (Lines{ "r: c.d 1.4.3 1", "3/4 1/1 1 2", "r: a.c 2.2.4 1", "r: c.d 2.4.5 1" }));
        EXPECT_EQ (check ("a.*", ack),
        (Lines{ "r: c.d 1.4.3 1", "r: c.e 1.5.4 0", "4/5 2/2 0 2",
        "r: c.d 2.4.5 0", "r: c.e 2.5.6 0" }));
        EXPECT_EQ (check ("", ack), (Lines{ "2/5 2/5 0 0" }));
        // These are not gone, although nothing is left for the new filter.
        EXPECT_EQ (check ("c.*", ack),
        (Lines{ "2/5 0/0 0 2", "r: a.b 2.1.3 0", "r: a.c 2.2.4 0" }));
        EXPECT_EQ (check ("b", ack),
        (Lines{ "2/2 0/0 2 2", "r: a.b 2.1.3 2", "r: a.c 2.2.4 2" }));
    }
}

TEST (Consumers, KnowWhichMessagesAreOpen) {
    std::mt19937 random (11);
    const auto pick = [&random] (std::initializer_list<const char*> list) {
        return *(list.begin () + random () % list.size ());
    };
    for (int round = 0; round < 300; round++) {
        Bench b;
        std::map<uint64_t, uint64_t> open;
        const auto note = [&open] (const Lines& lines) {
            for (const auto& line : lines) {
                // The last but one has the numbers.
                const size_t end   = line.rfind (' ');
                const size_t start = line.rfind (' ', end - 1) + 1;
                const auto words =
                splitTokens (std::string_view (line).substr (start, end - start));
                if (line.starts_with ("r: ") && words.size () == 3) {
                    open.emplace (std::stoull (std::string (words[1])),
                    std::stoull (std::string (words[2])));
                }
            }
        };
        b.create ({ { "filter_subject", "a.*" } });
        for (int step = 0; step < 60; step++) {
            switch (random () % 7) {
            case 0:
                b.stream.purge ({ .filter = pick ({ "", "a.*", "*.b", "c.*", "a.b", "c.c" }),
                .keep = random () % 3 });
                break;
            case 1:
                b.create (
                { { "filter_subject", pick ({ "a.*", "*.b", "c.*", ">", "c.c" }) } });
                break;
            case 2: note (b.pull (R"({"no_wait":true,"batch":2})")); break;
            case 3:
                if (!open.empty ()) {
                    const auto entry = std::next (open.begin (),
                    static_cast<int64_t> (random () % open.size ()));
                    b.acknowledge (1, entry->first, entry->second);
                    open.erase (entry);
                }
                break;
            default: b.publish ({ pick ({ "a.b", "a.c", "c.b", "c.c" }) });
            }
            b.run ();
            std::erase_if (open, [&b] (const auto& entry) {
                return !b.stream.messages ().contains (entry.first);
            });
            const json info = b.info ();
            ASSERT_EQ (info["num_ack_pending"], open.size ()) << round << " " << step;
            const auto floor = info["ack_floor"], sent = info["delivered"];
            ASSERT_LE (floor["stream_seq"], sent["stream_seq"]);
            ASSERT_LE (floor["consumer_seq"], sent["consumer_seq"]);
            if (!open.empty ()) {
                // Nothing open is below it.
                ASSERT_LT (floor["stream_seq"], open.begin ()->first)
                << round << " " << step;
                ASSERT_LT (floor["consumer_seq"], open.begin ()->second);
            }
        }
        // All of them are sent again.
        size_t again = 0;
        b.pull ("1000");
        for (const auto& line : b.wait (31 * SECOND)) {
            again += line.contains (" 2.") ? 1 : 0;
        }
        EXPECT_GE (again, open.size ()) << round;
    }
}

// Without being asked.

namespace {

// Those with ">" can not have any push consumers.
const json SUBJECTS{ { "subjects", { "a", "b", "c" } } };

json pushTo (const std::string& subject, json changes = json::object ()) {
    json result{ { "deliver_subject", subject } };
    result.update (changes);
    return result;
}

} // namespace

TEST (Consumer, CanBePaused) {
    Bench b;
    b.output.gone.clear ();
    b.publish ({ "a", "b", "c" });
    b.create ({ { "ack_wait", 2 * SECOND } });
    b.pull ();
    json answer = pauseConsumer (b.consumers, "c", b.now + 10 * SECOND, b.now);
    EXPECT_EQ (answer["paused"], true);
    EXPECT_EQ (answer["pause_until"], "1970-01-01T00:16:50Z");
    EXPECT_EQ (answer["pause_remaining"], 10 * SECOND);
    EXPECT_EQ (b.run (), (Lines{ "PAUSE 0 0" }));
    EXPECT_EQ (b.output.lastEvent["paused"], true);
    EXPECT_EQ (b.info ()["paused"], true);
    EXPECT_EQ (b.info ()["pause_remaining"], 10 * SECOND);
    EXPECT_EQ (b.info ()["config"]["metadata"]["_nats.req.level"], "1");
    // The same again is no news.
    pauseConsumer (b.consumers, "c", b.now + 10 * SECOND, b.now);
    EXPECT_EQ (b.pull (R"({"batch":2})"), Lines{});
    EXPECT_EQ (b.pull (R"({"no_wait":true})", "n"), (Lines{ "n: 404 No Messages" }));
    EXPECT_EQ (b.wait (9 * SECOND), Lines{});
    EXPECT_EQ (b.wait (2 * SECOND), (Lines{ "PAUSE 0 0", "r: a 2.1.2 2", "r: b 1.2.3 1" }));
    EXPECT_EQ (b.output.lastEvent["paused"], false);
    EXPECT_FALSE (b.info ().contains ("paused"));
    // It can also end earlier.
    pauseConsumer (b.consumers, "c", INT64_MAX, b.now);
    b.pull (R"({"batch":1})");
    answer = pauseConsumer (b.consumers, "c", std::nullopt, b.now);
    EXPECT_EQ (answer, (json{ { "paused", false }, { "pause_until", NO_TIME } }));
    EXPECT_EQ (b.run (), (Lines{ "PAUSE 0 0", "r: c 1.3.4 0" }));
    EXPECT_FALSE (b.info ()["config"].contains ("pause_until"));
    EXPECT_THROW (pauseConsumer (b.consumers, "x", {}, b.now), JetStreamError);
}

TEST (Consumer, CanStartPaused) {
    Bench b;
    b.publish ({ "a" });
    const json config{ { "pause_until", "1970-01-01T00:16:45Z" } };
    EXPECT_EQ (b.create (config)["paused"], true);
    EXPECT_EQ (b.output.lastEvent["pause_until"], "1970-01-01T00:16:45Z");
    // Only another request can change it.
    EXPECT_EQ (b.create ()["config"]["pause_until"], "1970-01-01T00:16:45Z");
    EXPECT_EQ (b.pull (), Lines{});
    EXPECT_EQ (b.wait (6 * SECOND), (Lines{ "PAUSE 0 0", "r: a 1.1.1 0" }));
}

TEST (Consumer, CanBeReset) {
    Bench b;
    b.publish ({ "a", "b", "a", "b" });
    b.create ();
    const auto reset = [&b] (const char* body = "", const char* name = "c") -> std::string {
        try {
            const json answer = resetConsumer (b.consumers, name, body, b.now);
            EXPECT_EQ (answer["name"], name);
            return std::to_string (answer["reset_seq"].get<uint64_t> ());
        } catch (const JetStreamError& error) {
            return error.what ();
        }
    };
    b.pull ("3");
    b.acknowledge (1, 1, 1);
    b.acknowledge (1, 3, 3);
    // Back to what is not confirmed.
    EXPECT_EQ (reset (), "2");
    EXPECT_EQ (b.state (), "0/1 0/1 3 0");
    EXPECT_EQ (b.pull ("3"), (Lines{ "r: b 1.2.1 2", "r: a 1.3.2 1", "r: b 1.4.3 0" }));
    EXPECT_EQ (reset (R"({"seq":1})"), "1");
    EXPECT_EQ (b.state (), "0/0 0/0 4 0");
    // Messages that are not there yet.
    EXPECT_EQ (reset (R"({"seq":6})"), "6");
    EXPECT_EQ (b.state (), "0/5 0/5 0 0");
    EXPECT_EQ (b.pull (), Lines{});
    b.publish ({ "a", "b" });
    EXPECT_EQ (b.run (), (Lines{ "r: b 1.6.1 0" }));
    EXPECT_TRUE (reset ("{x").starts_with ("invalid JSON"));
    EXPECT_EQ (reset (R"({"seq":6,"unknown":1})"), "6");
    EXPECT_EQ (reset (R"({"seq":18446744073709551615})"), "invalid reset: sequence is too high");

    b.create ({ { "deliver_policy", "by_start_sequence" }, { "opt_start_seq", 2 } }, "s");
    EXPECT_EQ (reset (R"({"seq":1})", "s"), "invalid reset: below start seq");
    EXPECT_EQ (reset (R"({"seq":3})", "s"), "3");
    b.create ({ { "deliver_policy", "by_start_time" },
              { "opt_start_time", "1970-01-01T00:20:00Z" } },
    "t");
    EXPECT_EQ (reset (R"({"seq":1})", "t"), "invalid reset: below start time");
    EXPECT_EQ (reset (R"({"seq":7})", "t"), "7");
    b.create ({ { "deliver_policy", "new" } }, "n");
    EXPECT_EQ (reset (R"({"seq":1})", "n"), "invalid reset: not allowed");
    EXPECT_EQ (reset ("", "n"), "7");
}

// Both look wrong, but are the same in nats-server.
TEST (Consumer, HasEmptyPinsAndRepeatsPauseEvents) {
    Bench b;
    b.publish ({ "a" });
    b.create ({ { "priority_policy", "pinned_client" }, { "priority_groups", { "g" } } });
    EXPECT_EQ (b.pull ("1"), (Lines{ "r: a 1.1.1 0" }));
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0\r\nNats-Pin-Id: \r\n\r\n");

    json paused{ { "pause_until", "2200-01-01T00:00:00Z" } };
    for (const int64_t wait : { 5, 5, 6 }) {
        paused["ack_wait"] = wait * SECOND;
        b.output.lastEvent = nullptr;
        b.create (paused, "p");
        EXPECT_EQ (b.output.lastEvent["paused"], true);
    }
}

// The same limit as without the header, like in nats-server.
TEST (Consumer, DoesNotCountPinsForMaxBytes) {
    Bench b;
    b.publish ({ "a" });
    b.create (json::object (), "x");
    b.create (
    { { "priority_policy", "pinned_client" }, { "priority_groups", { "g" } } }, "y");
    const auto smallest = [&b] (const std::string& name) {
        for (int size = 1; size < 1000; size++) {
            const json body{ { "batch", 1 }, { "max_bytes", size },
                { "no_wait", true }, { "group", "g" } };
            const Lines lines = b.pull (body.dump (), "r", name);
            if (std::ranges::contains (lines, "r: a 1.1.1 0")) {
                return size;
            }
        }
        return 0;
    };
    const int size = smallest ("x");
    EXPECT_GT (size, 0);
    EXPECT_EQ (smallest ("y"), size);
    EXPECT_NE (b.output.lastHeaders.find ("Nats-Pin-Id: "), std::string::npos);
}

TEST (Consumer, CanNotBeResetBehindTheLastPossibleMessage) {
    Bench b ({ { "first_seq", MAX_SEQUENCE } });
    b.publish ({ "a" });
    b.create ();
    // Still possible.
    EXPECT_EQ (resetConsumer (b.consumers, "c", "", b.now)["reset_seq"], MAX_SEQUENCE);
    b.pull ();
    b.acknowledge (1, MAX_SEQUENCE, 1);
    const std::string before = b.state ();
    EXPECT_THROW (resetConsumer (b.consumers, "c", "", b.now), JetStreamError);
    EXPECT_EQ (b.state (), before);
}

TEST (Consumer, SendsTheLastOfEachSubjectAgainAfterAReset) {
    Bench b;
    b.publish ({ "a", "b", "a", "c", "b" });
    b.create ({ { "deliver_policy", "last_per_subject" }, { "filter_subject", "*" } });
    EXPECT_EQ (b.pull ("2"), (Lines{ "r: a 1.3.1 2", "r: c 1.4.2 1" }));
    b.acknowledge (1, 3, 1);
    b.publish ({ "c" });
    resetConsumer (b.consumers, "c", "", b.now);
    EXPECT_EQ (b.state (), "0/3 0/3 2 0");
    // Those before stay out, also with another filter.
    b.create ({ { "deliver_policy", "last_per_subject" }, { "filter_subject", ">" } });
    EXPECT_EQ (b.pull ("5"), (Lines{ "r: b 1.5.1 1", "r: c 1.6.2 0" }));
    b.acknowledge (1, 6, 2);
    b.acknowledge (1, 5, 1);
    resetConsumer (b.consumers, "c", "", b.now);
    EXPECT_EQ (b.state (), "0/6 0/6 0 0");
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), (Lines{ "r: a 1.7.1 0" }));
}

namespace {

json withPolicy (const char* policy, json changes = json::object ()) {
    json result{ { "priority_policy", policy }, { "priority_groups", { "g" } } };
    result.update (changes);
    return result;
}

} // namespace

TEST (PriorityGroups, AreChecked) {
    Bench b;
    b.create (withPolicy ("prioritized"));
    const std::pair<const char*, const char*> cases[]{
        { "{}", "400 Bad Request - Priority Group missing" },
        { R"({"group":"x"})", "400 Bad Request - Invalid Priority Group" },
        { R"({"group":"g","min_pending":1})", "400 Bad Request - Not a Overflow Priority consumer" },
        { R"({"group":"g","id":"x"})", "400 Bad Request - Not a Pinned Client Priority consumer" },
        { R"({"group":"g","no_wait":true})", "404 No Messages" },
    };
    for (const auto& [request, status] : cases) {
        EXPECT_EQ (b.pull (request), Lines{ std::string ("r: ") + status }) << request;
    }
}

TEST (PriorityGroups, SendToTheLowestNumberFirst) {
    Bench b;
    b.create (withPolicy ("prioritized"));
    b.pull ("5", "none");
    b.pull (R"({"batch":2,"group":"g","priority":2})", "two");
    b.pull (R"({"batch":2,"group":"g","priority":1})", "one");
    b.pull (R"({"batch":2,"group":"g","priority":1})", "uno");
    b.output.slow = { "uno" };
    b.publish ({ "a", "a" });
    EXPECT_EQ (b.run (), (Lines{ "one: a 1.1.1 1", "one: a 1.2.2 0" }));
    b.output.slow.clear ();
    b.pull (R"({"batch":2,"group":"g","priority":1})", "one");
    b.publish ({ "a", "a", "a", "a", "a", "a", "a" });
    EXPECT_EQ (b.run (),
    (Lines{ "uno: a 1.3.3 6", "one: a 1.4.4 5", "uno: a 1.5.5 4",
    "one: a 1.6.6 3", "two: a 1.7.7 2", "two: a 1.8.8 1", "none: a 1.9.9 0" }));
}

TEST (PriorityGroups, SendOnlyWhenThereIsEnough) {
    Bench b;
    b.create (withPolicy ("overflow", { { "ack_wait", 5 * SECOND } }));
    b.publish ({ "a", "a" });
    // Nothing for this one, so it does not wait.
    EXPECT_EQ (b.pull (R"({"batch":1,"group":"g","min_pending":3,"no_wait":true})", "n"),
    (Lines{ "n: 404 No Messages" }));
    EXPECT_EQ (b.pull (R"({"batch":9,"group":"g","min_pending":3})", "p"), Lines{});
    EXPECT_EQ (b.pull (R"({"batch":9,"group":"g","min_ack_pending":2})", "a"), Lines{});
    b.publish ({ "a", "a" });
    EXPECT_EQ (b.run (),
    (Lines{ "p: a 1.1.1 3", "p: a 1.2.2 2", "a: a 1.3.3 1", "a: a 1.4.4 0" }));
    b.acknowledge (1, 1, 1);
    b.acknowledge (1, 2, 2);
    b.acknowledge (1, 3, 3);
    // One that is sent again counts too, but is still open.
    b.pull (R"({"group":"g","min_ack_pending":1})", "x");
    EXPECT_EQ (b.wait (6 * SECOND), (Lines{ "x: a 2.4.5 0" }));
}

TEST (PriorityGroups, StayWithOneClient) {
    Bench b;
    b.create (withPolicy ("pinned_client", { { "ack_policy", "none" } }));
    EXPECT_EQ (b.info ()["config"]["priority_timeout"], 120 * SECOND);
    EXPECT_EQ (b.info ()["priority_groups"],
    (json{ { { "group", "g" }, { "pinned_ts", NO_TIME } } }));
    b.pull (R"({"batch":3,"group":"g"})", "one");
    b.pull (R"({"batch":9,"group":"g"})", "two");
    b.publish ({ "a", "a" });
    EXPECT_EQ (b.run (), (Lines{ "one: a 1.1.1 1", "PINNED 0 0", "one: a 1.2.2 0" }));
    const std::string id = b.info ()["priority_groups"][0]["pinned_client_id"];
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0\r\nNats-Pin-Id: " + id + "\r\n\r\n");
    EXPECT_EQ (b.output.lastEvent["pinned_id"], id);
    EXPECT_EQ (b.output.lastEvent["account"], "me");
    EXPECT_EQ (b.pull (R"({"group":"g","id":"x"})"),
    (Lines{ "r: 423 Nats-Pin-Id mismatch" }));
    // Headers stay, and those without a group get nothing now.
    ASSERT_TRUE (b.stream.publish ("b", "NATS/1.0\r\nA: b\r\n\r\n", "x", b.now));
    EXPECT_EQ (b.pull ("1", "none"), (Lines{ "one: b 1.3.3 0" }));
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0\r\nA: b\r\nNats-Pin-Id: " + id + "\r\n\r\n");
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), Lines{});

    // Each request gives it more time.
    b.wait (100 * SECOND);
    const std::string again =
    json{ { "batch", 2 }, { "group", "g" }, { "id", id } }.dump ();
    EXPECT_EQ (b.pull (again, "one"), (Lines{ "one: a 1.4.4 0" }));
    EXPECT_EQ (b.wait (119 * SECOND), Lines{});
    EXPECT_EQ (b.wait (2 * SECOND), (Lines{ "UNPINNED 0 0" }));
    EXPECT_EQ (b.output.lastEvent["reason"], "timeout");
    // One without a group can have a message, but is never the pinned one. The
    // request with the old id ends.
    b.publish ({ "a", "a", "a" });
    EXPECT_EQ (b.run (),
    (Lines{ "none: a 1.5.5 2", "two: a 1.6.6 1", "PINNED 0 0",
    "one: 423 Nats-Wrong-Pin-Id", "two: a 1.7.7 0" }));
}

TEST (PriorityGroups, CanChangeTheirClient) {
    Bench b;
    b.create (withPolicy ("pinned_client", { { "headers_only", true } }));
    b.publish ({ "a" });
    EXPECT_EQ (b.pull (R"({"group":"g"})"), (Lines{ "r: a 1.1.1 0", "PINNED 0 0" }));
    EXPECT_NE (b.output.lastHeaders.find ("Nats-Msg-Size: 1\r\nNats-Pin-Id: "),
    std::string::npos);
    const auto unpin = [&b] (const char* name, const char* group) {
        try {
            unpinConsumer (b.consumers, name, group);
            return 0;
        } catch (const JetStreamError& error) {
            return error.code;
        }
    };
    EXPECT_EQ (unpin ("x", "g"), 10014);
    EXPECT_EQ (unpin ("c", "x"), 10160);
    b.pull (R"({"group":"g"})", "other");
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), Lines{});
    EXPECT_EQ (unpin ("c", "g"), 0);
    EXPECT_EQ (b.run (), (Lines{ "UNPINNED 0 0", "other: a 1.2.2 0", "PINNED 0 0" }));
    // A client that can not take the message does not become the pinned one.
    EXPECT_EQ (unpin ("c", "g"), 0);
    b.publish ({ "a" });
    EXPECT_EQ (b.pull (R"({"group":"g","max_bytes":1})", "small"),
    (Lines{ "UNPINNED 0 0", "small: 409 Message Size Exceeds MaxBytes" }));
    b.pull (R"({"group":"g"})", "third");
    // With another policy there is none.
    b.pull (R"({"group":"g","batch":9})", "low");
    b.pull ("9", "none");
    b.output.sent.clear ();
    b.create (withPolicy ("prioritized", { { "headers_only", true } }));
    EXPECT_FALSE (
    b.info ()["priority_groups"][0].contains ("pinned_client_id"));
    b.publish ({ "a", "a" });
    EXPECT_EQ (b.run (), (Lines{ "low: a 1.4.4 1", "low: a 1.5.5 0" }));
}

// A thread with a lot to do can see a request before it notices the time.
TEST (PriorityGroups, DoNotKeepAClientThatIsTooLate) {
    Bench b;
    b.create (withPolicy ("pinned_client", { { "priority_timeout", SECOND } }));
    b.publish ({ "a" });
    b.pull (R"({"group":"g"})");
    const std::string id = b.info ()["priority_groups"][0]["pinned_client_id"];
    const std::string again = json{ { "group", "g" }, { "id", id } }.dump ();
    // Just in time, so it has another second.
    b.now += SECOND - 1;
    EXPECT_EQ (b.pull (again), Lines{});
    b.now += SECOND;
    EXPECT_EQ (b.pull (again, "late"), (Lines{ "UNPINNED 0 0" }));
    EXPECT_EQ (b.output.lastEvent["reason"], "timeout");
    EXPECT_FALSE (
    b.info ()["priority_groups"][0].contains ("pinned_client_id"));
    // Only once.
    EXPECT_EQ (b.wait (5 * SECOND), Lines{});
    b.publish ({ "a" });
    EXPECT_EQ (b.run (),
    (Lines{ "r: 423 Nats-Wrong-Pin-Id", "late: 423 Nats-Wrong-Pin-Id" }));
    EXPECT_EQ (b.pull (R"({"group":"g"})", "new"),
    (Lines{ "new: a 1.2.2 0", "PINNED 0 0" }));
}

// Looks wrong, but is the same in nats-server.
TEST (PriorityGroups, LoseTheirClientWithAnyGroup) {
    Bench b;
    b.create (withPolicy ("pinned_client", { { "priority_groups", { "g", "h" } } }));
    b.publish ({ "a" });
    EXPECT_EQ (b.pull (R"({"group":"g"})"), (Lines{ "r: a 1.1.1 0", "PINNED 0 0" }));
    unpinConsumer (b.consumers, "c", "h");
    EXPECT_EQ (b.run (), (Lines{ "UNPINNED 0 0" }));
    EXPECT_EQ (b.output.lastEvent["group"], "h");
    EXPECT_FALSE (
    b.info ()["priority_groups"][0].contains ("pinned_client_id"));
    // Also without anybody, and with another policy.
    unpinConsumer (b.consumers, "c", "g");
    EXPECT_EQ (b.run (), (Lines{ "UNPINNED 0 0" }));
    b.create (withPolicy ("overflow"));
    unpinConsumer (b.consumers, "c", "g");
    EXPECT_EQ (b.run (), (Lines{ "UNPINNED 0 0" }));
}

// Otherwise all others would wait for somebody who has never got the id.
TEST (PriorityGroups, DoNotPinAClientThatHasJustGone) {
    Bench b;
    b.create (withPolicy ("pinned_client"));
    b.pull (R"({"group":"g"})", "gone");
    b.output.leaving = "gone";
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), Lines{});
    EXPECT_FALSE (
    b.info ()["priority_groups"][0].contains ("pinned_client_id"));
    EXPECT_EQ (b.wait (200 * SECOND), Lines{});
    // Another one takes its place at once.
    b.output.leaving = "gone too";
    EXPECT_EQ (b.pull (R"({"group":"g"})", "gone too"), Lines{});
    EXPECT_EQ (b.pull (R"({"group":"g","batch":2})", "next"),
    (Lines{ "next: a 1.1.1 0", "PINNED 0 0" }));
    const std::string id = b.info ()["priority_groups"][0]["pinned_client_id"];
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0\r\nNats-Pin-Id: " + id + "\r\n\r\n");
    EXPECT_EQ (b.output.lastEvent["pinned_id"], id);
    // Once it is pinned, it keeps its place until the time is over.
    b.pull (json{ { "group", "g" }, { "id", id } }.dump (), "later");
    b.output.leaving = "next";
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), (Lines{ "later: a 1.2.2 0" }));
    EXPECT_EQ (b.info ()["priority_groups"][0]["pinned_client_id"], id);
}

TEST (Consumer, TellsAboutSomeConfirmations) {
    Bench b;
    b.create ({ { "sample_freq", "100%" } });
    b.publish ({ "a", "a", "a" });
    b.pull ("3");
    b.now += SECOND;
    EXPECT_EQ (b.acknowledge (1, 1, 1), (Lines{ "ACK 1 1" }));
    EXPECT_EQ (b.output.lastEvent,
    (json{ { "stream", "S" }, { "consumer", "c" }, { "consumer_seq", 1 },
    { "stream_seq", 1 }, { "deliveries", 1 }, { "ack_time", SECOND } }));
    // Not again, and not for others.
    EXPECT_EQ (b.acknowledge (1, 1, 1), Lines{});
    EXPECT_EQ (b.acknowledge (1, 2, 2, "+TERM"), (Lines{ "MSG_TERMINATED 2 1" }));
    EXPECT_EQ (b.acknowledge (1, 3, 3, "+NXT"), (Lines{ "ACK 3 1" }));

    b.create ({ { "sample_freq", "50" }, { "max_ack_pending", -1 } });
    for (int i = 0; i < 1000; i++) {
        b.publish ({ "a" });
    }
    b.pull ("2000");
    size_t count = 0;
    for (uint64_t i = 4; i <= 1003; i++) {
        count += b.acknowledge (1, i, i).size ();
    }
    EXPECT_GT (count, 350);
    EXPECT_LT (count, 650);
}

TEST (PushConsumer, SendsOnlyHeartbeatsWhilePaused) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    b.create (pushTo ("d", { { "idle_heartbeat", SECOND } }));
    pauseConsumer (b.consumers, "c", b.now + 1500 * MS, b.now);
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), (Lines{ "PAUSE 0 0" }));
    EXPECT_EQ (b.wait (1200 * MS), (Lines{ "d: 100 Idle Heartbeat" }));
    EXPECT_EQ (b.wait (500 * MS), (Lines{ "PAUSE 0 0", "d: a 1.1.1 0" }));
}

TEST (PushConsumer, SendsOnlyWhileSomebodyListens) {
    Bench b (SUBJECTS);
    b.publish ({ "a", "b" });
    EXPECT_FALSE (b.create (pushTo ("d")).contains ("push_bound"));
    EXPECT_EQ (b.run (), Lines{});
    b.output.listeners = { "d g" };
    b.consumers.checkListener ("c", b.now);
    EXPECT_EQ (b.run (), Lines{});
    b.output.listeners = { "d" };
    b.consumers.checkListener ("c", b.now);
    b.consumers.checkListener ("nobody", b.now);
    EXPECT_EQ (b.run (), (Lines{ "d: a 1.1.1 1", "d: b 1.2.2 0" }));
    EXPECT_EQ (b.info ()["push_bound"], true);
    b.publish ({ "c" });
    EXPECT_EQ (b.run (), (Lines{ "d: c 1.3.3 0" }));
    b.output.listeners.clear ();
    b.consumers.checkListener ("c", b.now);
    b.publish ({ "a" });
    EXPECT_EQ (b.run (), Lines{});
    EXPECT_EQ (b.state (), "3/3 0/0 1 3");
    // Nobody can ask it for messages.
    EXPECT_EQ (b.pull (), (Lines{ "r: 409 Consumer is push based" }));
}

TEST (PushConsumer, SendsToAGroup) {
    Bench b (SUBJECTS);
    b.publish ({ "a" });
    b.output.listeners = { "d" };
    b.create (pushTo ("d", { { "deliver_group", "g" } }));
    EXPECT_EQ (b.run (), Lines{});
    b.output.listeners = { "d g" };
    b.consumers.checkListener ("c", b.now);
    EXPECT_EQ (b.run (), (Lines{ "d: a 1.1.1 0" }));
}

TEST (PushConsumer, LosesNothingWhenMessagesCanNotBeDelivered) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    b.create (pushTo ("d"));
    b.publish ({ "a" });
    b.output.slow = { "d" };
    EXPECT_EQ (b.run (), Lines{});
    b.output.slow.clear ();
    EXPECT_EQ (b.wait (5 * MS), (Lines{ "d: a 1.1.1 0" }));
    b.output.leaving = "d";
    b.publish ({ "b" });
    EXPECT_EQ (b.run (), Lines{});
    b.output.leaving.clear ();
    b.output.gone.clear ();
    EXPECT_EQ (b.wait (200 * MS), (Lines{ "d: b 1.2.2 0" }));
}

TEST (PushConsumer, SendsAgainToAnotherSubject) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d", "e" };
    b.publish ({ "a", "b" });
    b.create (pushTo ("d"));
    b.run ();
    // Somebody still reads there.
    EXPECT_THROW (b.create (pushTo ("e")), JetStreamError);
    b.output.gone = { "d" };
    b.create (pushTo ("e"));
    EXPECT_EQ (b.run (), (Lines{ "e: a 2.1.3 0", "e: b 2.2.4 0" }));
    // It stays what it is.
    EXPECT_THROW (b.create (), JetStreamError);
    EXPECT_THROW (b.create (pushTo ("e", { { "idle_heartbeat", SECOND } })), JetStreamError);
}

TEST (PushConsumer, SendsAgainToAnotherGroup) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d g", "d h" };
    b.publish ({ "a", "b" });
    const auto with = [] (const char* group) {
        return pushTo ("d",
        { { "deliver_group", group }, { "ack_policy", "flow_control" },
        { "max_ack_pending", 2 } });
    };
    b.create (with ("g"));
    EXPECT_EQ (b.run (),
    (Lines{ "d: a 1.1.1 1", "d: b 1.2.2 0", "d: 100 FlowControl Request" }));
    const std::string old = b.output.lastReply;
    b.create (with ("h"));
    // The new one gets its own request.
    EXPECT_EQ (b.run (),
    (Lines{ "d: a 2.1.3 0", "d: 100 FlowControl Request", "d: b 2.2.4 0" }));
    EXPECT_NE (b.output.lastReply, old);
    b.consumers.answerFlowControl ("c", old,
    "NATS/1.0\r\nNats-Last-Consumer: 2\r\nNats-Last-Stream: 2\r\n\r\n", b.now);
    EXPECT_EQ (b.state (), "4/2 0/0 0 2");
}

TEST (PushConsumer, CountsWhatClientsReceive) {
    const std::string subject (4000, 'a');
    Bench b ({ { "subjects", { subject } } });
    b.output.listeners = { "d" };
    for (int i = 0; i < 1000; i++) {
        ASSERT_TRUE (b.stream.publish (subject, "", "x", b.now));
    }
    b.create (pushTo ("d",
    { { "flow_control", true }, { "idle_heartbeat", SECOND }, { "ack_policy", "none" } }));
    // 2 MB, and the request.
    const size_t count = b.run ().size ();
    EXPECT_GT (count, 500);
    EXPECT_LT (count, 540);
}

TEST (PushConsumer, SendsHeartbeats) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    b.create (pushTo ("d", { { "idle_heartbeat", SECOND } }));
    EXPECT_EQ (b.wait (2500 * MS), (Lines (2, "d: 100 Idle Heartbeat")));
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 0\r\nNats-Last-Stream: 0\r\n\r\n");
    // Not needed right after a message.
    b.publish ({ "a" });
    EXPECT_EQ (b.run ().size (), 1);
    EXPECT_EQ (b.wait (900 * MS), Lines{});
    EXPECT_EQ (b.wait (200 * MS), (Lines{ "d: 100 Idle Heartbeat" }));
    EXPECT_EQ (b.output.lastHeaders, "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 1\r\nNats-Last-Stream: 1\r\n\r\n");
    b.output.listeners.clear ();
    b.consumers.checkListener ("c", b.now);
    EXPECT_EQ (b.wait (3 * SECOND), Lines{});
}

TEST (PushConsumer, WaitsForFlowControl) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    const std::string large (100'000, 'x');
    for (int i = 0; i < 100; i++) {
        ASSERT_TRUE (b.stream.publish ("a", "", large, b.now));
    }
    b.create (pushTo ("d",
    { { "flow_control", true }, { "idle_heartbeat", SECOND }, { "ack_policy", "none" } }));
    // Asks after 1 MB, and goes on until there are 2.
    Lines sent = b.run ();
    EXPECT_EQ (std::ranges::find (sent, "d: 100 FlowControl Request") - sent.begin (), 11);
    EXPECT_EQ (sent.size (), 22);
    const std::string request = b.output.lastReply;
    EXPECT_TRUE (request.starts_with ("$JS.FC.S.c.")) << request;
    // Somebody could have missed it.
    EXPECT_EQ (b.wait (1100 * MS), (Lines{ "d: 100 Idle Heartbeat" }));
    EXPECT_TRUE (b.output.lastHeaders.contains ("Nats-Consumer-Stalled: " + request + "\r\n"))
    << b.output.lastHeaders;
    b.consumers.answerFlowControl ("c", "$JS.FC.S.c.other", "", b.now);
    b.consumers.answerFlowControl ("nobody", request, "", b.now);
    EXPECT_EQ (b.run (), Lines{});
    b.consumers.answerFlowControl ("c", request, "", b.now);
    // Now twice as much.
    sent = b.run ();
    EXPECT_GT (sent.size (), 30);
    EXPECT_NE (b.output.lastReply, request);
    // Each counts only once.
    b.consumers.answerFlowControl ("c", request, "", b.now);
    EXPECT_EQ (b.run (), Lines{});
    b.consumers.answerFlowControl ("c", b.output.lastReply, "", b.now);
    b.run ();
    EXPECT_EQ (b.state (), "100/100 100/100 0 0");
}

TEST (PushConsumer, ConfirmsWithFlowControl) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    b.publish ({ "a", "a", "a", "a", "a" });
    b.create (pushTo ("d",
    { { "ack_policy", "flow_control" }, { "max_ack_pending", 3 },
    { "idle_heartbeat", 5 * SECOND } }));
    EXPECT_EQ (b.run (),
    (Lines{ "d: a 1.1.1 4", "d: a 1.2.2 3", "d: a 1.3.3 2", "d: 100 FlowControl Request" }));
    // The usual way does nothing.
    b.acknowledge (1, 1, 1);
    EXPECT_EQ (b.state (), "3/3 0/0 2 3");
    b.consumers.answerFlowControl ("c", b.output.lastReply,
    "NATS/1.0\r\nNats-Last-Consumer: 2\r\nNats-Last-Stream: 2\r\n\r\n", b.now);
    EXPECT_EQ (b.run (),
    (Lines{ "d: a 1.4.4 1", "d: a 1.5.5 0", "d: 100 FlowControl Request" }));
    EXPECT_EQ (b.state (), "5/5 2/2 0 3");
    b.consumers.answerFlowControl ("c", b.output.lastReply,
    "NATS/1.0\r\nNats-Last-Consumer: 4\r\nNats-Last-Stream: 4\r\n\r\n", b.now);
    // Asks for the last one as well, although nothing comes after it.
    EXPECT_EQ (b.wait (1100 * MS), (Lines{ "d: 100 FlowControl Request" }));
    // An answer without numbers confirms nothing.
    b.consumers.answerFlowControl ("c", b.output.lastReply, "", b.now);
    EXPECT_EQ (b.state (), "5/5 4/4 0 1");
    EXPECT_EQ (b.wait (5100 * MS),
    (Lines{ "d: 100 Idle Heartbeat", "d: 100 FlowControl Request" }));
    b.consumers.answerFlowControl ("c", b.output.lastReply,
    "NATS/1.0\r\nNats-Last-Consumer: 5\r\nNats-Last-Stream: 5\r\n\r\n", b.now);
    EXPECT_EQ (b.state (), "5/5 5/5 0 0");
}

TEST (PushConsumer, KeepsTheRateLimit) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    for (int i = 0; i < 20; i++) {
        ASSERT_TRUE (b.stream.publish ("a", "", std::string (420, 'x'), b.now));
    }
    // 1000 bytes in a second, and as many at once.
    b.create (pushTo ("d", { { "rate_limit_bps", 8000 }, { "ack_policy", "none" } }));
    const size_t first = b.run ().size ();
    EXPECT_EQ (first, 2);
    const size_t second = b.wait (10 * SECOND).size ();
    EXPECT_GE (second, 19 - first);
    EXPECT_LE (second, 21 - first);
    // Without the limit, the rest comes at once.
    for (int i = 0; i < 20; i++) {
        ASSERT_TRUE (b.stream.publish ("a", "", std::string (420, 'x'), b.now));
    }
    EXPECT_LE (b.run ().size (), 3);
    b.create (pushTo ("d", { { "ack_policy", "none" } }));
    EXPECT_GE (b.run ().size (), 17);
}

TEST (PushConsumer, EndsWhenNobodyListens) {
    Bench b (SUBJECTS);
    b.output.listeners = { "d" };
    b.publish ({ "a" });
    b.create (pushTo ("d", { { "inactive_threshold", SECOND }, { "durable_name", "c" } }));
    b.wait (5 * SECOND);
    EXPECT_NE (b.consumers.find ("c"), nullptr);
    b.output.listeners.clear ();
    b.consumers.checkListener ("c", b.now);
    b.wait (900 * MS);
    EXPECT_NE (b.consumers.find ("c"), nullptr);
    // Nobody has told it yet, but it looks again.
    b.output.listeners = { "d" };
    b.wait (900 * MS);
    EXPECT_NE (b.consumers.find ("c"), nullptr);
    b.output.listeners.clear ();
    b.consumers.checkListener ("c", b.now);
    // An open message does not matter.
    b.wait (1200 * MS);
    EXPECT_EQ (b.consumers.find ("c"), nullptr);
}
