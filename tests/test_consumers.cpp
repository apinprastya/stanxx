#include "consumer_api.h"
#include "consumers.h"
#include "file_size_limit.h"
#include "power_failure.h"
#include "stream.h"
#include "temporary_directory.h"
#include <deque>
#include <fmt/format.h>
#include <fstream>
#include <gtest/gtest.h>
#include <map>
#include <random>
#include <set>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

using Lines   = std::vector<std::string>;
using Numbers = std::vector<uint64_t>;

struct TestOutput : ConsumerOutput {
    Lines sent;
    // Of the messages.
    std::vector<std::string> replies;

    bool isListening{};

    Reader findReader (std::string_view) override {
        return Reader::Ready;
    }
    bool hasListener (std::string_view, std::string_view) const override {
        return isListening;
    }
    size_t maxPayload () const override {
        return 1000;
    }
    // "<deliveries>.<sequence>.<delivery>"
    bool deliver (std::string_view, const StoredMessage&, std::string_view reply) override {
        const auto tokens = splitTokens (reply);
        sent.push_back (fmt::format ("{}.{}.{}", tokens[4], tokens[5], tokens[6]));
        replies.emplace_back (reply);
        return true;
    }
    // "<to>: <first line>"
    void sendStatus (std::string_view to, std::string_view headers, std::string_view) override {
        sent.push_back (
        fmt::format ("{}: {}", to, headers.substr (0, headers.find ("\r\n"))));
    }
    void sendEvent (std::string_view, const std::string&, json) override {
    }
    std::string account;
    const std::string& accountName () const override {
        return account;
    }
};

// A stream in files with its consumers, which can start again.
struct Bench {
    TemporaryDirectory directory;
    StorageUsage account{};
    StorageUsage server{};
    // Work waits here when it should.
    std::deque<std::function<void ()>> waiting;
    bool isDelayed = false;
    const Stream::Files files;
    std::unique_ptr<Stream> stream;
    TestOutput output;
    std::unique_ptr<Consumers> consumers;
    Timestamp now = 1000 * SECOND;

    explicit Bench (json changes = json::object (), bool syncAlways = false)
    : files{ directory.path / "account" / "S", syncAlways,
          [this] (std::function<void ()> work) {
              if (isDelayed) {
                  waiting.push_back (std::move (work));
              } else {
                  work ();
              }
          } } {
        stream = std::make_unique<Stream> (
        config (std::move (changes)), account, server, files);
        consumers = std::make_unique<Consumers> (*stream, output, now);
    }
    static StreamConfig config (const json& changes) {
        json body{ { "name", "S" }, { "storage", "file" },
            { "subjects", { ">" } }, { "no_ack", true } };
        body.update (changes);
        StreamConfig result = readStreamConfig (body.dump (), true);
        validate (result, {}, 0);
        return result;
    }
    void update (const json& changes) {
        stream->configure (config (changes), now);
        consumers->updateRetention ();
        run ();
    }
    void publish (std::initializer_list<const char*> subjects) {
        for (const char* subject : subjects) {
            ASSERT_TRUE (stream->publish (subject, "", "x", now));
        }
        ASSERT_FALSE (stream->flush ());
        run ();
    }
    // Returns 0, or the code of the error.
    int create (const std::string& name, const json& changes = json::object ()) {
        json body{ { "ack_policy", "explicit" }, { "durable_name", name } };
        body.update (changes);
        ConsumerRequest request{ .stream = "S",
            .config = readConsumerConfig (json::parse (body.dump ()), true) };
        request.config.name = name;
        try {
            createConsumer (*consumers, stream->config (), {}, request, now);
            run ();
            return 0;
        } catch (const JetStreamError& error) {
            return error.code;
        }
    }
    Lines run () {
        while (consumers->run (now) || consumers->settle (now)) {
        }
        output.sent.clear ();
        return {};
    }
    // Returns what was sent.
    Lines pull (const std::string& name, int count = 1) {
        consumers->pull (name, "r", std::to_string (count), now);
        return finish ();
    }
    Lines finish () {
        while (consumers->run (now) || consumers->settle (now)) {
        }
        return std::exchange (output.sent, {});
    }
    Lines acknowledge (const std::string& name,
    uint64_t sequence,
    const std::string& content = "",
    const std::string& reply   = "a") {
        consumers->acknowledge (name,
        fmt::format ("$JS.ACK.S.{}.1.{}.{}.5.0", name, sequence, sequence),
        reply, content, now);
        return finish ();
    }
    Lines wait (int64_t time) {
        const Timestamp end = now + time;
        while (consumers->nextWake () <= end) {
            now = std::max (now, consumers->nextWake ());
            consumers->removeInactive (consumers->wake (now));
            while (consumers->run (now) || consumers->settle (now)) {
            }
            now++;
        }
        now = end;
        return finish ();
    }
    void restart () {
        consumers.reset ();
        stream.reset ();
        stream    = Stream::load (account, server, files, now);
        consumers = std::make_unique<Consumers> (*stream, output, now);
        run ();
    }
    void finishWork () {
        for (; !waiting.empty (); waiting.pop_front ()) {
            waiting.front () ();
        }
    }
    std::vector<std::filesystem::path> allFiles () const {
        std::vector<std::filesystem::path> result;
        for (const auto& entry : std::filesystem::directory_iterator (files.directory)) {
            result.push_back (entry.path ());
        }
        return result;
    }
    // Goes on with what is safe on the disk. With `isKilled`, with everything.
    void crash (bool isKilled) {
        const TemporaryDirectory copy;
        if (!isKilled) {
            WatchedDisk::copy (allFiles (), copy.path);
        }
        consumers.reset ();
        stream.reset ();
        waiting.clear ();
        if (!isKilled) {
            for (const auto& path : allFiles ()) {
                std::filesystem::remove (path);
            }
            for (const auto& entry : std::filesystem::directory_iterator (copy.path)) {
                const auto path = files.directory / entry.path ().filename ();
                std::filesystem::copy (entry.path (), path);
                EXPECT_TRUE (File (path, File::Mode::Write).sync ());
            }
        }
        stream    = Stream::load (account, server, files, now);
        consumers = std::make_unique<Consumers> (*stream, output, now);
        run ();
    }
    // Whether a consumer still has to send it or waits for its confirmation.
    bool isNeeded (uint64_t sequence) const {
        const auto subject = *stream->messages ().findSubject (sequence);
        return std::ranges::any_of (consumers->save (), [&] (const SavedConsumer& consumer) {
            return consumer.state.pending.contains (sequence) ||
            (sequence >= consumer.state.next &&
            (consumer.config.filter.empty () || consumer.config.filter == subject));
        });
    }
    // Whether a consumer had it, as far as that is known.
    bool wasSent (uint64_t sequence) const {
        const auto subject = *stream->messages ().findSubject (sequence);
        return std::ranges::any_of (consumers->save (), [&] (const SavedConsumer& consumer) {
            return sequence < consumer.state.next && sequence >= consumer.state.filterStart &&
            (consumer.config.filter.empty () || consumer.config.filter == subject);
        });
    }
    // The numbers of all messages.
    Numbers left () const {
        Numbers result;
        stream->messages ().visitSubjects (0, [&result] (uint64_t sequence, std::string_view) {
            result.push_back (sequence);
            return true;
        });
        return result;
    }
    // "<delivered> <floor> <unread> <open> <sent again>"
    std::string state (const std::string& name) {
        const json i        = consumers->info (name, false, now);
        const auto position = [&i] (const char* key) {
            return fmt::format ("{}/{}", i[key]["consumer_seq"].get<uint64_t> (),
            i[key]["stream_seq"].get<uint64_t> ());
        };
        return fmt::format ("{} {} {} {} {}", position ("delivered"),
        position ("ack_floor"), i["num_pending"].get<int> (),
        i["num_ack_pending"].get<int> (), i["num_redelivered"].get<int> ());
    }
    std::vector<std::filesystem::path> logs () const {
        std::vector<std::filesystem::path> result;
        for (const auto& entry : std::filesystem::directory_iterator (files.directory)) {
            if (entry.path ().extension () == ".consumers") {
                result.push_back (entry.path ());
            }
        }
        return result;
    }
};

} // namespace

TEST (ConsumersInFiles, AreThereAfterARestart) {
    Bench bench;
    bench.publish ({ "a", "b", "a", "a", "b", "a" });
    EXPECT_TRUE (bench.logs ().empty ());
    bench.create ("c", { { "ack_wait", 10 * SECOND }, { "description", "x" } });
    bench.create ("filtered", { { "filter_subject", "b" } });
    bench.create ("none", { { "ack_policy", "none" } });
    bench.create ("memory", { { "mem_storage", true } });
    bench.create ("last",
    { { "deliver_policy", "last_per_subject" }, { "filter_subject", ">" } });
    EXPECT_EQ (bench.pull ("c", 4).size (), 4);
    bench.pull ("filtered");
    bench.pull ("none", 2);
    EXPECT_EQ (bench.pull ("last"), (Lines{ "1.5.1" }));
    EXPECT_EQ (bench.acknowledge ("c", 1), (Lines{ "a: " }));
    EXPECT_EQ (bench.acknowledge ("c", 3), (Lines{ "a: " }));
    const std::string c = bench.state ("c"), filtered = bench.state ("filtered"),
                      none = bench.state ("none");
    const json before      = bench.consumers->info ("c", false, bench.now);
    EXPECT_EQ (c, "4/4 1/1 2 2 0");

    bench.now += SECOND;
    bench.restart ();
    EXPECT_EQ (bench.consumers->size (), 4);
    EXPECT_EQ (bench.state ("c"), c);
    EXPECT_EQ (bench.state ("filtered"), filtered);
    EXPECT_EQ (bench.state ("none"), none);
    EXPECT_EQ (bench.consumers->find ("memory"), nullptr);
    const json after = bench.consumers->info ("c", false, bench.now);
    EXPECT_EQ (after["created"], before["created"]);
    EXPECT_EQ (after["config"], before["config"]);

    // Goes on where it was, also with what comes later.
    EXPECT_EQ (bench.pull ("c", 3), (Lines{ "1.5.5", "1.6.6" }));
    EXPECT_EQ (bench.wait (10 * SECOND), (Lines{ "2.2.7" }));
    EXPECT_EQ (bench.pull ("last", 5), (Lines{ "1.6.2" }));
    EXPECT_EQ (bench.pull ("none"), (Lines{ "1.3.3" }));
    // Several times, also without any change.
    bench.restart ();
    bench.restart ();
    EXPECT_EQ (bench.logs ().size (), 1);
    EXPECT_EQ (bench.pull ("none"), (Lines{ "1.4.4" }));
}

TEST (ConsumersInFiles, RememberAPause) {
    Bench bench;
    bench.publish ({ "a" });
    bench.create ("c");
    pauseConsumer (*bench.consumers, "c", bench.now + 10 * SECOND, bench.now);
    bench.restart ();
    EXPECT_EQ (bench.pull ("c"), Lines{});
    EXPECT_EQ (bench.consumers->info ("c", false, bench.now)["paused"], true);
    // Clients can not change it in another way.
    EXPECT_EQ (bench.create ("c", { { "description", "x" } }), 0);
    EXPECT_EQ (bench.wait (9 * SECOND), Lines{});
    EXPECT_EQ (bench.wait (2 * SECOND), (Lines{ "1.1.1" }));
}

TEST (ConsumersInFiles, RememberAReset) {
    Bench bench;
    bench.publish ({ "a", "b", "a", "b", "a" });
    bench.create ("c");
    bench.create ("last",
    { { "deliver_policy", "last_per_subject" }, { "filter_subject", ">" } });
    bench.pull ("c", 4);
    bench.pull ("last", 1);
    bench.acknowledge ("c", 1);
    EXPECT_EQ (bench.consumers->reset ("c", 3), 3);
    EXPECT_EQ (bench.consumers->reset ("last", 0), 4);
    for (int i = 0; i < 2; i++) {
        EXPECT_EQ (bench.state ("c"), "0/2 0/2 3 0 0");
        EXPECT_EQ (bench.state ("last"), "0/3 0/3 2 0 0");
        bench.restart ();
    }
    EXPECT_EQ (bench.pull ("c", 2), (Lines{ "1.3.1", "1.4.2" }));
    EXPECT_EQ (bench.pull ("last", 2), (Lines{ "1.4.1", "1.5.2" }));
    // Messages that are still far away.
    EXPECT_EQ (bench.consumers->reset ("c", 8), 8);
    bench.restart ();
    bench.restart ();
    bench.publish ({ "a", "a" });
    EXPECT_EQ (bench.state ("c"), "0/7 0/7 0 0 0");
    bench.publish ({ "b" });
    EXPECT_EQ (bench.pull ("c", 5), (Lines{ "1.8.1" }));
}

TEST (ConsumersInFiles, AreNotResetOnAFullDisk) {
    Bench bench;
    bench.publish ({ "a", "b" });
    bench.create ("c");
    bench.pull ("c", 2);
    const std::string before = bench.state ("c");
    {
        const FileSizeLimit limit (0);
        EXPECT_THROW (bench.consumers->reset ("c", 1), JetStreamError);
        EXPECT_EQ (bench.state ("c"), before);
    }
    EXPECT_EQ (bench.consumers->reset ("c", 1), 1);
    EXPECT_EQ (bench.pull ("c", 2), (Lines{ "1.1.1", "1.2.2" }));
}

// What is found in advance is not a part of the changes.
TEST (ConsumersInFiles, SkipNothing) {
    Bench bench;
    bench.create ("c");
    bench.publish ({ "a", "a", "a", "a", "a" });
    bench.pull ("c");
    for (uint64_t i = 2; i <= 5; i++) {
        bench.restart ();
        EXPECT_EQ (bench.pull ("c"), (Lines{ fmt::format ("1.{}.{}", i, i) }));
    }
}

TEST (ConsumersInFiles, KeepRefusedMessagesInOrder) {
    Bench bench;
    bench.create ("c", { { "max_deliver", 2 } });
    bench.publish ({ "a", "a", "a" });
    bench.pull ("c", 3);
    bench.acknowledge ("c", 3, "-NAK");
    bench.acknowledge ("c", 1, "-NAK");
    bench.restart ();
    EXPECT_EQ (bench.pull ("c", 2), (Lines{ "2.3.4", "2.1.5" }));
    bench.wait (40 * SECOND);
    const std::string state = bench.state ("c");
    bench.restart ();
    EXPECT_EQ (bench.state ("c"), state);
}

TEST (ConsumersInFiles, CanBeChangedAndDeleted) {
    Bench bench;
    bench.publish ({ "a", "b", "a", "b" });
    bench.create ("c", { { "filter_subject", "a" } });
    bench.create ("d");
    bench.create ("last",
    { { "deliver_policy", "last_per_subject" }, { "filter_subject", "a" } });
    bench.pull ("c");
    EXPECT_EQ (bench.create ("c", { { "filter_subject", "b" } }), 0);
    EXPECT_EQ (bench.create ("last",
               { { "deliver_policy", "last_per_subject" }, { "filter_subject", "b" } }),
    0);
    EXPECT_TRUE (bench.consumers->remove ("d"));
    EXPECT_FALSE (bench.consumers->remove ("d"));
    bench.restart ();
    EXPECT_EQ (bench.consumers->names (), (std::vector<std::string>{ "c", "last" }));
    EXPECT_EQ (bench.pull ("c", 5), (Lines{ "1.2.2", "1.4.3" }));
    EXPECT_EQ (bench.pull ("last", 5), (Lines{ "1.4.1" }));
    // The first message is still open, although it does not match any more.
    EXPECT_EQ (bench.state ("c"), "3/4 0/0 0 3 0");
}

TEST (ConsumersInFiles, EndWhenNobodyUsesThem) {
    Bench bench;
    bench.create ("c", { { "durable_name", "" }, { "inactive_threshold", 5 * SECOND } });
    bench.wait (4 * SECOND);
    // Starts to count again.
    bench.restart ();
    bench.wait (4 * SECOND);
    EXPECT_EQ (bench.consumers->size (), 1);
    bench.wait (2 * SECOND);
    EXPECT_EQ (bench.consumers->size (), 0);
    bench.restart ();
    EXPECT_EQ (bench.consumers->size (), 0);
}

TEST (ConsumersInFiles, TakePartInAFullDisk) {
    Bench bench ({ { "retention", "workqueue" } });
    bench.create ("c");
    bench.publish ({ "a", "a", "a" });
    bench.pull ("c", 2);
    const auto size = std::filesystem::file_size (bench.logs ().at (0));
    {
        const FileSizeLimit limit (std::min<uint64_t> (size + 3, 200));
        // Without an answer, the client tries again.
        EXPECT_EQ (bench.acknowledge ("c", 1), Lines{});
        EXPECT_EQ (bench.left (), (Numbers{ 1, 2, 3 }));
        EXPECT_EQ (bench.create ("d", { { "filter_subject", "x" } }), 10100);
        EXPECT_EQ (bench.create ("c", { { "description", "x" } }), 10012);
        EXPECT_THROW (bench.consumers->remove ("c"), JetStreamError);
        EXPECT_EQ (bench.consumers->size (), 1);
        EXPECT_LE (bench.consumers->nextWake (), bench.now + SECOND);
        EXPECT_EQ (bench.wait (3 * SECOND), Lines{});
    }
    EXPECT_EQ (bench.acknowledge ("c", 1), Lines{});
    bench.wait (2 * SECOND);
    EXPECT_EQ (bench.left (), (Numbers{ 2, 3 }));
    EXPECT_EQ (bench.acknowledge ("c", 2), (Lines{ "a: " }));
    const std::string state = bench.state ("c");
    bench.restart ();
    EXPECT_EQ (bench.state ("c"), state);

    Bench other;
    {
        const FileSizeLimit limit (20);
        EXPECT_EQ (other.create ("c"), 10104);
        EXPECT_EQ (other.consumers->size (), 0);
    }
    EXPECT_EQ (other.create ("c"), 0);
}

TEST (ConsumersInFiles, StartANewFileWhenItIsLarge) {
    Bench bench ({ { "max_msgs", 10 } }, true);
    bench.create ("c", { { "max_ack_pending", -1 } });
    bench.create ("e", { { "description", std::string (4000, 'x') } });
    const auto first = bench.logs ().at (0);
    for (int i = 0; i < 100'000 && bench.logs ().at (0) == first; i++) {
        // Changes the whole consumer.
        EXPECT_EQ (
        bench.create ("e",
        { { "description", std::string (4000, static_cast<char> ('a' + i % 20)) } }),
        0);
    }
    ASSERT_EQ (bench.logs ().size (), 1);
    EXPECT_NE (bench.logs ().at (0), first);
    bench.publish ({ "a" });
    bench.pull ("c");
    EXPECT_EQ (bench.acknowledge ("c", 1), (Lines{ "a: " }));
    bench.restart ();
    EXPECT_EQ (bench.state ("c"), "1/1 1/1 0 0 0");
}

// The files of the stream know less than those of its consumers.
TEST (ConsumersInFiles, FitToTheStreamAfterAPowerFailure) {
    Bench bench;
    bench.create ("c");
    bench.publish ({ "a", "a" });
    const auto copy = bench.directory.path / "copy";
    std::filesystem::copy (
    bench.files.directory, copy, std::filesystem::copy_options::recursive);
    bench.publish ({ "a", "a" });
    bench.pull ("c", 4);
    bench.acknowledge ("c", 1);
    const auto log = bench.logs ().at (0);
    bench.consumers.reset ();
    bench.stream.reset ();
    std::filesystem::copy (log, copy / log.filename (),
    std::filesystem::copy_options::overwrite_existing);
    std::filesystem::remove_all (bench.files.directory);
    std::filesystem::rename (copy, bench.files.directory);
    bench.stream = Stream::load (bench.account, bench.server, bench.files, bench.now);
    bench.consumers =
    std::make_unique<Consumers> (*bench.stream, bench.output, bench.now);
    EXPECT_EQ (bench.state ("c"), "4/2 1/1 0 1 0");
    // These have the numbers of the lost ones.
    bench.publish ({ "b" });
    EXPECT_EQ (bench.pull ("c"), (Lines{ "1.3.5" }));
}

TEST (WorkQueue, RemovesConfirmedMessages) {
    Bench bench ({ { "retention", "workqueue" } });
    bench.publish ({ "a", "b", "a", "c", "a" });
    bench.create ("a",
    { { "filter_subject", "a" }, { "max_deliver", 1 }, { "ack_wait", SECOND } });
    bench.pull ("a", 2);
    EXPECT_EQ (bench.acknowledge ("a", 1), (Lines{ "a: " }));
    EXPECT_EQ (bench.left (), (Numbers{ 2, 3, 4, 5 }));
    // Again, and for one that it has nothing to do with.
    bench.acknowledge ("a", 1);
    bench.acknowledge ("a", 2);
    EXPECT_EQ (bench.left (), (Numbers{ 2, 3, 4, 5 }));
    // Stays when it was sent too often, until somebody looks at it.
    bench.wait (3 * SECOND);
    EXPECT_EQ (bench.left (), (Numbers{ 2, 3, 4, 5 }));
    bench.restart ();
    bench.acknowledge ("a", 3, "+TERM");
    EXPECT_EQ (bench.left (), (Numbers{ 2, 4, 5 }));
    // The others wait for the next one.
    bench.consumers->remove ("a");
    bench.run ();
    EXPECT_EQ (bench.left (), (Numbers{ 2, 4, 5 }));
    bench.create ("c");
    EXPECT_EQ (bench.pull ("c", 5), (Lines{ "1.2.1", "1.4.2", "1.5.3" }));
}

TEST (WorkQueue, HasOneConsumerForEachMessage) {
    Bench bench ({ { "retention", "workqueue" } });
    EXPECT_EQ (bench.create ("x", { { "ack_policy", "none" } }), 10084);
    EXPECT_EQ (bench.create ("x", { { "ack_policy", "all" } }), 10098);
    EXPECT_EQ (bench.create ("x", { { "deliver_policy", "new" } }), 10101);
    EXPECT_EQ (bench.create ("x", { { "filter_subject", "a.*" } }), 0);
    EXPECT_EQ (bench.create ("y"), 10099);
    EXPECT_EQ (bench.create ("y", { { "filter_subject", "a.b" } }), 10100);
    EXPECT_EQ (bench.create ("y", { { "filter_subjects", { "b.*", "c" } } }), 0);
    // The same when they change.
    EXPECT_EQ (bench.create ("x", { { "filter_subject", "b.x" } }), 10100);
    EXPECT_EQ (bench.create ("x"), 10099);
    EXPECT_EQ (bench.create ("x", { { "filter_subject", "d" } }), 0);
    bench.consumers->remove ("y");
    EXPECT_EQ (bench.create ("x"), 0);
    EXPECT_EQ (bench.create ("z", { { "filter_subject", "q" } }), 10100);
}

TEST (WorkQueue, KeepsWhatAResetSkips) {
    Bench bench ({ { "retention", "workqueue" } });
    bench.create ("c");
    bench.publish ({ "a", "a", "a", "a", "a" });
    bench.pull ("c", 3);
    bench.acknowledge ("c", 2);
    bench.consumers->reset ("c", 4);
    bench.finish ();
    EXPECT_EQ (bench.left (), (Numbers{ 1, 3, 4, 5 }));
    // The check at the start does not know more.
    bench.crash (true);
    EXPECT_EQ (bench.left (), (Numbers{ 1, 3, 4, 5 }));
    bench.consumers->reset ("c", 1);
    EXPECT_EQ (bench.pull ("c", 5), (Lines{ "1.1.1", "1.3.2", "1.4.3", "1.5.4" }));
}

TEST (Interest, RemovesWhatAResetSkips) {
    Bench bench ({ { "retention", "interest" } });
    bench.create ("c");
    bench.create ("d", { { "filter_subject", "b" } });
    bench.publish ({ "a", "b", "a", "a" });
    bench.pull ("c", 2);
    bench.consumers->reset ("c", 4);
    bench.finish ();
    EXPECT_EQ (bench.left (), (Numbers{ 2, 4 }));
}

TEST (Interest, KeepsWhatSomebodyNeeds) {
    Bench bench ({ { "retention", "interest" } });
    // Is confirmed, but there is nobody.
    const auto unwanted =
    bench.stream->publish ("a", "NATS/1.0\r\nNats-Msg-Id: 1\r\n\r\n", "x", bench.now);
    EXPECT_EQ (unwanted->sequence, 1);
    EXPECT_TRUE (
    bench.stream
    ->publish ("a", "NATS/1.0\r\nNats-Msg-Id: 1\r\n\r\n", "x", bench.now)
    ->isDuplicate);
    bench.publish ({});
    bench.create ("x", { { "filter_subject", "a" } });
    bench.create ("y");
    bench.create ("none", { { "filter_subject", "a" }, { "ack_policy", "none" } });
    bench.publish ({ "a", "b", "a", "c" });
    EXPECT_EQ (bench.left (), (Numbers{ 2, 3, 4, 5 }));
    bench.pull ("x", 2);
    bench.pull ("y", 4);
    bench.pull ("none", 1);
    bench.acknowledge ("x", 2);
    EXPECT_EQ (bench.left ().size (), 4);
    // Its delivery has another number, but only the message counts.
    bench.acknowledge ("y", 2);
    bench.acknowledge ("y", 3);
    EXPECT_EQ (bench.left (), (Numbers{ 4, 5 }));
    bench.restart ();
    EXPECT_EQ (bench.left (), (Numbers{ 4, 5 }));
    bench.acknowledge ("y", 4);
    bench.acknowledge ("y", 5);
    bench.pull ("none", 1);
    EXPECT_EQ (bench.left (), (Numbers{ 4 }));
    bench.consumers->remove ("x");
    bench.run ();
    EXPECT_EQ (bench.left (), Numbers{});
    // The numbers go on, also after a restart without any message.
    bench.consumers->remove ("y");
    bench.consumers->remove ("none");
    bench.publish ({ "a", "a" });
    bench.restart ();
    EXPECT_EQ (bench.stream->messages ().state ().lastSequence, 7);
    EXPECT_EQ (bench.stream->publish ("a", "", "x", bench.now)->sequence, 8);
}

TEST (Interest, ChangesWithTheConsumers) {
    Bench bench ({ { "retention", "interest" } });
    bench.create ("x");
    bench.publish ({ "a", "b", "a", "b" });
    bench.pull ("x");
    bench.create ("x", { { "filter_subject", "b" } });
    // The first one is still open.
    EXPECT_EQ (bench.left (), (Numbers{ 1, 2, 4 }));
    bench.restart ();
    EXPECT_EQ (bench.left (), (Numbers{ 1, 2, 4 }));
    bench.acknowledge ("x", 1);
    EXPECT_EQ (bench.left (), (Numbers{ 2, 4 }));
    bench.consumers->remove ("x");
    // Did not come to it any more.
    bench.restart ();
    EXPECT_EQ (bench.left (), Numbers{});
}

TEST (Interest, CanStartLater) {
    Bench bench;
    bench.publish ({ "a", "b", "a" });
    bench.create ("x", { { "ack_policy", "all" }, { "filter_subject", "a" } });
    bench.pull ("x", 1);
    bench.update ({ { "retention", "interest" } });
    EXPECT_EQ (bench.left (), (Numbers{ 1, 3 }));
    bench.pull ("x", 1);
    bench.acknowledge ("x", 3);
    EXPECT_EQ (bench.left (), Numbers{});
    bench.publish ({ "a", "b" });
    EXPECT_EQ (bench.left (), (Numbers{ 4 }));
    bench.update (json::object ());
    bench.publish ({ "b" });
    bench.pull ("x", 1);
    bench.acknowledge ("x", 4);
    EXPECT_EQ (bench.left (), (Numbers{ 4, 6 }));
    // Without anybody, nothing is needed.
    bench.consumers->remove ("x");
    bench.update ({ { "retention", "interest" } });
    EXPECT_EQ (bench.left (), Numbers{});
}

// Also those that were sent too often. Nobody would ever remove them.
TEST (Interest, ConfirmsAllUpToAMessage) {
    Bench bench ({ { "retention", "interest" } });
    bench.create ("x",
    { { "ack_policy", "all" }, { "max_deliver", 1 }, { "ack_wait", SECOND } });
    bench.publish ({ "a", "a", "a", "a" });
    bench.pull ("x", 2);
    bench.wait (3 * SECOND);
    EXPECT_EQ (bench.left ().size (), 4);
    bench.pull ("x", 1);
    bench.acknowledge ("x", 3);
    EXPECT_EQ (bench.left (), (Numbers{ 4 }));
}

TEST (Interest, ChecksManyMessagesBitByBit) {
    Bench bench;
    for (int i = 0; i < 150'000; i++) {
        ASSERT_TRUE (bench.stream->publish (i % 2 ? "a" : "b", "", "", bench.now));
    }
    bench.publish ({});
    bench.create ("x", { { "filter_subject", "a" } });
    bench.stream->configure (
    Bench::config ({ { "retention", "interest" } }), bench.now);
    bench.consumers->updateRetention ();
    EXPECT_TRUE (bench.consumers->settle (bench.now));
    bench.run ();
    EXPECT_EQ (bench.stream->messages ().state ().messages, 75'000);
}

// After a crash, only the file tells that this was not finished.
TEST (Interest, KeepsTheFileUntilAllMessagesAreChecked) {
    Bench bench ({ { "retention", "interest" } });
    const auto change = [&bench] (const std::string& filter, int i) {
        return bench.create ("x",
        { { "durable_name", "" }, { "inactive_threshold", 1000 * SECOND },
        { "filter_subject", filter },
        { "metadata", { { "x", std::string (100'000, static_cast<char> ('a' + i % 20)) } } } });
    };
    ASSERT_EQ (change ("*", 0), 0);
    for (int i = 0; i < 150'000; i++) {
        ASSERT_TRUE (bench.stream->publish (i % 2 ? "a" : "b", "", "", bench.now));
    }
    bench.publish ({});
    const auto first = bench.logs ();
    for (int i = 1; i <= 40; i++) {
        ASSERT_EQ (change ("*", i), 0);
    }
    ASSERT_EQ (bench.logs (), first);
    // Now it is large, but the messages come first.
    ConsumerConfig config = bench.consumers->find ("x")->config ();
    config.filter         = "a";
    bench.consumers->configure ("x", config, bench.now);
    EXPECT_TRUE (bench.consumers->settle (bench.now));
    EXPECT_EQ (bench.logs (), first);
    bench.run ();
    EXPECT_EQ (bench.stream->messages ().state ().messages, 75'000);
    EXPECT_NE (bench.logs (), first);
}

// A crash must not make it forget that.
TEST (Interest, ChecksAllMessagesAlsoAfterARestart) {
    for (const bool isNewFile : { false, true }) {
        Bench bench ({ { "retention", isNewFile ? "interest" : "limits" } });
        bench.create ("a", { { "filter_subject", isNewFile ? "*" : "a" } });
        for (int i = 0; i < 150'000; i++) {
            ASSERT_TRUE (bench.stream->publish (i % 2 ? "a" : "b", "", "", bench.now));
        }
        bench.publish ({});
        if (isNewFile) {
            ConsumerConfig config = bench.consumers->find ("a")->config ();
            config.filter         = "a";
            bench.consumers->configure ("a", config, bench.now);
            const auto first = bench.logs ();
            bench.consumers->pull ("a", "r", "1", bench.now);
            bench.consumers->run (bench.now);
            {
                const FileSizeLimit limit (0);
                EXPECT_FALSE (bench.consumers->settle (bench.now));
            }
            bench.now += 2 * SECOND;
            EXPECT_TRUE (bench.consumers->settle (bench.now));
            EXPECT_NE (bench.logs (), first);
        } else {
            bench.stream->configure (
            Bench::config ({ { "retention", "interest" } }), bench.now);
            bench.consumers->updateRetention ();
            EXPECT_TRUE (bench.consumers->settle (bench.now));
        }
        EXPECT_GT (bench.stream->messages ().state ().messages, 75'000);
        bench.restart ();
        EXPECT_EQ (bench.stream->messages ().state ().messages, 75'000);
    }
}

// Compares with a simple model: what is confirmed is gone, and nothing else.
TEST (WorkQueue, AgreesWithASimpleModel) {
    for (unsigned seed = 0; seed < 30; seed++) {
        std::mt19937 random (seed);
        Bench bench ({ { "retention", "workqueue" } });
        std::set<uint64_t> expected;
        std::map<std::string, std::set<uint64_t>> open;
        bench.create ("a", { { "filter_subject", "a" }, { "ack_wait", 1000 * SECOND } });
        bench.create ("b", { { "filter_subject", "b" }, { "ack_wait", 1000 * SECOND } });
        uint64_t last = 0;
        for (int step = 0; step < 150; step++) {
            const std::string name = random () % 2 ? "a" : "b";
            auto& mine             = open[name];
            switch (random () % 6) {
            case 0:
            case 1:
                bench.publish ({ name.c_str () });
                expected.insert (++last);
                break;
            case 2:
                bench.consumers->pull (
                name, "r", R"({"batch":3,"no_wait":true})", bench.now);
                for (const auto& line : bench.finish ()) {
                    if (line.starts_with ("1.")) {
                        const uint64_t sequence = std::stoull (line.substr (2));
                        EXPECT_TRUE (mine.insert (sequence).second) << seed;
                        EXPECT_TRUE (expected.contains (sequence)) << seed;
                    }
                }
                break;
            case 3:
            case 4:
                if (!mine.empty ()) {
                    const auto it = std::next (mine.begin (),
                    static_cast<ptrdiff_t> (random () % mine.size ()));
                    EXPECT_EQ (bench.acknowledge (name, *it), (Lines{ "a: " }));
                    expected.erase (*it);
                    mine.erase (it);
                }
                break;
            case 5: bench.restart (); break;
            }
            ASSERT_EQ (bench.left (), Numbers (expected.begin (), expected.end ()))
            << seed << " " << step;
        }
    }
}

// What a schedule has to send is sent, whatever happens to the files in between.
TEST (SchedulesInFiles, SurvivePowerFailures) {
    for (unsigned seed = 0; seed < 60; seed++) {
        const WatchedDisk watched;
        std::mt19937 random (seed);
        const auto pick = [&random] (unsigned max) { return random () % max; };
        Bench bench ({ { "subjects", { "*", "*.sent" } }, { "allow_msg_schedules", true } },
        seed % 3 == 0);
        bench.isDelayed = true;
        // Those that are on the disk, with a number for each.
        std::set<std::string> safe;
        std::set<std::string> written;
        for (int step = 0; step < 100; step++) {
            switch (pick (6)) {
            case 0:
            case 1: {
                const std::string name = "s" + std::to_string (step);
                // Forgets that there was no space, like before all new messages.
                bench.stream->prepare (1000);
                const auto result = bench.stream->publish (name,
                "NATS/1.0\r\nNats-Schedule: @at " +
                formatTime (bench.now + pick (20) * SECOND) +
                "\r\nNats-Schedule-Target: " + name + ".sent\r\n\r\n",
                "x", bench.now);
                ASSERT_TRUE (result);
                ASSERT_FALSE (bench.stream->flush ());
                written.insert (name);
                break;
            }
            case 2:
                bench.now += static_cast<int64_t> (pick (5)) * SECOND;
                bench.stream->runSchedules (bench.now);
                ASSERT_FALSE (bench.stream->flush ());
                break;
            case 3: {
                const FileSizeLimit limit (0);
                bench.stream->runSchedules (bench.now);
                bench.stream->flush ();
                break;
            }
            case 4:
                bench.stream->startSync ();
                bench.finishWork ();
                safe = written;
                break;
            case 5: {
                const bool isKilled = pick (2) == 0;
                bench.crash (isKilled);
                const auto& expected = isKilled ? written : safe;
                for (const auto& name : expected) {
                    const auto count = [&bench] (const std::string& subject) {
                        return bench.stream->messages ().findLastSequence (subject) > 0;
                    };
                    // One of them, but never both.
                    ASSERT_NE (count (name), count (name + ".sent")) << seed << " " << name;
                }
                written = expected;
                break;
            }
            }
        }
        bench.crash (true);
        bench.now += 100 * SECOND;
        for (int i = 0; i < 3; i++) {
            bench.stream->runSchedules (std::max (bench.now, currentTime () + 2 * SECOND));
            ASSERT_FALSE (bench.stream->flush ());
        }
        for (const auto& name : written) {
            ASSERT_GT (bench.stream->messages ().findLastSequence (name + ".sent"), 0)
            << seed << " " << name;
        }
        EXPECT_EQ (bench.stream->nextExpiry (), INT64_MAX);
    }
}

// Nothing that is needed gets lost, and nothing else stays, whatever happens to
// the files in between.
TEST (ConsumersInFiles, SurvivePowerFailures) {
    for (unsigned seed = 0; seed < 120; seed++) {
        const WatchedDisk watched;
        std::mt19937 random (seed);
        const auto pick = [&random] (unsigned max) { return random () % max; };
        const bool isQueue  = seed % 2 == 0;
        const bool canBreak = seed % 3 == 0;
        Bench bench (
        { { "retention", isQueue ? "workqueue" : "interest" } }, seed % 5 == 0);
        bench.isDelayed    = true;
        const auto prepare = [&] {
            // Maybe it is not there any more.
            bench.create ("a", { { "filter_subject", "a" }, { "ack_wait", 1000 * SECOND } });
            bench.create ("b", { { "filter_subject", "b" }, { "ack_wait", 1000 * SECOND } });
        };
        prepare ();
        std::set<uint64_t> confirmed;
        const auto crash = [&] {
            Numbers before = bench.left ();
            std::erase_if (before, [&] (uint64_t sequence) {
                // Confirmed ones can still wait until writing works again.
                return isQueue ? confirmed.contains (sequence) : !bench.isNeeded (sequence);
            });
            const bool isKilled = pick (2) == 0;
            bench.crash (isKilled);
            const Numbers after = bench.left ();
            const uint64_t last = bench.stream->messages ().state ().lastSequence;
            for (const uint64_t sequence : before) {
                // Syncing that fails can lose anything.
                if (sequence <= last && (isKilled || !canBreak)) {
                    ASSERT_TRUE (std::ranges::binary_search (after, sequence)) << sequence;
                }
            }
            for (const uint64_t sequence : after) {
                // In a work queue, they also wait for other consumers.
                ASSERT_TRUE (bench.isNeeded (sequence) ||
                (isQueue && !bench.wasSent (sequence)))
                << sequence;
            }
            // New messages get these numbers again.
            confirmed.erase (confirmed.upper_bound (last), confirmed.end ());
        };
        for (int step = 0; step < 150; step++) {
            const std::string name = pick (2) ? "a" : "b";
            const auto confirm     = [&] {
                bench.pull (name, 1 + static_cast<int> (pick (4)));
                for (const auto& consumer : bench.consumers->save ()) {
                    for (const auto& [sequence, message] : consumer.state.pending) {
                        if (consumer.name == name && pick (3) > 0) {
                            bench.acknowledge (name, sequence);
                            confirmed.insert (sequence);
                        }
                    }
                }
            };
            switch (pick (14)) {
            case 0:
            case 1:
            case 2:
            case 3:
                bench.publish ({ pick (2) ? "a" : "b", pick (2) ? "b" : "c" });
                break;
            case 4:
            case 5:
            case 6: confirm (); break;
            case 7: bench.stream->startSync (); break;
            case 8: bench.finishWork (); break;
            case 9: {
                // The next try starts a new file.
                {
                    const FileSizeLimit limit (0);
                    confirm ();
                }
                bench.now += 2 * SECOND;
                bench.run ();
                break;
            }
            case 10:
                bench.create ("b",
                { { "filter_subject",
                  pick (2) ? "b" :
                  isQueue  ? "c" :
                             "" },
                { "ack_wait", 1000 * SECOND } });
                break;
            case 11:
                if (pick (3) == 0) {
                    bench.consumers->remove ("b");
                    if (pick (2)) {
                        bench.consumers->remove ("a");
                    }
                    bench.run ();
                    if (pick (2)) {
                        crash ();
                    }
                    prepare ();
                }
                break;
            case 12:
                if (canBreak && !disk.isBroken) {
                    disk.isBroken = true;
                    confirm ();
                    bench.stream->startSync ();
                    bench.finishWork ();
                    disk.isBroken = false;
                }
                break;
            case 13:
                crash ();
                prepare ();
                break;
            }
            ASSERT_FALSE (HasFailure ()) << seed << " " << step;
        }
    }
}

// After a restart, it looks at all messages.
TEST (WorkQueue, KeepsWhatNoConsumerHad) {
    Bench bench ({ { "retention", "workqueue" } });
    bench.isDelayed = true;
    bench.create ("x", { { "filter_subject", "a" } });
    bench.publish ({ "a", "b", "a", "b" });
    bench.pull ("x", 2);
    bench.acknowledge ("x", 1);
    bench.acknowledge ("x", 3);
    // It was never asked for the second one.
    bench.create ("x", { { "filter_subject", "b" } });
    for (int i = 0; i < 3; i++) {
        bench.crash (true);
        EXPECT_EQ (bench.left (), (Numbers{ 2, 4 }));
    }
    bench.consumers->remove ("x");
    for (int i = 0; i < 3; i++) {
        bench.crash (true);
        EXPECT_EQ (bench.left (), (Numbers{ 2, 4 }));
    }
    bench.create ("x");
    EXPECT_EQ (bench.pull ("x", 9).size (), 2);
}

TEST (Consumers, PushAgainAfterARestart) {
    Bench b (json{ { "subjects", { "a", "b" } } });
    b.output.isListening = true;
    b.publish ({ "a", "b" });
    const json body{ { "deliver_subject", "d" }, { "deliver_group", "g" },
        { "idle_heartbeat", SECOND }, { "flow_control", true },
        { "rate_limit_bps", 80'000'000 } };
    EXPECT_EQ (b.create ("c", body), 0);
    b.acknowledge ("c", 1);
    const json config = b.consumers->info ("c", false, b.now)["config"];
    EXPECT_EQ (config["deliver_subject"], "d");
    b.restart ();
    EXPECT_EQ (b.consumers->info ("c", false, b.now)["config"], config);
    // Only what nobody has confirmed.
    const Lines sent = b.wait (31 * SECOND);
    EXPECT_EQ (std::ranges::count (sent, "2.2.3"), 1);
    EXPECT_EQ (std::ranges::count (sent, "2.1.3"), 0);
}
