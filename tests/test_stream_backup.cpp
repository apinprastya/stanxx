#include "backup_data.h"
#include "consumer_state.h"
#include "file.h"
#include "file_size_limit.h"
#include "stream_backup.h"
#include "temporary_directory.h"
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

struct Usages {
    StorageUsage account{};
    StorageUsage server{};
};

StreamConfig config (json changes) {
    json body{ { "name", "S" }, { "storage", "memory" }, { "subjects", { "s.*" } } };
    body.update (changes);
    StreamConfig result = readStreamConfig (body.dump (), true);
    validate (result, {}, 0);
    return result;
}

std::unique_ptr<Stream> make (Usages& usages, const json& changes = json::object ()) {
    return std::make_unique<Stream> (config (changes), usages.account, usages.server);
}

std::string backUp (const Stream& stream, size_t chunk = 1024) {
    StreamBackup backup (stream, chunk, SECOND);
    std::string result;
    while (!backup.isFinished ()) {
        const std::string next = backup.next (stream);
        EXPECT_LE (next.size (), chunk);
        result += next;
    }
    return result;
}

// Everything that clients can see.
std::string describe (const Stream& stream) {
    std::string result = stream.info ({ .deletedDetails = true }, 0)["state"].dump ();
    stream.messages ().visit (">", 0, [&result] (const StoredMessage* message) {
        result += "\n" + std::to_string (message->sequence) + " " +
        std::to_string (message->time) + " " + std::string (message->subject) +
        " " + std::string (message->headers) + std::string (message->data);
        return true;
    });
    return result;
}

void addTo (StreamRestore& restore, std::string_view data) {
    restore.add (data);
    while (restore.proceed ()) {
    }
}

std::unique_ptr<Stream> restore (Usages& usages,
const std::string& data,
const json& changes = json::object (),
size_t limit        = 100'000) {
    StreamRestore restore ([&] { return make (usages, changes); }, limit);
    addTo (restore, data);
    return restore.finish (SECOND);
}

std::string errorOf (const std::string& data,
const json& changes = json::object (),
size_t limit        = 100'000) {
    Usages usages;
    try {
        restore (usages, data, changes, limit);
        return "";
    } catch (const JetStreamError& error) {
        EXPECT_EQ (usages.account.used, 0);
        return error.what ();
    }
}

const json STATE{ { "messages", 2 }, { "first_seq", 5 }, { "last_seq", 9 },
    { "last_ts", "1970-01-01T00:00:03Z" } };

// Numbers 5 and 7, with changes to the state.
std::string archive (const json& changes = json::object (),
std::vector<ArchiveEntry> entries        = {
{ "s.a", SECOND, 5, "", "x" }, { "s.b", SECOND, 7, "", "y" } }) {
    json state = STATE;
    state.update (changes);
    const std::string text = state.dump ();
    ArchiveWriter writer;
    writer.write ({ .name = "state.json", .data = text });
    for (const auto& entry : entries) {
        writer.write (entry);
    }
    writer.finish ();
    return writer.output ();
}

} // namespace

TEST (StreamBackup, IsTheSameAfterwards) {
    Usages usages;
    const auto stream = make (usages, { { "max_msgs_per_subject", 50 } });
    for (int i = 0; i < 300; i++) {
        ASSERT_TRUE (stream->publish ("s." + std::to_string (i % 7),
        i % 5 == 0 ? "NATS/1.0\r\nA: b\r\n\r\n" : "",
        std::string (i * 10, static_cast<char> ('a' + i % 20)), i * SECOND));
    }
    stream->remove (300);
    stream->remove (100);
    for (const size_t chunk : { 100, 1024, 1'000'000 }) {
        Usages others;
        const auto copy = restore (others, backUp (*stream, chunk));
        EXPECT_EQ (describe (*copy), describe (*stream));
        EXPECT_EQ (others.account.used, usages.account.used);
        EXPECT_EQ (copy->publish ("s.1", "", "x", SECOND)->sequence, 301);
    }
}

TEST (StreamBackup, KeepsEmptyStreams) {
    Usages usages, others;
    const auto stream = make (usages);
    EXPECT_EQ (restore (others, backUp (*stream))->publish ("s.1", "", "x", 1)->sequence, 1);
    ASSERT_TRUE (stream->publish ("s.1", "", "x", SECOND));
    stream->purge ({});
    EXPECT_EQ (describe (*restore (others, backUp (*stream))), describe (*stream));
}

TEST (StreamBackup, LeavesOutWhatIsNew) {
    Usages usages, others;
    const auto stream = make (usages);
    for (int i = 0; i < 100; i++) {
        ASSERT_TRUE (stream->publish (
        "s.1", "", std::to_string (i * i) + std::string (i, 'x'), SECOND));
    }
    StreamBackup backup (*stream, 100, SECOND);
    std::string data = backup.next (*stream);
    ASSERT_TRUE (stream->publish ("s.1", "", "new", SECOND));
    stream->remove (99);
    while (!backup.isFinished ()) {
        data += backup.next (*stream);
    }
    const json state =
    restore (others, data)->info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["last_seq"], 100);
}

TEST (StreamRestore, ReadsBackupsOfNatsServer) {
    Usages usages;
    const std::string data = natsServerBackup ();
    StreamRestore restore ([&] { return make (usages); }, 100'000);
    for (const char c : data) {
        addTo (restore, std::string_view (&c, 1));
    }
    const auto stream = restore.finish (SECOND);
    const json state  = stream->info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["messages"], 4);
    EXPECT_EQ (state["bytes"], 1624);
    EXPECT_EQ (state["deleted"], json::array ({ 3 }));
    for (const int sequence : { 1, 2, 4, 5 }) {
        EXPECT_EQ (stream->messages ().find (sequence)->data, backupText (sequence));
    }
}

TEST (StreamRestore, KeepsNumbersAndTimes) {
    Usages usages;
    const auto stream = restore (usages, archive ());
    json state        = stream->info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["deleted"], json::array ({ 6, 8, 9 }));
    EXPECT_EQ (state["first_seq"], 5);
    EXPECT_EQ (state["last_seq"], 9);
    EXPECT_EQ (state["last_ts"], "1970-01-01T00:00:03Z");
    EXPECT_EQ (stream->messages ().find (7)->time, SECOND);

    // Newer messages than the state knows are fine, and it can have no time.
    state = restore (usages, archive ({ { "last_seq", 6 }, { "last_ts", nullptr } }))
            ->info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["last_seq"], 7);
    state = restore (usages, archive ({ { "last_ts", NO_TIME } }))
            ->info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["last_ts"], "1970-01-01T00:00:01Z");
}

TEST (StreamRestore, KnowsDuplicatesAgain) {
    Usages usages;
    const auto stream = restore (usages,
    archive (json::object (),
    { { "s.a", SECOND, 5, "NATS/1.0\r\nNats-Msg-Id: x\r\n\r\n", "" } }));
    EXPECT_TRUE (
    stream->publish ("s.a", "NATS/1.0\r\nNats-Msg-Id: x\r\n\r\n", "", SECOND)->isDuplicate);
}

TEST (StreamRestore, RemovesWhatIsTooMuch) {
    Usages usages;
    for (const json& limit : { json{ { "max_msgs", 1 } }, json{ { "max_bytes", 25 } },
         json{ { "max_msgs", 1 }, { "discard", "new" } } }) {
        const auto stream = restore (usages, archive (), limit);
        const json state =
        stream->info ({ .deletedDetails = true }, 0)["state"];
        EXPECT_EQ (state["messages"], limit.contains ("discard") ? 2 : 1) << limit;
        EXPECT_EQ (state["last_seq"], 9);
    }
}

TEST (StreamRestore, DoesNotRenameAgain) {
    Usages usages;
    const auto stream = restore (usages, archive (),
    { { "subject_transform", { { "src", "s.*" }, { "dest", "t.$1" } } } });
    EXPECT_EQ (stream->messages ().find (5)->subject, "s.a");
}

TEST (StreamRestore, SaysWhatIsWrong) {
    const std::string start = "restore failed: ";
    EXPECT_EQ (errorOf (""), start + "the backup is not complete");
    EXPECT_EQ (errorOf (archive ().substr (0, 60)), start + "the backup is not complete");
    EXPECT_EQ (errorOf ("not a backup"), start + "the compressed data is damaged");

    const std::string wrong =
    start + "invalid stream state: inconsistent message count or sequence range";
    EXPECT_EQ (errorOf (archive ({ { "first_seq", 20 } })), wrong);
    EXPECT_EQ (errorOf (archive ({ { "first_seq", 0 } })), wrong);
    EXPECT_EQ (errorOf (archive ({ { "messages", 6 } })), wrong);
    EXPECT_EQ (errorOf (archive ({ { "last_seq", UINT64_MAX } })), wrong);
    EXPECT_EQ (errorOf (archive ({ { "consumer_count", -1 } })),
    start + "invalid stream state: negative consumer count");
    EXPECT_TRUE (errorOf (archive ({ { "messages", "x" } })).starts_with (start + "error in state.json: "));
    EXPECT_EQ (errorOf (archive (), { { "first_seq", 100 } }),
    start + "the stream starts at 100, but the backup at 5");

    EXPECT_EQ (errorOf (archive (json::object (), { { "s.a", 0, 0, "", "" } })),
    start + "expected message sequence");

    const std::string number = start + "message sequence 5 ";
    EXPECT_EQ (errorOf (archive (json::object (),
               { { "s.a", 0, 7, "", "" }, { "s.a", 0, 5, "", "" } })),
    number + "out of order");
    EXPECT_EQ (errorOf (archive ({ { "first_seq", 6 } })), number + "out of order");
    EXPECT_EQ (errorOf (archive (json::object (), { { "s.a", 0, UINT64_MAX, "", "" } })),
    start + "the sequence numbers are too high");
    EXPECT_EQ (errorOf (archive (json::object (), { { "s.a b", 0, 5, "", "" } })),
    number + "has no valid subject");
    EXPECT_EQ (errorOf (archive (json::object (), { { "s.a\r\nA: b", 0, 5, "", "" } })),
    number + "has no valid subject");
    EXPECT_EQ (
    errorOf (archive (json::object (), { { "s.a", 0, 5, "A: b\r\n\r\n", "" } })),
    number + "has no valid headers");
    EXPECT_EQ (
    errorOf (archive (json::object (), { { "s.a", 0, 5, "NATS/1.0\r\n", "" } })),
    number + "has no valid headers");
    EXPECT_EQ (errorOf (archive (json::object (), { { "s.a", 0, 5, "", "xy" } }),
               { { "max_msg_size", 1 } }),
    number + "exceeds maximum message size");
    const std::string large (1000, 'x');
    EXPECT_EQ (errorOf (archive (json::object (), { { "s.a", 0, 5, "", large } }),
               json::object (), 999),
    number + "exceeds maximum payload size");

    ArchiveWriter noState;
    noState.write ({ .name = "x", .data = "{}" });
    noState.finish ();
    EXPECT_EQ (errorOf (noState.output ()), start + "expected state.json first");
}

// Otherwise it would have what nobody can publish.
namespace {

const json CONSUMER{ { "durable_name", "a" }, { "ack_policy", "explicit" } };
// Of the numbers 5 and 7: the first one is confirmed, and the other one is open.
const json CONSUMER_STATE = json::parse (R"({
    "delivered": { "consumer_seq": 3, "stream_seq": 7 },
    "ack_floor": { "consumer_seq": 1, "stream_seq": 5 },
    "pending": { "7": { "Sequence": 2, "Timestamp": 1000000000 } },
    "redelivered": { "7": 1 } })");

std::string archiveWith (const std::vector<std::pair<std::string, std::string>>& consumers,
std::optional<int64_t> count = std::nullopt) {
    std::vector<ArchiveEntry> entries;
    for (const auto& [name, text] : consumers) {
        entries.push_back ({ name, SECOND, 0, "", text });
    }
    entries.push_back ({ "s.a", SECOND, 5, "", "x" });
    entries.push_back ({ "s.b", SECOND, 7, "", "y" });
    return archive (
    { { "consumer_count", count.value_or (static_cast<int64_t> (consumers.size ())) } }, entries);
}

std::string archiveOf (const json& config, const json& state) {
    return archiveWith (
    { { "consumers/a", json{ { "config", config }, { "state", state } }.dump () } });
}

} // namespace

TEST (StreamRestore, SaysWhatIsWrongWithConsumers) {
    const std::string start = "restore failed: ";
    const std::string normal =
    json{ { "config", CONSUMER }, { "state", CONSUMER_STATE } }.dump ();
    EXPECT_EQ (errorOf (archiveWith ({ { "consumers/a", normal } }, 2)),
    start + "expected consumer, found \"s.a\"");
    // The end of the backup comes too early.
    EXPECT_EQ (errorOf (archive ({ { "consumer_count", 1 }, { "messages", 0 },
                                 { "first_seq", 1 }, { "last_seq", 0 } },
               {})),
    start + "expected consumer, found \"\"");
    EXPECT_EQ (errorOf (archiveWith ({ { "consumers/a", normal } }, 0)),
    start + "expected message sequence");
    const auto errorWith = [&start] (const std::string& text) {
        std::string error = errorOf (archiveWith ({ { "consumers/a", text } }));
        EXPECT_TRUE (error.starts_with (start)) << error;
        return error.substr (start.size ());
    };
    EXPECT_EQ (errorWith (R"({"state":{}})"), "consumer \"a\" is missing config");
    EXPECT_EQ (errorWith (R"({"config":{},"state":null})"), "consumer \"a\" is missing state");
    EXPECT_TRUE (
    errorWith ("{x").starts_with ("failed to decode consumer \"a\" state: "));
    const auto errorFor = [&errorWith] (const json& config, const json& state) {
        json all{ { "config", CONSUMER }, { "state", CONSUMER_STATE } };
        all["config"].update (config);
        all["state"].update (state);
        return errorWith (all.dump ());
    };
    EXPECT_EQ (errorFor ({ { "filter_subject", "a..b" } }, json::object ()),
    "failed to add consumer \"a\": invalid subject (10052)");
    EXPECT_EQ (errorFor ({ { "sourcing", true } }, json::object ()),
    "failed to add consumer \"a\": not supported by this server yet: "
    "sourcing (10012)");
    EXPECT_EQ (errorFor (json::object (), { { "ack_floor", { { "consumer_seq", 4 } } } }),
    "failed to set consumer \"a\" state: bad ack floor for consumer");
    // Two of them can not have the same messages in a work queue.
    const std::string two = archiveWith ({ { "consumers/a", normal },
    { "consumers/b",
    json{ { "config", { { "name", "b" }, { "ack_policy", "explicit" } } },
    { "state", json::object () } }
    .dump () } });
    EXPECT_EQ (errorOf (two), "");
    EXPECT_EQ (errorOf (two, { { "retention", "workqueue" } }),
    start +
    "failed to add consumer \"b\": multiple non-filtered consumers not "
    "allowed on workqueue stream (10099)");
    EXPECT_EQ (errorOf (two, { { "max_consumers", 1 } }),
    start + "failed to add consumer \"b\": maximum consumers limit reached (10026)");
}

// The settings said where to start in the stream that was there before.
TEST (StreamRestore, GoesOnWithConsumersThatHaveNothingYet) {
    for (const char* policy : { "all", "new", "last", "last_per_subject" }) {
        json config              = CONSUMER;
        config["deliver_policy"] = policy;
        config["filter_subject"] = ">";
        const json nothing{ { "consumer_seq", 0 }, { "stream_seq", 0 } };
        Usages usages;
        const auto stream    = restore (usages,
           archiveOf (config, { { "delivered", nothing }, { "ack_floor", nothing } }));
        const auto consumers = stream->takeConsumers ().consumers;
        EXPECT_EQ (consumers.at (0).state.next, 1) << policy;
        EXPECT_FALSE (consumers.at (0).state.isLastPerSubject) << policy;
    }
}

// But never before a number that the settings name.
TEST (StreamRestore, KeepsTheStartOfConsumers) {
    json config              = CONSUMER;
    config["deliver_policy"] = "by_start_sequence";
    // The stream ends at 9.
    for (const uint64_t start : { 7, 20 }) {
        config["opt_start_seq"] = start;
        for (const json& saved : { json::object (), CONSUMER_STATE }) {
            Usages usages;
            const auto stream = restore (usages, archiveOf (config, saved));
            const auto state  = stream->takeConsumers ().consumers.at (0).state;
            EXPECT_EQ (state.next, start);
            EXPECT_EQ (state.delivered, (ConsumerPosition{ 0, start - 1 }));
            EXPECT_TRUE (state.pending.empty ());
        }
    }
}

TEST (StreamRestore, KeepsTheTimingOfOldMessages) {
    for (const char* policy : { "original", "instant" }) {
        json config             = CONSUMER;
        config["replay_policy"] = policy;
        Usages usages;
        const auto stream = restore (usages, archiveOf (config, CONSUMER_STATE));
        const auto consumers = stream->takeConsumers ().consumers;
        EXPECT_EQ (consumers.at (0).state.replayEnd,
        policy == std::string ("original") ? 9 : 0);
    }
}

TEST (StreamRestore, TakesConsumers) {
    Usages usages;
    // Without a name, and twice.
    const std::string normal = json{
        { "config", { { "ack_policy", "explicit" } } }, { "state", CONSUMER_STATE }
    }.dump ();
    const auto stream    = restore (usages,
       archiveWith ({ { "consumers/x", normal }, { "consumers/x", normal } }));
    const auto consumers = stream->takeConsumers ().consumers;
    ASSERT_EQ (consumers.size (), 1);
    EXPECT_EQ (consumers[0].name, "x");
    EXPECT_EQ (consumers[0].config.metadata.at ("_nats.req.level"), "0");
    const ConsumerState& state = consumers[0].state;
    EXPECT_EQ (state.delivered, (ConsumerPosition{ 3, 7 }));
    EXPECT_EQ (state.floor, (ConsumerPosition{ 1, 5 }));
    EXPECT_EQ (state.pending.at (7).delivery, 2);
    EXPECT_EQ (state.repetitions.at (7), 1);

    // It is the same in the next backup.
    StreamBackup backup (*stream, 100'000, SECOND, consumers);
    Usages others;
    const auto copy = restore (others, backup.next (*stream));
    EXPECT_EQ (toJson (copy->takeConsumers ().consumers.at (0).state), toJson (state));
}

// The name of the entry counts like a durable name.
TEST (StreamRestore, NamesConsumersLikeNatsServer) {
    const auto entry = [] (const std::string& name, json config) {
        config["ack_policy"] = "explicit";
        return std::pair ("consumers/" + name,
        json{ { "config", config }, { "state", CONSUMER_STATE } }.dump ());
    };
    const auto namesOf = [] (const std::string& backup) {
        Usages usages;
        std::vector<std::string> names;
        for (const auto& consumer : restore (usages, backup)->takeConsumers ().consumers) {
            EXPECT_EQ (consumer.name, consumer.config.name);
            names.push_back (consumer.name);
        }
        return names;
    };
    using Names     = std::vector<std::string>;
    const json none = json::object ();
    // Nobody could use one without a name.
    const Names random = namesOf (archiveWith ({ entry ("", none), entry ("", none) }));
    ASSERT_EQ (random.size (), 2);
    EXPECT_EQ (random[0].size (), 8);
    EXPECT_EQ (random[1].size (), 8);
    EXPECT_NE (random[0], random[1]);

    const std::string longest (255, 'n');
    EXPECT_EQ (namesOf (archiveWith ({ entry (longest, none) })), Names{ longest });
    const auto named = entry ("", { { "name", "y" } });
    EXPECT_EQ (namesOf (archiveWith ({ named, named })), Names{ "y" });
    EXPECT_EQ (namesOf (archiveWith ({ entry ("x", { { "durable_name", "y" } }) })),
    Names{ "y" });

    EXPECT_TRUE (
    errorOf (archiveWith ({ entry (longest + "n", none) }))
    .ends_with ("consumer name is too long, maximum allowed is 255 (10102)"));
    EXPECT_EQ (errorOf (archiveWith ({ entry ("x", { { "name", "y" } }) })),
    "restore failed: failed to add consumer \"x\": Consumer Durable and Name "
    "have to be equal if both are provided (10132)");
    EXPECT_EQ (errorOf (archiveWith ({ entry ("a.b", none) })),
    "restore failed: failed to add consumer \"a.b\": consumer durable name can "
    "not "
    "contain '.', '*', '>', '\\', '/' (10052)");
}

TEST (StreamRestore, RemovesWhatIsConfirmed) {
    for (const char* retention : { "workqueue", "interest" }) {
        Usages usages;
        const auto stream = restore (usages,
        archiveOf (CONSUMER, CONSUMER_STATE), { { "retention", retention } });
        EXPECT_FALSE (stream->messages ().contains (5)) << retention;
        EXPECT_TRUE (stream->messages ().contains (7)) << retention;
        // Without consumers, everything stays.
        Usages others;
        const auto all = restore (others, archive (), { { "retention", retention } });
        EXPECT_EQ (all->messages ().state ().messages, 2) << retention;
    }
    // In a work queue, others wait for their consumer.
    json filtered              = CONSUMER;
    filtered["filter_subject"] = "s.b";
    Usages usages;
    const auto queue = restore (usages, archiveOf (filtered, CONSUMER_STATE),
    { { "retention", "workqueue" } });
    EXPECT_EQ (queue->messages ().state ().messages, 2);
}

// The consumer had another filter when it was at the first message.
TEST (StreamRestore, KeepsWhatAConsumerNeverHad) {
    json state                   = CONSUMER_STATE;
    state["stanxx_filter_start"] = 6;
    Usages usages;
    const auto stream =
    restore (usages, archiveOf (CONSUMER, state), { { "retention", "workqueue" } });
    EXPECT_TRUE (stream->messages ().contains (5));
}

TEST (StreamRestore, HasTheLimitsOfPublishing) {
    const auto withHeaders = [] (size_t size) {
        const std::string start = "NATS/1.0\r\nA: ", end = "\r\n\r\n";
        const std::string headers =
        start + std::string (size - start.size () - end.size (), 'x') + end;
        return archive (json::object (), { { "s.a", 0, 5, headers, "" } });
    };
    Usages usages;
    EXPECT_EQ (
    restore (usages, withHeaders (UINT16_MAX))->messages ().find (5)->headers.size (), UINT16_MAX);
    EXPECT_EQ (errorOf (withHeaders (UINT16_MAX + 1)),
    "restore failed: message sequence 5 exceeds maximum header size of 64k");

    const auto startingAt = [] (uint64_t first) {
        return archive (
        { { "messages", 0 }, { "first_seq", first }, { "last_seq", first - 1 } }, {});
    };
    EXPECT_EQ (restore (usages, startingAt (MAX_SEQUENCE))->messages ().state ().firstSequence,
    MAX_SEQUENCE);
    EXPECT_EQ (errorOf (startingAt (MAX_SEQUENCE + 1)),
    "restore failed: invalid stream state: inconsistent message count or "
    "sequence range");
}

TEST (StreamRestore, TakesEverythingThatCanBeStored) {
    Usages usages;
    const auto stream = make (usages,
    { { "subjects", { "s.>" } },
    { "subject_transform", { { "src", "s.t.*" }, { "dest", "s.{{split(1,-)}}" } } } });
    for (const char* subject : { "s.*", "s.>", "s.\v", "s.a\rb", "s.a\fb", "s.t.-" }) {
        ASSERT_TRUE (stream->publish (subject, "", "x", SECOND)) << subject;
    }
    EXPECT_EQ (stream->messages ().find (6)->subject, "s.");
    EXPECT_EQ (describe (*restore (usages, backUp (*stream))), describe (*stream));
}

// Many small blocks here. A client can make each of them 4 MB large.
TEST (StreamRestore, GoesOnBlockByBlock) {
    Usages usages;
    const auto stream = make (usages);
    for (int i = 0; i < 5; i++) {
        stream->publish ("s.a", "", std::string (65'536, 'x'), SECOND);
    }
    StreamRestore restore ([&] { return make (usages); }, 100'000);
    const int64_t before = usages.account.used;
    restore.add (backUp (*stream));
    EXPECT_EQ (usages.account.used, before);
    int steps = 0;
    for (int64_t last = before; restore.proceed (); steps++) {
        EXPECT_LE (usages.account.used - last, 70'000);
        last = usages.account.used;
    }
    EXPECT_GE (steps, 5);
    EXPECT_EQ (describe (*restore.finish (SECOND)), describe (*stream));
}

TEST (StreamRestore, KeepsTheLimitOfTheAccount) {
    Usages usages;
    usages.account.max = 30;
    EXPECT_THROW (restore (usages, archive ()), JetStreamError);
    EXPECT_EQ (usages.account.used, 0);
}

namespace {

struct RestoredFiles {
    json changes                     = json::object ();
    std::function<void ()> afterWork = [] {};
    TemporaryDirectory directory;
    Usages usages;
    const Stream::Files files{ directory.path / "new", false,
        [this] (const std::function<void ()>& work) {
            work ();
            afterWork ();
        } };
    StreamRestore restore{ [this] {
                              json all       = changes;
                              all["storage"] = "file";
                              return std::make_unique<Stream> (config (all),
                              usages.account, usages.server, files);
                          },
        100'000 };
};

} // namespace

TEST (StreamRestoreInFiles, IsThereAfterARestart) {
    RestoredFiles test;
    addTo (test.restore, archive ());
    auto stream = test.restore.finish (SECOND);
    stream->startSync ();
    stream->finishSync ();
    const auto place = test.directory.path / "account" / "S";
    stream->placeFiles (place);
    ASSERT_TRUE (stream->publish ("s.c", "", "z", SECOND));
    EXPECT_FALSE (stream->flush ());
    const std::string before = describe (*stream);
    stream.reset ();
    EXPECT_FALSE (std::filesystem::exists (test.files.directory));

    Stream::Files files = test.files;
    files.directory     = place;
    stream = Stream::load (test.usages.account, test.usages.server, files, SECOND);
    EXPECT_EQ (describe (*stream), before);
    EXPECT_EQ (
    stream->info ({ .deletedDetails = true }, 0)["state"]["last_seq"], 10);
}

// Also when no message shows where the stream ends.
TEST (StreamRestoreInFiles, KeepsNumbersOfEmptyStreams) {
    RestoredFiles test;
    addTo (test.restore, archive ({ { "messages", 0 }, { "first_seq", 10 } }, {}));
    test.restore.finish (SECOND)->finishSync ();
    const auto stream =
    Stream::load (test.usages.account, test.usages.server, test.files, SECOND);
    const json state = stream->info ({ .deletedDetails = true }, 0)["state"];
    EXPECT_EQ (state["first_seq"], 10);
    EXPECT_EQ (state["last_seq"], 9);
}

TEST (StreamRestoreInFiles, CanBeLarge) {
    Usages usages;
    const auto stream = make (usages);
    for (int i = 0; i < 40; i++) {
        ASSERT_TRUE (stream->publish ("s.a", "", std::string (90'000, 'x'), SECOND));
    }
    RestoredFiles test;
    addTo (test.restore, backUp (*stream));
    const auto copy = test.restore.finish (SECOND);
    EXPECT_EQ (copy->info (false, 0)["state"]["messages"], 40);
    EXPECT_EQ (copy->messages ().find (40)->data, std::string (90'000, 'x'));
}

TEST (StreamRestoreInFiles, NeverReplacesOthers) {
    RestoredFiles test;
    addTo (test.restore, archive ());
    const auto stream = test.restore.finish (SECOND);
    const auto place  = test.directory.path / "S";
    std::filesystem::create_directory (place);
    EXPECT_THROW (stream->placeFiles (place), std::system_error);
}

// Nothing would remove them after a restart.
TEST (StreamRestoreInFiles, FailsWhenConfirmedMessagesStay) {
    // Only the first message is still open.
    const json state{ { "delivered", { { "consumer_seq", 5000 }, { "stream_seq", 5000 } } },
        { "ack_floor", { { "consumer_seq", 0 }, { "stream_seq", 0 } } },
        { "pending", { { "1", { { "Sequence", 1 }, { "Timestamp", SECOND } } } } } };
    std::vector<ArchiveEntry> entries;
    const std::string consumer =
    json{ { "config", CONSUMER }, { "state", state } }.dump ();
    entries.push_back ({ "consumers/a", SECOND, 0, "", consumer });
    for (uint64_t sequence = 1; sequence <= 5000; sequence++) {
        entries.push_back ({ "s.a", SECOND, sequence, "", "x" });
    }
    const std::string data = archive ({ { "consumer_count", 1 }, { "messages", 5000 },
                                      { "first_seq", 1 }, { "last_seq", 5000 } },
    entries);
    const auto finish = [&data] (bool isFull) {
        // Before the stream, which can still do some work at its end.
        std::optional<FileSizeLimit> limit;
        RestoredFiles test;
        test.changes = { { "retention", "workqueue" } };
        addTo (test.restore, data);
        // Happens once all messages are written. The consumer still fits, but
        // not the list of removed messages.
        test.afterWork = [&limit, isFull] {
            if (isFull && !limit) {
                limit.emplace (20'000);
            }
        };
        return test.restore.finish (SECOND)->messages ().state ().messages;
    };
    EXPECT_EQ (finish (false), 1);
    EXPECT_THROW (finish (true), JetStreamError);
}

TEST (StreamRestoreInFiles, FailsOnAFullDisk) {
    Usages usages;
    const auto stream = make (usages);
    for (int i = 0; i < 40; i++) {
        ASSERT_TRUE (stream->publish ("s.a", "", std::string (90'000, 'x'), SECOND));
    }
    const std::string data = backUp (*stream);
    RestoredFiles test;
    const FileSizeLimit limit (100'000);
    EXPECT_THROW (
    {
        addTo (test.restore, data);
        test.restore.finish (SECOND);
    },
    JetStreamError);
}
