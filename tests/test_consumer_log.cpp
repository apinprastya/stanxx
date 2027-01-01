#include "checksum.h"
#include "consumer_log.h"
#include "file.h"
#include "file_size_limit.h"
#include "temporary_directory.h"
#include <cstring>
#include <deque>
#include <fstream>
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

struct TestLog {
    TemporaryDirectory directory;
    // Runs later, when the test wants it.
    std::deque<std::function<void ()>> work;
    std::unique_ptr<ConsumerLog> log;

    TestLog () {
        open ();
    }
    ~TestLog () {
        log.reset ();
        finishWork ();
    }
    ConsumerLog::Content open () {
        log = std::make_unique<ConsumerLog> (
        ConsumerLog::Settings{ directory.path, 5, [this] (std::function<void ()> next) {
                                  work.push_back (std::move (next));
                              } });
        return log->load ();
    }
    void finishWork () {
        for (const auto& next : std::exchange (work, {})) {
            next ();
        }
    }
    std::vector<std::filesystem::path> files () const {
        std::vector<std::filesystem::path> result;
        for (const auto& entry : std::filesystem::directory_iterator (directory.path)) {
            result.push_back (entry.path ());
        }
        std::ranges::sort (result);
        return result;
    }
};

SavedConsumer
consumer (uint64_t id, const std::string& name, json config = json::object ()) {
    config["ack_policy"] = "explicit";
    SavedConsumer result{ .id = id,
        .name                 = name,
        .config = readConsumerConfig (json::parse (config.dump ()), true),
        .state  = ConsumerState{} };
    result.state.next = result.state.searched = 1;
    return result;
}

ConsumerLog::Records startOf (const std::vector<SavedConsumer>& consumers) {
    ConsumerLog::Records result;
    for (const auto& consumer : consumers) {
        result.addConsumer (consumer);
    }
    return result;
}

// Has sent messages up to this one, and the last one is still open.
ConsumerLog::Records sent (uint64_t id, uint64_t sequence) {
    ConsumerState positions;
    positions.delivered = { sequence, sequence };
    positions.next = positions.searched = sequence + 1;
    ConsumerLog::Records result;
    result.addChanges (id, positions,
    std::vector<MessageChange>{ { sequence - 1, std::nullopt, 0 },
    { sequence, ConsumerState::Pending{ sequence, 77, 0 }, 0 } });
    return result;
}

} // namespace

TEST (ConsumerLog, KeepsConsumersAndTheirChanges) {
    TestLog test;
    EXPECT_FALSE (test.open ().exists);
    EXPECT_FALSE (test.log->isStarted ());
    ASSERT_TRUE (test.log->start (
    startOf ({ consumer (1, "a", { { "description", "x" } }), consumer (2, "b") }), true));
    ASSERT_TRUE (test.log->append (sent (1, 5), false));
    ASSERT_TRUE (test.log->append (sent (1, 9), true));

    auto content = test.open ();
    EXPECT_TRUE (content.exists);
    EXPECT_FALSE (content.isDamaged);
    EXPECT_FALSE (content.hasOtherConsumers);
    ASSERT_EQ (content.consumers.size (), 2);
    EXPECT_EQ (content.consumers[0].name, "a");
    EXPECT_EQ (content.consumers[0].config.description, "x");
    EXPECT_EQ (content.consumers[0].state.next, 10);
    EXPECT_EQ (content.consumers[0].state.pending.size (), 2);
    EXPECT_EQ (content.released, (std::vector<uint64_t>{ 4, 8 }));

    // Another file goes on with others.
    ASSERT_TRUE (
    test.log->start (startOf ({ consumer (1, "a"), consumer (2, "b") }), true));
    EXPECT_EQ (test.files ().size (), 1);
    ConsumerLog::Records records = startOf ({ consumer (3, "c") });
    records.addRemoval (1);
    ASSERT_TRUE (test.log->append (records, false));
    content = test.open ();
    EXPECT_TRUE (content.hasOtherConsumers);
    ASSERT_EQ (content.consumers.size (), 2);
    EXPECT_EQ (content.consumers[1].name, "c");
}

TEST (ConsumerLog, KeepsTheOldFileUntilTheNewOneIsSafe) {
    TestLog test;
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), true));
    ASSERT_TRUE (test.log->append (sent (1, 5), false));
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "b") }), false));
    ASSERT_EQ (test.files ().size (), 2);
    // Without the end of the start, the old one counts.
    std::filesystem::resize_file (test.files ()[1], 20);
    TestLog other;
    for (const auto& file : test.files ()) {
        std::filesystem::copy (file, other.directory.path);
    }
    const auto content = other.open ();
    EXPECT_EQ (content.consumers.at (0).name, "a");
    EXPECT_EQ (content.consumers.at (0).state.next, 6);

    test.finishWork ();
    EXPECT_EQ (test.files ().size (), 1);
}

// The work in the background can come after a stream was deleted, and there is
// a new one with the same name.
TEST (ConsumerLog, NeverRemovesFilesOfTheNextStream) {
    TestLog test;
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), false));
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), false));
    const auto files = test.files ();
    ASSERT_EQ (files.size (), 2);
    const TemporaryDirectory other;
    std::filesystem::rename (test.directory.path, other.path / "old");
    std::filesystem::create_directory (test.directory.path);
    std::ofstream (files[0]) << "new";
    test.finishWork ();
    EXPECT_EQ (test.files (), (std::vector{ files[0] }));
    EXPECT_FALSE (std::filesystem::exists (other.path / "old" / files[0].filename ()));
    EXPECT_TRUE (std::filesystem::exists (other.path / "old" / files[1].filename ()));
}

TEST (ConsumerLog, IgnoresAnUnfinishedEnd) {
    TestLog test;
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), true));
    ASSERT_TRUE (test.log->append (sent (1, 5), false));
    ASSERT_TRUE (test.log->append (sent (1, 7), false));
    const auto file = test.files ().at (0);
    test.log.reset ();
    std::filesystem::resize_file (file, std::filesystem::file_size (file) - 1);
    auto content = test.open ();
    EXPECT_TRUE (content.isDamaged);
    EXPECT_EQ (content.consumers.at (0).state.next, 6);

    // Nothing of it is usable.
    std::ofstream (file) << "something else";
    content = test.open ();
    EXPECT_TRUE (content.isDamaged);
    EXPECT_TRUE (content.consumers.empty ());
}

TEST (ConsumerLog, RefusesWhatItDoesNotKnow) {
    TestLog test;
    ASSERT_TRUE (test.log->start (
    startOf ({ consumer (1, "a", { { "description", "xx" } }) }), true));
    // As if a later version has written it.
    const auto path  = test.files ().at (0);
    std::string data = *readFile (path);
    constexpr std::string_view OLD = R"("description":"xx")", NEW = R"("sourcing":   true)";
    static_assert (OLD.size () == NEW.size ());
    data.replace (data.find (OLD), OLD.size (), NEW);
    constexpr size_t START = 8;
    uint32_t size{};
    std::memcpy (&size, data.data () + START + 8, sizeof (size));
    const uint64_t mark =
    checksum (5 + 1, std::string_view (data).substr (START + 8, 5 + size));
    std::memcpy (data.data () + START, &mark, sizeof (mark));
    std::ofstream (path, std::ios::binary) << data;
    try {
        test.open ();
        ADD_FAILURE ();
    } catch (const std::exception& error) {
        EXPECT_TRUE (std::string (error.what ()).starts_with ("consumer a needs something that is not supported"));
    }
}

TEST (ConsumerLog, SaysWhenItCanNotWrite) {
    TestLog test;
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), true));
    const auto size = std::filesystem::file_size (test.files ().at (0));
    {
        const FileSizeLimit limit (size + 5);
        EXPECT_FALSE (test.log->append (sent (1, 5), false));
        EXPECT_EQ (test.log->error (), "file too large");
        EXPECT_EQ (std::filesystem::file_size (test.files ().at (0)), size);
        const std::string longText (1000, 'x');
        EXPECT_FALSE (test.log->start (
        startOf ({ consumer (1, "a", { { "description", longText } }) }), false));
        EXPECT_EQ (test.files ().size (), 1);
    }
    EXPECT_TRUE (test.log->start (startOf ({ consumer (1, "b") }), false));
    test.finishWork ();
    EXPECT_EQ (test.open ().consumers.at (0).name, "b");
}

TEST (ConsumerLog, StartsAgainWhenItIsLarge) {
    TestLog test;
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), true));
    EXPECT_FALSE (test.log->isLarge ());
    ConsumerLog::Records records;
    for (uint64_t i = 2; i < 250'000; i++) {
        records.addChanges (1, {}, {});
    }
    ASSERT_TRUE (test.log->append (records, false));
    EXPECT_TRUE (test.log->isLarge ());
    test.log->startSync ();
    // Only once.
    test.log->startSync ();
    EXPECT_EQ (test.work.size (), 1);
    ASSERT_TRUE (test.log->start (startOf ({ consumer (1, "a") }), true));
    EXPECT_FALSE (test.log->isLarge ());
}

// The old file knew what the stream had to remove.
TEST (ConsumerLog, SaysWhetherTheStreamIsSafe) {
    TestLog test;
    const auto start = startOf ({ consumer (1, "a") });
    const auto works = [] { return true; };
    ASSERT_TRUE (test.log->start (start, true));
    EXPECT_FALSE (test.open ().isUnchecked);
    for (const bool sync : { false, true }) {
        ASSERT_TRUE (test.log->start (start, sync, works));
        // Not yet.
        ASSERT_TRUE (test.log->append (sent (1, 5), true));
        test.log->startSync ();
        EXPECT_TRUE (test.open ().isUnchecked);
        ASSERT_TRUE (test.log->start (start, sync, works));
        test.finishWork ();
        // Without anything else to write.
        test.log->startSync ();
        EXPECT_FALSE (test.open ().isUnchecked);
        ASSERT_TRUE (test.log->start (start, sync, works));
        test.finishWork ();
        ASSERT_TRUE (test.log->append (sent (1, 5), true));
        EXPECT_FALSE (test.open ().isUnchecked);
        // A failure is for ever.
        ASSERT_TRUE (test.log->start (start, sync, [] { return false; }));
        test.finishWork ();
        ASSERT_TRUE (test.log->append (sent (1, 5), true));
        test.log->startSync ();
        EXPECT_TRUE (test.open ().isUnchecked);
        // The second note has another reason.
        ASSERT_TRUE (test.log->start (start, sync, works));
        ConsumerLog::Records note;
        note.addUnchecked ();
        ASSERT_TRUE (test.log->append (note, false));
        test.finishWork ();
        ASSERT_TRUE (test.log->append (sent (1, 5), true));
        EXPECT_TRUE (test.open ().isUnchecked);
    }
    // When it can not write that, it changes nothing.
    ASSERT_TRUE (test.log->start (start, true, works));
    test.finishWork ();
    {
        const FileSizeLimit limit (0);
        test.log->startSync ();
    }
    EXPECT_TRUE (test.open ().isUnchecked);
}
