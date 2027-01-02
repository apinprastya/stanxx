#include "file.h"
#include "file_size_limit.h"
#include "message_store.h"
#include "power_failure.h"
#include "temporary_directory.h"
#include <deque>
#include <fstream>
#include <gtest/gtest.h>
#include <random>

using namespace stanxx;

namespace {

namespace fs = std::filesystem;

StreamConfig limits (int64_t messages = -1, int64_t perSubject = -1) {
    StreamConfig config;
    config.maxMessages           = messages;
    config.maxBytes              = -1;
    config.maxMessagesPerSubject = perSubject;
    return config;
}

struct Logs {
    TemporaryDirectory directory;
    uint64_t fileSize = 1500;
    bool syncAlways   = false;
    // Work waits here when it should.
    std::deque<std::function<void ()>> waiting{};
    bool isDelayed = false;

    std::unique_ptr<MessageStore> open (const StreamConfig& config = limits ()) {
        return open (config, directory.path);
    }
    std::unique_ptr<MessageStore> open (const StreamConfig& config, const fs::path& path) {
        return std::make_unique<MessageStore> (config,
        MessageLog::Settings{
        path, 3, fileSize, syncAlways, [this] (std::function<void ()> work) {
            if (isDelayed) {
                waiting.push_back (std::move (work));
            } else {
                work ();
            }
        } });
    }
    void finishWork () {
        for (; !waiting.empty (); waiting.pop_front ()) {
            waiting.front () ();
        }
    }
    std::vector<fs::path> files (const std::string& extension = ".log") const {
        std::vector<fs::path> result;
        for (const auto& entry : fs::directory_iterator (directory.path)) {
            if (entry.path ().extension () == extension) {
                result.push_back (entry.path ());
            }
        }
        std::ranges::sort (result);
        return result;
    }
};

void put (MessageStore& store, std::string_view subject, std::string_view data = "data") {
    ASSERT_TRUE (store.log ()->prepare (1000));
    ASSERT_TRUE (store.store (subject, "", data, 1));
    ASSERT_FALSE (store.flush ());
}

// Everything that clients can see.
std::string describe (const MessageStore& store) {
    const auto state   = store.state ();
    std::string result = std::to_string (state.firstSequence) + "-" +
    std::to_string (state.lastSequence) + " " + std::to_string (state.messages) +
    " at " + std::to_string (state.lastTime.value_or (-1)) + ":";
    for (auto message = store.findNext ("", 0); message;
         message      = store.findNext ("", message->sequence + 1)) {
        result += " " + std::to_string (message->sequence) + "," +
        std::to_string (message->time) + "," + std::string (message->subject) +
        "," + std::string (message->headers) + "," + std::string (message->data);
    }
    for (const auto& [subject, count] : store.countSubjects (">")) {
        result += " " + subject + "=" + std::to_string (count);
    }
    return result;
}

void change (const fs::path& path, size_t offset) {
    auto data = *readFile (path);
    data.at (offset) ^= 1;
    std::ofstream (path, std::ios::binary) << data;
}

} // namespace

TEST (MessageLog, KeepsMessages) {
    Logs logs;
    auto store = logs.open ();
    EXPECT_EQ (store->state ().firstSequence, 0);
    EXPECT_EQ (store->sizeOf ("a", "", "xy"), 33);
    ASSERT_TRUE (store->log ()->prepare (100));
    store->store ("a", "NATS/1.0\r\n\r\n", "1", 5);
    // Can be read before it is in the file.
    EXPECT_EQ (store->find (1)->data, "1");
    EXPECT_FALSE (store->flush ());
    put (*store, "b");
    EXPECT_EQ (store->state ().bytes, 48 + 35);
    const std::string before = describe (*store);
    // Two stores in the same directory, like after a crash.
    EXPECT_EQ (describe (*logs.open ()), before);
    store.reset ();
    store = logs.open ();
    EXPECT_EQ (describe (*store), before);
    EXPECT_EQ (store->find (1)->headers, "NATS/1.0\r\n\r\n");
    EXPECT_EQ (store->findLast ("b")->sequence, 2);
    put (*store, "a");
    EXPECT_EQ (store->state ().lastSequence, 3);
}

TEST (MessageLog, StartsAnywhere) {
    Logs logs;
    auto config          = limits ();
    config.firstSequence = 100;
    EXPECT_EQ (logs.open (config)->state ().firstSequence, 100);
    put (*logs.open (config), "a");
    // Only counts for a new stream.
    config.firstSequence = 200;
    EXPECT_EQ (describe (*logs.open (config)), "100-100 1 at 1: 100,1,a,,data a=1");
    config.firstSequence = 0;
    EXPECT_EQ (logs.open (config)->state ().firstSequence, 100);
}

TEST (MessageLog, DeletesFilesWithoutMessages) {
    Logs logs;
    auto store = logs.open (limits (50));
    for (int i = 0; i < 1000; i++) {
        put (*store, "a");
    }
    // 50 messages of 35 bytes need two files, and one more is only started.
    EXPECT_LE (logs.files ().size (), 3);
    EXPECT_LE (logs.files (".index").size (), 2);
    EXPECT_EQ (describe (*logs.open (limits (50))), describe (*store));

    EXPECT_EQ (store->purge ("", 0, 0), 50);
    EXPECT_EQ (logs.files ().size (), 1);
    EXPECT_EQ (describe (*logs.open ()), "1001-1000 0 at 1:");
    put (*store, "b");
    EXPECT_EQ (store->purge ("", 2000, 0), 1);
    EXPECT_EQ (describe (*logs.open ()), "2000-1999 0 at 1:");
}

// Few messages of many are left, but in every file.
TEST (MessageLog, MakesFilesSmaller) {
    Logs logs;
    const auto config = limits (-1, 1);
    auto store        = logs.open (config);
    for (int i = 0; i < 3000; i++) {
        put (*store, i % 20 == 0 ? "rare." + std::to_string (i) : "often");
    }
    uint64_t size = 0;
    for (const auto& file : logs.files ()) {
        size += fs::file_size (file);
    }
    EXPECT_EQ (store->state ().messages, 151);
    // More than 200,000 bytes were written.
    EXPECT_LT (size, 40'000);
    EXPECT_EQ (describe (*logs.open (config)), describe (*store));
}

TEST (MessageLog, RemembersRemovedMessages) {
    Logs logs;
    auto store = logs.open ();
    for (int i = 0; i < 200; i++) {
        put (*store, "a");
    }
    for (int i = 2; i < 200; i += 3) {
        EXPECT_TRUE (store->remove (i));
        EXPECT_FALSE (store->flush ());
    }
    EXPECT_TRUE (store->remove (200));
    EXPECT_FALSE (store->flush ());
    // Without limits, which would hide a mistake.
    auto again = logs.open ();
    EXPECT_EQ (describe (*again), describe (*store));
    EXPECT_EQ (again->deleted (), store->deleted ());
}

// The rules are the same as in memory, whatever happens in between.
TEST (MessageLog, IsLikeMemory) {
    for (int seed = 1; seed <= 20; seed++) {
        std::mt19937 random (seed);
        const auto pick = [&random] (int max) {
            return static_cast<int> (random () % max);
        };
        Logs logs;
        logs.syncAlways = seed % 4 == 0;
        logs.isDelayed  = seed % 3 == 0;
        auto config =
        limits (pick (2) ? -1 : 20 + pick (200), pick (2) ? -1 : 1 + pick (10));
        MessageStore model (config);
        auto store = logs.open (config);
        std::string history;
        for (int i = 0; i < 1500 && !::testing::Test::HasFailure (); i++) {
            ASSERT_TRUE (store->log ()->prepare (300));
            const int action = pick (100);
            const std::string subject =
            pick (3) == 0 ? "often" : "s." + std::to_string (pick (40));
            const auto last = [&model] {
                return static_cast<int> (model.state ().lastSequence);
            };
            if (action < 85) {
                for (int count = 1 + pick (4); count > 0; count--) {
                    const std::string data (
                    pick (60), static_cast<char> ('a' + pick (26)));
                    const std::string headers = pick (3) == 0 ? "headers" : "";
                    EXPECT_EQ (store->store (subject, headers, data, i),
                    model.store (subject, headers, data, i));
                }
            } else if (action < 94) {
                const uint64_t sequence = 1 + pick (last () + 2);
                EXPECT_EQ (store->remove (sequence), model.remove (sequence));
            } else if (action < 96) {
                const std::string filter = pick (2) ? "s.*" :
                pick (2)                            ? subject :
                                                      "";
                const uint64_t before = pick (2) ? 0 : 1 + pick (last () + 5),
                               keep   = pick (30);
                EXPECT_EQ (store->purge (filter, before, keep),
                model.purge (filter, before, keep));
            } else if (action < 97) {
                store->expire (i, 300);
                model.expire (i, 300);
            } else if (action < 98) {
                config = limits (
                pick (2) ? -1 : 20 + pick (200), pick (2) ? -1 : 1 + pick (10));
                store->configure (config);
                model.configure (config);
            }
            EXPECT_FALSE (store->flush ());
            if (pick (20) == 0) {
                // A write that fails changes nothing.
                const FileSizeLimit limit (
                pick (2) ? 1 : fs::file_size (logs.files ().back ()) + pick (100));
                store->store (subject, "", std::string (200, 'x'), i);
                for (int count = pick (30); count > 0; count--) {
                    store->store ("s." + std::to_string (pick (40)), "", "lost", i);
                }
                EXPECT_EQ (store->flush (), last () + 1);
                EXPECT_EQ (describe (*store), describe (model)) << seed << " " << i;
            }
            if (action == 98) {
                store.reset ();
                store = logs.open (config);
            } else if (action == 99) {
                logs.finishWork ();
            }
            if (action > 97 || i % 50 == 0) {
                EXPECT_EQ (describe (*store), describe (model)) << seed << " " << i;
                // Like after a crash at this moment. Without the limits,
                // because they could hide a mistake.
                TemporaryDirectory copy;
                fs::copy (logs.directory.path, copy.path);
                EXPECT_EQ (describe (*logs.open (limits (), copy.path)), describe (model))
                << seed << " " << i;
            }
        }
        logs.waiting.clear ();
    }
}

TEST (MessageLog, SurvivesUnfinishedWrites) {
    Logs logs;
    logs.fileSize = 1'000'000;
    auto store    = logs.open ();
    // The state for every size of the file.
    std::map<uint64_t, std::string> states;
    const auto file = logs.files ().front ();
    for (int i = 0; i < 60; i++) {
        states[fs::file_size (file)] = describe (*store);
        if (i % 7 == 6) {
            store->remove (i / 2);
            EXPECT_FALSE (store->flush ());
        } else {
            put (*store, "a", std::string (i, 'x'));
        }
    }
    const std::string all = *readFile (file);
    for (size_t size = LogHeader::SIZE; size < all.size (); size++) {
        TemporaryDirectory copy;
        const auto path = copy.path / file.filename ();
        // Also with something else behind it. No zeros: records can end with them.
        std::ofstream (path, std::ios::binary)
        << all.substr (0, size) << std::string (size % 3 * 40, '?');
        auto again          = logs.open (limits (), copy.path);
        const auto expected = std::prev (states.upper_bound (size));
        ASSERT_EQ (describe (*again), expected->second) << size;
        // Goes on as if nothing had happened.
        put (*again, "new");
        ASSERT_EQ (fs::file_size (path), expected->first + 30 + 3 + 4);
        ASSERT_EQ (describe (*logs.open (limits (), copy.path)), describe (*again));
    }
}

TEST (MessageLog, SurvivesAnUnfinishedStart) {
    Logs logs;
    put (*logs.open (), "a");
    for (const std::string& content :
    { std::string (), std::string ("unfinished"), std::string (56, '\0') }) {
        std::ofstream (logs.directory.path / "0000000002.log") << content;
        std::ofstream (logs.directory.path / "0000000009.index") << "x";
        std::ofstream (logs.directory.path / "0000000001.log.tmp") << "x";
        auto store = logs.open ();
        EXPECT_EQ (describe (*store), "1-1 1 at 1: 1,1,a,,data a=1");
        EXPECT_EQ (logs.files ().size (), 1);
        EXPECT_FALSE (fs::exists (logs.directory.path / "0000000009.index"));
        EXPECT_TRUE (logs.files (".tmp").empty ());
    }
    fs::remove (logs.files ().front ());
    std::ofstream (logs.directory.path / "0000000007.log");
    put (*logs.open (), "a");
    EXPECT_EQ (logs.files ().front ().filename (), "0000000008.log");
}

TEST (MessageLog, LosesOnlyWhatIsDamaged) {
    Logs logs;
    auto store = logs.open ();
    for (int i = 0; i < 200; i++) {
        put (*store, "a", std::to_string (i));
    }
    const auto files = logs.files ();
    ASSERT_GT (files.size (), 3);
    // Inside of the first message of the second file.
    const auto content  = readLog (*readFile (files[1]), 3);
    const uint64_t lost = content.entries.front ().sequence;
    change (files[1], LogHeader::SIZE + 31);
    EXPECT_FALSE (store->find (lost));
    EXPECT_TRUE (store->find (lost + 1));
    // The index does not know about it.
    EXPECT_FALSE (logs.open ()->find (lost));
    fs::remove (logs.files (".index")[1]);
    {
        auto again = logs.open ();
        EXPECT_EQ (again->deleted (), std::vector<uint64_t>{ lost });
        EXPECT_EQ (again->state ().messages, 199);
        // Damaged files stay as they are.
        for (uint64_t i = lost + 1; i < lost + 30; i++) {
            again->remove (i);
        }
        EXPECT_FALSE (again->flush ());
        EXPECT_EQ (fs::file_size (files[1]), content.size);
    }
    // Everything else is still there without the start of a file.
    change (files[2], 3);
    EXPECT_EQ (logs.open ()->state ().messages, 170);
    change (files.back (), 3);
    EXPECT_EQ (logs.open ()->state ().messages, 170);
}

TEST (MessageLog, MakesMissingIndexesAgain) {
    Logs logs;
    auto store = logs.open ();
    for (int i = 0; i < 200; i++) {
        put (*store, "a");
    }
    const auto indexes = logs.files (".index");
    ASSERT_GT (indexes.size (), 2);
    fs::remove (indexes[0]);
    change (indexes[1], 30);
    // Of another file.
    fs::copy_file (indexes[1], indexes[2], fs::copy_options::overwrite_existing);
    EXPECT_EQ (describe (*logs.open ()), describe (*store));
    EXPECT_EQ (logs.files (".index"), indexes);
    for (const auto& index : indexes) {
        EXPECT_TRUE (decodeIndex (*readFile (index), 3));
    }
    // It does not matter when they can not be written.
    fs::remove (indexes[0]);
    fs::create_directory (indexes[0]);
    EXPECT_EQ (describe (*logs.open ()), describe (*store));
}

TEST (MessageLog, WipesMessages) {
    Logs logs;
    auto store = logs.open ();
    for (int i = 0; i < 100; i++) {
        put (*store, "a", "secret" + std::to_string (i) + ";");
    }
    ASSERT_GT (logs.files ().size (), 2);
    const auto files = [&logs] {
        std::string all;
        for (const auto& file : logs.files ()) {
            all += *readFile (file);
        }
        return all;
    };
    const auto wipe = [&store] (uint64_t sequence) {
        const auto location = store->locate (sequence);
        store->remove (sequence);
        EXPECT_FALSE (store->flush ());
        return store->log ()->wipe (sequence, location->place, location->size);
    };
    for (const uint64_t sequence : { 1, 2, 3, 10, 100 }) {
        EXPECT_TRUE (wipe (sequence));
        EXPECT_FALSE (files ().contains ("secret" + std::to_string (sequence - 1) + ";"));
    }
    EXPECT_TRUE (files ().contains ("secret50;"));
    EXPECT_EQ (describe (*logs.open ()), describe (*store));
    // Also without the old indexes.
    for (const auto& index : logs.files (".index")) {
        fs::remove (index);
    }
    EXPECT_EQ (describe (*logs.open ()), describe (*store));

    // When the file is gone already, or has something else there.
    EXPECT_TRUE (store->log ()->wipe (1, { 99, 0 }, 40));
    EXPECT_TRUE (store->log ()->wipe (1, store->locate (50)->place, 40));
    EXPECT_EQ (store->find (50)->data, "secret49;");
    {
        const FileSizeLimit limit (1);
        const auto location = store->locate (50);
        EXPECT_FALSE (store->log ()->wipe (50, location->place, location->size));
    }
    EXPECT_FALSE (MessageStore (limits ()).locate (1));
}

// New messages can get lost then, but not together with what they replace.
TEST (MessageLog, SurvivesPowerFailures) {
    constexpr int SEEDS = 10;
    const WatchedDisk watched;
    for (int seed = 1; seed <= SEEDS; seed++) {
        std::mt19937 random (seed);
        Logs logs;
        logs.isDelayed    = true;
        const auto config = limits (-1, 1);
        auto store        = logs.open (config);
        for (int i = 0; i < 30; i++) {
            put (*store, "s." + std::to_string (i));
        }
        store->log ()->startSync ();
        logs.finishWork ();
        for (int i = 0; i < 600; i++) {
            // A few stay for long, so that files are written again.
            put (*store, "s." + std::to_string (random () % (random () % 30 + 1)));
            if (random () % 100 == 0) {
                logs.finishWork ();
            }
            if (random () % 100 == 0) {
                // Killed, before it could do the rest.
                store.reset ();
                logs.waiting.clear ();
                store = logs.open (config);
            }
            if (i % 10 == 0) {
                TemporaryDirectory copy;
                WatchedDisk::copy (logs.files (), copy.path);
                const auto after = logs.open (config, copy.path)->state ();
                ASSERT_EQ (after.subjects, 30) << seed << " " << i;
                ASSERT_GE (after.lastSequence, 30);
            }
        }
    }
}

TEST (MessageLog, NeverUsesSequenceNumbersAgain) {
    const WatchedDisk watched;
    Logs logs;
    logs.isDelayed    = true;
    const auto config = limits (1);
    auto store        = logs.open (config);
    const auto safe   = [&] {
        TemporaryDirectory copy;
        WatchedDisk::copy (logs.files (), copy.path);
        return logs.open (config, copy.path)->state ().lastSequence;
    };
    uint64_t before = 0;
    for (int i = 0; i < 300; i++) {
        put (*store, "a");
        const uint64_t after = safe ();
        ASSERT_GE (after, before);
        before = after;
    }
    EXPECT_GT (before, 200);
    store->purge ("", 0, 0);
    EXPECT_EQ (safe (), 300);
}

// The system reports a failed sync only once, so it must not be tried again.
TEST (MessageLog, KeepsOldFilesWhenSyncingFails) {
    const WatchedDisk watched;
    Logs logs;
    const auto config = limits (-1, 1);
    auto store        = logs.open (config);
    put (*store, "a");
    put (*store, "b");
    store->log ()->startSync ();
    disk.isBroken = true;
    put (*store, "b");
    store->log ()->startSync ();
    disk.isBroken = false;
    for (int i = 0; i < 200; i++) {
        put (*store, "b");
    }
    EXPECT_GT (logs.files ().size (), 5);
    const auto location = store->locate (1);
    store->remove (1);
    EXPECT_FALSE (store->flush ());
    EXPECT_FALSE (store->log ()->wipe (1, location->place, location->size));
    EXPECT_EQ (store->log ()->error (), "input/output error");
    // Starting again reads what is really there.
    const std::string before = describe (*store);
    store.reset ();
    store = logs.open (config);
    EXPECT_EQ (describe (*store), before);
    EXPECT_LE (logs.files ().size (), 2);
    EXPECT_EQ (store->purge ("", 0, 0), 1);
}

// Otherwise the next start would think that the file is safe.
TEST (MessageLog, HasNoIndexForUnsafeFiles) {
    const WatchedDisk watched;
    Logs logs;
    logs.isDelayed = true;
    auto store     = logs.open ();
    while (logs.files ().size () < 4) {
        put (*store, "a");
    }
    store.reset ();
    disk.isBroken = true;
    logs.finishWork ();
    EXPECT_TRUE (logs.files (".index").empty ());
    // The same when the next server tries it.
    store         = logs.open ();
    disk.isBroken = false;
    logs.finishWork ();
    EXPECT_TRUE (logs.files (".index").empty ());

    store.reset ();
    logs.waiting.clear ();
    store = logs.open ();
    // Safe already when the work starts.
    TemporaryDirectory copy;
    WatchedDisk::copy (logs.files (), copy.path);
    for (const auto& path : logs.files ()) {
        if (path != logs.files ().back ()) {
            EXPECT_EQ (readFile (copy.path / path.filename ()), readFile (path));
        }
    }
    logs.finishWork ();
    EXPECT_EQ (logs.files (".index").size (), 3);
}

TEST (MessageLog, PurgesWithoutLosingItsPlaceWhenSyncingFails) {
    for (const bool isFull : { false, true }) {
        const WatchedDisk watched;
        Logs logs;
        auto store = logs.open ();
        while (logs.files ().size () < 4) {
            put (*store, "a");
        }
        const uint64_t last = store->state ().lastSequence;
        store->log ()->startSync ();
        const auto afterPowerFailure = [&] {
            TemporaryDirectory copy;
            WatchedDisk::copy (logs.files (), copy.path);
            return logs.open (limits (), copy.path)->state ().lastSequence;
        };
        ASSERT_EQ (afterPowerFailure (), last);
        put (*store, "a");
        disk.isBroken = true;
        {
            const FileSizeLimit limit (isFull ? 10 : 1'000'000);
            EXPECT_EQ (store->purge ("", 0, 0), last + 1);
        }
        disk.isBroken = false;
        EXPECT_GE (logs.files ().size (), 4);
        EXPECT_GE (afterPowerFailure (), last);
        EXPECT_FALSE (store->flush ());
        EXPECT_EQ (store->state ().messages, 0);
        put (*store, "b");
        EXPECT_GE (afterPowerFailure (), last);
        const std::string before = describe (*store);
        // The old files are only dead weight, and go when it works again.
        store.reset ();
        store = logs.open ();
        EXPECT_EQ (describe (*store), before);
        EXPECT_LE (logs.files ().size (), 2);
    }
}

// Then the file is a new one all the same.
TEST (MessageLog, MakesFilesSmallerWhenNamesAreNotSafe) {
    Logs logs;
    const auto config = limits (-1, 1);
    auto store        = logs.open (config);
    for (int i = 0; i < 40; i++) {
        put (*store, "first." + std::to_string (i));
    }
    disk.forgetsNames = true;
    // Fills files with messages of which most are replaced.
    for (int i = 0; i < 400; i++) {
        put (*store, i % 20 == 0 ? "rare." + std::to_string (i) : "often");
        ASSERT_EQ (store->countSubjects (">").size (), store->state ().messages);
        for (auto message = store->findNext ("", 0); message;
             message      = store->findNext ("", message->sequence + 1)) {
            ASSERT_EQ (message->data, "data");
        }
    }
    disk              = {};
    uint64_t readable = 0;
    for (uint64_t i = 1; i <= store->state ().lastSequence; i++) {
        readable += store->find (i).has_value ();
    }
    EXPECT_EQ (readable, store->state ().messages);
    EXPECT_EQ (describe (*logs.open (config)), describe (*store));
}

TEST (File, SaysWhetherANewFileIsSafe) {
    TemporaryDirectory directory;
    const auto path = directory.path / "file";
    EXPECT_TRUE (replaceFile (path, "old"));
    disk.forgetsNames = true;
    EXPECT_FALSE (replaceFile (path, "new"));
    EXPECT_FALSE (syncDirectory (directory.path));
    disk = {};
    EXPECT_EQ (readFile (path), "new");
}

TEST (MessageLog, StaysNewWhenTheFirstMessageIsLost) {
    for (const uint64_t first : { 0, 1, 7 }) {
        Logs logs;
        auto config          = limits ();
        config.firstSequence = first;
        auto store           = logs.open (config);
        const auto before    = store->state ();
        {
            const FileSizeLimit limit (LogHeader::SIZE);
            store->store ("a", "", "x", 1);
            store->store ("a", "", "y", 1);
            EXPECT_EQ (store->flush (), std::max<uint64_t> (first, 1));
        }
        EXPECT_EQ (store->state ().firstSequence, before.firstSequence);
        EXPECT_EQ (store->state ().lastSequence, before.lastSequence);
        EXPECT_FALSE (store->flush ());
        EXPECT_EQ (describe (*logs.open (config)), describe (*store));
        put (*store, "a");
        EXPECT_EQ (store->state ().lastSequence, std::max<uint64_t> (first, 1));
        EXPECT_EQ (describe (*logs.open (config)), describe (*store));
    }
}

// Must not remove old messages for new ones that find no space.
TEST (MessageLog, KeepsNotes) {
    Logs logs;
    auto store = logs.open ();
    store->log ()->note ("a", "1");
    store->log ()->note ("b", std::string (300, 'x'));
    put (*store, "s");
    EXPECT_EQ (logs.open ()->log ()->notesUntil (), 1);
    // Also in many files, where only some of them change.
    for (int i = 2; i < 200; i++) {
        store->log ()->note ("a", std::to_string (i));
        put (*store, "s", "much more data for each message");
    }
    EXPECT_GT (logs.files ().size (), 2);
    const Notes expected{ { "a", "199" }, { "b", std::string (300, 'x') } };
    EXPECT_EQ (logs.open ()->log ()->notes (), expected);

    // Without any message, and after everything was removed.
    store = logs.open ();
    EXPECT_GT (store->purge ("", 0, 0), 0);
    ASSERT_FALSE (store->flush ());
    EXPECT_EQ (logs.open ()->log ()->notes (), expected);
    store->log ()->note ("b", "");
    ASSERT_FALSE (store->flush ());
    store = logs.open ();
    EXPECT_EQ (store->log ()->notes (), (Notes{ { "a", "199" } }));
    EXPECT_EQ (store->state ().lastSequence, 199);
}

TEST (MessageLog, FindsNotesInAnOlderFile) {
    Logs logs;
    auto store = logs.open ();
    for (int i = 1; i < 60; i++) {
        store->log ()->note ("a", std::to_string (i));
        put (*store, "s", "much more data for each message");
    }
    store.reset ();
    const auto files = logs.files ();
    ASSERT_GT (files.size (), 2);
    // Its start never reached the disk, or only a part of it.
    const std::string content = *readFile (files.back ());
    for (const size_t size : { size_t{ 0 }, LogHeader::SIZE }) {
        std::ofstream (files.back (), std::ios::binary) << content.substr (0, size);
        store           = logs.open ();
        const auto last = store->state ().lastSequence;
        EXPECT_LT (last, 59);
        EXPECT_EQ (store->log ()->notes ().at ("a"), std::to_string (last));
        // What comes now is complete again.
        store->log ()->note ("b", "new");
        put (*store, "s");
        store = logs.open ();
        EXPECT_EQ (store->log ()->notes (),
        (Notes{ { "a", std::to_string (last) }, { "b", "new" } }));
        for (const auto& path : logs.files ()) {
            if (path > files.back ()) {
                fs::remove (path);
            }
        }
    }
}

TEST (MessageLog, LosesNotesTogetherWithTheirMessages) {
    Logs logs;
    auto store = logs.open ();
    const WatchedDisk watched;
    for (int i = 1; i < 100; i++) {
        store->log ()->note ("a", std::to_string (i));
        put (*store, "s", "much more data for each message");
        if (i % 7 == 0) {
            ASSERT_TRUE (store->log ()->syncNow ());
        }
        TemporaryDirectory after;
        WatchedDisk::copy (logs.files (), after.path);
        const auto left   = logs.open (limits (), after.path);
        const auto& notes = left->log ()->notes ();
        EXPECT_EQ (notes.empty () ? "0" : notes.at ("a"),
        std::to_string (left->state ().lastSequence));
    }
    // And when they can not be written at all.
    const std::string before = describe (*store);
    ASSERT_TRUE (store->log ()->prepare (1000));
    {
        const FileSizeLimit limit (0);
        store->log ()->note ("a", "x");
        EXPECT_TRUE (store->store ("s", "", "data", 1));
        EXPECT_TRUE (store->flush ());
    }
    EXPECT_EQ (describe (*store), before);
    EXPECT_EQ (store->log ()->notes ().at ("a"), "99");
    put (*store, "s");
    EXPECT_EQ (logs.open ()->log ()->notes ().at ("a"), "99");
}

TEST (MessageLog, RefusesMessagesOnAFullDisk) {
    Logs logs;
    logs.fileSize     = 1'000'000;
    const auto config = limits (3);
    auto store        = logs.open (config);
    for (int i = 0; i < 5; i++) {
        put (*store, "a");
    }
    const std::string before = describe (*store);
    {
        // More than any disk has.
        EXPECT_FALSE (store->log ()->prepare (uint64_t{ 1 } << 62));
        const FileSizeLimit limit (fs::file_size (logs.files ().front ()) + 20);
        EXPECT_EQ (store->log ()->error (), "file too large");
        // Without asking before. The start of it fits.
        store->store ("b", "", "lost", 9);
        store->store ("c", "", "lost", 9);
        EXPECT_EQ (store->flush (), 6);
        EXPECT_FALSE (store->find (6));
        EXPECT_EQ (store->state ().lastSequence, 5);
        EXPECT_EQ (store->state ().lastTime, 1);
        // Purging works, but maybe not for ever.
        EXPECT_FALSE (store->remove (4) && !store->flush ());
    }
    EXPECT_EQ (describe (*logs.open (config)), before);
    put (*store, "d");
    EXPECT_EQ (describe (*store), "3-6 3 at 1: 3,1,a,,data 5,1,a,,data 6,1,d,,data a=2 d=1");
    EXPECT_EQ (describe (*logs.open (config)), describe (*store));
    EXPECT_EQ (store->store ("e", "", std::string (MAX_RECORD, 'x'), 1),
    std::unexpected (MessageStore::Error::TooLarge));
}

// Must not be forgotten when old messages come back.
TEST (MessageLog, StillRemovesWhatCouldNotBeWritten) {
    Logs logs;
    const auto config = limits (3);
    auto store        = logs.open (config);
    for (int i = 0; i < 3; i++) {
        put (*store, "a");
    }
    {
        const FileSizeLimit limit (1);
        store->remove (2);
        EXPECT_TRUE (store->flush ());
        for (int i = 0; i < 5; i++) {
            store->store ("b", "", "lost", 1);
        }
        EXPECT_EQ (store->flush (), 4);
    }
    EXPECT_EQ (describe (*store), "1-3 2 at 1: 1,1,a,,data 3,1,a,,data a=2");
    EXPECT_FALSE (store->flush ());
    EXPECT_EQ (describe (*logs.open (config)), describe (*store));
}

TEST (MessageLog, CanBePurgedOnAFullDisk) {
    Logs logs;
    auto store = logs.open ();
    for (int i = 0; i < 100; i++) {
        put (*store, "a");
    }
    ASSERT_GT (logs.files ().size (), 2);
    {
        const FileSizeLimit limit (10);
        EXPECT_EQ (store->purge ("", 0, 0), 100);
        EXPECT_EQ (logs.files ().size (), 1);
        EXPECT_TRUE (store->flush ());
    }
    EXPECT_FALSE (store->flush ());
    EXPECT_EQ (describe (*logs.open ()), "101-100 0 at 1:");
    put (*store, "b");
    EXPECT_EQ (describe (*logs.open ()), describe (*store));
}

TEST (MessageLog, NeedsItsDirectory) {
    Logs logs;
    EXPECT_THROW (logs.open (limits (), logs.directory.path / "missing"), std::system_error);
    auto store = logs.open ();
    put (*store, "a");
    // Finished files can get lost while the server runs.
    logs.fileSize = 10;
    store         = logs.open ();
    put (*store, "b");
    EXPECT_EQ (logs.files ().size (), 2);
    fs::remove (logs.files ().front ());
    EXPECT_FALSE (store->find (1));
    EXPECT_TRUE (store->find (2));
}

TEST (File, SaysWhatIsWrong) {
    TemporaryDirectory directory;
    const auto path = directory.path / "file";
    EXPECT_THROW (File (path, File::Mode::Read), std::system_error);
    EXPECT_FALSE (readFile (path));
    EXPECT_FALSE (readFile (directory.path));
    EXPECT_THROW (replaceFile (directory.path / "missing" / "file", "x"), std::system_error);
    EXPECT_FALSE (syncDirectory (directory.path / "missing"));
    replaceFile (path, "old");
    replaceFile (path, "new");
    EXPECT_EQ (readFile (path), "new");
    EXPECT_THROW (File (path, File::Mode::Create), std::system_error);
    {
        const FileSizeLimit limit (2);
        EXPECT_THROW (replaceFile (path, "larger"), std::system_error);
    }
    EXPECT_EQ (readFile (path), "new");
    File file (path, File::Mode::Write), same (path, File::Mode::Read);
    char data[8];
    EXPECT_FALSE (file.read (0, data, sizeof (data)));
    EXPECT_FALSE (same.write (0, "x"));
    EXPECT_TRUE (file.lock ());
    EXPECT_FALSE (same.lock ());
}

namespace {

void putBatch (MessageStore& store,
const std::vector<std::string>& subjects,
const std::string& data) {
    ASSERT_TRUE (store.log ()->prepare (2000 + subjects.size () * 2 * data.size ()));
    store.startBatch ();
    for (const auto& subject : subjects) {
        ASSERT_TRUE (store.store (subject, "", data, 1));
    }
    ASSERT_FALSE (store.flush ());
}

} // namespace

TEST (MessageLog, KeepsBatches) {
    Logs logs;
    const auto config = limits (-1, 1);
    auto store        = logs.open (config);
    for (int i = 0; i < 100; i++) {
        putBatch (*store, { "a", "b", "s." + std::to_string (i / 10) }, std::to_string (i));
        ASSERT_EQ (store->findLast ("a")->data, std::to_string (i));
        put (*store, "c");
    }
    // Most files were written again.
    ASSERT_GT (logs.files ().back ().filename (), "0000000010.log");
    EXPECT_LT (logs.files ().size (), 15);
    EXPECT_EQ (describe (*logs.open (config)), describe (*store));
    for (const auto& index : logs.files (".index")) {
        fs::remove (index);
    }
    store = logs.open (config);
    EXPECT_EQ (store->state ().subjects, 13);
    EXPECT_EQ (store->findLast ("s.3")->data, "39");
}

TEST (MessageLog, TakesBackBatchesOnAFullDisk) {
    Logs logs;
    logs.fileSize     = 1'000'000;
    const auto config = limits (-1, 1);
    auto store        = logs.open (config);
    putBatch (*store, { "a", "b" }, "old");
    const std::string before = describe (*store);
    {
        const FileSizeLimit limit (fs::file_size (logs.files ().front ()) + 80);
        store->startBatch ();
        store->store ("a", "", "new", 2);
        store->store ("b", "", "new", 2);
        EXPECT_EQ (store->flush (), 3);
        EXPECT_EQ (describe (*store), before);
    }
    EXPECT_EQ (describe (*logs.open (config)), before);
    // The next one is not in a batch any more.
    put (*store, "a");
    EXPECT_FALSE (readLog (*readFile (logs.files ().front ()), 3).damaged);
    EXPECT_EQ (describe (*logs.open (config)), describe (*store));
}

// A torn write of one message must not destroy the others.
TEST (MessageLog, WipesMessagesOfBatches) {
    for (const bool isFinished : { false, true }) {
        Logs logs;
        logs.fileSize = isFinished ? 300 : 1'000'000;
        auto store    = logs.open ();
        putBatch (*store, { "a", "b", "c", "d" }, "secret" + std::string (100, '.'));
        const auto path = logs.files ().front ();
        if (isFinished) {
            put (*store, "e");
            ASSERT_EQ (logs.files ().size (), 2);
        }
        const auto wipe = [&store] (uint64_t sequence) {
            const auto location = store->locate (sequence);
            store->remove (sequence);
            EXPECT_FALSE (store->flush ());
            return store->log ()->wipe (sequence, location->place, location->size);
        };
        const auto secrets = [&path] {
            const std::string content = *readFile (path);
            int count                 = 0;
            for (size_t at = 0;
                 (at = content.find ("secret", at)) != std::string::npos; at++) {
                count++;
            }
            return count;
        };
        const auto before = *store->locate (4);
        {
            // Nothing is changed when the others would not be safe.
            const FileSizeLimit limit (fs::file_size (path) + 5);
            const auto location = store->locate (1);
            EXPECT_FALSE (store->log ()->wipe (1, location->place, location->size));
            EXPECT_EQ (secrets (), 4);
        }
        EXPECT_TRUE (wipe (2));
        EXPECT_EQ (secrets (), 3);
        const auto size = fs::file_size (path);
        EXPECT_TRUE (wipe (1));
        EXPECT_EQ (secrets (), 2);
        if (isFinished) {
            // Once is enough for the whole file.
            EXPECT_EQ (fs::file_size (path), size);
        }
        EXPECT_EQ (describe (*logs.open ()), describe (*store));
        for (const auto& index : logs.files (".index")) {
            fs::remove (index);
        }
        EXPECT_EQ (describe (*logs.open ()), describe (*store));
        // Power fails while it overwrites the third one.
        const auto third = store->locate (3)->place.offset;
        EXPECT_EQ (third < before.place.offset, true);
        change (path, third + 40);
        for (const auto& index : logs.files (".index")) {
            fs::remove (index);
        }
        const auto again = logs.open ();
        EXPECT_FALSE (again->find (3));
        ASSERT_TRUE (again->find (4));
        EXPECT_TRUE (again->find (4)->data.starts_with ("secret"));
    }
}

// Each batch gives all subjects the same value.
TEST (MessageLog, KeepsBatchesCompleteAfterPowerFailures) {
    constexpr int SEEDS = 20;
    const std::vector<std::string> subjects{ "a", "b", "c", "d" };
    for (int seed = 1; seed <= SEEDS; seed++) {
        const WatchedDisk watched;
        // Parts in the middle can be lost as well.
        const bool hasHoles = seed % 2 == 0;
        std::mt19937 random (seed);
        Logs logs;
        logs.isDelayed    = true;
        const auto config = limits (-1, 1);
        auto store        = logs.open (config);
        putBatch (*store, subjects, "start");
        store->log ()->startSync ();
        logs.finishWork ();
        for (int i = 0; i < 300; i++) {
            putBatch (*store, subjects,
            std::to_string (i) + std::string (random () % 200, ' '));
            if (random () % 3 == 0) {
                put (*store, "other");
            }
            if (random () % 50 == 0) {
                store->log ()->startSync ();
                logs.finishWork ();
            }
            if (random () % 50 == 0) {
                store.reset ();
                logs.waiting.clear ();
                store = logs.open (config);
            }
            if (i % 5 > 0) {
                continue;
            }
            TemporaryDirectory copy;
            WatchedDisk::copy (logs.files (), copy.path);
            bool isCut = false;
            for (const auto& path : logs.files ()) {
                // Some of what was not synced can be there.
                const auto all = *readFile (path);
                auto after     = *readFile (copy.path / path.filename ());
                if (!hasHoles && !isCut && all.size () > after.size ()) {
                    // Everything before that is there, also in other files.
                    after = all.substr (0,
                    after.size () + random () % (all.size () - after.size ()));
                    isCut = true;
                }
                constexpr size_t BLOCK = 64;
                for (size_t at = after.size (); hasHoles && at < all.size (); at += BLOCK) {
                    const size_t size = std::min (BLOCK, all.size () - at);
                    after += random () % 10 == 0 ? std::string (size, '\0') :
                                                   all.substr (at, size);
                }
                std::ofstream (copy.path / path.filename (), std::ios::binary) << after;
            }
            const auto after = logs.open (config, copy.path);
            const auto value = [&after] (const std::string& subject) {
                const auto message = after->findLast (subject);
                return message ? std::string (message->data) : "";
            };
            ASSERT_TRUE (hasHoles || !value ("a").empty ()) << seed << " " << i;
            for (const auto& subject : subjects) {
                ASSERT_EQ (value (subject), value ("a")) << seed << " " << i;
            }
        }
    }
}
