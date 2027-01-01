#include "message_store.h"
#include <algorithm>
#include <gtest/gtest.h>
#include <random>
#include <ranges>

using namespace stanxx;

namespace {

StreamConfig limits (int64_t messages = -1, int64_t bytes = -1, int64_t perSubject = -1) {
    StreamConfig config;
    config.maxMessages           = messages;
    config.maxBytes              = bytes;
    config.maxMessagesPerSubject = perSubject;
    return config;
}

StreamConfig refusing (StreamConfig config) {
    config.discard = StreamConfig::Discard::New;
    return config;
}

// Every message is stored at its sequence number as time.
void fill (MessageStore& store, std::initializer_list<const char*> subjects) {
    for (const char* subject : subjects) {
        const auto next = static_cast<Timestamp> (store.state ().lastSequence + 1);
        ASSERT_TRUE (store.store (subject, "", "x", next));
    }
}

std::vector<uint64_t> sequences (const MessageStore& store, std::string_view filter = "") {
    std::vector<uint64_t> result;
    for (auto message = store.findNext (filter, 0); message;
         message      = store.findNext (filter, message->sequence + 1)) {
        result.push_back (message->sequence);
    }
    return result;
}

using Sequences = std::vector<uint64_t>;

} // namespace

TEST (MessageStore, ReturnsWhatItStored) {
    MessageStore store (limits ());
    EXPECT_EQ (store.store ("a.b", "NATS/1.0\r\n\r\n", "data", 5), 1);
    EXPECT_EQ (store.store ("c", "", "", 6), 2);
    const auto message = store.find (1);
    ASSERT_TRUE (message);
    EXPECT_EQ (message->subject, "a.b");
    EXPECT_EQ (message->headers, "NATS/1.0\r\n\r\n");
    EXPECT_EQ (message->data, "data");
    EXPECT_EQ (message->time, 5);
    EXPECT_EQ (store.find (2)->data, "");
    EXPECT_FALSE (store.find (0));
    EXPECT_FALSE (store.find (3));

    const auto state = store.state ();
    EXPECT_EQ (state.messages, 2);
    EXPECT_EQ (state.bytes, 3 + 12 + 4 + 16 + 1 + 16);
    EXPECT_EQ (state.firstSequence, 1);
    EXPECT_EQ (state.lastSequence, 2);
    EXPECT_EQ (state.firstTime, 5);
    EXPECT_EQ (state.lastTime, 6);
    EXPECT_EQ (state.subjects, 2);
}

TEST (MessageStore, StartsEmpty) {
    const MessageStore store (limits ());
    EXPECT_EQ (store.state ().firstSequence, 0);
    EXPECT_EQ (store.state ().lastSequence, 0);
    EXPECT_FALSE (store.state ().firstTime);
    EXPECT_FALSE (MessageStore (limits ()).nextExpiry (1));
    EXPECT_FALSE (store.findLast (">"));
    EXPECT_FALSE (store.findLast ("a"));
    EXPECT_FALSE (store.findNext ("a", 0));
}

TEST (MessageStore, CanStartLater) {
    StreamConfig config  = limits ();
    config.firstSequence = 100;
    MessageStore store (config);
    EXPECT_EQ (store.state ().firstSequence, 100);
    EXPECT_EQ (store.state ().lastSequence, 99);
    fill (store, { "a" });
    EXPECT_EQ (sequences (store), Sequences{ 100 });
}

TEST (MessageStore, RemovesOldMessagesOverTheLimits) {
    MessageStore byCount (limits (2));
    fill (byCount, { "a", "b", "c" });
    EXPECT_EQ (sequences (byCount), (Sequences{ 2, 3 }));

    // 18 bytes each.
    MessageStore bySize (limits (-1, 40));
    fill (bySize, { "a", "b", "c" });
    EXPECT_EQ (sequences (bySize), (Sequences{ 2, 3 }));
    // Does not fit at all.
    bySize.store ("a", "", std::string (100, 'x'), 4);
    EXPECT_EQ (sequences (bySize), Sequences{});
    EXPECT_EQ (bySize.state ().firstSequence, 5);

    MessageStore bySubject (limits (-1, -1, 1));
    fill (bySubject, { "a", "b", "a", "a" });
    EXPECT_EQ (sequences (bySubject), (Sequences{ 2, 4 }));
}

TEST (MessageStore, RefusesNewMessagesOverTheLimits) {
    using enum MessageStore::Error;
    const auto errorFor = [] (StreamConfig config, std::string_view subject,
                          size_t size = 1) {
        MessageStore store (refusing (std::move (config)));
        fill (store, { "a", "b" });
        const auto result = store.store (subject, "", std::string (size, 'x'), 3);
        EXPECT_EQ (store.state ().lastSequence, result ? 3 : 2);
        return result ? std::nullopt : std::optional (result.error ());
    };
    EXPECT_EQ (errorFor (limits (2), "a"), MaxMessages);
    EXPECT_EQ (errorFor (limits (3), "a"), std::nullopt);
    EXPECT_EQ (errorFor (limits (-1, 40), "a"), MaxBytes);
    // Takes the place of an older one.
    EXPECT_EQ (errorFor (limits (2, 36, 1), "a"), std::nullopt);
    EXPECT_EQ (errorFor (limits (2, 36, 1), "c"), MaxMessages);
    EXPECT_EQ (errorFor (limits (2, 36, 1), "a", 2), MaxBytes);

    StreamConfig perSubject         = limits (-1, -1, 1);
    perSubject.discardNewPerSubject = true;
    EXPECT_EQ (errorFor (perSubject, "a"), MaxMessagesPerSubject);
    EXPECT_EQ (errorFor (perSubject, "c"), std::nullopt);
}

TEST (MessageStore, AppliesNewLimits) {
    MessageStore store (limits ());
    fill (store, { "a", "a", "b", "a", "b" });
    store.configure (limits (-1, -1, 1));
    EXPECT_EQ (sequences (store), (Sequences{ 4, 5 }));
    store.configure (limits (1));
    EXPECT_EQ (sequences (store), Sequences{ 5 });
}

TEST (MessageStore, RemovesSingleMessages) {
    MessageStore store (limits ());
    fill (store, { "a", "b", "a", "b" });
    EXPECT_TRUE (store.remove (3));
    EXPECT_FALSE (store.remove (3));
    EXPECT_FALSE (store.remove (9));
    EXPECT_EQ (store.deleted (), Sequences{ 3 });
    EXPECT_EQ (store.findLast ("a")->sequence, 1);
    EXPECT_TRUE (store.remove (1));
    EXPECT_EQ (store.state ().firstSequence, 2);
    EXPECT_EQ (store.state ().subjects, 1);
    EXPECT_TRUE (store.remove (4));
    EXPECT_EQ (store.deleted (), (Sequences{ 3, 4 }));
    // Like in nats-server.
    EXPECT_FALSE (store.findLast (">"));
    EXPECT_EQ (store.findLast ("b")->sequence, 2);
    EXPECT_TRUE (store.remove (2));
    EXPECT_EQ (store.state ().firstSequence, 5);
    EXPECT_EQ (store.state ().bytes, 0);
    EXPECT_EQ (store.deleted (), Sequences{});
}

TEST (MessageStore, FindsBySubject) {
    MessageStore store (limits ());
    fill (store, { "a.1", "b", "a.2", "a.1", "b" });
    EXPECT_EQ (sequences (store, "a.*"), (Sequences{ 1, 3, 4 }));
    EXPECT_EQ (sequences (store, "a.1"), (Sequences{ 1, 4 }));
    EXPECT_EQ (sequences (store, ">"), (Sequences{ 1, 2, 3, 4, 5 }));
    EXPECT_EQ (store.findLast ("a.*")->sequence, 4);
    EXPECT_EQ (store.findLast ("")->sequence, 5);
    EXPECT_EQ (store.countSubjects ("a.*"),
    (std::map<std::string, uint64_t>{ { "a.1", 2 }, { "a.2", 1 } }));
    EXPECT_EQ (store.countSubjects ("b").at ("b"), 2);
}

TEST (MessageStore, FindsByTime) {
    MessageStore store (limits ());
    fill (store, { "a", "a", "a" });
    store.remove (2);
    EXPECT_EQ (store.sequenceAt (0), 1);
    EXPECT_EQ (store.sequenceAt (2), 3);
    EXPECT_EQ (store.sequenceAt (4), 4);
    for (int i = 0; i < 100; i++) {
        fill (store, { "a" });
    }
    for (const Timestamp time : { 4, 31, 32, 63, 64, 103 }) {
        EXPECT_EQ (store.sequenceAt (time), time);
    }
    EXPECT_EQ (store.sequenceAt (104), 104);
}

TEST (MessageStore, Purges) {
    const auto purge = [] (std::string_view filter, uint64_t sequence,
                       uint64_t keep, uint64_t purged) {
        MessageStore store (limits ());
        fill (store, { "a", "b", "a", "b", "a" });
        EXPECT_EQ (store.purge (filter, sequence, keep), purged);
        return sequences (store);
    };
    EXPECT_EQ (purge ("", 0, 0, 5), Sequences{});
    EXPECT_EQ (purge ("", 1, 0, 0), (Sequences{ 1, 2, 3, 4, 5 }));
    EXPECT_EQ (purge ("", 3, 0, 2), (Sequences{ 3, 4, 5 }));
    EXPECT_EQ (purge (">", 0, 2, 3), (Sequences{ 4, 5 }));
    EXPECT_EQ (purge ("", 0, 9, 0), (Sequences{ 1, 2, 3, 4, 5 }));
    EXPECT_EQ (purge ("a", 0, 0, 3), (Sequences{ 2, 4 }));
    EXPECT_EQ (purge ("a", 0, 1, 2), (Sequences{ 2, 4, 5 }));
    EXPECT_EQ (purge ("a", 4, 0, 2), (Sequences{ 2, 4, 5 }));
    EXPECT_EQ (purge ("c", 0, 0, 0), (Sequences{ 1, 2, 3, 4, 5 }));
}

TEST (MessageStore, PurgingMovesTheNextSequence) {
    MessageStore store (limits ());
    fill (store, { "a", "a" });
    EXPECT_EQ (store.purge ("", 10, 0), 2);
    EXPECT_EQ (store.state ().firstSequence, 10);
    EXPECT_EQ (store.state ().lastSequence, 9);
    EXPECT_EQ (store.purge ("", 5, 0), 0);
    fill (store, { "a" });
    EXPECT_EQ (sequences (store), Sequences{ 10 });
}

TEST (MessageStore, RemovesOldTimes) {
    MessageStore store (limits ());
    fill (store, { "a", "b", "c" });
    store.expire (3, 1);
    EXPECT_EQ (sequences (store), Sequences{ 3 });
    EXPECT_EQ (store.nextExpiry (10), 13);
}

// Against the simplest thing that could work.
TEST (MessageStore, BehavesLikeAList) {
    std::mt19937 random (1);
    const auto below = [&random] (uint32_t max) { return random () % max; };
    for (int round = 0; round < 20; round++) {
        const auto perSubject =
        static_cast<int64_t> (below (4) == 0 ? below (5) + 1 : 0);
        const auto most = static_cast<int64_t> (below (2) ? below (60) + 1 : 0);
        MessageStore store (limits (most, -1, perSubject));
        std::map<uint64_t, std::string> expected;
        uint64_t last = 0;
        for (int step = 0; step < 1000; step++) {
            const std::string subject = "s." + std::to_string (below (6));
            if (below (10) < 7) {
                store.store (subject, "", "", step);
                expected[++last] = subject;
                const auto count =
                std::ranges::count (expected | std::views::values, subject);
                if (perSubject > 0 && count > perSubject) {
                    expected.erase (std::ranges::find (expected, subject,
                    &std::pair<const uint64_t, std::string>::second));
                }
                if (most > 0 && expected.size () > static_cast<size_t> (most)) {
                    expected.erase (expected.begin ());
                }
            } else if (below (50) == 0) {
                const uint64_t keep = below (5);
                uint64_t left = std::ranges::count (expected | std::views::values, subject);
                for (auto it = expected.begin (); it != expected.end () && left > keep;) {
                    if (it->second == subject) {
                        it = expected.erase (it);
                        left--;
                    } else {
                        ++it;
                    }
                }
                store.purge (subject, 0, keep);
            } else {
                const uint64_t sequence =
                last - below (std::min<uint64_t> (last, 80) + 1);
                EXPECT_EQ (store.remove (sequence), expected.erase (sequence) > 0);
            }
        }
        const auto known = expected | std::views::keys;
        EXPECT_EQ (sequences (store), Sequences (known.begin (), known.end ()));
        EXPECT_EQ (store.state ().messages, expected.size ());
        EXPECT_EQ (store.state ().bytes, expected.size () * 19);
        for (const auto& [subject, count] : store.countSubjects (">")) {
            EXPECT_EQ (count, std::ranges::count (expected | std::views::values, subject));
            EXPECT_EQ (sequences (store, subject).size (), count);
        }
    }
}

// The same as in nats-server.
TEST (MessageStore, KeepsOldMessagesWhenItRefusesNewOnes) {
    StreamConfig config;
    config.discard     = StreamConfig::Discard::New;
    config.maxMessages = 3;
    MessageStore store (config);
    fill (store, { "a", "a", "a" });
    config.maxMessages = 1;
    store.configure (config);
    EXPECT_EQ (store.state ().messages, 3);
    EXPECT_FALSE (store.store ("a", "", "", 4));
    config.discard = StreamConfig::Discard::Old;
    store.configure (config);
    EXPECT_EQ (store.state ().messages, 1);
}

TEST (MessageStore, CountsLikeASearch) {
    MessageStore store (limits ());
    std::mt19937 random (1);
    for (int i = 0; i < 400; i++) {
        ASSERT_TRUE (store.store ("a." + std::to_string (random () % 5), "", "", i + 1));
    }
    for (int i = 0; i < 150; i++) {
        store.remove (1 + random () % 400);
    }
    for (const char* filter : { "", ">", "a.*", "a.1", "b" }) {
        for (uint64_t start = 0; start <= 402; start++) {
            Sequences expected;
            for (const uint64_t sequence : sequences (store, filter)) {
                if (sequence >= start) {
                    expected.push_back (sequence);
                }
            }
            EXPECT_EQ (store.count (filter, start), expected.size ())
            << filter << " " << start;
            Sequences found;
            store.visit (filter, start, [&found] (const StoredMessage* message) {
                found.push_back (message->sequence);
                return found.size () < 20;
            });
            expected.resize (std::min<size_t> (expected.size (), 20));
            EXPECT_EQ (found, expected);
        }
    }
    EXPECT_EQ (MessageStore (limits ()).count (">", 0), 0);
}

TEST (MessageStore, FindsTheLastOfEachSubject) {
    MessageStore store (limits ());
    fill (store, { "a", "b", "a", "c", "b" });
    EXPECT_EQ (store.findLastOfEach ({ ">" }, UINT64_MAX, 3), (Sequences{ 3, 4, 5 }));
    EXPECT_EQ (store.findLastOfEach ({ ">" }, 5, 2), std::nullopt);
    EXPECT_EQ (store.findLastOfEach ({ ">", "a" }, 3, 3), (Sequences{ 2, 3 }));
    EXPECT_EQ (store.findLastOfEach ({ "b", "a" }, 1, 3), Sequences{ 1 });
    EXPECT_EQ (store.findLastOfEach ({ "x" }, 5, 3), Sequences{});
}

TEST (MessageStore, FindsTheLastWithManyFilters) {
    MessageStore store (limits ());
    fill (store, { "a.1", "a.2", "b.1", "b.*", "c", "a.1" });
    EXPECT_EQ (store.findLastOfEach ({ "a.*", "*.1", "c" }, UINT64_MAX, 9),
    (Sequences{ 2, 3, 5, 6 }));
    EXPECT_EQ (store.findLastOfEach ({ "a.*", "x.>" }, 5, 9), (Sequences{ 1, 2 }));
    EXPECT_EQ (store.findLastOfEach ({ "a.*", "b.>" }, 9, 3), std::nullopt);
    EXPECT_EQ (store.findLastOfEach ({ "x.*", "y.*" }, 9, 2), Sequences{});
    EXPECT_EQ (store.findLastOfEach ({ "x.*", "y.*", "z.*" }, 9, 2), std::nullopt);
    // Neither depends on how many filters there are.
    ASSERT_TRUE (store.store ("s.", "", "", 10));
    EXPECT_EQ (store.findLastOfEach ({ "s.*" }, 99, 9), Sequences{ 7 });
    EXPECT_EQ (store.findLastOfEach ({ "s.*", "x.*" }, 99, 9), Sequences{ 7 });
    EXPECT_EQ (store.findLastOfEach ({ "a.*", "b.1", "c" }, 99, 3), std::nullopt);
    EXPECT_EQ (store.findLastOfEach ({ "a.1", "a.2", "b.1" }, 99, 2), std::nullopt);
    // The same again changes nothing. Otherwise this would take minutes.
    for (int i = 0; i < 20'000; i++) {
        ASSERT_TRUE (store.store ("d." + std::to_string (i), "", "", 10));
    }
    const std::vector<std::string> same (100'000, "c.*");
    EXPECT_EQ (store.findLastOfEach (same, UINT64_MAX, 9), Sequences{});
}

TEST (MessageStore, CanLeaveGaps) {
    MessageStore store (refusing (limits (1)));
    store.startAt (5);
    EXPECT_EQ (store.store ("a", "", "", 1), 5);
    store.skipTo (9);
    EXPECT_FALSE (store.store ("a", "", "", 2));
    // Messages of a backup are never refused.
    EXPECT_EQ (store.store ("a", "", "", 2, { .ignoresLimits = true }), 9);
    store.skipTo (20);
    store.setLastTime (7);
    EXPECT_EQ (store.state ().lastSequence, 19);
    EXPECT_EQ (store.state ().lastTime, 7);
    EXPECT_EQ (sequences (store), (Sequences{ 5, 9 }));
}

TEST (MessageStore, FindsTheSameWithEveryWayToSearch) {
    std::mt19937 random (5);
    const char* const subjects[]{ "a", "a.b", "a.c", "b", "b.c.d" };
    MessageStore store (limits ());
    for (int i = 0; i < 5000; i++) {
        // The first one is rare.
        fill (store, { subjects[random () % 500 == 0 ? 0 : 1 + random () % 4] });
    }
    for (int i = 0; i < 500; i++) {
        store.remove (1 + random () % 5000);
    }
    const std::vector<std::string> lists[]{ {}, { "a" }, { "a", "b" },
        { "a.*" }, { "a.*", "b.>" }, { "a.b", "*.c.*" }, { "x" }, { ">" } };
    for (const auto& list : lists) {
        const SubjectFilter filter (list);
        Sequences expected;
        for (const uint64_t sequence : sequences (store)) {
            if (filter.matches (store.find (sequence)->subject)) {
                expected.push_back (sequence);
            }
        }
        for (const uint64_t start : { 0, 1, 2500, 5000, 5001 }) {
            Sequences rest;
            std::ranges::copy_if (expected, std::back_inserter (rest),
            [start] (uint64_t sequence) { return sequence >= start; });
            EXPECT_EQ (store.count (filter, start), rest.size ());
            // What is expected decides about the way, but never about the result.
            for (const uint64_t count : { size_t{ 1 }, rest.size (), size_t{ 5000 } }) {
                if (count == 0) {
                    continue;
                }
                Sequences found;
                for (uint64_t next = start; next <= 5000;) {
                    const auto matches = store.findMatches (filter, next, count);
                    ASSERT_GT (matches.end, next);
                    std::ranges::copy (matches.sequences, std::back_inserter (found));
                    next = matches.end;
                }
                EXPECT_EQ (found, rest) << start << " " << count;
            }
        }
    }
    EXPECT_FALSE (store.contains (0));
    EXPECT_FALSE (store.contains (5001));
    EXPECT_TRUE (store.contains (sequences (store).back ()));
    EXPECT_EQ (store.findFirstSequence ("a.b"), sequences (store, "a.b").front ());
    EXPECT_EQ (store.findFirstSequence ("x"), 0u);
    EXPECT_TRUE (store.findMatches (SubjectFilter{}, 1, 0).sequences.empty ());
}

TEST (MessageStore, TellsAnObserverAboutChanges) {
    struct Observer : public MessageStore::Observer {
        std::string log;
        void stored (uint64_t sequence, std::string_view subject) override {
            log += "+" + std::to_string (sequence) + std::string (subject);
        }
        void removed (uint64_t sequence, std::string_view subject) override {
            log += "-" + std::to_string (sequence) + std::string (subject);
        }
        void purged (std::string_view filter) override {
            log += "purge" + std::string (filter);
        }
        void takenBack () override {
            log += "back";
        }
    } observer;
    MessageStore store (limits (2));
    store.setObserver (&observer);
    fill (store, { "a", "b", "c" });
    EXPECT_EQ (observer.log, "+1a+2b+3c-1a");
    observer.log.clear ();
    store.remove (2);
    // Only once, however many there are.
    store.purge ("c", 0, 0);
    EXPECT_EQ (observer.log, "-2bpurgec");
    store.setObserver (nullptr);
    fill (store, { "a" });
    EXPECT_EQ (observer.log, "-2bpurgec");
}

TEST (MessageStore, RemovesMessagesWhenTheirTimeIsOver) {
    StreamConfig config = limits ();
    config.allowsTtl    = true;
    MessageStore store (config);
    constexpr Timestamp SECOND = 1'000'000'000;
    for (const int32_t timeToLive : { 30, 10, 0, -1, 20 }) {
        ASSERT_TRUE (store.store ("a", "", "", SECOND, { .timeToLive = timeToLive }));
    }
    EXPECT_EQ (store.nextExpiry (0), 11 * SECOND);
    EXPECT_FALSE (store.findExpired (11 * SECOND - 1, 0));
    store.expire (11 * SECOND, 0);
    EXPECT_EQ (sequences (store), (Sequences{ 1, 3, 4, 5 }));
    EXPECT_TRUE (store.remove (5));
    EXPECT_EQ (store.nextExpiry (0), 31 * SECOND);
    // Only one of them stays in spite of the maximum age.
    EXPECT_EQ (store.nextExpiry (5 * SECOND), 6 * SECOND);
    store.expire (6 * SECOND, 5 * SECOND);
    EXPECT_EQ (sequences (store), Sequences{ 4 });
    EXPECT_FALSE (store.nextExpiry (5 * SECOND));
    store.purge ("", 0, 0);
    ASSERT_TRUE (store.store ("a", "", "", 7 * SECOND));
    EXPECT_EQ (store.nextExpiry (5 * SECOND), 12 * SECOND);
}

TEST (MessageStore, ExpiresLikeASearch) {
    StreamConfig config = limits (-1, -1, 3);
    config.allowsTtl    = true;
    MessageStore store (config);
    constexpr Timestamp SECOND = 1'000'000'000;
    std::mt19937 random (1);
    struct Expected {
        uint64_t sequence;
        std::string subject;
        Timestamp time;
        int32_t timeToLive;
    };
    std::vector<Expected> expected;
    for (int64_t step = 1; step <= 5000; step++) {
        const Timestamp now      = step * SECOND;
        const int64_t maxAge     = 400 * SECOND;
        const std::string name   = std::to_string (random () % 200);
        const int32_t timeToLive = static_cast<int32_t> (random () % 600) - 1;
        const auto sequence =
        store.store (name, "", "", now, { .timeToLive = timeToLive });
        ASSERT_TRUE (sequence);
        expected.push_back ({ *sequence, name, now, timeToLive });
        if (std::ranges::count (expected, name, &Expected::subject) > 3) {
            expected.erase (std::ranges::find (expected, name, &Expected::subject));
        }
        store.expire (now, maxAge);
        std::erase_if (expected, [&] (const Expected& message) {
            return (message.timeToLive >= 0 && message.time <= now - maxAge) ||
            (message.timeToLive > 0 && message.time + message.timeToLive * SECOND <= now);
        });
        Sequences left;
        std::ranges::transform (expected, std::back_inserter (left), &Expected::sequence);
        ASSERT_EQ (sequences (store), left) << step;
    }
}

TEST (MessageStore, ReplacesOlderMessages) {
    MessageStore store (limits ());
    fill (store, { "a", "b", "a", "*", "a", "b" });
    store.replaceOlder ("a", 5);
    EXPECT_EQ (sequences (store), (Sequences{ 2, 4, 5, 6 }));
    // Not a filter.
    store.replaceOlder ("*", 100);
    EXPECT_EQ (sequences (store), (Sequences{ 2, 5, 6 }));
    store.replaceOlder (std::nullopt, 6);
    EXPECT_EQ (sequences (store), Sequences{ 6 });
}
