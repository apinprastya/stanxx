#include "message_index.h"
#include "packed.h"
#include "sequence_list.h"
#include <gtest/gtest.h>
#include <iterator>
#include <map>
#include <random>
#include <set>
#include <vector>

using namespace stanxx;
using Message = MessageIndex::Message;

namespace {

auto fields (const Message& message) {
    return std::tuple (message.sequence, message.time, message.place,
    message.size, message.subject, message.hasHeaders);
}

void expectSame (const std::optional<Message>& message,
const std::map<uint64_t, Message>& expected,
std::map<uint64_t, Message>::const_iterator it) {
    ASSERT_EQ (message.has_value (), it != expected.end ());
    if (message) {
        EXPECT_EQ (fields (*message), fields (it->second));
    }
}

} // namespace

TEST (Packed, UsesWholeBytes) {
    EXPECT_EQ (packedWidth (0), 0);
    EXPECT_EQ (packedWidth (1), 1);
    EXPECT_EQ (packedWidth (255), 1);
    EXPECT_EQ (packedWidth (256), 2);
    EXPECT_EQ (packedWidth (UINT64_MAX), 8);
}

// Compares it with a std::map, for different kinds of streams.
TEST (MessageIndex, BehavesLikeAMap) {
    std::mt19937 random (1);
    const auto below = [&random] (uint64_t end) { return random () % end; };
    for (int round = 0; round < 60; round++) {
        MessageIndex index;
        std::map<uint64_t, Message> expected;
        const uint64_t maxGap = round % 3 == 0 ? 200 : 1;
        // How often something is removed, in percent.
        const uint64_t removed = round % 4 * 30;
        uint64_t last          = 0;
        const auto make        = [&] (uint64_t sequence) {
            const bool isOdd = below (50) == 0;
            return Message{ sequence,
                isOdd ? INT64_MIN + static_cast<int64_t> (below (9)) :
                               static_cast<int64_t> (sequence * 1000),
                isOdd ? UINT64_MAX - below (9) : sequence * 100,
                static_cast<uint32_t> (isOdd ? INT32_MAX : below (300)),
                static_cast<uint32_t> (isOdd ? UINT32_MAX : below (5)), below (2) == 0 };
        };
        for (int step = 0; step < 1500; step++) {
            last += 1 + below (maxGap);
            const Message message = make (last);
            index.append (message);
            expected[last] = message;
            if (below (100) < removed) {
                // Often the first one, or one of the last.
                auto it =
                below (2) == 0 ? expected.begin () : std::prev (expected.end ());
                for (uint64_t back = below (100);
                     back > 0 && it != expected.begin (); back--) {
                    --it;
                }
                const Message old = it->second;
                index.remove (old.sequence);
                expected.erase (it);
                if (below (4) == 0) {
                    index.insert (old);
                    expected[old.sequence] = old;
                }
                if (expected.empty ()) {
                    EXPECT_FALSE (index.from (0));
                }
            }
            if (step % 500 == 499) {
                std::vector<std::pair<uint64_t, uint64_t>> places;
                for (auto& [sequence, moved] : expected) {
                    if (below (2) == 0) {
                        moved.place = below (100'000);
                        places.emplace_back (sequence, moved.place);
                    }
                }
                index.move (places);
            }
            const uint64_t wanted = below (last + 100);
            const auto from       = expected.lower_bound (wanted);
            expectSame (index.from (wanted), expected, from);
            expectSame (index.at (wanted), expected, expected.find (wanted));
            ASSERT_EQ (index.size (), expected.size ());
            EXPECT_EQ (index.first (),
            expected.empty () ? std::nullopt : std::optional (expected.begin ()->first));
            if (step % 50 == 0) {
                EXPECT_EQ (index.countBefore (wanted),
                std::distance (expected.cbegin (),
                std::map<uint64_t, Message>::const_iterator (from)));
            }
        }
        auto message = index.from (0);
        for (const auto& [sequence, other] : expected) {
            ASSERT_TRUE (message);
            EXPECT_EQ (fields (*message), fields (other));
            message = index.from (sequence + 1);
        }
        EXPECT_FALSE (message);
        index.clear ();
        EXPECT_EQ (index.size (), 0);
        EXPECT_FALSE (index.at (last));
        EXPECT_EQ (index.countBefore (last), 0);
    }
}

TEST (MessageIndex, FindsTimes) {
    MessageIndex index;
    EXPECT_FALSE (index.since (0));
    for (uint64_t i = 1; i <= 300; i++) {
        index.append ({ .sequence = i, .time = static_cast<Timestamp> (i / 2 * 10) });
    }
    index.remove (100);
    EXPECT_EQ (index.since (-5)->sequence, 1);
    EXPECT_EQ (index.since (10)->sequence, 2);
    EXPECT_EQ (index.since (500)->sequence, 101);
    EXPECT_EQ (index.since (1500)->sequence, 300);
    EXPECT_FALSE (index.since (1501));
}

// Compares it with a std::set, for subjects with many and with few messages.
TEST (SequenceList, BehavesLikeASet) {
    std::mt19937 random (1);
    const auto below = [&random] (uint64_t end) { return random () % end; };
    for (int round = 0; round < 100; round++) {
        SequenceList list;
        std::set<uint64_t> expected;
        constexpr uint64_t GAPS[]{ 1, 2, 300, 100'000, uint64_t{ 1 } << 40 };
        const uint64_t maxGap = GAPS[round % 5];
        // It has about this many, by removing the oldest ones.
        const size_t limit = round % 3 == 0 ? 5 : 100 + below (2000);
        uint64_t last      = below (1000);
        for (int step = 0; step < 3000; step++) {
            last += 1 + below (maxGap);
            list.append (last);
            expected.insert (last);
            while (expected.size () > limit) {
                list.remove (*expected.begin ());
                expected.erase (expected.begin ());
            }
            const uint64_t kind = round % 4 == 0 ? 0 : below (10);
            if (kind == 1) {
                // Taking back what was added.
                list.remove (last);
                expected.erase (last);
            } else if (kind >= 7) {
                const uint64_t any =
                *expected.begin () + below (last - *expected.begin () + 1);
                const auto it = expected.lower_bound (any);
                if (kind == 9 && *it != any) {
                    list.insert (any);
                    expected.insert (any);
                } else {
                    list.remove (*it);
                    expected.erase (it);
                }
            }
            ASSERT_EQ (list.size (), expected.size ());
            ASSERT_EQ (list.empty (), expected.empty ());
            if (expected.empty ()) {
                EXPECT_FALSE (list.next (0));
                EXPECT_FALSE (list.previous (last));
                continue;
            }
            ASSERT_EQ (list.front (), *expected.begin ());
            ASSERT_EQ (list.back (), *expected.rbegin ());
            const uint64_t wanted =
            *expected.begin () + below (last - *expected.begin () + 2);
            const auto it = expected.lower_bound (wanted);
            EXPECT_EQ (list.next (wanted),
            it == expected.end () ? std::nullopt : std::optional (*it));
            EXPECT_EQ (list.previous (wanted),
            it == expected.begin () ? std::nullopt : std::optional (*std::prev (it)));
            if (step % 20 == 0) {
                std::vector<uint64_t> found;
                list.visit (wanted, [&found] (uint64_t sequence) {
                    found.push_back (sequence);
                    return found.size () < 150;
                });
                const auto end = std::next (it,
                std::min<ptrdiff_t> (150, std::distance (it, expected.end ())));
                EXPECT_EQ (found, std::vector<uint64_t> (it, end));
                EXPECT_EQ (list.countBefore (wanted),
                std::distance (expected.begin (), it));
            }
        }
        while (!expected.empty ()) {
            const auto it = std::next (
            expected.begin (), below (std::min<size_t> (expected.size (), 200)));
            list.remove (*it);
            expected.erase (it);
        }
        EXPECT_TRUE (list.empty ());
        list.append (last + 1);
        EXPECT_EQ (list.front (), last + 1);
    }
}
