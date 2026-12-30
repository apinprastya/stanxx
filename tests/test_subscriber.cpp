#include "subscriber.h"
#include <gtest/gtest.h>
#include <thread>

using namespace stanxx;

namespace {

class SubscriberManagerTest : public ::testing::Test {
    protected:
    std::shared_ptr<Output> alice = std::make_shared<Output> (0, 1, nullptr);
    std::shared_ptr<Output> bob   = std::make_shared<Output> (0, 1, nullptr);
    SubscriberManager manager;

    size_t count (std::string_view subject) {
        return manager.match (subject).subscribers.size ();
    }
};

} // namespace

TEST_F (SubscriberManagerTest, NewWildcardIsSeenByAnAlreadyPublishedSubject) {
    EXPECT_EQ (count ("a.b"), 0u);
    ASSERT_TRUE (manager.subscribe (alice, { "a.*", {}, "1" }));
    EXPECT_EQ (count ("a.b"), 1u);
    ASSERT_TRUE (manager.subscribe (alice, { "a.>", {}, "2" }));
    EXPECT_EQ (count ("a.b"), 2u);
}

TEST_F (SubscriberManagerTest, RejectsInvalidSubject) {
    EXPECT_FALSE (manager.subscribe (alice, { "a..b", {}, "1" }));
    // The id is still free.
    EXPECT_TRUE (manager.subscribe (alice, { "a.b", {}, "1" }));
    EXPECT_EQ (count ("a.b"), 1u);
}

TEST_F (SubscriberManagerTest, DuplicateIdKeepsTheFirstSubscription) {
    EXPECT_TRUE (manager.subscribe (alice, { "a", {}, "1" }));
    EXPECT_TRUE (manager.subscribe (alice, { "b", {}, "1" }));
    EXPECT_EQ (count ("a"), 1u);
    EXPECT_EQ (count ("b"), 0u);
}

TEST_F (SubscriberManagerTest, UnsubscribeOnlyAffectsThatClientAndId) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.subscribe (alice, { "a", {}, "2" });
    manager.subscribe (bob, { "a", {}, "1" });
    manager.unsubscribe (*alice, { "1" });
    const auto match = manager.match ("a");
    ASSERT_EQ (match.subscribers.size (), 2u);
    EXPECT_EQ (match.subscribers[0]->id, "2");
    EXPECT_EQ (match.subscribers[1]->output, bob);

    manager.unsubscribe (*alice, { "unknown" });
    manager.unsubscribe (Output (0, 1, nullptr), { "1" });
    EXPECT_EQ (count ("a"), 2u);
}

TEST_F (SubscriberManagerTest, RemovingAClientKeepsTheOthers) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.subscribe (alice, { "a.>", {}, "2" });
    manager.subscribe (bob, { "a", {}, "1" });
    manager.removeClient (*alice);
    manager.removeClient (*alice);
    const auto match = manager.match ("a");
    ASSERT_EQ (match.subscribers.size (), 1u);
    EXPECT_EQ (match.subscribers[0]->output, bob);
    EXPECT_EQ (count ("a.b"), 0u);
}

TEST_F (SubscriberManagerTest, UnsubscribeAfterMaxMessages) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.unsubscribe (*alice, { "1", 2 });
    const auto subscriber = manager.match ("a").subscribers.at (0);
    EXPECT_TRUE (manager.claim (subscriber));
    EXPECT_EQ (count ("a"), 1u);
    EXPECT_TRUE (manager.claim (subscriber));
    EXPECT_EQ (count ("a"), 0u);
    // A shard that has not noticed yet.
    EXPECT_FALSE (manager.claim (subscriber));
}

TEST_F (SubscriberManagerTest, MaxMessagesCountsEarlierDeliveries) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.match ("a").subscribers.at (0)->delivered = 3;
    manager.unsubscribe (*alice, { "1", 3 });
    EXPECT_EQ (count ("a"), 0u);
}

TEST_F (SubscriberManagerTest, GroupsQueueSubscribersByName) {
    manager.subscribe (alice, { "a.b", "workers", "1" });
    manager.subscribe (bob, { "a.*", "workers", "1" });
    manager.subscribe (bob, { "a.b", "loggers", "2" });
    manager.subscribe (bob, { "a.b", {}, "3" });
    const auto match = manager.match ("a.b");
    EXPECT_EQ (match.subscribers.size (), 1u);
    ASSERT_EQ (match.queueGroups.size (), 2u);
    for (const auto& group : match.queueGroups) {
        EXPECT_EQ (group.size (), group.front ()->queue == "workers" ? 2u : 1u);
    }
}

TEST_F (SubscriberManagerTest, GenerationChangesWithTheSubscriptions) {
    uint64_t last      = manager.generation ();
    const auto changed = [&] {
        return std::exchange (last, manager.generation ()) != last;
    };
    manager.subscribe (alice, { "a", {}, "1" });
    EXPECT_TRUE (changed ());
    manager.subscribe (alice, { "a..b", {}, "2" });
    manager.subscribe (alice, { "a", {}, "1" });
    manager.unsubscribe (*alice, { "9" });
    manager.removeClient (*bob);
    EXPECT_FALSE (changed ());
    manager.unsubscribe (*alice, { "1" });
    EXPECT_TRUE (changed ());
    manager.removeClient (*alice);
    EXPECT_TRUE (changed ());
}

TEST_F (SubscriberManagerTest, LimitHoldsWhenManyThreadsPublish) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.unsubscribe (*alice, { "1", 1000 });
    const auto subscriber = manager.match ("a").subscribers.at (0);
    std::atomic<int> accepted{};
    {
        std::vector<std::jthread> threads;
        for (int i = 0; i < 4; i++) {
            threads.emplace_back ([&] {
                for (int n = 0; n < 1000; n++) {
                    accepted += manager.claim (subscriber);
                }
            });
        }
    }
    EXPECT_EQ (accepted, 1000);
    EXPECT_EQ (count ("a"), 0u);
}

namespace {

class ImportTest : public SubscriberManagerTest {
    protected:
    SubscriberManager source;

    void SetUp () override {
        manager.addImport (source, { "a.*.>", "x.*.>" });
    }
    std::vector<std::string> matches (std::string_view subject) {
        std::vector<std::string> result;
        for (const auto& subscriber : source.match (subject).subscribers) {
            result.push_back (subscriber->id + " " + subscriber->localSubject (subject));
        }
        std::ranges::sort (result);
        return result;
    }
};
using Texts = std::vector<std::string>;

} // namespace

TEST_F (ImportTest, SubscriptionsReachTheOtherAccount) {
    manager.subscribe (alice, { "x.b.*", {}, "1" });
    manager.subscribe (alice, { ">", {}, "2" });
    manager.subscribe (alice, { "a.>", {}, "3" });
    manager.subscribe (alice, { "x.b.c", {}, "4" });
    EXPECT_EQ (matches ("a.b.c"), (Texts{ "1 x.b.c", "2 x.b.c", "4 x.b.c" }));
    EXPECT_EQ (matches ("a.b.c.d"), (Texts{ "2 x.b.c.d" }));
    EXPECT_EQ (matches ("a.b"), Texts{});
    EXPECT_EQ (matches ("x.b.c"), Texts{});
    // They do not count for the limit of the other account, nor twice here.
    EXPECT_EQ (source.count (*alice), 0u);
    EXPECT_EQ (manager.count (*alice), 4u);
}

TEST_F (ImportTest, SubscriptionsEndEverywhere) {
    manager.subscribe (alice, { "x.>", {}, "1" });
    manager.subscribe (alice, { "x.>", {}, "2" });
    manager.subscribe (bob, { "x.>", {}, "1" });
    // Its id has nothing to do with the copy of the other.
    source.subscribe (alice, { "a.>", {}, "1" });
    const uint64_t before = source.generation ();
    manager.unsubscribe (*alice, { "1" });
    EXPECT_NE (source.generation (), before);
    EXPECT_EQ (matches ("a.b.c"), (Texts{ "1 a.b.c", "1 x.b.c", "2 x.b.c" }));
    EXPECT_EQ (source.count (*alice), 1u);
    manager.removeClient (*alice);
    EXPECT_EQ (matches ("a.b.c"), (Texts{ "1 a.b.c", "1 x.b.c" }));
    manager.removeClient (*bob);
    source.removeClient (*alice);
    EXPECT_EQ (matches ("a.b.c"), Texts{});
}

TEST_F (ImportTest, OnlyOwnMessagesCountForTheLimit) {
    manager.subscribe (alice, { "x.>", {}, "1" });
    manager.unsubscribe (*alice, { "1", 1 });
    source.addDelivered (source.match ("a.b.c").subscribers.at (0), 5);
    EXPECT_EQ (matches ("a.b.c"), Texts{ "1 x.b.c" });
    EXPECT_TRUE (manager.claim (manager.match ("x.b.c").subscribers.at (0)));
    EXPECT_EQ (matches ("a.b.c"), Texts{});
}

TEST_F (ImportTest, QueueGroupsHaveMembersInBothAccounts) {
    manager.subscribe (alice, { "x.>", "q", "1" });
    source.subscribe (bob, { "a.>", "q", "2" });
    const auto match = source.match ("a.b.c");
    ASSERT_EQ (match.queueGroups.size (), 1u);
    EXPECT_EQ (match.queueGroups[0].size (), 2u);
}

TEST_F (ImportTest, AccountsCanImportFromEachOtherWhileThreadsSubscribe) {
    SubscriberManager one, two;
    one.addImport (two, { "b", "a" });
    two.addImport (one, { "c", "d" });
    const auto work = [] (SubscriberManager& mine, SubscriberManager& other) {
        const auto client = std::make_shared<Output> (0, 1, nullptr);
        for (int i = 0; i < 3000; i++) {
            mine.subscribe (client, { ">", {}, "1" });
            mine.subscribe (client, { "a", {}, "2" });
            other.match ("b");
            i % 2 ? mine.removeClient (*client) : mine.unsubscribe (*client, { "1" });
        }
        mine.removeClient (*client);
    };
    {
        std::jthread first (work, std::ref (one), std::ref (two));
        std::jthread second (work, std::ref (two), std::ref (one));
    }
    EXPECT_TRUE (two.match ("b").subscribers.empty ());
    EXPECT_TRUE (one.match ("c").subscribers.empty ());
}

TEST_F (SubscriberManagerTest, TellsWhoListensToASubject) {
    int changes = 0, groupChanges = 0;
    auto watch = manager.watch ("a", "", [&changes] { changes++; });
    const auto groups =
    manager.watch ("a", "g", [&groupChanges] { groupChanges++; });
    manager.subscribe (alice, { "a", {}, "1" });
    EXPECT_EQ (changes, 1);
    EXPECT_TRUE (manager.hasSubscription ("a", ""));
    EXPECT_FALSE (manager.hasSubscription ("a", "g"));
    // Wildcards and other subjects do not count.
    manager.subscribe (alice, { "*", {}, "2" });
    manager.subscribe (alice, { "b", {}, "3" });
    EXPECT_FALSE (manager.hasSubscription ("c", ""));
    EXPECT_EQ (changes, 1);
    manager.subscribe (bob, { "a", "g", "1" });
    EXPECT_TRUE (manager.hasSubscription ("a", "g"));
    EXPECT_EQ (groupChanges, 1);

    manager.unsubscribe (*alice, { "1" });
    EXPECT_EQ (changes, 2);
    EXPECT_FALSE (manager.hasSubscription ("a", ""));
    manager.removeClient (*bob);
    EXPECT_EQ (groupChanges, 2);
    watch.reset ();
    manager.subscribe (alice, { "a", {}, "1" });
    EXPECT_EQ (changes, 2);
}

TEST_F (ImportTest, TellsWhoListensInAnotherAccount) {
    int changes      = 0;
    const auto watch = source.watch ("a.b.c", "", [&changes] { changes++; });
    manager.subscribe (alice, { "x.b.c", {}, "1" });
    EXPECT_EQ (changes, 1);
    EXPECT_TRUE (source.hasSubscription ("a.b.c", ""));
    manager.removeClient (*alice);
    EXPECT_EQ (changes, 2);
    EXPECT_FALSE (source.hasSubscription ("a.b.c", ""));
}
