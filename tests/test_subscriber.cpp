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
