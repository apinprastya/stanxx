#include "subscriber.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

class SubscriberManagerTest : public ::testing::Test {
    protected:
    // The manager only compares client pointers.
    int storage[2]{};
    Client* alice = reinterpret_cast<Client*> (&storage[0]);
    Client* bob   = reinterpret_cast<Client*> (&storage[1]);
    SubscriberManager manager;

    size_t count (std::string_view subject) {
        return manager.match (subject)->subscribers.size ();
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
    manager.unsubscribe (alice, { "1" });
    const auto match = manager.match ("a");
    ASSERT_EQ (match->subscribers.size (), 2u);
    EXPECT_EQ (match->subscribers[0]->id, "2");
    EXPECT_EQ (match->subscribers[1]->client, bob);

    manager.unsubscribe (alice, { "unknown" });
    manager.unsubscribe (reinterpret_cast<Client*> (this), { "1" });
    EXPECT_EQ (count ("a"), 2u);
}

TEST_F (SubscriberManagerTest, RemovingAClientKeepsTheOthers) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.subscribe (alice, { "a.>", {}, "2" });
    manager.subscribe (bob, { "a", {}, "1" });
    manager.removeClient (alice);
    manager.removeClient (alice);
    const auto match = manager.match ("a");
    ASSERT_EQ (match->subscribers.size (), 1u);
    EXPECT_EQ (match->subscribers[0]->client, bob);
    EXPECT_EQ (count ("a.b"), 0u);
}

TEST_F (SubscriberManagerTest, UnsubscribeAfterMaxMessages) {
    manager.subscribe (alice, { "a", {}, "1" });
    manager.unsubscribe (alice, { "1", 2 });
    for (size_t left : { 1u, 0u }) {
        const auto match = manager.match ("a");
        ASSERT_EQ (match->subscribers.size (), 1u);
        manager.delivered (match->subscribers[0]);
        EXPECT_EQ (count ("a"), left);
        // The result being used is not changed.
        EXPECT_EQ (match->subscribers.size (), 1u);
    }
}

TEST_F (SubscriberManagerTest, MaxMessagesCountsEarlierDeliveries) {
    manager.subscribe (alice, { "a", {}, "1" });
    for (int i = 0; i < 3; i++) {
        manager.delivered (manager.match ("a")->subscribers[0]);
    }
    manager.unsubscribe (alice, { "1", 3 });
    EXPECT_TRUE (manager.match ("a")->empty ());
}

TEST_F (SubscriberManagerTest, GroupsQueueSubscribersByName) {
    manager.subscribe (alice, { "a.b", "workers", "1" });
    manager.subscribe (bob, { "a.*", "workers", "1" });
    manager.subscribe (bob, { "a.b", "loggers", "2" });
    manager.subscribe (bob, { "a.b", {}, "3" });
    const auto match = manager.match ("a.b");
    EXPECT_EQ (match->subscribers.size (), 1u);
    ASSERT_EQ (match->queueGroups.size (), 2u);
    for (const auto& group : match->queueGroups) {
        EXPECT_EQ (group.members.size (), group.name == "workers" ? 2u : 1u);
    }
}

TEST_F (SubscriberManagerTest, CacheStaysCorrectWhenItOverflows) {
    manager.subscribe (alice, { "a.*", {}, "1" });
    for (int i = 0; i < 2500; i++) {
        ASSERT_EQ (count ("a." + std::to_string (i)), 1u);
        ASSERT_EQ (count ("b." + std::to_string (i)), 0u);
    }
}
