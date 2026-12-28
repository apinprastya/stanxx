#include "shard.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

struct Receiver : public MessageSink {
    std::string received;
    int calls{};
    std::shared_ptr<Output> output;

    explicit Receiver (size_t shard)
    : output (std::make_shared<Output> (shard, 2, this)) {
    }
    void queue (Buffer&& data) override {
        received += data.view ();
        calls++;
    }
};

class ShardTest : public ::testing::Test {
    protected:
    Accounts accounts;
    SubscriberManager& manager = accounts.global ().subscribers ();
    std::vector<std::pair<size_t, std::vector<Delivery>>> transfers;
    Shard shard{ 0, 2, accounts, 400, [this] (size_t target, std::vector<Delivery>&& deliveries) {
                    transfers.emplace_back (target, std::move (deliveries));
                } };
    std::shared_ptr<RouteCache> cache = shard.routes (accounts.global ());
    Receiver local{ 0 }, remote{ 1 };

    size_t matches (std::string_view subject) {
        return cache->route (subject).subscribers.size ();
    }
};

} // namespace

TEST (Buffer, GrowsAndMoves) {
    Buffer buffer;
    EXPECT_TRUE (buffer.empty ());
    std::string expected;
    for (int i = 0; i < 1000; i++) {
        buffer.append (std::to_string (i));
        expected += std::to_string (i);
    }
    EXPECT_EQ (buffer.view (), expected);
    Buffer moved = std::move (buffer);
    EXPECT_EQ (moved.view (), expected);
    buffer = Buffer ("reused");
    EXPECT_EQ (buffer.view (), "reused");
}

TEST_F (ShardTest, HandsOverInOneBatchPerReceiver) {
    shard.write (local.output, "a");
    shard.write (remote.output, "b");
    shard.write (local.output, "c");
    shard.write (remote.output, "d");
    EXPECT_EQ (local.calls, 0);
    shard.flush ();
    EXPECT_EQ (local.received, "ac");
    EXPECT_EQ (local.calls, 1);
    EXPECT_EQ (remote.received, "");
    ASSERT_EQ (transfers.size (), 1u);
    EXPECT_EQ (transfers[0].first, 1u);
    Shard::handOver (std::move (transfers[0].second));
    EXPECT_EQ (remote.received, "bd");
    EXPECT_EQ (remote.output->pending, 2u);
    shard.flush ();
    EXPECT_EQ (transfers.size (), 1u);
}

TEST_F (ShardTest, DropsDataForClientsThatLeft) {
    shard.write (local.output, "a");
    local.output->closed = true;
    shard.write (remote.output, "b");
    shard.flush ();
    remote.output->sink = nullptr;
    Shard::handOver (std::move (transfers.at (0).second));
    EXPECT_EQ (local.received + remote.received, "");
}

TEST_F (ShardTest, ReportsCongestedReceivers) {
    shard.write (local.output, std::string (100, 'x'));
    shard.flush ();
    EXPECT_EQ (shard.takeCongested (), nullptr);
    shard.write (local.output, "x");
    shard.flush ();
    EXPECT_EQ (shard.takeCongested (), local.output);
    EXPECT_EQ (shard.takeCongested (), nullptr);
    EXPECT_TRUE (shard.isCongested (*local.output));
    local.output->closed = true;
    EXPECT_FALSE (shard.isCongested (*local.output));
}

TEST_F (ShardTest, FlushesEarlyOnlyWhenLarge) {
    shard.write (local.output, "x");
    shard.flushIfLarge ();
    EXPECT_EQ (local.calls, 0);
    shard.write (local.output, std::string (2 * 1024 * 1024, 'x'));
    shard.flushIfLarge ();
    EXPECT_EQ (local.calls, 1);
}

TEST_F (ShardTest, SeesSubscriptionChangesAtOnce) {
    EXPECT_EQ (matches ("a.b"), 0u);
    manager.subscribe (local.output, { "a.*", {}, "1" });
    EXPECT_EQ (matches ("a.b"), 1u);
    manager.subscribe (remote.output, { ">", {}, "1" });
    EXPECT_EQ (matches ("a.b"), 2u);
    EXPECT_EQ (matches ("b"), 1u);
    manager.removeClient (*local.output);
    EXPECT_EQ (matches ("a.b"), 1u);
}

TEST_F (ShardTest, CacheStaysCorrectWhenItOverflows) {
    manager.subscribe (local.output, { "a.*", {}, "1" });
    for (int i = 0; i < 10000; i++) {
        ASSERT_EQ (matches ("a." + std::to_string (i)), 1u);
        ASSERT_EQ (matches ("b." + std::to_string (i)), 0u);
    }
}

TEST_F (ShardTest, DoesNotRememberConfirmations) {
    manager.subscribe (local.output, { "$JS.ACK.>", "", "1" });
    const auto subscriber = cache->route ("$JS.ACK.S.C.0").subscribers.at (0).subscriber;
    for (int i = 0; i < 100; i++) {
        Routes& routes = cache->route ("$JS.ACK.S.C." + std::to_string (i));
        ASSERT_EQ (routes.subscribers.size (), 1u);
        EXPECT_TRUE (cache->countMessage (routes, routes.subscribers[0]));
    }
    EXPECT_EQ (cache->size (), 0u);
    shard.reportCounts ();
    EXPECT_EQ (subscriber->delivered, 100u);
}

TEST_F (ShardTest, ReportsCountsLater) {
    manager.subscribe (local.output, { "a", {}, "1" });
    manager.subscribe (local.output, { "a", "group", "2" });
    auto& routes = cache->route ("a");
    auto& plain  = routes.subscribers.at (0);
    auto& member = routes.queueGroups.at (0).at (0);
    EXPECT_TRUE (cache->countMessage (routes, plain));
    EXPECT_TRUE (cache->countMessage (routes, plain));
    EXPECT_TRUE (cache->countMessage (routes, member));
    EXPECT_EQ (plain.subscriber->delivered, 0u);
    shard.flush ();
    EXPECT_EQ (plain.subscriber->delivered, 2u);
    EXPECT_EQ (member.subscriber->delivered, 1u);
}

TEST_F (ShardTest, LimitIncludesUnreportedMessages) {
    manager.subscribe (local.output, { "a", {}, "1" });
    auto& routes = cache->route ("a");
    auto& route  = routes.subscribers.at (0);
    EXPECT_TRUE (cache->countMessage (routes, route));
    manager.unsubscribe (*local.output, { "1", 2 });
    EXPECT_TRUE (cache->countMessage (routes, route));
    EXPECT_FALSE (cache->countMessage (routes, route));
    EXPECT_EQ (matches ("a"), 0u);
}

TEST_F (ShardTest, ReportingCountsEndsAnExhaustedSubscription) {
    manager.subscribe (local.output, { "a", {}, "1" });
    auto& routes = cache->route ("a");
    for (int i = 0; i < 5; i++) {
        EXPECT_TRUE (cache->countMessage (routes, routes.subscribers.at (0)));
    }
    // Another shard handles this before it can know about the 5 messages.
    manager.unsubscribe (*local.output, { "1", 5 });
    EXPECT_EQ (manager.match ("a").subscribers.size (), 1u);
    shard.flush ();
    EXPECT_EQ (manager.match ("a").subscribers.size (), 0u);
}

TEST_F (ShardTest, GivesUpOnAReceiverOverTheLimit) {
    // Nobody takes the data on the other shard.
    shard.write (remote.output, std::string (401, 'x'));
    shard.flush ();
    EXPECT_TRUE (remote.output->closed);
    // It is still handed over, so that the owner closes the connection.
    ASSERT_EQ (transfers.size (), 1u);
    shard.write (remote.output, "more");
    shard.flush ();
    EXPECT_EQ (transfers.size (), 1u);
    EXPECT_EQ (shard.takeCongested (), nullptr);
}

// Otherwise the PONG for a publisher could overtake its messages to others.
TEST_F (ShardTest, HandsOverToOtherShardsFirst) {
    std::string order;
    Shard last{ 1, 2, accounts, 400, [&order, this] (size_t, std::vector<Delivery>&&) {
                   order = remote.received + "|";
               } };
    last.write (remote.output, "PONG");
    last.write (local.output, "message");
    last.flush ();
    EXPECT_EQ (order, "|");
    EXPECT_EQ (remote.received, "PONG");
    Shard first{ 0, 2, accounts, 400, [&order, this] (size_t, std::vector<Delivery>&&) {
                    order = local.received + "|";
                } };
    first.write (local.output, "PONG");
    first.write (remote.output, "message");
    first.flush ();
    EXPECT_EQ (order, "|");
    EXPECT_EQ (local.received, "PONG");
}

TEST_F (ShardTest, AccountsHaveTheirOwnRoutes) {
    Accounts others{ { { "A" }, { "B" } } };
    Shard shard{ 0, 2, others, 400, {} };
    Account &a = others.at ("A"), &b = others.at ("B");
    const auto routesOfA = shard.routes (a);
    auto routesOfB       = shard.routes (b);
    EXPECT_EQ (shard.routes (a), routesOfA);
    EXPECT_NE (routesOfA, routesOfB);

    a.subscribers ().subscribe (local.output, { "x", {}, "1" });
    EXPECT_EQ (routesOfA->route ("x").subscribers.size (), 1u);
    EXPECT_EQ (routesOfB->route ("x").subscribers.size (), 0u);
    // A change in one account keeps what is known about the other.
    b.subscribers ().subscribe (local.output, { "x", {}, "1" });
    routesOfA->route ("y");
    EXPECT_EQ (routesOfA->size (), 2u);
    EXPECT_EQ (routesOfB->route ("x").subscribers.size (), 1u);

    // Counts are not lost when the last client leaves, and the memory is freed.
    auto& found           = routesOfB->route ("x");
    const auto subscriber = found.subscribers.at (0).subscriber;
    EXPECT_TRUE (routesOfB->countMessage (found, found.subscribers.at (0)));
    const std::weak_ptr<RouteCache> weak = routesOfB;
    routesOfB.reset ();
    shard.flush ();
    EXPECT_EQ (subscriber->delivered, 1u);
    EXPECT_TRUE (weak.expired ());
    EXPECT_EQ (shard.routes (b)->size (), 0u);
}
