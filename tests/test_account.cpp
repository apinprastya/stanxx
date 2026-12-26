#include "account.h"
#include <gtest/gtest.h>
#include <thread>

using namespace stanxx;

TEST (Accounts, FindsThemByName) {
    Accounts accounts{ { { "A", { .maxPayload = 5 } }, { "B" } } };
    EXPECT_EQ (accounts.at ("A").name (), "A");
    EXPECT_EQ (accounts.at ("A").limits ().maxPayload, 5u);
    EXPECT_FALSE (accounts.at ("B").limits ().maxPayload);
    EXPECT_EQ (&accounts.at ("$G"), &accounts.global ());
    EXPECT_THROW (accounts.at ("a"), std::invalid_argument);
    EXPECT_THROW (Accounts ({ { "A" }, { "A" } }), std::invalid_argument);
    EXPECT_THROW (Accounts ({ { "$G" } }), std::invalid_argument);
}

TEST (Account, LimitsConnections) {
    Account account{ { "A", { .maxConnections = 2 } } };
    EXPECT_TRUE (account.addConnection ());
    EXPECT_TRUE (account.addConnection ());
    EXPECT_FALSE (account.addConnection ());
    account.removeConnection ();
    EXPECT_TRUE (account.addConnection ());
    EXPECT_EQ (account.connectionCount (), 2u);
    EXPECT_FALSE (Account ({ "A", { .maxConnections = 0 } }).addConnection ());
}

TEST (Account, LimitHoldsWhenManyThreadsConnect) {
    Account account{ { "A", { .maxConnections = 1000 } } };
    std::atomic<int> accepted{};
    {
        std::vector<std::jthread> threads;
        for (int i = 0; i < 4; i++) {
            threads.emplace_back ([&] {
                for (int j = 0; j < 500; j++) {
                    accepted += account.addConnection ();
                }
            });
        }
    }
    EXPECT_EQ (accepted, 1000);
}
