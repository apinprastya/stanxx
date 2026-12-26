#include "permissions.h"
#include <gtest/gtest.h>
#include <stdexcept>
#include <thread>

using namespace stanxx;
using std::chrono::milliseconds;

namespace {

using Subjects = std::vector<std::string>;

Permissions publishing (std::optional<Subjects> allow, Subjects deny = {}) {
    PermissionRules rules;
    rules.publishAllow = std::move (allow);
    rules.publishDeny  = std::move (deny);
    return Permissions (std::move (rules));
}

Permissions subscribing (std::optional<Subjects> allow, Subjects deny = {}) {
    PermissionRules rules;
    rules.subscribeAllow = std::move (allow);
    rules.subscribeDeny  = std::move (deny);
    return Permissions (std::move (rules));
}

} // namespace

TEST (Permissions, WithoutRulesEverythingIsAllowed) {
    const Permissions permissions{ PermissionRules{} };
    EXPECT_FALSE (permissions.restrictsPublishing ());
    EXPECT_TRUE (permissions.mayPublish ("a"));
    EXPECT_TRUE (permissions.maySubscribe (">", ""));
    EXPECT_TRUE (permissions.maySubscribe (">", "q"));
    EXPECT_TRUE (permissions.mayReceive ("a", ""));
}

TEST (Permissions, Publish) {
    const auto both = publishing (Subjects{ "ok.>", "both.*" }, { "ok.no", "both.x" });
    EXPECT_TRUE (both.restrictsPublishing ());
    for (const auto* subject : { "ok.a", "ok.a.b", "both.y", "ok.>", "ok.*.b" }) {
        EXPECT_TRUE (both.mayPublish (subject)) << subject;
    }
    for (const auto* subject : { "no", "ok", "ok.no", "both.x", "both.y.z", "ok..a", "" }) {
        EXPECT_FALSE (both.mayPublish (subject)) << subject;
    }
    const auto denied = publishing (std::nullopt, { "no" });
    EXPECT_TRUE (denied.mayPublish ("a"));
    EXPECT_FALSE (denied.mayPublish ("no"));
    EXPECT_FALSE (publishing (Subjects{}).mayPublish ("a"));
}

// All results are from nats-server v2.15.4.
TEST (Permissions, Subscribe) {
    const auto permissions = subscribing (
    Subjects{ "foo.*", "bar.>", "q v1", "q2 v*", "w v1.*", "p", " p\tv1 ", "lit.a" },
    { "foo.no", "bar.z.>", "p v3", "bar.q q1" });
    using Subscription = std::pair<const char*, const char*>;
    for (const auto& [subject, queue] : { Subscription{ "foo.a", "" },
         { "foo.*", "" }, { "bar.>", "" }, { "bar.*", "" }, { "bar.z", "" },
         { "q", "v1" }, { "q2", "v*" }, { "w", "v1.1" }, { "w", "v1.*" }, { "p", "" },
         { "p", "v1" }, { "lit.a", "" }, { "bar.q", "q2" }, { "bar.q", "" } }) {
        EXPECT_TRUE (permissions.maySubscribe (subject, queue)) << subject << " " << queue;
    }
    for (const auto& [subject, queue] : { Subscription{ "foo.>", "" }, { "foo.no", "" },
         { "foo", "" }, { "foo.no", "q" }, { "bar.z.*", "" }, { "bar.z.>", "" },
         { "bar.z.a", "" }, { "q", "" }, { "q", "v2" }, { "q2", "v1" }, { "w", "v2.1" },
         { "p", "v2" }, { "p", "v3" }, { ">", "" }, { "*", "" }, { "lit.*", "" },
         { "a..b", "" }, { "foo.*.", "" }, { "foo.>", "q" }, { "bar.q", "q1" } }) {
        EXPECT_FALSE (permissions.maySubscribe (subject, queue)) << subject << " " << queue;
    }
}

TEST (Permissions, DeniedSubjectsAreNotReceivedThroughWildcards) {
    const auto permissions = subscribing (std::nullopt, { "a.no", "b.> q1" });
    EXPECT_TRUE (permissions.maySubscribe ("a.*", ""));
    EXPECT_TRUE (permissions.mayReceive ("a.yes", ""));
    EXPECT_FALSE (permissions.mayReceive ("a.no", ""));
    EXPECT_FALSE (permissions.mayReceive ("a.no", "q1"));
    EXPECT_TRUE (permissions.mayReceive ("b.x", ""));
    EXPECT_TRUE (permissions.mayReceive ("b.x", "q2"));
    EXPECT_FALSE (permissions.mayReceive ("b.x", "q1"));
}

TEST (Permissions, RejectsInvalidRules) {
    for (const auto* rule : { "", "a..b", "a.>.b", "a b", " a", "a\r" }) {
        EXPECT_THROW (publishing (Subjects{ rule }), std::invalid_argument) << rule;
        EXPECT_THROW (publishing (std::nullopt, { rule }), std::invalid_argument) << rule;
    }
    for (const auto* rule : { "", " ", "a..b", "a b c", "a b..c", ">.a q" }) {
        EXPECT_THROW (subscribing (Subjects{ rule }), std::invalid_argument) << rule;
        EXPECT_THROW (subscribing (std::nullopt, { rule }), std::invalid_argument) << rule;
    }
}

TEST (Permissions, OnlyResponsesMeansNothingElse) {
    PermissionRules rules;
    rules.responses.emplace ();
    EXPECT_FALSE (Permissions (rules).mayPublish ("a"));
    rules.publishDeny = { "b" };
    EXPECT_FALSE (Permissions (rules).mayPublish ("a"));
    rules.publishAllow = { "a" };
    EXPECT_TRUE (Permissions (rules).mayPublish ("a"));
}

TEST (PublishCache, RemembersAndStaysLimited) {
    const auto permissions = publishing (Subjects{ "ok.*" });
    PublishCache cache;
    for (int round = 0; round < 2; round++) {
        for (int i = 0; i < 5000; i++) {
            const std::string number = std::to_string (i);
            ASSERT_TRUE (cache.allows (permissions, "ok." + number));
            ASSERT_FALSE (cache.allows (permissions, "no." + number));
            ASSERT_FALSE (cache.allows (permissions, "no." + number));
        }
    }
    cache.clear ();
    EXPECT_TRUE (cache.allows (publishing (Subjects{ "no.1" }), "no.1"));
}

TEST (OpenRequests, LimitTheNumberOfAnswers) {
    OpenRequests requests{ { 2, std::chrono::minutes (1) } };
    EXPECT_FALSE (requests.answer ("r"));
    requests.add ("r");
    EXPECT_TRUE (requests.answer ("r"));
    // Starts again.
    requests.add ("r");
    EXPECT_EQ (requests.size (), 1u);
    EXPECT_TRUE (requests.answer ("r"));
    EXPECT_FALSE (requests.answer ("other"));
    EXPECT_TRUE (requests.answer ("r"));
    EXPECT_FALSE (requests.answer ("r"));
    EXPECT_EQ (requests.size (), 0u);
}

TEST (OpenRequests, Expire) {
    OpenRequests requests{ { -1, milliseconds (30) } };
    requests.add ("a");
    std::this_thread::sleep_for (milliseconds (60));
    EXPECT_FALSE (requests.answer ("a"));
    requests.add ("b");
    std::this_thread::sleep_for (milliseconds (60));
    requests.add ("c");
    EXPECT_EQ (requests.size (), 1u);
}

TEST (OpenRequests, CanBeWithoutLimits) {
    OpenRequests requests{ { -1, milliseconds (-1) } };
    requests.add ("a");
    for (int i = 0; i < 1000; i++) {
        ASSERT_TRUE (requests.answer ("a"));
    }
}

TEST (OpenRequests, ForgetTheOldestWhenThereAreTooMany) {
    OpenRequests requests{ { 1, std::chrono::minutes (1) }, 10'000 };
    for (int i = 0; i < 1000; i++) {
        requests.add ("reply." + std::to_string (i));
    }
    EXPECT_GT (requests.size (), 10u);
    EXPECT_LT (requests.size (), 100u);
    EXPECT_FALSE (requests.answer ("reply.0"));
    EXPECT_TRUE (requests.answer ("reply.999"));
}
