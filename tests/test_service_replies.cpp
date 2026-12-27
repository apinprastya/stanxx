#include "account.h"
#include "service_replies.h"
#include <gtest/gtest.h>
#include <set>
#include <thread>

using namespace stanxx;

class ServiceRepliesTest : public ::testing::Test {
    protected:
    Account account{ { "B" } };
    ServiceExport one{}, many{ .manyAnswers = true };
    ServiceReplies replies;

    std::string add (const ServiceExport& service, const std::string& subject = "in") {
        return replies.add ({ &account, subject, &service });
    }
};

TEST_F (ServiceRepliesTest, GivesOneAnswerBack) {
    const std::string subject = add (one);
    EXPECT_TRUE (subject.starts_with ("_R_."));
    EXPECT_EQ (subject.size (), std::string ("_R_.123456.123456").size ());
    EXPECT_TRUE (replies.owns (subject));
    const auto target = replies.take (subject, false);
    ASSERT_TRUE (target);
    EXPECT_EQ (target->account, &account);
    EXPECT_EQ (target->subject, "in");
    EXPECT_EQ (target->service, &one);
    EXPECT_FALSE (replies.take (subject, false));
    EXPECT_TRUE (replies.owns (subject));
    EXPECT_EQ (replies.size (), 0u);
}

TEST_F (ServiceRepliesTest, GivesManyAnswersUntilTheLast) {
    const std::string subject = add (many);
    EXPECT_TRUE (replies.take (subject, false));
    EXPECT_TRUE (replies.take (subject, false));
    EXPECT_TRUE (replies.take (subject, true));
    EXPECT_FALSE (replies.take (subject, false));
}

TEST_F (ServiceRepliesTest, KnowsOnlyItsOwn) {
    ServiceReplies others;
    const std::string subject = others.add ({ &account, "in", &one });
    EXPECT_FALSE (replies.owns (subject));
    EXPECT_FALSE (replies.take (subject, false));
    replies.remove (subject);
    EXPECT_EQ (others.size (), 1u);
    others.remove (subject);
    EXPECT_EQ (others.size (), 0u);
}

TEST_F (ServiceRepliesTest, ForgetsExpiredRequests) {
    const ServiceExport expired{ .expires = std::chrono::milliseconds (-1) };
    EXPECT_FALSE (replies.take (add (expired), false));
    EXPECT_EQ (replies.size (), 0u);
    for (int i = 0; i < 1000; i++) {
        add (expired);
    }
    // Each new one clears its part.
    EXPECT_LE (replies.size (), 16u);
}

TEST_F (ServiceRepliesTest, KeepsRequestsInUseLonger) {
    const ServiceExport brief{ .expires = std::chrono::milliseconds (400),
        .manyAnswers                    = true };
    const std::string subject = add (brief);
    for (int i = 0; i < 6; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (100));
        EXPECT_TRUE (replies.take (subject, false)) << i;
    }
}

TEST_F (ServiceRepliesTest, LimitsItsMemory) {
    ServiceReplies small{ 16 * 2000 };
    std::string last;
    for (int i = 0; i < 2000; i++) {
        last = small.add ({ &account, std::string (100, 'x'), &one });
    }
    EXPECT_LE (small.size (), 16u * 5);
    EXPECT_GE (small.size (), 16u * 4);
    EXPECT_TRUE (small.take (last, false));
}

TEST_F (ServiceRepliesTest, WorksFromSeveralThreads) {
    std::vector<std::thread> threads;
    std::vector<std::vector<std::string>> subjects (4);
    for (auto& mine : subjects) {
        threads.emplace_back ([this, &mine] {
            for (int i = 0; i < 2000; i++) {
                mine.push_back (add (one, std::to_string (i)));
                if (i % 2 == 0) {
                    EXPECT_EQ (replies.take (mine.back (), false).value ().subject,
                    std::to_string (i));
                }
            }
        });
    }
    std::ranges::for_each (threads, &std::thread::join);
    EXPECT_EQ (replies.size (), 4000u);
    std::set<std::string> all;
    for (const auto& mine : subjects) {
        all.insert (mine.begin (), mine.end ());
    }
    EXPECT_EQ (all.size (), 8000u);
}
