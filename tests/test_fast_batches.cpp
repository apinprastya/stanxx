#include "fast_batches.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

constexpr int64_t SECOND = 1'000'000'000;
using Lines              = std::vector<std::string>;

struct Bench {
    std::shared_ptr<SharedBatches> shared = std::make_shared<SharedBatches> ();
    FastBatches batches;
    Timestamp now   = SECOND;
    uint64_t stored = 0;

    explicit Bench (bool isSafeAtOnce = true)
    : batches (shared, "S", isSafeAtOnce) {
    }

    enum class Kind { New, Duplicate, Wrong };
    // The answers, or the code of the error.
    Lines add (const std::string& id,
    uint64_t sequence,
    int operation,
    const std::string& gaps = "fail",
    int flow                = 10,
    Kind kind               = Kind::New) {
        const std::string reply = "r." + id + "." + std::to_string (flow) + "." + gaps +
        "." + std::to_string (sequence) + "." + std::to_string (operation) + ".$FI";
        const auto message = FastMessage::read (reply);
        if (!message) {
            return { "invalid" };
        }
        try {
            const auto batch = batches.open (*message, now);
            if (batches.accept (batch, *message, reply, false)) {
                if (kind == Kind::New) {
                    batches.stored (batch, *message, reply, ++stored);
                } else if (kind == Kind::Duplicate) {
                    batches.duplicate (batch, *message, reply, 7);
                } else {
                    batches.failed (batch, *message, reply, { 400, 1, "wrong" });
                }
            }
        } catch (const JetStreamError& error) {
            return { std::to_string (error.code) };
        }
        return answers ();
    }
    Lines answers () {
        Lines result;
        for (const auto& answer : batches.takeAnswers ()) {
            result.push_back (answer.content);
        }
        return result;
    }
};

std::string ack (int sequence, int messages) {
    return R"({"type":"ack","seq":)" + std::to_string (sequence) +
    R"(,"msgs":)" + std::to_string (messages) + "}";
}
std::string gap (int expected, int sequence) {
    return R"({"type":"gap","last_seq":)" + std::to_string (expected) +
    R"(,"seq":)" + std::to_string (sequence) + "}";
}
std::string
result (const std::string& id, int sequence, int count, const std::string& more = "") {
    return R"({"stream":"S","seq":)" + std::to_string (sequence) + more +
    R"(,"batch":")" + id + R"(","count":)" + std::to_string (count) + "}";
}
std::string failure (int sequence, const std::string& error) {
    return R"({"type":"err","seq":)" + std::to_string (sequence) +
    R"(,"error":)" + error + "}";
}
const std::string WRONG = R"({"code":400,"description":"wrong","err_code":1})";
const std::string FULL = R"({"code":503,"description":"full","err_code":10077})";

} // namespace

TEST (FastMessage, IsInTheReplySubject) {
    const auto message = FastMessage::read ("a.b.id.20.ok.3.1.$FI");
    ASSERT_TRUE (message);
    EXPECT_EQ (message->id, "id");
    EXPECT_EQ (message->flow, 20);
    EXPECT_TRUE (message->allowsGaps);
    EXPECT_EQ (message->sequence, 3);
    EXPECT_EQ (FastMessage::read ("a.id.0.ok.1.0.$FI")->flow, 10);
    EXPECT_EQ (FastMessage::read ("a.id.x.ok.1.0.$FI")->flow, 10);
    EXPECT_EQ (FastMessage::read ("a.id.99999.ok.1.0.$FI")->flow, 65535);
    for (const char* wrong : { "", "a", ".$FI", "id.1.ok.1.0.$FI",
         "a.id.1.no.1.0.$FI", "a.id.1.ok.0.0.$FI", "a.id.1.ok.2.0.$FI",
         "a.id.1.ok.1.1.$FI", "a.id.1.ok.1.3.$FI", "a.id.1.ok.1.5.$FI",
         "a.id.1.ok.x.1.$FI", "a.id.1.ok.18446744073709551615.1.$FI" }) {
        EXPECT_FALSE (FastMessage::read (wrong)) << wrong;
    }
}

TEST (FastMessage, CanComeFromAnotherAccount) {
    const auto headers = [] (const std::string& info) {
        return "NATS/1.0\r\nNats-Request-Info: " + info + "\r\n\r\n";
    };
    EXPECT_EQ (findFastReply ("a.$FI", ""), "a.$FI");
    EXPECT_FALSE (findFastReply ("a", headers (R"({"reply":"b.$FI"})")));
    EXPECT_EQ (findFastReply ("_R_.a.b", headers (R"({"acc":"A","reply":"b.$FI"})")), "b.$FI");
    for (const char* wrong : { "x.$FI", "[\".$FI\"]", R"({"a":".$FI"})",
         R"({"reply":1,"a":".$FI"})", R"({"reply":".$FI.b"})" }) {
        EXPECT_FALSE (findFastReply ("_R_.a.b", headers (wrong))) << wrong;
    }
}

TEST (FastBatches, NeedFewAnswers) {
    Bench test;
    EXPECT_EQ (test.add ("a", 1, 0, "fail", 3), Lines{ ack (0, 3) });
    EXPECT_EQ (test.shared->openFast, 1);
    EXPECT_EQ (test.add ("a", 2, 1), Lines{});
    EXPECT_EQ (test.add ("a", 3, 1), Lines{ ack (3, 3) });
    EXPECT_EQ (test.add ("a", 4, 2), Lines{ result ("a", 4, 4) });
    EXPECT_EQ (test.shared->openFast, 0);
    EXPECT_EQ (test.add ("a", 5, 1), Lines{ "10208" });
    EXPECT_EQ (test.add ("a", 1, 2), Lines{ result ("a", 5, 1) });
    // The end is no message itself.
    test.add ("a", 1, 0);
    EXPECT_EQ (test.add ("a", 2, 3), Lines{ result ("a", 6, 1) });
}

TEST (FastBatches, ShareTheStream) {
    Bench test;
    test.add ("a", 1, 0, "fail", 1000);
    // Starts slowly, and becomes faster.
    EXPECT_EQ (test.add ("b", 1, 0, "fail", 1000), (Lines{ ack (0, 1), ack (1, 2) }));
    EXPECT_EQ (test.add ("b", 2, 1), Lines{});
    EXPECT_EQ (test.add ("b", 3, 1), Lines{ ack (3, 4) });
    // While the first one has to become slower.
    Lines last;
    for (uint64_t i = 2; i <= 500; i++) {
        last = test.add ("a", i, 1);
    }
    EXPECT_EQ (last, Lines{ ack (500, 250) });
}

TEST (FastBatches, HaveLimits) {
    Bench test;
    test.shared->limits.maxFastPerStream = 2;
    test.add ("a", 1, 0);
    test.add ("b", 1, 0);
    EXPECT_EQ (test.add ("c", 1, 0), Lines{ "10211" });
    test.shared->limits = { .maxFastTotal = 2 };
    EXPECT_EQ (test.add ("c", 1, 0), Lines{ "10211" });
    EXPECT_EQ (test.shared->openFast, 2);
    EXPECT_EQ (test.add (std::string (65, 'x'), 1, 0), Lines{ "10207" });
    EXPECT_EQ (test.add ("c", 1, 4), Lines{ "10208" });
    test.batches.clear ();
    EXPECT_EQ (test.shared->openFast, 0);
}

TEST (FastBatches, EndWithoutNews) {
    Bench test;
    EXPECT_EQ (test.batches.nextExpiry (), INT64_MAX);
    test.add ("a", 1, 0);
    test.now = 5 * SECOND;
    test.add ("b", 1, 0);
    EXPECT_EQ (test.batches.nextExpiry (), 11 * SECOND);
    test.batches.expire (10 * SECOND);
    EXPECT_EQ (test.shared->openFast, 2);
    test.batches.expire (11 * SECOND);
    EXPECT_EQ (test.shared->openFast, 1);
    EXPECT_EQ (test.batches.nextExpiry (), 15 * SECOND);
    EXPECT_EQ (test.add ("a", 2, 1), Lines{ "10208" });
    EXPECT_EQ (test.add ("b", 2, 2), Lines{ result ("b", 3, 2) });
}

TEST (FastBatches, NoticeLostMessages) {
    Bench test;
    test.add ("a", 1, 0);
    EXPECT_EQ (test.add ("a", 3, 1), (Lines{ gap (2, 3), result ("a", 1, 1) }));
    test.add ("a", 1, 0, "ok", 2);
    EXPECT_EQ (test.add ("a", 4, 1, "ok"), (Lines{ gap (2, 4), ack (4, 2) }));
    EXPECT_EQ (test.add ("a", 9, 2, "ok"), (Lines{ gap (5, 9), result ("a", 4, 9) }));
    // Going back never works.
    test.add ("a", 1, 0, "ok");
    EXPECT_EQ (test.add ("a", 1, 0, "ok"), (Lines{ gap (2, 1), result ("a", 5, 1) }));
}

TEST (FastBatches, AnswerPings) {
    Bench test;
    test.add ("a", 1, 0, "ok", 4);
    EXPECT_EQ (test.add ("a", 1, 4, "ok"), Lines{ ack (0, 4) });
    EXPECT_EQ (test.add ("a", 2, 4, "ok"), (Lines{ gap (2, 3), ack (0, 4) }));
    EXPECT_EQ (test.add ("a", 5, 4, "ok"), (Lines{ gap (3, 6), ack (4, 4) }));
    test.add ("b", 1, 0);
    EXPECT_EQ (test.add ("b", 2, 4), (Lines{ gap (2, 3), result ("b", 2, 1) }));
}

TEST (FastBatches, HaveErrors) {
    Bench test;
    using enum Bench::Kind;
    EXPECT_EQ (test.add ("a", 1, 2, "fail", 10, Wrong),
    Lines{ R"({"error":)" + WRONG + R"(,"seq":0,"stream":"S"})" });
    test.add ("a", 1, 0);
    EXPECT_EQ (test.add ("a", 2, 1, "fail", 10, Wrong),
    (Lines{ failure (2, WRONG), result ("a", 1, 1) }));
    test.add ("a", 1, 0, "ok");
    EXPECT_EQ (test.add ("a", 2, 1, "ok", 10, Wrong), Lines{ failure (2, WRONG) });
    EXPECT_EQ (test.add ("a", 3, 2, "ok", 10, Wrong),
    (Lines{ failure (3, WRONG), result ("a", 2, 2) }));
    EXPECT_EQ (test.shared->openFast, 0);
}

TEST (FastBatches, AcceptDuplicates) {
    Bench test;
    using enum Bench::Kind;
    EXPECT_EQ (test.add ("a", 1, 2, "fail", 10, Duplicate),
    Lines{ result ("a", 7, 1, R"(,"duplicate": true)") });
    test.add ("a", 1, 0, "fail", 2);
    EXPECT_EQ (test.add ("a", 2, 1, "fail", 2, Duplicate), Lines{ ack (2, 2) });
    EXPECT_EQ (test.add ("a", 3, 2, "fail", 2, Duplicate), Lines{ result ("a", 1, 3) });
}

TEST (FastBatches, CanLoseWhatWasNotWritten) {
    Bench test (false);
    const JetStreamError full (503, 10077, "full");
    // `gone` is completely new, and `one` has only one message.
    test.add ("fails", 1, 0);
    test.add ("ends", 1, 0);
    test.add ("goes-on", 1, 0, "ok");
    test.batches.keep ();
    test.answers ();
    test.add ("fails", 2, 1);
    test.add ("ends", 2, 1);
    EXPECT_EQ (test.add ("ends", 3, 2), Lines{ result ("ends", 6, 3) });
    test.add ("goes-on", 2, 1, "ok");
    test.add ("gone", 1, 0);
    test.add ("one", 1, 2);
    test.batches.takeBack (full);
    const std::string lost = R"({"error":)" + FULL + R"(,"seq":0,"stream":"S"})";
    const Lines answers = test.answers ();
    ASSERT_EQ (answers.size (), 8);
    EXPECT_EQ (answers[0], failure (2, FULL));
    EXPECT_EQ (answers[1], result ("fails", 1, 1));
    EXPECT_EQ (answers[2], failure (2, FULL));
    EXPECT_EQ (answers[3], result ("ends", 2, 1));
    EXPECT_EQ (answers[4], failure (2, FULL));
    EXPECT_TRUE (answers[5].starts_with (R"({"type":"ack")"));
    EXPECT_EQ (answers[6], lost);
    EXPECT_EQ (answers[7], lost);
    EXPECT_EQ (test.shared->openFast, 1);
    EXPECT_EQ (test.add ("goes-on", 3, 2, "ok"), Lines{ result ("goes-on", 10, 3) });
    test.batches.takeBack (full);
    EXPECT_EQ (test.answers (), (Lines{ failure (3, FULL), result ("goes-on", 3, 2) }));
}
