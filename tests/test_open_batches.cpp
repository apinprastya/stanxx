#include "jetstream_error.h"
#include "message_headers.h"
#include "open_batches.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

constexpr int64_t SECOND = 1'000'000'000;

struct Bench {
    std::shared_ptr<SharedBatches> shared = std::make_shared<SharedBatches> ();
    OpenBatches batches{ shared };
    Timestamp now = SECOND;

    // "staged", "<count>", or the code of the error, and then all events.
    std::string add (const std::string& id,
    const std::string& sequence,
    const std::string& more = "",
    const std::string& data = "x") {
        std::string result;
        try {
            const auto batch = batches.add (id, "a",
            "NATS/1.0\r\nNats-Batch-Id: " + id + "\r\nNats-Batch-Sequence: " + sequence +
            "\r\n" + (more.empty () ? "" : more + "\r\n") + "\r\n",
            data, now);
            result = batch ? std::to_string (batch->size ()) : "staged";
            last   = batch ? batch->back ().headers : "";
        } catch (const JetStreamError& error) {
            result = std::to_string (error.code);
        }
        return result + events ();
    }
    std::string events () {
        std::string result;
        for (const auto& [id, reason] : batches.takeAbandoned ()) {
            result += " " + id + " " + reason;
        }
        return result;
    }
    std::string last;
};

const std::string COMMIT = "Nats-Batch-Commit: 1";
const std::string END    = "Nats-Batch-Commit: eob";

} // namespace

TEST (OpenBatches, CollectMessages) {
    Bench test;
    EXPECT_EQ (test.add ("a", "1"), "staged");
    EXPECT_EQ (test.add ("b", "1"), "staged");
    EXPECT_EQ (test.add ("a", "2"), "staged");
    EXPECT_EQ (test.shared->open, 2);
    EXPECT_EQ (test.add ("a", "3", COMMIT), "3");
    // The end is no message itself.
    EXPECT_EQ (test.add ("b", "2", END), "1");
    EXPECT_EQ (test.last,
    "NATS/1.0\r\nNats-Batch-Id: b\r\nNats-Batch-Sequence: "
    "1\r\nNats-Batch-Commit: "
    "1\r\n\r\n");
    EXPECT_EQ (test.add ("c", "1", COMMIT + "\r\nNats-Required-Api-Level: 1"), "1");
    EXPECT_EQ (findHeader (test.last, "Nats-Required-Api-Level"), "");
    EXPECT_EQ (test.shared->open, 0);
}

TEST (OpenBatches, RefuseWhatIsWrong) {
    Bench test;
    EXPECT_EQ (test.add (std::string (65, 'x'), "1"), "10179");
    for (const char* sequence : { "", "x", "-1", "1x", "99999999999999999999" }) {
        EXPECT_EQ (test.add ("a", sequence), "10175") << sequence;
    }
    EXPECT_EQ (test.add ("a", "2"), "10176");
    EXPECT_EQ (test.add ("a", "1001"), "10199");
    EXPECT_EQ (test.add ("a", "1001", END), "10176");
    EXPECT_EQ (test.add ("a", "0", END), "10199");
    EXPECT_EQ (test.add ("a", "1", END), "10176 a incomplete");
    EXPECT_EQ (test.add ("a", "1", "Nats-Batch-Commit: 2"), "10200");
    EXPECT_EQ (test.add ("a", "1", "Nats-Batch-Commit:"), "10200");
    EXPECT_EQ (test.add ("a", "1", "Nats-Required-Api-Level: 99"), "10185 a unsupported");
    EXPECT_EQ (test.add ("a", "1"), "staged");
    EXPECT_EQ (test.add ("a", "3"), "10176 a incomplete");
    EXPECT_EQ (test.add ("a", "2"), "10176");
    EXPECT_EQ (test.shared->open, 0);
}

TEST (OpenBatches, HaveLimits) {
    Bench test;
    test.shared->limits = { .maxPerStream = 2, .maxTotal = 3, .maxMessages = 2, .timeout = SECOND };
    test.shared->maxSize = 1000;
    EXPECT_EQ (test.add ("a", "1"), "staged");
    EXPECT_EQ (test.add ("a", "2"), "staged");
    EXPECT_EQ (test.add ("b", "1"), "staged");
    EXPECT_EQ (test.add ("c", "1"), "10210");
    EXPECT_EQ (test.add ("a", "3"), "10199 a large");
    EXPECT_EQ (test.add ("b", "2", "", std::string (1000, 'x')), "10210 b large");
    EXPECT_EQ (test.shared->open, 0);
    test.shared->open = 3;
    EXPECT_EQ (test.add ("a", "1"), "10210");
    test.shared->open = 0;
    // Nothing is left of the size.
    EXPECT_EQ (test.add ("b", "1", "", std::string (700, 'x')), "staged");
    test.batches.clear ();
    EXPECT_EQ (test.shared->open, 0);
    EXPECT_EQ (test.events (), "");
    EXPECT_EQ (test.add ("b", "1", "", std::string (700, 'x')), "staged");
}

TEST (OpenBatches, EndAfterAWhile) {
    Bench test;
    EXPECT_EQ (test.batches.nextExpiry (), INT64_MAX);
    test.add ("a", "1");
    test.now += SECOND;
    test.add ("b", "1");
    EXPECT_EQ (test.batches.nextExpiry (), 11 * SECOND);
    // Each message gives it more time.
    test.add ("a", "2");
    test.now += SECOND;
    test.add ("a", "3");
    EXPECT_EQ (test.batches.nextExpiry (), 12 * SECOND);
    test.batches.expire (12 * SECOND);
    EXPECT_EQ (test.events (), " b timeout");
    EXPECT_EQ (test.add ("a", "4", COMMIT), "4");
}
