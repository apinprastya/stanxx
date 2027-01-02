#include "message_headers.h"
#include <gtest/gtest.h>

using namespace stanxx;

TEST (MessageHeaders, FindsValues) {
    const std::string_view headers =
    "NATS/1.0\r\nA: 1\r\nB:two words\r\nEmpty:\r\nA: 2\r\n\r\n";
    EXPECT_EQ (findHeader (headers, "A"), "1");
    EXPECT_EQ (findHeader (headers, "B"), "two words");
    EXPECT_EQ (findHeader (headers, "Empty"), "");
    EXPECT_EQ (findHeader (headers, "C"), "");
    EXPECT_EQ (findHeader ("", "A"), "");
}

TEST (MessageHeaders, OnlyLooksAtNames) {
    const std::string_view headers =
    "NATS/1.0\r\nX: Name: 1\r\nMyName: 2\r\nname: 3\r\nName2: 4\r\nName: "
    "5\r\n\r\n";
    EXPECT_EQ (findHeader (headers, "Name"), "5");
}

TEST (MessageHeaders, SurvivesBrokenInput) {
    EXPECT_EQ (findHeader ("NATS/1.0\r\nName", "Name"), "");
    EXPECT_EQ (findHeader ("NATS/1.0\r\nName:", "Name"), "");
    EXPECT_EQ (findHeader ("NATS/1.0\r\nName: x", "Name"), "x");
    EXPECT_EQ (findHeader ("Name: x\r\n", "Name"), "");
    EXPECT_EQ (removeHeader ("NATS/1.0\r\nName: x", "Name"), "NATS/1.0\r\nName: x");
}

TEST (MessageHeaders, RemovesEveryOccurrence) {
    EXPECT_EQ (removeHeader ("NATS/1.0\r\nA: 1\r\nB: 2\r\nA: 3\r\n\r\n", "A"),
    "NATS/1.0\r\nB: 2\r\n\r\n");
    EXPECT_EQ (removeHeader ("NATS/1.0\r\nB: 2\r\n\r\n", "A"), "NATS/1.0\r\nB: 2\r\n\r\n");
    EXPECT_EQ (removeHeader ("NATS/1.0\r\nA: 1\r\n\r\n", "A"), "");
}

TEST (MessageHeaders, SaysWhereMessagesComeFrom) {
    const std::string origin =
    "Nats-Stream: S\r\nNats-Subject: a.b\r\nNats-Sequence: "
    "18446744073709551615\r\nNats-Time-Stamp: 1970-01-01T00:00:01Z\r\n";
    EXPECT_EQ (addOrigin ("", "S", "a.b", UINT64_MAX, 1'000'000'000), "NATS/1.0\r\n" + origin);
    std::string headers =
    addOrigin ("NATS/1.0\r\nA: b\r\n\r\n", "S", "a.b", UINT64_MAX, 1'000'000'000);
    EXPECT_EQ (headers, "NATS/1.0\r\nA: b\r\n" + origin);
    addHeader (headers, "Number", 0);
    addHeader (headers, "Text", "x");
    EXPECT_TRUE (headers.ends_with ("\r\nNumber: 0\r\nText: x\r\n"));
}

TEST (MessageHeaders, ReadsTheTimeToLive) {
    const auto read = [] (const std::string& value) {
        return readTimeToLive ("NATS/1.0\r\nNats-TTL: " + value + "\r\n\r\n");
    };
    EXPECT_EQ (readTimeToLive (""), 0);
    EXPECT_EQ (read (""), 0);
    EXPECT_EQ (read ("5"), 5);
    EXPECT_EQ (read ("1m1.9s"), 61);
    EXPECT_EQ (read ("NeVer"), KEEP_FOREVER);
    // Not too much for the calculation with it.
    EXPECT_EQ (read ("99999999999"), INT32_MAX);
    EXPECT_EQ (read ("99999999999999999999999"), INT32_MAX);
    EXPECT_EQ (read ("2000000h"), INT32_MAX);
    for (const char* invalid : { "0", "999ms", "-5s", "-1", "x", "5x" }) {
        EXPECT_FALSE (read (invalid)) << invalid;
    }
}

TEST (MessageHeaders, SetsHeaders) {
    EXPECT_EQ (setHeader ("", "A", "1"), "NATS/1.0\r\nA: 1\r\n\r\n");
    EXPECT_EQ (setHeader ("NATS/1.0\r\nA:1\r\nB: 2\r\n\r\n", "A", "long"),
    "NATS/1.0\r\nA:long\r\nB: 2\r\n\r\n");
    EXPECT_EQ (setHeader ("NATS/1.0\r\nA:\r\nB: 2\r\n\r\n", "A", "1"),
    "NATS/1.0\r\nB: 2\r\nA: 1\r\n\r\n");
}
