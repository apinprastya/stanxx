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
