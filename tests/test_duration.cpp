#include "duration.h"
#include <gtest/gtest.h>

using namespace stanxx;

TEST (Duration, ReadsWhatGoReads) {
    EXPECT_EQ (parseDuration ("0"), 0);
    EXPECT_EQ (parseDuration ("5ns"), 5);
    EXPECT_EQ (parseDuration ("2us"), 2000);
    EXPECT_EQ (parseDuration ("2µs"), 2000);
    EXPECT_EQ (parseDuration ("1.5s"), 1'500'000'000);
    EXPECT_EQ (parseDuration (".5s"), 500'000'000);
    EXPECT_EQ (parseDuration ("1m30s"), 90'000'000'000);
    EXPECT_EQ (parseDuration ("-1h"), -3'600'000'000'000);
    EXPECT_EQ (parseDuration ("+100ms"), 100'000'000);
}

TEST (Duration, RefusesTheRest) {
    for (const char* text : { "", "5", "s", "1x", "nan", "infs", "1e3s", "-",
         "1s ", "99999999h", "1 s", "--1s", "." }) {
        EXPECT_FALSE (parseDuration (text)) << text;
    }
}

TEST (Duration, WritesLikeGo) {
    EXPECT_EQ (formatDuration (0), "0s");
    EXPECT_EQ (formatDuration (5), "5ns");
    EXPECT_EQ (formatDuration (1500), "1.5µs");
    EXPECT_EQ (formatDuration (100'000'000), "100ms");
    EXPECT_EQ (formatDuration (1'500'000'000), "1.5s");
    EXPECT_EQ (formatDuration (60'000'000'000), "1m0s");
    EXPECT_EQ (formatDuration (3'600'000'000'000), "1h0m0s");
    EXPECT_EQ (formatDuration (-1'000'000'000), "-1s");
    EXPECT_EQ (parseDuration (formatDuration (INT64_MAX - 1000)).has_value (), true);
}
