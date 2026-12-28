#include "timestamp.h"
#include <gtest/gtest.h>

using namespace stanxx;

TEST (Timestamp, FormatsLikeGo) {
    EXPECT_EQ (formatTime (0), "1970-01-01T00:00:00Z");
    EXPECT_EQ (formatTime (1'500'000'000), "1970-01-01T00:00:01.5Z");
    EXPECT_EQ (formatTime (10'000'000'000), "1970-01-01T00:00:10Z");
    EXPECT_EQ (formatTime (1), "1970-01-01T00:00:00.000000001Z");
    EXPECT_EQ (formatTime (-1'000'000'000), "1969-12-31T23:59:59Z");
    EXPECT_EQ (formatTime (-1), "1969-12-31T23:59:59.999999999Z");
    EXPECT_EQ (formatTime (INT64_MIN), "1677-09-21T00:12:43.145224192Z");
    EXPECT_EQ (formatTime (INT64_MAX), "2262-04-11T23:47:16.854775807Z");
}

TEST (Timestamp, ReadsWhatItWrites) {
    for (const Timestamp time :
    { Timestamp (0), Timestamp (1'500'000'000), currentTime () }) {
        EXPECT_EQ (parseTime (formatTime (time)), time);
    }
}

TEST (Timestamp, ReadsTimeZones) {
    EXPECT_EQ (parseTime ("1970-01-01T01:00:00+01:00"), 0);
    EXPECT_EQ (parseTime ("1969-12-31T22:30:00.25-01:30"), 250'000'000);
    EXPECT_EQ (parseTime ("1970-01-01T00:00:00.1234567891Z"), 123'456'789);
}

TEST (Timestamp, LimitsWhatIsTooFarAway) {
    EXPECT_EQ (parseTime ("9999-01-01T00:00:00Z"), INT64_MAX);
    EXPECT_EQ (parseTime ("0001-01-01T00:00:00Z"), INT64_MIN);
}

TEST (Timestamp, RefusesEverythingElse) {
    for (const char* text : { "", "x", "2026", "2026-01-01", "2026-01-01T00:00:00",
         "2026-13-01T00:00:00Z", "2026-02-30T00:00:00Z", "2026-01-01T24:00:00Z",
         "2026-01-01T00:60:00Z", "2026-01-01T00:00:60Z", "2026-01-01T00:00:00.Z",
         "2026-01-01T00:00:00Zx", "2026-01-01T00:00:00+1", "2026-01-01T00:00:00+24:00",
         "2026-01-01 00:00:00Z", "-026-01-01T00:00:00Z" }) {
        EXPECT_FALSE (parseTime (text)) << text;
    }
}
