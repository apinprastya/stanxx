#include "jetstream_error.h"
#include "schedule.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

Timestamp at (const std::string& time) {
    return parseTime (time).value ();
}

std::optional<Schedule> read (const std::string& pattern, const std::string& zone = "") {
    return Schedule::read ("NATS/1.0\r\nNats-Schedule: " + pattern + "\r\n" +
    (zone.empty () ? "" : "Nats-Schedule-Time-Zone: " + zone + "\r\n") + "\r\n");
}

// The next times, or the code of the error.
std::string times (const std::string& pattern,
const std::string& start,
const std::string& zone = "",
int count               = 1) {
    try {
        const auto schedule = read (pattern, zone);
        if (!schedule) {
            return "none";
        }
        std::string result;
        Timestamp time = at (start);
        for (int i = 0; i < count; i++) {
            const auto next = schedule->next (time, time);
            if (!next) {
                return result + "never";
            }
            time = *next;
            result += (i > 0 ? " " : "") + schedule->format (time);
        }
        return result;
    } catch (const JetStreamError& error) {
        return std::to_string (error.code);
    }
}

} // namespace

TEST (Schedule, CanBeOnce) {
    EXPECT_EQ (times ("@at 2030-01-02T03:04:05Z", "2029-01-01T00:00:00Z"), "2030-01-02T03:04:05Z");
    EXPECT_EQ (times ("@at 2030-01-02T03:04:05+01:00", "2029-01-01T00:00:00Z"),
    "2030-01-02T02:04:05Z");
    EXPECT_EQ (times ("@at 0001-01-01T00:00:00Z", "2029-01-01T00:00:00Z"), "none");
    EXPECT_FALSE (read ("@at 2030-01-02T03:04:05Z")->repeats ());
    EXPECT_EQ (Schedule::read (""), std::nullopt);
    for (const char* wrong : { "@at", "@at ", "@at x", "@at 2030-01-02", "@never", "x" }) {
        EXPECT_EQ (times (wrong, "2029-01-01T00:00:00Z"), "10189") << wrong;
    }
    EXPECT_EQ (times ("@at 2030-01-02T03:04:05Z", "2029-01-01T00:00:00Z", "UTC"), "10189");
}

TEST (Schedule, CanBeAnInterval) {
    const auto schedule = read ("@every 1m30s");
    EXPECT_TRUE (schedule->repeats ());
    EXPECT_EQ (times ("@every 1m30s", "2030-01-01T00:00:00Z", "", 2),
    "2030-01-01T00:01:30Z 2030-01-01T00:03:00Z");
    // What was missed is not repeated.
    const Timestamp start = at ("2030-01-01T00:00:00Z"), now = at ("2030-01-01T10:00:00Z");
    EXPECT_GT (schedule->next (start, now), now);
    EXPECT_LE (schedule->next (start, now), now + 90'000'000'000);
    for (const char* wrong : { "@every", "@every x", "@every 999ms", "@every -5s" }) {
        EXPECT_EQ (times (wrong, "2029-01-01T00:00:00Z"), "10189") << wrong;
    }
}

TEST (Schedule, CanBeCron) {
    const auto next = [] (const std::string& pattern, int count = 1) {
        return times (pattern, "2030-01-01T00:00:00Z", "", count);
    };
    EXPECT_EQ (next ("*/20 * * * * *", 3),
    "2030-01-01T00:00:20Z 2030-01-01T00:00:40Z 2030-01-01T00:01:00Z");
    EXPECT_EQ (next ("0 30 9-10 * * MON-fri", 2), "2030-01-01T09:30:00Z 2030-01-01T10:30:00Z");
    EXPECT_EQ (next ("0 0 0 1 feb,Mar *", 2), "2030-02-01T00:00:00Z 2030-03-01T00:00:00Z");
    EXPECT_EQ (next ("0 0 0 29 2 *"), "2032-02-29T00:00:00Z");
    // One of both days is enough.
    EXPECT_EQ (next ("0 0 0 15 * 0", 2), "2030-01-06T00:00:00Z 2030-01-13T00:00:00Z");
    EXPECT_EQ (next ("0 0 12 ? * ?"), "2030-01-01T12:00:00Z");
    EXPECT_EQ (next ("@hourly"), "2030-01-01T01:00:00Z");
    EXPECT_EQ (next ("@daily"), next ("@midnight"));
    EXPECT_EQ (next ("@weekly"), "2030-01-06T00:00:00Z");
    EXPECT_EQ (next ("@monthly"), "2030-02-01T00:00:00Z");
    EXPECT_EQ (next ("@yearly"), "2031-01-01T00:00:00Z");
    EXPECT_EQ (next ("@annually"), next ("@yearly"));
    for (const char* wrong : { "* * * * *", "* * * * * * *", "60 * * * * *", "x * * * * *",
         "5-1 * * * * *", "*/0 * * * * *", "1/x * * * * *", "1-2-3 * * * * *",
         "1/2/3 * * * * *", "0 0 0 0 * *", "0 0 0 * 13 *", "-1 * * * * *" }) {
        EXPECT_EQ (next (wrong), "10189") << wrong;
    }
    EXPECT_EQ (next ("0 0 0 30 2 *"), "never");
    EXPECT_EQ (next (", * * * * *"), "never");
}

TEST (Schedule, KnowsTimeZones) {
    EXPECT_EQ (times ("0 0 9 * * *", "2030-01-01T00:00:00Z", "America/New_York"),
    "2030-01-01T09:00:00-05:00");
    EXPECT_EQ (times ("0 0 9 * * *", "2030-07-01T00:00:00Z", "Asia/Kolkata"),
    "2030-07-01T09:00:00+05:30");
    // This hour is left out on the last Sunday of March, and there twice in October.
    EXPECT_EQ (times ("0 30 2 * * *", "2030-03-30T12:00:00Z", "Europe/Berlin"),
    "2030-04-01T02:30:00+02:00");
    EXPECT_EQ (times ("0 30 1 * * *", "2030-10-26T12:00:00Z", "Europe/Berlin", 2),
    "2030-10-27T01:30:00+02:00 2030-10-28T01:30:00+01:00");
    // There, this whole day is missing. That must not stop the search.
    // Libraries do not agree about the clock in the time after it.
    const auto missing =
    read ("0 0 12 30 12 *", "Pacific/Apia")->next (at ("2011-12-29T00:00:00Z"), 0);
    ASSERT_TRUE (missing);
    EXPECT_GT (*missing, at ("2011-12-29T00:00:00Z"));
    // There is no midnight on that day, but on all others. nats-server misses the next one.
    EXPECT_EQ (times ("0 0 0 17-27 * *", "2023-04-27T18:00:00Z", "Africa/Cairo"),
    "2023-05-17T00:00:00+03:00");
    EXPECT_EQ (times ("0 0 1 28 4 *", "2023-04-27T18:00:00Z", "Africa/Cairo"),
    "2023-04-28T01:00:00+03:00");
    EXPECT_EQ (times ("@daily", "2030-01-01T00:00:00Z", "Nowhere"), "10223");
    EXPECT_EQ (times ("@every 1h", "2030-01-01T00:00:00Z", "UTC"), "10189");
}
