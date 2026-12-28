#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// Nanoseconds since 1970.
using Timestamp = int64_t;

Timestamp currentTime ();

// Without going past the end of time.
inline Timestamp after (Timestamp time, int64_t duration) {
    return time > INT64_MAX - duration ? INT64_MAX : time + duration;
}

// In UTC, such as "2026-01-31T12:00:00.5Z".
std::string formatTime (Timestamp time);

// Also takes other time zones. Times too far away become the last or first one
// that is possible.
std::optional<Timestamp> parseTime (std::string_view text);

// How Go writes a time that was never set.
inline constexpr const char* NO_TIME = "0001-01-01T00:00:00Z";

} // namespace stanxx
