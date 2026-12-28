#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// Durations as Go writes them, such as "2s", "1m30s" or "1.5h". The numbers are
// nanoseconds.
std::optional<int64_t> parseDuration (std::string_view text);
std::string formatDuration (int64_t duration);

} // namespace stanxx
