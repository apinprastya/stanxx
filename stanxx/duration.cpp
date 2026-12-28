#include "duration.h"
#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <fmt/format.h>
#include <utility>

namespace stanxx {

namespace {

constexpr int64_t SECOND = 1'000'000'000;
constexpr int64_t MINUTE = 60 * SECOND;
constexpr int64_t HOUR   = 60 * MINUTE;

constexpr std::array<std::pair<std::string_view, int64_t>, 8> UNITS{ { { "ns", 1 },
{ "us", 1000 }, { "µs", 1000 }, { "μs", 1000 }, { "ms", 1'000'000 },
{ "s", SECOND }, { "m", MINUTE }, { "h", HOUR } } };

bool isPartOfNumber (char c) {
    return c == '.' || (c >= '0' && c <= '9');
}

// Without zeros at the end, such as "1.5".
std::string formatFraction (int64_t value, int64_t unit) {
    std::string result = std::to_string (value / unit);
    if (const int64_t rest = value % unit; rest > 0) {
        // As many digits as the unit has zeros.
        const std::string digits = std::to_string (unit + rest).substr (1);
        result += "." + digits.substr (0, digits.find_last_not_of ('0') + 1);
    }
    return result;
}

} // namespace

std::optional<int64_t> parseDuration (std::string_view text) {
    const bool isNegative = text.starts_with ('-');
    if (isNegative || text.starts_with ('+')) {
        text.remove_prefix (1);
    }
    if (text == "0") {
        return 0;
    }
    if (text.empty ()) {
        return std::nullopt;
    }
    double total = 0;
    while (!text.empty ()) {
        // Otherwise from_chars () takes a sign, "inf" and "nan" as well.
        if (!isPartOfNumber (text[0])) {
            return std::nullopt;
        }
        double number{};
        const auto [stop, error] = std::from_chars (text.data (),
        text.data () + text.size (), number, std::chars_format::fixed);
        if (error != std::errc ()) {
            return std::nullopt;
        }
        text.remove_prefix (stop - text.data ());
        const auto name =
        text.substr (0, std::ranges::find_if (text, isPartOfNumber) - text.begin ());
        text.remove_prefix (name.size ());
        const auto* const unit =
        std::ranges::find (UNITS, name, &std::pair<std::string_view, int64_t>::first);
        if (unit == UNITS.end ()) {
            return std::nullopt;
        }
        total += number * static_cast<double> (unit->second);
    }
    // The first number that does not fit.
    if (total >= 0x1p63) {
        return std::nullopt;
    }
    const auto result = static_cast<int64_t> (std::round (total));
    return isNegative ? -result : result;
}

std::string formatDuration (int64_t duration) {
    if (duration < 0) {
        // The lowest one has no counterpart.
        return "-" + formatDuration (duration == INT64_MIN ? INT64_MAX : -duration);
    }
    if (duration == 0) {
        return "0s";
    }
    if (duration < SECOND) {
        return duration < 1000 ? std::to_string (duration) + "ns" :
        duration < 1'000'000   ? formatFraction (duration, 1000) + "µs" :
                                 formatFraction (duration, 1'000'000) + "ms";
    }
    std::string result;
    if (duration >= HOUR) {
        result += std::to_string (duration / HOUR) + "h";
    }
    if (duration >= MINUTE) {
        result += std::to_string (duration % HOUR / MINUTE) + "m";
    }
    return result + formatFraction (duration % MINUTE, SECOND) + "s";
}

} // namespace stanxx
