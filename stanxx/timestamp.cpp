#include "timestamp.h"
#include <charconv>
#include <chrono>
#include <format>

namespace stanxx {

using namespace std::chrono;

Timestamp currentTime () {
    return duration_cast<nanoseconds> (system_clock::now ().time_since_epoch ()).count ();
}

std::string formatTime (Timestamp time) {
    const sys_time<nanoseconds> point{ nanoseconds (time) };
    std::string result = std::format ("{:%FT%T}", point);
    // Like Go, without zeros at the end.
    result.erase (result.find_last_not_of ('0') + 1);
    if (result.back () == '.') {
        result.pop_back ();
    }
    // Those of the seconds stay.
    result.resize (std::max<size_t> (result.size (), 19), '0');
    return result + "Z";
}

std::optional<Timestamp> parseTime (std::string_view text) {
    bool valid        = true;
    const auto number = [&text, &valid] (size_t digits) {
        int result      = 0;
        const auto part = text.substr (0, digits);
        const auto [end, error] =
        std::from_chars (part.data (), part.data () + part.size (), result);
        valid = valid && part.size () == digits && error == std::errc () &&
        end == part.data () + digits && part[0] != '-';
        text.remove_prefix (part.size ());
        return result;
    };
    const auto expect = [&text, &valid] (char c) {
        valid = valid && text.starts_with (c);
        text.remove_prefix (text.empty () ? 0 : 1);
    };
    const int y = number (4);
    expect ('-');
    const int m = number (2);
    expect ('-');
    const int d = number (2);
    expect ('T');
    const int hour = number (2);
    expect (':');
    const int minute = number (2);
    expect (':');
    const int second = number (2);
    int64_t fraction = 0;
    if (valid && text.starts_with ('.')) {
        text.remove_prefix (1);
        const size_t digits =
        std::min (text.find_first_not_of ("0123456789"), text.size ());
        valid = digits > 0;
        for (size_t i = 0; i < 9; i++) {
            fraction = fraction * 10 + (i < digits ? text[i] - '0' : 0);
        }
        text.remove_prefix (digits);
    }
    minutes offset{};
    if (text.starts_with ('+') || text.starts_with ('-')) {
        const int sign = text[0] == '-' ? -1 : 1;
        text.remove_prefix (1);
        const int hours = number (2);
        expect (':');
        const int rest = number (2);
        valid          = valid && hours < 24 && rest < 60;
        offset         = minutes (sign * (hours * 60 + rest));
    } else {
        expect ('Z');
    }
    const year_month_day day{ year (y), month (m), std::chrono::day (d) };
    if (!valid || !text.empty () || !day.ok () || hour > 23 || minute > 59 || second > 59) {
        return std::nullopt;
    }
    const auto total =
    sys_days (day) + hours (hour) + minutes (minute) + seconds (second) - offset;
    const int64_t whole = duration_cast<seconds> (total.time_since_epoch ()).count ();
    constexpr int64_t LIMIT = INT64_MAX / 1'000'000'000 - 1;
    if (whole > LIMIT) {
        return INT64_MAX;
    }
    return whole < -LIMIT ? INT64_MIN : whole * 1'000'000'000 + fraction;
}

} // namespace stanxx
