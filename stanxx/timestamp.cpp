#include "timestamp.h"
#include <charconv>
#include <chrono>

namespace stanxx {

using namespace std::chrono;

Timestamp currentTime () {
    return duration_cast<nanoseconds> (system_clock::now ().time_since_epoch ()).count ();
}

// By hand, because std::format is too slow for every answer to a request.
std::string formatTime (Timestamp time) {
    // Rounding down to a day or second in nanoseconds could overflow.
    constexpr int64_t SECOND = 1'000'000'000;
    const int64_t fraction   = (time % SECOND + SECOND) % SECOND;
    const sys_seconds point{ seconds (time / SECOND - (time % SECOND < 0 ? 1 : 0)) };
    const auto day = floor<days> (point);
    const year_month_day date (day);
    const hh_mm_ss clock (point - day);
    // The year always has four digits in the possible range.
    std::string result = "0000-00-00T00:00:00.000000000";
    const auto write   = [&result] (size_t end, uint64_t value) {
        for (; value > 0; value /= 10) {
            result[--end] = static_cast<char> ('0' + value % 10);
        }
    };
    write (4, static_cast<int> (date.year ()));
    write (7, static_cast<unsigned> (date.month ()));
    write (10, static_cast<unsigned> (date.day ()));
    write (13, clock.hours ().count ());
    write (16, clock.minutes ().count ());
    write (19, clock.seconds ().count ());
    write (29, fraction);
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
