#include "schedule.h"
#include "duration.h"
#include "jetstream_error.h"
#include "message_headers.h"
#include <algorithm>
#include <array>
#include <charconv>
#include <fmt/format.h>
#include <limits>
#include <span>
#include <utility>

namespace stanxx {

using namespace std::chrono;

namespace {

constexpr int64_t SECOND = 1'000'000'000;
constexpr uint64_t STAR  = uint64_t{ 1 } << 63;

struct Field {
    unsigned first;
    unsigned last;
    // Of the values from `first` on.
    std::span<const std::string_view> names{};
};
constexpr std::array<std::string_view, 12> MONTHS{ "jan", "feb", "mar", "apr",
    "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec" };
constexpr std::array<std::string_view, 7> WEEKDAYS{ "sun", "mon", "tue", "wed",
    "thu", "fri", "sat" };

// Separators at the ends and next to each other count.
std::vector<std::string_view> split (std::string_view text, char separator) {
    std::vector<std::string_view> result;
    while (true) {
        const size_t end = text.find (separator);
        result.push_back (text.substr (0, end));
        if (end == std::string_view::npos) {
            return result;
        }
        text.remove_prefix (end + 1);
    }
}

std::optional<unsigned> parseNumber (std::string_view text) {
    text.remove_prefix (text.starts_with ('+') ? 1 : 0);
    unsigned result{};
    const char* const end    = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return error == std::errc () && stop == end ? std::optional (result) : std::nullopt;
}

std::optional<unsigned> parseValue (std::string_view text, const Field& field) {
    for (size_t i = 0; i < field.names.size (); i++) {
        if (std::ranges::equal (text, field.names[i], {}, [] (char c) {
                return c >= 'A' && c <= 'Z' ? static_cast<char> (c + 'a' - 'A') : c;
            })) {
            return field.first + static_cast<unsigned> (i);
        }
    }
    return parseNumber (text);
}

// "*", "5", "1-5", and all of them with a step such as "/2".
std::optional<uint64_t> parseRange (std::string_view text, const Field& field) {
    const auto parts = split (text, '/');
    const auto ends  = split (parts[0], '-');
    unsigned first = field.first, last = field.last, step = 1;
    uint64_t star = 0;
    if (ends[0] == "*" || ends[0] == "?") {
        star = STAR;
    } else {
        const auto low  = parseValue (ends[0], field);
        const auto high = ends.size () > 1 ? parseValue (ends[1], field) : low;
        if (!low || !high || ends.size () > 2) {
            return std::nullopt;
        }
        first = *low;
        // With a step, a single number is only the start.
        last = ends.size () == 1 && parts.size () > 1 ? field.last : *high;
    }
    if (parts.size () > 1) {
        const auto number = parseNumber (parts[1]);
        if (!number || *number == 0 || parts.size () > 2) {
            return std::nullopt;
        }
        step = *number;
        star = step > 1 ? 0 : star;
    }
    if (first < field.first || last > field.last || first > last) {
        return std::nullopt;
    }
    uint64_t result = star;
    for (uint64_t value = first; value <= last; value += step) {
        result |= uint64_t{ 1 } << value;
    }
    return result;
}

std::optional<uint64_t> parseField (std::string_view text, const Field& field) {
    uint64_t result = 0;
    for (const auto part : split (text, ',')) {
        if (part.empty ()) {
            continue;
        }
        const auto range = parseRange (part, field);
        if (!range) {
            return std::nullopt;
        }
        result |= *range;
    }
    return result;
}

bool has (uint64_t field, unsigned value) {
    return (field & uint64_t{ 1 } << value) != 0;
}

// A point in time with its date in a time zone. Changes of the clock count like
// in Go, so that times that exist twice or not at all are the same as there.
class ZonedTime {
    public:
    ZonedTime (sys_seconds time, const time_zone* zone) : _zone (zone) {
        set (time);
    }

    sys_seconds time () const {
        return _time;
    }
    int year () const {
        return static_cast<int> (_date.year ());
    }
    unsigned month () const {
        return static_cast<unsigned> (_date.month ());
    }
    unsigned day () const {
        return static_cast<unsigned> (_date.day ());
    }
    unsigned weekday () const {
        return std::chrono::weekday (local_days (_date)).c_encoding ();
    }
    unsigned hour () const {
        return static_cast<unsigned> (_clock.hours ().count ());
    }
    unsigned minute () const {
        return static_cast<unsigned> (_clock.minutes ().count ());
    }
    unsigned second () const {
        return static_cast<unsigned> (_clock.seconds ().count ());
    }
    seconds offset () const {
        return _info.offset;
    }

    void set (sys_seconds time) {
        _time = time;
        look (time);
        const local_seconds local{ time.time_since_epoch () + _info.offset };
        const auto today = floor<days> (local);
        _date            = year_month_day (today);
        _clock           = hh_mm_ss (local - today);
    }
    // To the start of something, which is always later. Clock changes can leave
    // out midnight or even a whole day.
    void toNextMonth () {
        goTo (local_days ((year_month (_date.year (), _date.month ()) + months (1)) / 1));
    }
    void toNextDay () {
        goTo (local_days (_date) + days (1));
    }
    void toNextHour () {
        set (_time + hours (1) - _clock.minutes () - _clock.seconds ());
    }
    void toNextMinute () {
        set (_time + minutes (1) - _clock.seconds ());
    }

    private:
    const time_zone* _zone;
    sys_info _info{ sys_seconds::min (), sys_seconds::max (), {}, {}, {} };
    sys_seconds _time;
    year_month_day _date;
    hh_mm_ss<seconds> _clock;

    void look (sys_seconds time) {
        if (_zone &&
        (_info.begin == sys_seconds::min () || time < _info.begin ||
        time >= _info.end)) {
            _info = _zone->get_info (time);
        }
    }
    // To the first time there is from then on.
    void goTo (local_seconds local) {
        if (!_zone) {
            set (sys_seconds (local.time_since_epoch ()));
            return;
        }
        const auto info = _zone->get_info (local);
        set (info.result == local_info::nonexistent ?
        info.first.end :
        sys_seconds (local.time_since_epoch () - info.first.offset));
    }
};

} // namespace

std::optional<Schedule::Cron> Schedule::parseCron (std::string_view text) {
    constexpr std::pair<std::string_view, std::string_view> SHORTCUTS[] = {
        { "@yearly", "0 0 0 1 1 *" },
        { "@annually", "0 0 0 1 1 *" },
        { "@monthly", "0 0 0 1 * *" },
        { "@weekly", "0 0 0 * * 0" },
        { "@daily", "0 0 0 * * *" },
        { "@midnight", "0 0 0 * * *" },
        { "@hourly", "0 0 * * * *" },
    };
    for (const auto& [name, pattern] : SHORTCUTS) {
        text = text == name ? pattern : text;
    }
    Cron result;
    const std::pair<uint64_t*, Field> fields[] = {
        { &result.seconds, { 0, 59 } },
        { &result.minutes, { 0, 59 } },
        { &result.hours, { 0, 23 } },
        { &result.days, { 1, 31 } },
        { &result.months, { 1, 12, MONTHS } },
        { &result.weekdays, { 0, 6, WEEKDAYS } },
    };
    constexpr const char* BLANKS = " \t\n\v\f\r";
    const auto trim              = [&text] {
        text.remove_prefix (std::min (text.find_first_not_of (BLANKS), text.size ()));
    };
    for (const auto& [value, field] : fields) {
        trim ();
        const auto part   = text.substr (0, text.find_first_of (BLANKS));
        const auto parsed = parseField (part, field);
        if (part.empty () || !parsed) {
            return std::nullopt;
        }
        *value = *parsed;
        text.remove_prefix (part.size ());
    }
    trim ();
    return text.empty () ? std::optional (result) : std::nullopt;
}

std::optional<Schedule> Schedule::read (std::string_view headers) {
    constexpr const char* TIME_ZONE = "Nats-Schedule-Time-Zone";
    if (!headers.contains (SCHEDULE)) {
        return std::nullopt;
    }
    const auto invalid = [] {
        return JetStreamError (400, 10189, "message schedules pattern is invalid");
    };
    const time_zone* zone = nullptr;
    // Also an empty one counts.
    const bool hasZone = headers.contains (fmt::format ("\r\n{}:", TIME_ZONE));
    if (hasZone) {
        const auto name = findHeader (headers, TIME_ZONE);
        try {
            zone = locate_zone (name);
        } catch (const std::runtime_error&) {
            throw JetStreamError (400, 10223, "message schedules time zone is invalid");
        }
    }
    std::string_view pattern      = findHeader (headers, SCHEDULE);
    constexpr std::string_view AT = "@at ", EVERY = "@every ";
    // How Go writes that there is no time.
    if (pattern.empty () || (!hasZone && pattern == std::string (AT) + NO_TIME)) {
        return std::nullopt;
    }
    if (pattern.starts_with (AT)) {
        const auto time = parseTime (pattern.substr (AT.size ()));
        if (!time || hasZone) {
            throw invalid ();
        }
        return Schedule (Once{ *time });
    }
    if (pattern.starts_with (EVERY)) {
        const auto interval = parseDuration (pattern.substr (EVERY.size ()));
        if (interval.value_or (0) < SECOND || hasZone) {
            throw invalid ();
        }
        return Schedule (Every{ *interval });
    }
    auto cron = parseCron (pattern);
    if (!cron) {
        throw invalid ();
    }
    cron->zone = zone;
    return Schedule (*cron);
}

// Goes on with the largest field that does not match, and then looks at all of
// them again.
std::optional<Timestamp> Schedule::next (const Cron& cron, Timestamp time) {
    constexpr int YEARS = 5;
    // Such as ",". Looking for it would take long.
    if (cron.seconds == 0 || cron.minutes == 0 || cron.hours == 0) {
        return std::nullopt;
    }
    ZonedTime next (
    floor<seconds> (sys_time<nanoseconds> (nanoseconds (time))) + seconds (1),
    cron.zone);
    const int lastYear    = next.year () + YEARS;
    const auto dayMatches = [&cron, &next] {
        const bool day     = has (cron.days, next.day ());
        const bool weekday = has (cron.weekdays, next.weekday ());
        // Only when both say something, one of them is enough.
        return ((cron.days | cron.weekdays) & STAR) != 0 ? day && weekday : day || weekday;
    };
    while (next.year () <= lastYear) {
        if (!has (cron.months, next.month ())) {
            next.toNextMonth ();
        } else if (!dayMatches ()) {
            next.toNextDay ();
        } else if (!has (cron.hours, next.hour ())) {
            next.toNextHour ();
        } else if (!has (cron.minutes, next.minute ())) {
            next.toNextMinute ();
        } else if (!has (cron.seconds, next.second ())) {
            next.set (next.time () + seconds (1));
        } else {
            const int64_t result = next.time ().time_since_epoch ().count ();
            return result > INT64_MAX / SECOND ? std::nullopt :
                                                 std::optional (result * SECOND);
        }
    }
    return std::nullopt;
}

std::optional<Timestamp> Schedule::next (Timestamp time, Timestamp now) const {
    if (const auto* once = std::get_if<Once> (&_pattern)) {
        return once->time;
    }
    const auto round = [] (Timestamp value) {
        return after (value, SECOND / 2) / SECOND * SECOND;
    };
    const auto find = [this, &round] (Timestamp start) -> std::optional<Timestamp> {
        const auto* every = std::get_if<Every> (&_pattern);
        return every ? after (round (start), every->interval) :
                       next (std::get<Cron> (_pattern), start);
    };
    const auto result = find (time);
    return result && *result < now ? find (round (now)) : result;
}

std::string Schedule::format (Timestamp time) const {
    const auto* cron     = std::get_if<Cron> (&_pattern);
    const int64_t offset = cron && cron->zone ?
    ZonedTime (floor<seconds> (sys_time<nanoseconds> (nanoseconds (time))), cron->zone)
    .offset ()
    .count () :
    0;
    std::string result   = formatTime (time + offset * SECOND);
    if (offset / 60 != 0) {
        const int64_t minutes = std::abs (offset) / 60;
        result.pop_back ();
        result += fmt::format (
        "{}{:02}:{:02}", offset < 0 ? '-' : '+', minutes / 60, minutes % 60);
    }
    return result;
}

} // namespace stanxx
