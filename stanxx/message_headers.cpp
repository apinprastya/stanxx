#include "message_headers.h"
#include "duration.h"
#include <algorithm>
#include <cctype>
#include <charconv>

namespace stanxx {

namespace {

constexpr std::string_view END = "\r\n";

// Where the line of this header starts, or npos.
size_t findLine (std::string_view headers, std::string_view name) {
    for (size_t at = headers.find (name); at != std::string_view::npos;
         at        = headers.find (name, at + 1)) {
        const size_t colon = at + name.size ();
        if (at >= END.size () && headers.substr (at - END.size (), END.size ()) == END &&
        colon < headers.size () && headers[colon] == ':') {
            return at;
        }
    }
    return std::string_view::npos;
}

} // namespace

std::string_view findHeader (std::string_view headers, std::string_view name) {
    const size_t line = findLine (headers, name);
    if (line == std::string_view::npos) {
        return {};
    }
    std::string_view value = headers.substr (line + name.size () + 1);
    value.remove_prefix (std::min (value.find_first_not_of (' '), value.size ()));
    return value.substr (0, value.find (END));
}

std::optional<int32_t> readTimeToLive (std::string_view headers) {
    return parseTimeToLive (findHeader (headers, "Nats-TTL"));
}

std::optional<int32_t> parseTimeToLive (std::string_view text) {
    if (text.empty ()) {
        return 0;
    }
    constexpr std::string_view NEVER = "never";
    if (std::ranges::equal (text, NEVER, {},
        [] (unsigned char c) { return static_cast<char> (std::tolower (c)); })) {
        return KEEP_FOREVER;
    }
    constexpr int64_t SECOND = 1'000'000'000, LONGEST = INT32_MAX;
    if (const auto duration = parseDuration (text)) {
        return *duration < SECOND ?
        std::nullopt :
        std::optional (static_cast<int32_t> (std::min (*duration / SECOND, LONGEST)));
    }
    if (text.find_first_not_of ("0123456789") != std::string_view::npos) {
        return std::nullopt;
    }
    int64_t seconds{};
    const auto [stop, error] =
    std::from_chars (text.data (), text.data () + text.size (), seconds);
    return static_cast<int32_t> (
    error == std::errc () ? std::min (seconds, LONGEST) : LONGEST);
}

std::string removeHeader (std::string_view headers, std::string_view name) {
    std::string result (headers);
    size_t line;
    while ((line = findLine (result, name)) != std::string::npos) {
        const size_t end = result.find (END, line);
        if (end == std::string::npos) {
            break;
        }
        result.erase (line, end + END.size () - line);
    }
    return result == "NATS/1.0\r\n\r\n" ? "" : result;
}

std::string removeHeadersWith (std::string_view headers, std::string_view prefix) {
    std::string result;
    while (!headers.empty ()) {
        const size_t end =
        std::min (headers.find (END), headers.size () - 1) + END.size ();
        const auto line = headers.substr (0, end);
        if (!line.starts_with (prefix)) {
            result += line;
        }
        headers.remove_prefix (line.size ());
    }
    return result == "NATS/1.0\r\n\r\n" ? "" : result;
}

// By hand, because this runs for every answer.
void addHeader (std::string& headers, std::string_view name, std::string_view value) {
    headers += name;
    headers += ": ";
    headers += value;
    headers += END;
}

void addHeader (std::string& headers, std::string_view name, uint64_t value) {
    char digits[20];
    const auto [end, error] = std::to_chars (digits, digits + sizeof (digits), value);
    addHeader (headers, name, std::string_view (digits, end));
}

std::string setHeader (std::string_view headers, std::string_view name, std::string_view value) {
    std::string result (headers);
    if (const auto before = findHeader (result, name); !before.empty ()) {
        result.replace (before.data () - result.data (), before.size (), value);
        return result;
    }
    result = removeHeader (result, name);
    if (result.empty ()) {
        result = "NATS/1.0\r\n";
    } else {
        result.resize (result.size () - END.size ());
    }
    addHeader (result, name, value);
    return result += END;
}

std::string addOrigin (std::string_view headers,
std::string_view stream,
std::string_view subject,
uint64_t sequence,
Timestamp time) {
    std::string result;
    result.reserve (headers.size () + stream.size () + subject.size () + 200);
    result += headers.empty () ? "NATS/1.0\r\n" :
                                 headers.substr (0, headers.size () - END.size ());
    addHeader (result, "Nats-Stream", stream);
    addHeader (result, "Nats-Subject", subject);
    addHeader (result, "Nats-Sequence", sequence);
    addHeader (result, "Nats-Time-Stamp", formatTime (time));
    return result;
}

} // namespace stanxx
