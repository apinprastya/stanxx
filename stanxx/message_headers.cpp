#include "message_headers.h"
#include <algorithm>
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
