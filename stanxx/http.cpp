#include "http.h"
#include <algorithm>
#include <cctype>

namespace stanxx {

namespace {

char lower (char c) {
    return static_cast<char> (std::tolower (static_cast<unsigned char> (c)));
}

int digitOf (char c) {
    return c >= '0' && c <= '9'          ? c - '0' :
    lower (c) >= 'a' && lower (c) <= 'f' ? lower (c) - 'a' + 10 :
                                           -1;
}

// In a query, a plus means a blank.
std::optional<std::string> decode (std::string_view text, bool isQuery) {
    std::string result;
    for (size_t i = 0; i < text.size (); i++) {
        if (text[i] != '%') {
            result += isQuery && text[i] == '+' ? ' ' : text[i];
            continue;
        }
        const int high = i + 2 < text.size () ? digitOf (text[i + 1]) : -1;
        const int low  = i + 2 < text.size () ? digitOf (text[i + 2]) : -1;
        if (high < 0 || low < 0) {
            return std::nullopt;
        }
        result += static_cast<char> (high * 16 + low);
        i += 2;
    }
    return result;
}

} // namespace

bool isHttpToken (std::string_view text) {
    return !text.empty () && std::ranges::all_of (text, [] (unsigned char c) {
        return std::isalnum (c) ||
        std::string_view ("!#$%&'*+-.^_`|~").find (static_cast<char> (c)) !=
        std::string_view::npos;
    });
}

bool isSameHttp (std::string_view a, std::string_view b) {
    return std::ranges::equal (a, b, {}, lower, lower);
}

std::string lowerCaseHttp (std::string_view text) {
    std::string result (text);
    std::ranges::transform (result, result.begin (), lower);
    return result;
}

std::string_view trimHttp (std::string_view text) {
    const size_t start = text.find_first_not_of (" \t");
    return start == std::string_view::npos ?
    "" :
    text.substr (start, text.find_last_not_of (" \t") - start + 1);
}

size_t findHttpEnd (std::string_view data, size_t known) {
    // The end can be split.
    const size_t start = known - std::min<size_t> (known, 3);
    const size_t end   = data.find ("\n\r\n", start);
    const size_t other = data.find ("\n\n", start);
    return end < other              ? end + 3 :
    other == std::string_view::npos ? other :
                                      other + 2;
}

bool HttpHeaders::add (std::string_view line) {
    const size_t colon          = line.find (':');
    const std::string_view name = line.substr (0, colon);
    const std::string_view value =
    colon == std::string_view::npos ? "" : trimHttp (line.substr (colon + 1));
    entries.emplace_back (name, value);
    return colon != std::string_view::npos && isHttpToken (name) &&
    std::ranges::none_of (value,
    [] (unsigned char c) { return (c < 0x20 && c != '\t') || c == 0x7f; });
}

size_t HttpHeaders::count (std::string_view name) const {
    return std::ranges::count_if (entries,
    [name] (const auto& entry) { return isSameHttp (entry.first, name); });
}

std::string_view HttpHeaders::get (std::string_view name) const {
    const auto it = std::ranges::find_if (entries,
    [name] (const auto& entry) { return isSameHttp (entry.first, name); });
    return it == entries.end () ? "" : it->second;
}

bool HttpHeaders::contains (std::string_view name, std::string_view value) const {
    bool found = false;
    for (const auto& entry : entries) {
        if (isSameHttp (entry.first, name)) {
            splitHttp (entry.second, ',', [&] (std::string_view item) {
                found |= isSameHttp (trimHttp (item), value);
            });
        }
    }
    return found;
}

std::optional<HttpRequest> HttpRequest::parse (std::string_view text) {
    HttpRequest result;
    std::string_view first;
    // Empty lines before the request have no meaning.
    bool isValid = true;
    splitHttp (text, '\n', [&] (std::string_view line) {
        if (line.ends_with ('\r')) {
            line.remove_suffix (1);
        }
        if (first.empty ()) {
            first = line;
        } else if (!line.empty ()) {
            isValid = isValid && result.headers.add (line);
        }
    });
    const size_t methodEnd      = first.find (' ');
    const size_t pathEnd        = first.rfind (' ');
    const std::string_view kind = first.substr (pathEnd + 1);
    if (!isValid || methodEnd == pathEnd || (kind != "HTTP/1.1" && kind != "HTTP/1.0")) {
        return std::nullopt;
    }
    result.method   = first.substr (0, methodEnd);
    result.isHttp10 = kind == "HTTP/1.0";
    result.path     = first.substr (methodEnd + 1, pathEnd - methodEnd - 1);
    if (!isHttpToken (result.method) || result.path.contains (' ')) {
        return std::nullopt;
    }
    const size_t question = result.path.find ('?');
    if (question != std::string_view::npos) {
        result.query = result.path.substr (question + 1);
        result.path  = result.path.substr (0, question);
    }
    return result;
}

std::optional<std::string> decodeUrl (std::string_view text) {
    return decode (text, false);
}

HttpQuery::HttpQuery (std::string_view text) {
    splitHttp (text, '&', [this] (std::string_view part) {
        const size_t end = part.find ('=');
        const auto name  = decode (part.substr (0, end), true);
        const auto value =
        decode (end == std::string_view::npos ? "" : part.substr (end + 1), true);
        if (!part.empty () && !part.contains (';') && name && value) {
            _entries.emplace_back (*name, *value);
        }
    });
}

std::string HttpQuery::get (std::string_view name) const {
    const auto it =
    std::ranges::find (_entries, name, &std::pair<std::string, std::string>::first);
    return it == _entries.end () ? "" : it->second;
}

} // namespace stanxx
