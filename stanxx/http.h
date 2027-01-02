#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace stanxx {

// What names of headers and cookies consist of.
bool isHttpToken (std::string_view text);
// Upper and lower case mean the same.
bool isSameHttp (std::string_view a, std::string_view b);
std::string lowerCaseHttp (std::string_view text);
// Without blanks and tabs around it.
std::string_view trimHttp (std::string_view text);

// Calls visit (part) for each.
template <typename Visitor>
void splitHttp (std::string_view text, char separator, Visitor&& visit) {
    while (true) {
        const size_t end = text.find (separator);
        visit (text.substr (0, end));
        if (end == std::string_view::npos) {
            return;
        }
        text.remove_prefix (end + 1);
    }
}

// The size of a request up to the empty line that ends its headers, or npos
// when that is not there yet. The first `known` bytes were searched before.
size_t findHttpEnd (std::string_view data, size_t known);

// Views into the request.
struct HttpHeaders {
    std::vector<std::pair<std::string_view, std::string_view>> entries;

    // Returns false when something is not valid.
    bool add (std::string_view line);
    size_t count (std::string_view name) const;
    // The first one, or an empty one.
    std::string_view get (std::string_view name) const;
    // Whether the value is in the list, or in one of several.
    bool contains (std::string_view name, std::string_view value) const;
};

// A request without its content. Views into the text.
struct HttpRequest {
    std::string_view method;
    std::string_view path;
    // After the question mark.
    std::string_view query;
    bool isHttp10{};
    HttpHeaders headers;

    // Nothing when it is not valid.
    static std::optional<HttpRequest> parse (std::string_view text);
};

// Replaces %20 and the like. Nothing when that is not valid.
std::optional<std::string> decodeUrl (std::string_view text);

// The part of a URL after the question mark, such as "a=1&b=2".
class HttpQuery {
    public:
    // Like Go, leaves out what is not valid.
    explicit HttpQuery (std::string_view text);
    // The first one, or an empty one.
    std::string get (std::string_view name) const;

    private:
    std::vector<std::pair<std::string, std::string>> _entries;
};

} // namespace stanxx
