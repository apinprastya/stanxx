#include "counter.h"
#include "jetstream_error.h"
#include "message_headers.h"
#include "subject.h"
#include <algorithm>
#include <nlohmann/json.hpp>
#include <ranges>
#include <vector>

namespace stanxx {

namespace {

// Both have only digits, and nothing is negative.
bool isLess (std::string_view a, std::string_view b) {
    return a.size () != b.size () ? a.size () < b.size () : a < b;
}

std::string add (std::string_view a, std::string_view b) {
    if (a.size () < b.size ()) {
        std::swap (a, b);
    }
    std::string result (a);
    int carry = 0;
    for (size_t i = 0; i < a.size () && (i < b.size () || carry > 0); i++) {
        char& digit = result[a.size () - 1 - i];
        const int sum =
        digit - '0' + carry + (i < b.size () ? b[b.size () - 1 - i] - '0' : 0);
        digit = static_cast<char> ('0' + sum % 10);
        carry = sum / 10;
    }
    return carry > 0 ? "1" + result : result;
}

// `b` must not be larger.
std::string subtract (std::string_view a, std::string_view b) {
    std::string result (a);
    int borrowed = 0;
    for (size_t i = 0; i < a.size () && (i < b.size () || borrowed > 0); i++) {
        char& digit = result[a.size () - 1 - i];
        const int difference =
        digit - '0' - borrowed - (i < b.size () ? b[b.size () - 1 - i] - '0' : 0);
        borrowed = difference < 0 ? 1 : 0;
        digit    = static_cast<char> ('0' + difference + 10 * borrowed);
    }
    result.erase (0, std::min (result.find_first_not_of ('0'), result.size ()));
    return result;
}

JetStreamError broken () {
    return { 400, 10172, "message counter is broken" };
}

Integer readValue (std::string_view data) {
    const auto json = nlohmann::json::parse (data, nullptr, false);
    if (json.is_null ()) {
        return {};
    }
    if (!json.is_object ()) {
        throw broken ();
    }
    const auto value = json.find ("val");
    if (value == json.end () || value->is_null ()) {
        return {};
    }
    const auto result = value->is_string () ?
    Integer::parse (value->get_ref<const std::string&> ()) :
    std::nullopt;
    if (!result) {
        throw broken ();
    }
    return *result;
}

} // namespace

std::optional<Integer> Integer::parse (std::string_view text) {
    Integer result;
    if (text.starts_with ('-') || text.starts_with ('+')) {
        result._isNegative = text.starts_with ('-');
        text.remove_prefix (1);
    }
    if (text.empty () || text.find_first_not_of ("0123456789") != std::string_view::npos) {
        return std::nullopt;
    }
    result._digits =
    text.substr (std::min (text.find_first_not_of ('0'), text.size ()));
    result._isNegative &= !result._digits.empty ();
    return result;
}

std::string Integer::toString () const {
    return _digits.empty () ? "0" : (_isNegative ? "-" : "") + _digits;
}

Integer Integer::operator- () const {
    Integer result     = *this;
    result._isNegative = !_isNegative && !_digits.empty ();
    return result;
}

Integer Integer::operator+ (const Integer& other) const {
    Integer result;
    if (_isNegative == other._isNegative) {
        result._digits     = add (_digits, other._digits);
        result._isNegative = _isNegative;
        return result;
    }
    const bool isSmaller  = isLess (_digits, other._digits);
    const Integer& larger = isSmaller ? other : *this;
    result._digits = subtract (larger._digits, (isSmaller ? *this : other)._digits);
    result._isNegative = larger._isNegative && !result._digits.empty ();
    return result;
}

Counter Counter::read (std::string_view headers, std::string_view data) {
    // The counter has ended, so it starts again.
    if (!findHeader (headers, "Nats-Marker-Reason").empty ()) {
        return {};
    }
    Counter result{ readValue (data) };
    const auto text = findHeader (headers, "Nats-Counter-Sources");
    if (text.empty ()) {
        return result;
    }
    const auto json = nlohmann::json::parse (text, nullptr, false);
    try {
        if (!json.is_null ()) {
            json.get_to (result.sources);
        }
    } catch (const nlohmann::json::exception&) {
        throw broken ();
    }
    return result;
}

Integer Counter::update (std::string_view mark, std::string_view subject, std::string_view data) {
    std::vector<std::string_view> fields;
    for (const auto field : mark | std::views::split (' ')) {
        fields.emplace_back (field.begin (), field.end ());
    }
    constexpr size_t STREAM = 0, SUBJECT = 4;
    const Integer value = readValue (data);
    std::string& last = sources[std::string (fields.at (STREAM))][std::string (
    fields.size () > SUBJECT ? fields[SUBJECT] : subject)];
    const Integer before = Integer::parse (last).value_or (Integer{});
    last                 = value.toString ();
    const Integer more   = value - before;
    total                = total + more;
    return more;
}

std::string Counter::data () const {
    return "{\"val\":\"" + total.toString () + "\"}";
}

std::string Counter::describeSources () const {
    // Clients can send any bytes as a subject.
    return nlohmann::json (sources).dump (
    -1, ' ', false, nlohmann::json::error_handler_t::replace);
}

} // namespace stanxx
