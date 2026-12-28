#include "json_object.h"
#include <algorithm>
#include <cctype>

namespace stanxx {

namespace {

std::string lowerCase (std::string_view text) {
    std::string result (text);
    std::ranges::transform (result, result.begin (),
    [] (unsigned char c) { return static_cast<char> (std::tolower (c)); });
    return result;
}

std::string describe (const nlohmann::json& value) {
    if (value.is_number ()) {
        // Go only shows the value when the type is right, but not the number.
        return value.is_number_float () || value.is_number_integer () ?
        "number " + value.dump () :
        "number";
    }
    return value.is_boolean () ? "bool" : value.type_name ();
}

} // namespace

JsonObject::JsonObject (const nlohmann::json& json, std::string type)
: _type (std::move (type)) {
    if (json.is_null ()) {
        return;
    }
    if (!json.is_object ()) {
        throw JetStreamError::invalidJson ("json: cannot unmarshal " +
        describe (json) + " into Go value of type server." + _type);
    }
    for (const auto& [name, value] : json.items ()) {
        _fields.insert_or_assign (lowerCase (name), std::pair (name, &value));
    }
}

const nlohmann::json* JsonObject::take (std::string_view name) {
    const auto* value = takeAny (name);
    return value && !value->is_null () ? value : nullptr;
}

const nlohmann::json* JsonObject::takeAny (std::string_view name) {
    const auto it = _fields.find (name);
    if (it == _fields.end ()) {
        return nullptr;
    }
    const auto* value = it->second.second;
    _fields.erase (it);
    return value;
}

void JsonObject::fail (std::string_view name,
const nlohmann::json& value,
std::string_view wanted) const {
    const bool isNumber = wanted.contains ("int");
    throw JetStreamError::invalidJson ("json: cannot unmarshal " +
    (value.is_number () && !isNumber ? "number" : describe (value)) + " into Go struct field " +
    _type + "." + std::string (name) + " of type " + std::string (wanted));
}

void JsonObject::read (std::string_view name, std::string& target) {
    if (const auto* value = take (name)) {
        if (!value->is_string ()) {
            fail (name, *value, "string");
        }
        target = value->get<std::string> ();
    }
}

void JsonObject::read (std::string_view name, bool& target) {
    if (const auto* value = take (name)) {
        if (!value->is_boolean ()) {
            fail (name, *value, "bool");
        }
        target = value->get<bool> ();
    }
}

void JsonObject::read (std::string_view name, int64_t& target) {
    if (const auto* value = take (name)) {
        if (!value->is_number_integer () ||
        (value->is_number_unsigned () && value->get<uint64_t> () > INT64_MAX)) {
            fail (name, *value, "int64");
        }
        target = value->get<int64_t> ();
    }
}

void JsonObject::read (std::string_view name, uint64_t& target) {
    if (const auto* value = take (name)) {
        // Only those below 0 are not unsigned after parsing.
        if (!value->is_number_unsigned ()) {
            fail (name, *value, "uint64");
        }
        target = value->get<uint64_t> ();
    }
}

void JsonObject::read (std::string_view name, std::vector<std::string>& target) {
    if (const auto* value = take (name)) {
        if (!value->is_array ()) {
            fail (name, *value, "[]string");
        }
        target.clear ();
        for (const auto& item : *value) {
            if (!item.is_string ()) {
                fail (name, item, "string");
            }
            target.push_back (item.get<std::string> ());
        }
    }
}

void JsonObject::read (std::string_view name, std::vector<int64_t>& target) {
    if (const auto* value = take (name)) {
        if (!value->is_array ()) {
            fail (name, *value, "[]int64");
        }
        target.clear ();
        for (const auto& item : *value) {
            if (!item.is_number_integer () ||
            (item.is_number_unsigned () && item.get<uint64_t> () > INT64_MAX)) {
                fail (name, item, "int64");
            }
            target.push_back (item.get<int64_t> ());
        }
    }
}

void JsonObject::read (std::string_view name, std::optional<Timestamp>& target) {
    if (const auto* value = take (name)) {
        target = value->is_string () ? parseTime (value->get<std::string> ()) : std::nullopt;
        if (!target) {
            throw JetStreamError::invalidJson (
            "cannot parse the time in " + std::string (name));
        }
    }
}

void JsonObject::read (std::string_view name, std::map<std::string, std::string>& target) {
    if (const auto* value = take (name)) {
        if (!value->is_object ()) {
            fail (name, *value, "map[string]string");
        }
        for (const auto& [key, item] : value->items ()) {
            if (!item.is_string ()) {
                fail (name, item, "string");
            }
            target[key] = item.get<std::string> ();
        }
    }
}

void JsonObject::finish (bool strict) const {
    if (strict && !_fields.empty ()) {
        throw JetStreamError::invalidJson ("json: unknown field " +
        nlohmann::json (_fields.begin ()->second.first).dump ());
    }
}

nlohmann::json parseRequest (std::string_view text) {
    if (text.find_first_not_of (" \t\r\n") == std::string_view::npos) {
        return nullptr;
    }
    try {
        return nlohmann::json::parse (text);
    } catch (const nlohmann::json::parse_error& e) {
        throw JetStreamError::invalidJson (
        "syntax error at offset " + std::to_string (e.byte));
    } catch (const nlohmann::json::exception&) {
        throw JetStreamError::invalidJson ("a number is out of range");
    }
}

} // namespace stanxx
