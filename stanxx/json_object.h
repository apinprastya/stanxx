#pragma once

#include "jetstream_error.h"
#include "timestamp.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// Reads the fields of a request like Go does: the case of names does not
// matter, and null is the same as leaving a field out. Throws JetStreamError.
class JsonObject {
    public:
    // `type` is only for errors. The JSON must outlive this.
    JsonObject (const nlohmann::json& json, std::string type);

    // Leaves `target` alone when the field is missing.
    void read (std::string_view name, std::string& target);
    void read (std::string_view name, bool& target);
    void read (std::string_view name, int64_t& target);
    void read (std::string_view name, uint64_t& target);
    void read (std::string_view name, std::vector<std::string>& target);
    void read (std::string_view name, std::vector<int64_t>& target);
    void read (std::string_view name, std::map<std::string, std::string>& target);
    void read (std::string_view name, std::optional<Timestamp>& target);
    // Null when the field is missing.
    const nlohmann::json* take (std::string_view name);
    // The same, but a null in the JSON is a value as well. Go does that for
    // types that read themselves, such as "storage".
    const nlohmann::json* takeAny (std::string_view name);

    // One of `names`, in the order of the enum.
    template <typename Enum, size_t COUNT>
    void read (std::string_view name, const std::array<const char*, COUNT>& names, Enum& target) {
        if (const auto* value = takeAny (name)) {
            const auto it = value->is_string () ?
            std::ranges::find (names, value->get<std::string> ()) :
            names.end ();
            if (it == names.end ()) {
                // Without the value: it can be nested so deeply that writing it
                // needs more stack than there is.
                throw JetStreamError::invalidJson (
                "can not unmarshal the value of " + std::string (name));
            }
            target = static_cast<Enum> (it - names.begin ());
        }
    }

    // Unless `strict` is off, there must be no other fields.
    void finish (bool strict) const;

    private:
    std::string _type;
    std::map<std::string, std::pair<std::string, const nlohmann::json*>, std::less<>> _fields;

    [[noreturn]] void
    fail (std::string_view name, const nlohmann::json& value, std::string_view wanted) const;
};

template <typename Enum, size_t COUNT>
const char* nameOf (const std::array<const char*, COUNT>& names, Enum value) {
    return names[static_cast<size_t> (value)];
}

// Parses a request. Nothing is the same as an empty object.
nlohmann::json parseRequest (std::string_view text);

} // namespace stanxx
