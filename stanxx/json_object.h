#pragma once

#include "jetstream_error.h"
#include "timestamp.h"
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
    void read (std::string_view name, std::map<std::string, std::string>& target);
    void read (std::string_view name, std::optional<Timestamp>& target);
    // Null when the field is missing.
    const nlohmann::json* take (std::string_view name);
    // The same, but a null in the JSON is a value as well. Go does that for
    // types that read themselves, such as "storage".
    const nlohmann::json* takeAny (std::string_view name);

    // Unless `strict` is off, there must be no other fields.
    void finish (bool strict) const;

    private:
    std::string _type;
    std::map<std::string, std::pair<std::string, const nlohmann::json*>, std::less<>> _fields;

    [[noreturn]] void
    fail (std::string_view name, const nlohmann::json& value, std::string_view wanted) const;
};

// Parses a request. Nothing is the same as an empty object.
nlohmann::json parseRequest (std::string_view text);

} // namespace stanxx
