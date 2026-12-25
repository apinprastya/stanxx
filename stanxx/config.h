#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace stanxx {

// Reads one environment variable. Returns null when it is not set.
using Environment = std::function<const char*(const char* name)>;

class ConfigError : public std::runtime_error {
    public:
    using std::runtime_error::runtime_error;
};

struct ConfigValue {
    using Array = std::vector<ConfigValue>;
    using Map   = std::map<std::string, ConfigValue>;

    std::variant<bool, int64_t, double, std::string, Array, Map> data;
    // Where it is, as "<file>:<line>".
    std::string position;
    // Something refers to it as $name, so the name does not need to be a setting.
    bool usedAsVariable{};
};

// Parsers for the configuration format of nats-server: similar to JSON, but
// quotes, commas and the outer braces are optional. It also has comments (# and
// //), sizes like 64KB, variables and `include "file"`.
//
// Both throw ConfigError when something is not valid.
ConfigValue::Map parseConfig (std::string_view text,
const std::string& fileName,
const Environment& environment);
ConfigValue::Map parseConfigFile (const std::string& fileName, const Environment& environment);

} // namespace stanxx
