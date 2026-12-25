#pragma once

#include "credentials.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <stdexcept>
#include <string>

namespace stanxx {

// The settings of the server program.
struct Options {
    std::string address = "0.0.0.0";
    uint16_t port       = 4222;
    // 0 means one per CPU.
    size_t threads = 0;
    Credentials credentials;
    bool help{};
};

class OptionsError : public std::runtime_error {
    public:
    using std::runtime_error::runtime_error;
};

extern const char* const OPTIONS_HELP;

// Reads one environment variable. Returns null when it is not set.
using Environment = std::function<const char*(const char* name)>;

// Takes the arguments without the program name. Arguments win over the
// environment. Throws OptionsError when something is not valid.
Options parseOptions (std::span<const char* const> arguments, const Environment& environment);

} // namespace stanxx
