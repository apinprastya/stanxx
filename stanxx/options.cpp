#include "options.h"
#include <charconv>
#include <limits>
#include <string_view>

namespace stanxx {

const char* const OPTIONS_HELP = R"(usage: stanxx-server [options]

  -a, --addr <address>   Address to listen on (default: 0.0.0.0, all networks)
  -p, --port <port>      Port to listen on (default: 4222, 0 picks a free one)
      --threads <count>  Threads to use (default: 0, one per CPU)
      --user <user>      User name that clients must log in with
      --pass <password>  Password that clients must log in with
      --auth <token>     Token that clients must log in with
  -h, --help             Show this message

Other users of this machine can see the command line. To keep a password or
token private, set STANXX_USER, STANXX_PASS or STANXX_TOKEN in the environment.
)";

namespace {

template <typename T>
T parseNumber (const std::string& name, std::string_view text, T max) {
    T value{};
    const char* end          = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, value);
    if (error != std::errc () || stop != end || value > max) {
        throw OptionsError ("invalid value for " + name + ": \"" + std::string (text) + "\"");
    }
    return value;
}

void validate (const Credentials& credentials) {
    if (credentials.token && (credentials.user || credentials.password)) {
        throw OptionsError (
        "use either a token or a user with a password, not both");
    }
    if (credentials.user.has_value () != credentials.password.has_value ()) {
        throw OptionsError (
        "a user needs a password, and a password needs a user");
    }
    // Most likely an unset variable in a script. Must not end in an open server.
    for (const auto& value :
    { credentials.user, credentials.password, credentials.token }) {
        if (value && value->empty ()) {
            throw OptionsError (
            "the user, password and token can not be empty");
        }
    }
}

} // namespace

Options parseOptions (std::span<const char* const> arguments, const Environment& environment) {
    Options options;
    auto& credentials = options.credentials;
    for (const auto& [name, target] : { std::pair{ "STANXX_USER", &credentials.user },
         std::pair{ "STANXX_PASS", &credentials.password },
         std::pair{ "STANXX_TOKEN", &credentials.token } }) {
        if (const char* value = environment (name)) {
            *target = value;
        }
    }

    Credentials given;
    for (size_t i = 0; i < arguments.size (); i++) {
        std::string name = arguments[i];
        if (name == "-h" || name == "--help") {
            options.help = true;
            return options;
        }
        // Both "--name value" and "--name=value" are fine.
        std::optional<std::string> attached;
        if (const size_t equals = name.find ('=');
            name.starts_with ("--") && equals != std::string::npos) {
            attached = name.substr (equals + 1);
            name.resize (equals);
        }
        const auto value = [&] () -> std::string {
            if (attached) {
                return *attached;
            }
            if (i + 1 >= arguments.size ()) {
                throw OptionsError (name + " needs a value");
            }
            return arguments[++i];
        };
        if (name == "-a" || name == "--addr") {
            options.address = value ();
        } else if (name == "-p" || name == "--port") {
            options.port = parseNumber<uint16_t> (
            name, value (), std::numeric_limits<uint16_t>::max ());
        } else if (name == "--threads") {
            options.threads = parseNumber<size_t> (name, value (), 1024);
        } else if (name == "--user") {
            given.user = value ();
        } else if (name == "--pass") {
            given.password = value ();
        } else if (name == "--auth") {
            given.token = value ();
        } else {
            throw OptionsError ("unknown option: " + name);
        }
    }
    // The two kinds of login exclude each other, so choosing one on the command
    // line also drops the other one from the environment.
    if (given.token) {
        credentials.user.reset ();
        credentials.password.reset ();
        credentials.token = given.token;
    }
    if (given.user || given.password) {
        credentials.token = given.token;
        credentials.user  = given.user ? given.user : credentials.user;
        credentials.password = given.password ? given.password : credentials.password;
    }
    validate (credentials);
    return options;
}

} // namespace stanxx
