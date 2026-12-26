#include "options.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <limits>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

namespace stanxx {

const char* const OPTIONS_HELP = R"(usage: stanxx-server [options]

  -c, --config <file>         Configuration file, in the format of nats-server
  -t                          Only check the configuration file
  -a, --addr, --net <host>    Address to listen on (default: 0.0.0.0, all networks)
  -p, --port <port>           Port to listen on (default: 4222, -1 picks a free one)
  -n, --name <name>           Name of the server (default: random)
      --threads <count>       Threads to use (default: 0, one per CPU)

      --user <user>           User name that clients must log in with
      --pass <password>       Password that clients must log in with
      --auth <token>          Token that clients must log in with

  -l, --log <file>            Write the log to a file
  -D, --debug                 Log more
  -P, --pid <file>            Write the process id to a file
      --ports_file_dir <dir>  Write the address to <dir>/<program>_<pid>.ports
  -h, --help                  Show this message
  -v, --version               Show the version

Other users of this machine can see the command line. To keep a password or
token private, use a configuration file, or set STANXX_USER, STANXX_PASS or
STANXX_TOKEN in the environment.

Signals: TERM and INT stop the server, USR2 first moves the clients to other
servers (lame duck mode).
)";

namespace {

using std::chrono::milliseconds;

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

// In the settings of nats-server, 0 is the default port and -1 any free one.
// For listen (), 0 is any free one.
uint16_t toPort (int64_t number) {
    return number == -1 ? 0 :
    number == 0         ? Options{}.port :
                          static_cast<uint16_t> (number);
}

uint16_t parsePort (const std::string& name, std::string_view text) {
    return toPort (text == "-1" ?
    -1 :
    parseNumber<uint16_t> (name, text, std::numeric_limits<uint16_t>::max ()));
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
    // Compared as plain text, the encrypted form itself would work as password.
    for (const auto& value : { credentials.password, credentials.token }) {
        if (value && value->size () > 7 && value->starts_with ("$2") && (*value)[3] == '$') {
            throw OptionsError (
            "encrypted (bcrypt) passwords and tokens are not supported yet");
        }
    }
}

// A duration as Go writes it, such as "2s", "1m30s" or "1.5h".
std::optional<milliseconds> parseDuration (std::string_view text) {
    if (text.empty ()) {
        return std::nullopt;
    }
    double total = 0;
    while (!text.empty ()) {
        double number{};
        const auto [stop, error] = std::from_chars (text.data (),
        text.data () + text.size (), number, std::chars_format::fixed);
        // It also reads "nan" and "inf".
        if (error != std::errc () || !std::isfinite (number) || number < 0) {
            return std::nullopt;
        }
        text.remove_prefix (stop - text.data ());
        const auto isUnit = [] (char c) { return c >= 'a' && c <= 'z'; };
        const std::string_view unit =
        text.substr (0, std::ranges::find_if_not (text, isUnit) - text.begin ());
        text.remove_prefix (unit.size ());
        if (unit == "ms") {
            total += number;
        } else if (unit == "s") {
            total += number * 1000;
        } else if (unit == "m") {
            total += number * 60 * 1000;
        } else if (unit == "h") {
            total += number * 60 * 60 * 1000;
        } else {
            return std::nullopt;
        }
    }
    // Everything beyond a year is a mistake, and must not overflow.
    if (total > 366.0 * 24 * 60 * 60 * 1000) {
        return std::nullopt;
    }
    return milliseconds (static_cast<int64_t> (total));
}

// Fills the options from a configuration file.
class ConfigReader {
    public:
    explicit ConfigReader (Options& options) : _options (options) {
    }

    void read (const ConfigValue::Map& config) {
        for (const auto& [key, value] : config) {
            readSetting (key, value);
        }
    }

    // Kept apart, because it replaces what the environment says.
    Credentials credentials;

    private:
    Options& _options;

    [[noreturn]] static void fail (const ConfigValue& value, const std::string& message) {
        throw OptionsError (value.position + ": " + message);
    }

    static const std::string& text (const std::string& key, const ConfigValue& value) {
        const auto* result = std::get_if<std::string> (&value.data);
        if (!result) {
            fail (value, key + " must be a text; numbers and words like \"yes\" need quotes");
        }
        return *result;
    }
    static bool boolean (const std::string& key, const ConfigValue& value) {
        const auto* result = std::get_if<bool> (&value.data);
        if (!result) {
            fail (value, key + " must be true or false");
        }
        return *result;
    }
    static int64_t number (const std::string& key,
    const ConfigValue& value,
    int64_t min = 0,
    int64_t max = std::numeric_limits<int64_t>::max ()) {
        const auto* result = std::get_if<int64_t> (&value.data);
        if (!result) {
            fail (value, key + " must be a whole number without quotes");
        }
        if (*result < min || *result > max) {
            fail (value, key + " is out of range");
        }
        return *result;
    }
    // -1 means no limit, and 0 the default.
    static size_t limit (const std::string& key, const ConfigValue& value, size_t standard) {
        const int64_t result = number (key, value, -1);
        return result == -1 ? 0 : result == 0 ? standard : result;
    }
    static size_t size (const std::string& key, const ConfigValue& value, size_t standard) {
        const int64_t result =
        number (key, value, 0, std::numeric_limits<int32_t>::max ());
        return result == 0 ? standard : result;
    }
    // A plain number is in seconds.
    static milliseconds duration (const std::string& key, const ConfigValue& value) {
        std::optional<milliseconds> result;
        if (const auto* text = std::get_if<std::string> (&value.data)) {
            result = parseDuration (*text);
        } else if (const auto* whole = std::get_if<int64_t> (&value.data)) {
            result = parseDuration (std::to_string (*whole) + "s");
        } else if (const auto* fraction = std::get_if<double> (&value.data)) {
            result = parseDuration (std::to_string (*fraction) + "s");
        }
        if (!result || *result <= milliseconds (0)) {
            fail (value, key + " must be a duration such as \"30s\"");
        }
        return *result;
    }
    static uint16_t port (const std::string& key, const ConfigValue& value) {
        return toPort (number (key, value, -1, std::numeric_limits<uint16_t>::max ()));
    }

    // Either a port, or "<host>:<port>".
    void listen (const ConfigValue& value) {
        if (std::holds_alternative<int64_t> (value.data)) {
            _options.port = port ("listen", value);
            return;
        }
        const std::string_view address = text ("listen", value);
        const size_t colon             = address.rfind (':');
        if (colon == std::string_view::npos) {
            fail (value, "listen must be a port, or a host and a port such as \"localhost:4222\"");
        }
        std::string_view host = address.substr (0, colon);
        if (host.starts_with ('[') && host.ends_with (']')) {
            host = host.substr (1, host.size () - 2);
        }
        if (!host.empty ()) {
            _options.address = host;
        }
        try {
            _options.port = parsePort ("listen", address.substr (colon + 1));
        } catch (const OptionsError& e) {
            fail (value, e.what ());
        }
    }

    void readSetting (const std::string& originalKey, const ConfigValue& value) {
        std::string key = originalKey;
        std::ranges::transform (
        key, key.begin (), [] (unsigned char c) { return std::tolower (c); });
        auto& limits = _options.limits;

        if (key == "listen") {
            listen (value);
        } else if (key == "port") {
            _options.port = port (key, value);
        } else if (key == "host" || key == "net") {
            _options.address = text (key, value);
        } else if (key == "server_name") {
            _options.name = text (key, value);
        } else if (key == "authorization") {
            readAuthorization (value);
        } else if (key == "max_connections" || key == "max_conn") {
            limits.maxConnections = limit (key, value, limits.maxConnections);
        } else if (key == "max_subscriptions" || key == "max_subs") {
            limits.maxSubscriptions = limit (key, value, 0);
        } else if (key == "max_payload") {
            limits.parser.maxPayload = size (key, value, ParserLimits{}.maxPayload);
        } else if (key == "max_control_line") {
            limits.parser.maxControlLine = size (key, value, ParserLimits{}.maxControlLine);
        } else if (key == "max_pending") {
            limits.maxPending = number (key, value, 1);
        } else if (key == "ping_interval") {
            limits.pingInterval = duration (key, value);
        } else if (key == "ping_max") {
            limits.maxUnansweredPings =
            static_cast<int> (number (key, value, 1, 1000000));
        } else if (key == "lame_duck_duration") {
            limits.lameDuckDuration = duration (key, value);
            if (limits.lameDuckDuration < std::chrono::seconds (30)) {
                fail (value, "lame_duck_duration must be at least 30 seconds");
            }
        } else if (key == "lame_duck_grace_period") {
            limits.lameDuckGracePeriod = duration (key, value);
        } else if (key == "debug") {
            _options.debug = boolean (key, value);
        } else if (key == "logfile" || key == "log_file") {
            _options.logFile = text (key, value);
        } else if (key == "pidfile" || key == "pid_file") {
            _options.pidFile = text (key, value);
        } else if (key == "ports_file_dir") {
            _options.portsFileDirectory = text (key, value);
        } else if (isHarmless (key)) {
            _options.ignored.push_back (value.position + ": " + key);
        } else if (!value.usedAsVariable) {
            fail (value,
            isKnown (key) ? key + " is not supported yet" : "unknown setting: " + originalKey);
        }
    }

    void readAuthorization (const ConfigValue& value) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "authorization must be a block in braces");
        }
        for (const auto& [originalKey, entry] : *map) {
            std::string key = originalKey;
            std::ranges::transform (key, key.begin (),
            [] (unsigned char c) { return std::tolower (c); });
            if (key == "user" || key == "username") {
                credentials.user = text (key, entry);
            } else if (key == "pass" || key == "password") {
                credentials.password = text (key, entry);
            } else if (key == "token") {
                credentials.token = text (key, entry);
            } else if (key == "timeout") {
                _options.limits.loginTimeout = duration (key, entry);
            } else if (!entry.usedAsVariable) {
                static const std::unordered_set<std::string> later{ "users",
                    "nkeys", "permissions", "default_permissions",
                    "auth_callout", "proxy_required" };
                fail (entry,
                later.contains (key) ? "authorization " + key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
        // A forgotten value must not leave the server open.
        if (!credentials.required ()) {
            fail (value, "authorization needs a token, or a user and a password");
        }
    }

    // Clients do not notice that these are missing.
    static bool isHarmless (const std::string& key) {
        static const std::unordered_set<std::string> keys{ "trace", "trace_verbose",
            "trace_headers", "logtime", "logtime_utc", "log_size_limit",
            "log_max_num", "syslog", "remote_syslog", "http", "http_port",
            "monitor_port", "http_base_path", "prof_port", "max_traced_msg_len",
            "connect_error_reports", "reconnect_error_reports", "write_deadline" };
        return keys.contains (key);
    }
    static bool isKnown (const std::string& key) {
        static const std::unordered_set<std::string> keys{ "accounts",
            "allow_non_tls", "client_advertise", "cluster", "default_js_domain",
            "default_sentinel", "disable_sublist_cache", "gateway", "https",
            "https_port", "jetstream", "leaf", "leafnodes", "max_closed_clients",
            "max_sub_tokens", "max_subscription_tokens", "mappings", "maps",
            "mqtt", "msg_trace", "no_auth_user", "no_header_support",
            "no_sys_acc", "no_system_account", "ocsp", "ocsp_cache", "operator",
            "operators", "roots", "resolver", "resolver_preload", "resolver_tls",
            "server_tags", "store_dir", "strict_mode", "system", "system_account",
            "tls", "trusted", "trusted_keys", "websocket", "ws" };
        return keys.contains (key);
    }
};

enum class Flag {
    Address,
    Port,
    Name,
    Threads,
    User,
    Password,
    Token,
    Config,
    LogFile,
    PidFile,
    PortsFileDirectory,
    IgnoredValue,
    // From here on without a value.
    Debug,
    Test,
    Help,
    Version,
    Ignored,
    Unsupported,
};

std::optional<Flag> findFlag (std::string_view name) {
    static const std::unordered_map<std::string_view, Flag> flags{
        { "a", Flag::Address },
        { "addr", Flag::Address },
        { "net", Flag::Address },
        { "p", Flag::Port },
        { "port", Flag::Port },
        { "n", Flag::Name },
        { "name", Flag::Name },
        { "server_name", Flag::Name },
        { "threads", Flag::Threads },
        { "user", Flag::User },
        { "pass", Flag::Password },
        { "auth", Flag::Token },
        { "c", Flag::Config },
        { "config", Flag::Config },
        { "l", Flag::LogFile },
        { "log", Flag::LogFile },
        { "P", Flag::PidFile },
        { "pid", Flag::PidFile },
        { "ports_file_dir", Flag::PortsFileDirectory },
        { "D", Flag::Debug },
        { "debug", Flag::Debug },
        { "t", Flag::Test },
        { "h", Flag::Help },
        { "help", Flag::Help },
        { "v", Flag::Version },
        { "version", Flag::Version },
        // Clients do not notice that these are missing.
        { "m", Flag::IgnoredValue },
        { "http_port", Flag::IgnoredValue },
        { "log_size_limit", Flag::IgnoredValue },
        { "max_traced_msg_len", Flag::IgnoredValue },
        { "profile", Flag::IgnoredValue },
        { "T", Flag::Ignored },
        { "logtime", Flag::Ignored },
        { "logtime_utc", Flag::Ignored },
        { "V", Flag::Ignored },
        { "trace", Flag::Ignored },
        { "VV", Flag::Ignored },
        { "DV", Flag::Ignored },
        { "DVV", Flag::Ignored },
        // These would change what clients can do.
        { "js", Flag::Unsupported },
        { "jetstream", Flag::Unsupported },
        { "sd", Flag::Unsupported },
        { "store_dir", Flag::Unsupported },
        { "tls", Flag::Unsupported },
        { "tlscert", Flag::Unsupported },
        { "tlskey", Flag::Unsupported },
        { "tlsverify", Flag::Unsupported },
        { "tlscacert", Flag::Unsupported },
        { "routes", Flag::Unsupported },
        { "cluster", Flag::Unsupported },
        { "cluster_name", Flag::Unsupported },
        { "cluster_listen", Flag::Unsupported },
        { "cluster_advertise", Flag::Unsupported },
        { "no_advertise", Flag::Unsupported },
        { "connect_retries", Flag::Unsupported },
        { "client_advertise", Flag::Unsupported },
        { "ms", Flag::Unsupported },
        { "https_port", Flag::Unsupported },
        { "s", Flag::Unsupported },
        { "syslog", Flag::Unsupported },
        { "r", Flag::Unsupported },
        { "remote_syslog", Flag::Unsupported },
        { "sl", Flag::Unsupported },
        { "signal", Flag::Unsupported },
        { "test_reload", Flag::Unsupported },
    };
    const auto it = flags.find (name);
    return it == flags.end () ? std::nullopt : std::optional (it->second);
}

struct Argument {
    Flag flag;
    // As the user wrote it.
    std::string name;
    std::string value;
};

// Like in Go, "-name" and "--name" are the same, and the value can follow as
// "-name=value" or "-name value".
std::vector<Argument> splitArguments (std::span<const char* const> arguments) {
    std::vector<Argument> result;
    for (size_t i = 0; i < arguments.size (); i++) {
        Argument argument;
        argument.name = arguments[i];
        std::optional<std::string> attached;
        if (const size_t equals = argument.name.find ('=');
            argument.name.starts_with ('-') && equals != std::string::npos) {
            attached = argument.name.substr (equals + 1);
            argument.name.resize (equals);
        }
        std::string_view name = argument.name;
        const size_t dashes   = name.starts_with ("--") ? 2 :
          name.starts_with ('-')                        ? 1 :
                                                          0;
        const auto flag       = findFlag (name.substr (dashes));
        if (dashes == 0 || !flag) {
            throw OptionsError ("unknown option: " + argument.name);
        }
        // At once, because a value that follows would look like an option.
        if (*flag == Flag::Unsupported) {
            throw OptionsError (argument.name + " is not supported yet");
        }
        argument.flag = *flag;
        if (*flag < Flag::Debug) {
            if (!attached && i + 1 >= arguments.size ()) {
                throw OptionsError (argument.name + " needs a value");
            }
            argument.value = attached ? *attached : arguments[++i];
        } else {
            argument.value = attached.value_or ("true");
            if (argument.value != "true" && argument.value != "false") {
                throw OptionsError (argument.name + " can only be true or false");
            }
        }
        result.push_back (std::move (argument));
    }
    return result;
}

void readConfigFile (Options& options, const Environment& environment) {
    ConfigReader reader (options);
    try {
        const auto config = parseConfigFile (options.configFile, environment);
        // More likely the wrong file than a wish for only defaults.
        if (config.empty ()) {
            throw OptionsError (options.configFile + " is empty");
        }
        reader.read (config);
    } catch (const ConfigError& e) {
        throw OptionsError (e.what ());
    }
    options.credentials.overrideWith (reader.credentials);
}

} // namespace

Options parseOptions (std::span<const char* const> arguments, const Environment& environment) {
    Options options;
    for (const auto& [name, target] :
    { std::pair{ "STANXX_USER", &options.credentials.user },
    std::pair{ "STANXX_PASS", &options.credentials.password },
    std::pair{ "STANXX_TOKEN", &options.credentials.token } }) {
        if (const char* value = environment (name)) {
            *target = value;
        }
    }

    const auto given = splitArguments (arguments);
    for (const auto& [flag, name, value] : given) {
        if (flag == Flag::Help) {
            options.help = true;
            return options;
        }
        if (flag == Flag::Version) {
            options.showVersion = true;
            return options;
        }
        if (flag == Flag::Config) {
            // Must not start a server without the settings the user expects.
            if (value.empty ()) {
                throw OptionsError (name + " needs the name of a file");
            }
            options.configFile = value;
        }
    }
    if (!options.configFile.empty ()) {
        readConfigFile (options, environment);
    }

    Credentials credentials;
    for (const auto& [flag, name, value] : given) {
        switch (flag) {
        case Flag::Address: options.address = value; break;
        case Flag::Port: options.port = parsePort (name, value); break;
        case Flag::Name: options.name = value; break;
        case Flag::Threads:
            options.threads = parseNumber<size_t> (name, value, 1024);
            break;
        case Flag::User: credentials.user = value; break;
        case Flag::Password: credentials.password = value; break;
        case Flag::Token: credentials.token = value; break;
        case Flag::LogFile: options.logFile = value; break;
        case Flag::PidFile: options.pidFile = value; break;
        case Flag::PortsFileDirectory:
            options.portsFileDirectory = value;
            break;
        case Flag::Debug: options.debug = value == "true"; break;
        case Flag::Test: options.testConfig = value == "true"; break;
        case Flag::Ignored:
        case Flag::IgnoredValue:
            options.debug |= value == "true" && name.find ('D') != std::string::npos;
            options.ignored.push_back (name);
            break;
        case Flag::Unsupported:
        case Flag::Config:
        case Flag::Help:
        case Flag::Version: break;
        }
    }
    options.credentials.overrideWith (credentials);
    validate (options.credentials);

    // Most likely an unset variable in a script. Must not open the server to
    // all networks.
    if (options.address.empty ()) {
        throw OptionsError ("the address can not be empty");
    }
    if (options.name.find (' ') != std::string::npos) {
        throw OptionsError ("the server name can not contain spaces");
    }
    if (options.testConfig && options.configFile.empty ()) {
        throw OptionsError ("-t needs a configuration file");
    }
    const auto& limits = options.limits;
    if (limits.parser.maxPayload > limits.maxPending) {
        throw OptionsError ("max_payload can not be higher than max_pending");
    }
    if (limits.lameDuckGracePeriod >= limits.lameDuckDuration) {
        throw OptionsError (
        "lame_duck_grace_period must be shorter than lame_duck_duration");
    }
    return options;
}

} // namespace stanxx
