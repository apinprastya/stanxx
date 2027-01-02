#include "options.h"
#include "duration.h"
#include "nkey.h"
#include "random_text.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <fmt/format.h>
#include <limits>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace stanxx {

const char* const OPTIONS_HELP = R"(usage: stanxx-server [options]

  -c, --config <file>         Configuration file, in the format of nats-server
  -t                          Only check the configuration file
  -a, --addr, --net <host>    Address to listen on (default: 0.0.0.0, all networks)
  -p, --port <port>           Port to listen on (default: 4222, -1 picks a free one)
  -n, --name <name>           Name of the server (default: random)
      --threads <count>       Threads for clients (default: 0, one per CPU)
  -js, --jetstream            Clients can store messages in streams (JetStream)
  -sd, --store_dir <dir>      Where to keep the streams (default: a temporary directory)

      --user <user>           User name that clients must log in with
      --pass <password>       Password that clients must log in with
      --auth <token>          Token that clients must log in with

      --tls                   Clients must use TLS
      --tlscert <file>        Certificate of the server
      --tlskey <file>         Key of that certificate
      --tlsverify             Clients must show a certificate too
                              (--tlsverify=optional: only if they have one)
      --tlscacert <file>      Authorities that sign the certificates of clients

  -m, --http_port <port>      Port for monitoring over HTTP, such as /varz and /healthz
  -ms, --https_port <port>    The same over HTTPS, with the certificate from above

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
    // Nobody could log in.
    const auto isBroken = [] (const std::optional<std::string>& value) {
        return value && isEncrypted (*value) && !isValidEncrypted (*value);
    };
    if (isBroken (credentials.password) || isBroken (credentials.token) ||
    std::ranges::any_of (credentials.users,
    [&] (const auto& entry) { return isBroken (entry.second.password); })) {
        throw OptionsError (
        "an encrypted (bcrypt) password or token is not complete");
    }
    if (!credentials.defaultUser.empty () &&
    !credentials.users.contains (credentials.defaultUser) &&
    !credentials.keyUsers.contains (credentials.defaultUser)) {
        throw OptionsError ("no_auth_user must be one of the users");
    }
}

// Without a password, a user must have another way to log in.
void checkPasswords (const Credentials& credentials, const Credentials* webSocket) {
    const auto canDoWithout = [] (const Credentials& entrance, const std::string& name) {
        const auto it = entrance.users.find (name);
        // A user that is only for the other kind of connections can not use it.
        return it != entrance.users.end () && it->second.enabled &&
        (name == entrance.defaultUser || entrance.fromCertificate);
    };
    for (const auto& [name, user] : credentials.users) {
        // Knowing the name would be enough.
        if (!user.password && !canDoWithout (credentials, name) &&
        !(webSocket && canDoWithout (*webSocket, name))) {
            throw OptionsError ("the user " + name + " needs a password");
        }
    }
}

// Everything beyond a year is a mistake, and must not overflow.
std::optional<milliseconds> parseShortDuration (std::string_view text) {
    constexpr std::chrono::hours LONGEST{ 366 * 24 };
    const auto duration = parseDuration (text);
    return duration && *duration >= 0 && std::chrono::nanoseconds (*duration) <= LONGEST ?
    std::optional (
    std::chrono::duration_cast<milliseconds> (std::chrono::nanoseconds (*duration))) :
    std::nullopt;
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
        if (_authorization) {
            checkLogins (*_authorization);
        }
        const auto* place = _systemAccount ? _systemAccount : _accounts;
        if (place) {
            try {
                Accounts{ _options.accounts, _options.monitoring.systemAccount };
            } catch (const std::invalid_argument& e) {
                fail (*place, e.what ());
            }
        }
        if (!_globalMappings.empty ()) {
            _options.accounts.push_back ({ .name = std::string (Accounts::GLOBAL),
            .mappings = std::move (_globalMappings) });
        }
    }

    // Kept apart, because it replaces what the environment says.
    Credentials credentials;
    std::optional<TlsSettings> tls;
    bool allowPlain{};
    // Nothing when it is turned off. Its credentials have only what replaces
    // the others.
    std::optional<WebSocketSettings> webSocket;
    std::optional<TlsSettings> webSocketTls;
    bool hasWebSocket = false; // also when it is turned off
    // Empty when nobody chose one.
    std::string storeDirectory;
    bool hasLoginTimeout{};
    // Like in the configuration: 0 turns the pages off, and -1 is any free port.
    struct Monitor {
        std::optional<std::string> host;
        int64_t port{};
    };
    Monitor http;
    Monitor https;
    std::string httpBasePath;
    bool hasAuthorization () const {
        return _authorization != nullptr;
    }

    private:
    Options& _options;
    // Null when there is no such block.
    const ConfigValue* _authorization{};
    const ConfigValue* _systemAccount{};
    const ConfigValue* _accounts{};
    std::vector<SubjectMapping> _globalMappings;

    static std::string lowerCase (std::string text) {
        std::ranges::transform (
        text, text.begin (), [] (unsigned char c) { return std::tolower (c); });
        return text;
    }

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
            result = parseShortDuration (*text);
        } else if (const auto* whole = std::get_if<int64_t> (&value.data)) {
            result = parseShortDuration (std::to_string (*whole) + "s");
        } else if (const auto* fraction = std::get_if<double> (&value.data)) {
            result = parseShortDuration (std::to_string (*fraction) + "s");
        }
        if (!result || *result <= milliseconds (0)) {
            fail (value, key + " must be a duration such as \"30s\"");
        }
        return *result;
    }
    static uint16_t port (const std::string& key, const ConfigValue& value) {
        return toPort (number (key, value, -1, std::numeric_limits<uint16_t>::max ()));
    }

    struct Address {
        // Empty when there is none.
        std::string host;
        // Like in the configuration: 0 is the default, and -1 any free one.
        int64_t port{};
    };
    // Either a port, or "<host>:<port>".
    static Address listen (const ConfigValue& value, const std::string& key = "listen") {
        constexpr uint16_t MAX = std::numeric_limits<uint16_t>::max ();
        if (std::holds_alternative<int64_t> (value.data)) {
            return { "", number (key, value, -1, MAX) };
        }
        const std::string_view address = text (key, value);
        const size_t colon             = address.rfind (':');
        if (colon == std::string_view::npos) {
            fail (value, key + " must be a port, or a host and a port such as \"localhost:4222\"");
        }
        std::string_view host = address.substr (0, colon);
        if (host.starts_with ('[') && host.ends_with (']')) {
            host = host.substr (1, host.size () - 2);
        }
        const std::string_view port = address.substr (colon + 1);
        try {
            return { std::string (host),
                port == "-1" ? -1 : parseNumber<uint16_t> (key, port, MAX) };
        } catch (const OptionsError& e) {
            fail (value, e.what ());
        }
    }

    void readSetting (const std::string& originalKey, const ConfigValue& value) {
        const std::string key = lowerCase (originalKey);
        auto& limits          = _options.limits;

        if (key == "listen") {
            const Address address = listen (value);
            if (!address.host.empty ()) {
                _options.address = address.host;
            }
            _options.port = toPort (address.port);
        } else if (key == "port") {
            _options.port = port (key, value);
        } else if (key == "host" || key == "net") {
            _options.address = text (key, value);
        } else if (key == "server_name") {
            _options.name = text (key, value);
        } else if (key == "authorization") {
            readAuthorization (value);
            _authorization = &value;
        } else if (key == "accounts") {
            readAccounts (value);
            _accounts = &value;
        } else if (key == "mappings" || key == "maps") {
            // For everybody without an account.
            readMappings (value, _globalMappings);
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
        } else if (key == "tls") {
            tls = readTls (value, credentials.fromCertificate);
        } else if (key == "websocket" || key == "ws") {
            readWebSocket (value);
        } else if (key == "no_auth_user") {
            credentials.defaultUser = text (key, value);
        } else if (key == "allow_non_tls") {
            allowPlain = boolean (key, value);
        } else if (key == "jetstream") {
            readJetStream (value);
        } else if (key == "store_dir" || key == "storedir") {
            readStoreDirectory (key, value);
        } else if (key == "system_account" || key == "system") {
            _options.monitoring.systemAccount = text (key, value);
            _systemAccount                    = &value;
        } else if (key == "http" || key == "https") {
            const Address address = listen (value, key);
            Monitor& monitor      = key == "http" ? http : https;
            monitor.port          = address.port;
            if (!address.host.empty ()) {
                monitor.host = address.host;
            }
        } else if (key == "http_port" || key == "monitor_port" || key == "https_port") {
            (key == "https_port" ? https : http).port =
            number (key, value, -1, std::numeric_limits<uint16_t>::max ());
        } else if (key == "http_base_path") {
            httpBasePath = text (key, value);
        } else if (key == "max_closed_clients") {
            const size_t count = static_cast<size_t> (number (key, value, 0, 10'000'000));
            _options.monitoring.maxClosed =
            count > 0 ? count : MonitoringSettings{}.maxClosed;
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
        // For users without permissions of their own.
        std::shared_ptr<const Permissions> standard;
        Users users;
        for (const auto& [originalKey, entry] : *map) {
            const std::string key = lowerCase (originalKey);
            if (key == "users") {
                users = readUsers (entry);
            } else if (key == "permissions" || key == "default_permission" ||
            key == "default_permissions") {
                standard = readPermissions (entry);
            } else if (key == "user" || key == "username") {
                credentials.user = text (key, entry);
            } else if (key == "pass" || key == "password") {
                credentials.password = text (key, entry);
            } else if (key == "token") {
                credentials.token = text (key, entry);
            } else if (key == "timeout") {
                _options.limits.loginTimeout = duration (key, entry);
                hasLoginTimeout              = true;
            } else if (!entry.usedAsVariable) {
                static const std::unordered_set<std::string> later{
                    "auth_callout", "auth_hook", "proxy_required"
                };
                fail (entry,
                later.contains (key) ? "authorization " + key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
        if (users.empty () && standard) {
            fail (value, "permissions only work with users = [...]");
        }
        addUsers (value, std::move (users), std::string (Accounts::GLOBAL), standard);
    }

    // The settings can come in any order, so this must wait until all are read.
    void checkLogins (const ConfigValue& authorization) {
        // A forgotten value must not leave the server open.
        if (!credentials.required ()) {
            fail (authorization, "authorization needs a token, a user and a password, or users");
        }
        if (credentials.hasUsers () &&
        (credentials.user || credentials.password || credentials.token)) {
            fail (authorization, "use either users, or a single user or token");
        }
    }

    void readAccounts (const ConfigValue& value) {
        if (const auto* names = std::get_if<ConfigValue::Array> (&value.data)) {
            for (const auto& entry : *names) {
                addAccount (entry, text ("an account", entry));
            }
        } else if (const auto* map = std::get_if<ConfigValue::Map> (&value.data)) {
            for (const auto& [name, entry] : *map) {
                if (!entry.usedAsVariable) {
                    addAccount (entry, name);
                    readAccount (entry, name);
                }
            }
        } else {
            fail (value, "accounts must be a block in braces, or a list of names");
        }
        if (_options.accounts.empty ()) {
            fail (value, "accounts can not be empty");
        }
    }

    void addAccount (const ConfigValue& value, const std::string& name) {
        if (name.empty ()) {
            fail (value, "every account needs a name");
        }
        if (name == Accounts::GLOBAL) {
            fail (value, "$G is the account of all users without another one");
        }
        if (std::ranges::contains (_options.accounts, name, &AccountSettings::name)) {
            fail (value, "there are two accounts with the name " + name);
        }
        _options.accounts.push_back ({ name });
    }

    void readAccount (const ConfigValue& value, const std::string& name) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "the account " + name + " must be a block in braces");
        }
        std::shared_ptr<const Permissions> standard;
        Users users;
        for (const auto& [originalKey, entry] : *map) {
            const std::string key = lowerCase (originalKey);
            if (key == "users") {
                users = readUsers (entry);
            } else if (key == "default_permissions") {
                standard = readPermissions (entry);
            } else if (key == "limits") {
                readAccountLimits (entry, _options.accounts.back ().limits);
            } else if (key == "exports") {
                for (const auto& item : list (key, entry)) {
                    readExport (item, _options.accounts.back ());
                }
            } else if (key == "imports") {
                for (const auto& item : list (key, entry)) {
                    readImport (item, _options.accounts.back ());
                }
            } else if (key == "mappings" || key == "maps") {
                readMappings (entry, _options.accounts.back ().mappings);
            } else if (key == "jetstream") {
                readAccountJetStream (entry, _options.accounts.back ().jetStream);
            } else if (!entry.usedAsVariable) {
                static const std::unordered_set<std::string> later{ "nkey",
                    "msg_trace", "trace_dest" };
                fail (entry,
                later.contains (key) ? "account " + key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
        if (users.empty () && standard) {
            fail (value, "default_permissions only work with users = [...]");
        }
        addUsers (value, std::move (users), name, standard);
    }

    // Nothing when it is a block with settings.
    static std::optional<bool> isEnabled (const ConfigValue& value) {
        if (std::holds_alternative<ConfigValue::Map> (value.data)) {
            return std::nullopt;
        }
        if (const auto* on = std::get_if<bool> (&value.data)) {
            return *on;
        }
        if (const auto* word = std::get_if<std::string> (&value.data)) {
            const std::string lower = lowerCase (*word);
            if (lower == "enabled" || lower == "enable") {
                return true;
            }
            if (lower == "disabled" || lower == "disable") {
                return false;
            }
        }
        fail (value, "jetstream must be enabled, disabled, or a block in braces");
    }

    // In bytes, such as 1000, 10M or "10M". In quotes, a K has 1024 of them.
    // The parser has read the others already.
    static int64_t storageSize (const std::string& key, const ConfigValue& value) {
        const auto* text = std::get_if<std::string> (&value.data);
        if (!text) {
            return number (key, value, std::numeric_limits<int64_t>::min ());
        }
        constexpr std::string_view UNITS = "KMGT";
        std::string_view digits          = *text;
        const size_t unit =
        digits.empty () ? std::string_view::npos : UNITS.find (digits.back ());
        const int shift =
        unit == std::string_view::npos ? 0 : 10 * static_cast<int> (unit + 1);
        if (shift > 0) {
            digits.remove_suffix (1);
        }
        int64_t result{};
        const char* end = digits.data () + digits.size ();
        const auto [stop, error] = std::from_chars (digits.data (), end, result);
        const int64_t max = std::numeric_limits<int64_t>::max () >> shift;
        if (error != std::errc () || stop != end || result > max || result < -max) {
            fail (value, key + " must be a size such as 10M");
        }
        return result * (int64_t{ 1 } << shift);
    }

    static void readAccountJetStream (const ConfigValue& value,
    std::optional<JetStreamLimits>& result) {
        if (const auto on = isEnabled (value)) {
            result = *on ? std::optional (JetStreamLimits{}) : std::nullopt;
            return;
        }
        // 0 really means none.
        const auto limit = [] (int64_t number) {
            return number < 0 ? std::nullopt : std::optional (number);
        };
        auto& limits = result.emplace ();
        for (const auto& [originalKey, entry] :
        std::get<ConfigValue::Map> (value.data)) {
            const std::string key = lowerCase (originalKey);
            // For these, nats-server takes 0 as no limit, but shows it as 0.
            const auto notZero = [&] (int64_t number) {
                if (number == 0) {
                    fail (entry, key + " can not be 0, use -1 for no limit");
                }
                return limit (number);
            };
            const auto count = [&] {
                return notZero (
                number (key, entry, -1, std::numeric_limits<int32_t>::max ()));
            };
            if (key == "max_memory" || key == "max_mem" || key == "mem" || key == "memory") {
                limits.maxMemory = limit (storageSize (key, entry));
            } else if (key == "max_store" || key == "max_file" ||
            key == "max_disk" || key == "store" || key == "disk") {
                limits.maxStorage = limit (storageSize (key, entry));
            } else if (key == "max_streams" || key == "streams") {
                limits.maxStreams = count ();
            } else if (key == "max_consumers" || key == "consumers") {
                limits.maxConsumers = count ();
            } else if (key == "max_ack_pending") {
                limits.maxAckPending = count ();
            } else if (key == "max_bytes_required" ||
            key == "max_stream_bytes" || key == "max_bytes") {
                limits.maxBytesRequired = boolean (key, entry);
            } else if (key == "mem_max_stream_bytes" || key == "memory_max_stream_bytes") {
                limits.maxMemoryStreamBytes = notZero (storageSize (key, entry));
            } else if (key == "disk_max_stream_bytes" || key == "store_max_stream_bytes") {
                limits.maxStorageStreamBytes = notZero (storageSize (key, entry));
            } else if (!entry.usedAsVariable) {
                fail (entry,
                key == "cluster_traffic" ?
                "account cluster_traffic is not supported yet" :
                "unknown setting: " + originalKey);
            }
        }
    }

    // Can be in two places, but it has to be clear where the streams are.
    void readStoreDirectory (const std::string& key, const ConfigValue& value) {
        if (!storeDirectory.empty ()) {
            fail (value, key + " is there twice");
        }
        storeDirectory = text (key, value);
        if (storeDirectory.empty ()) {
            fail (value, key + " can not be empty");
        }
    }

    static void readSyncInterval (const std::string& key,
    const ConfigValue& value,
    JetStreamSettings& settings) {
        const auto* word      = std::get_if<std::string> (&value.data);
        settings.syncAlways   = word && lowerCase (*word) == "always";
        settings.syncInterval = settings.syncAlways ?
        JetStreamSettings::DEFAULT_SYNC_INTERVAL :
        duration (key, value);
    }

    void readJetStream (const ConfigValue& value) {
        if (const auto on = isEnabled (value)) {
            _options.jetStream = *on ? std::optional (JetStreamSettings{}) : std::nullopt;
            return;
        }
        JetStreamSettings settings;
        bool on = true;
        for (const auto& [originalKey, entry] :
        std::get<ConfigValue::Map> (value.data)) {
            // As long as there is a single server.
            static const std::unordered_set<std::string> harmless{
                "max_buffered_msgs", "request_queue_limit", "info_queue_limit",
                "max_outstanding_catchup", "max_concurrent_io", "unique_tag",
                "meta_compact", "meta_compact_size", "meta_compact_sync"
            };
            static const std::unordered_set<std::string> later{ "domain", "key",
                "ek", "encryption_key", "prev_key", "prev_ek",
                "prev_encryption_key", "cipher", "extension_hint", "tpm" };
            const std::string key = lowerCase (originalKey);
            if (key == "enable" || key == "enabled") {
                on = boolean (key, entry);
            } else if (key == "strict") {
                settings.strict = boolean (key, entry);
            } else if (key == "max_mem" || key == "max_mem_store" || key == "max_memory_store") {
                const int64_t size = storageSize (key, entry);
                settings.maxMemory =
                size < 0 ? JetStreamSettings::defaultMaxMemory () : size;
            } else if (key == "max_file" || key == "max_file_store") {
                const int64_t size = storageSize (key, entry);
                settings.maxStorage = size < 0 ? std::nullopt : std::optional (size);
            } else if (key == "store" || key == "store_dir" || key == "storedir") {
                readStoreDirectory (key, entry);
            } else if (key == "sync" || key == "sync_interval") {
                readSyncInterval (key, entry, settings);
            } else if (key == "max_buffered_size") {
                const int64_t size = storageSize (key, entry);
                if (size < 0) {
                    fail (entry, key + " is out of range");
                }
                settings.maxQueued = size == 0 ? settings.maxQueued : size;
            } else if (key == "limits") {
                readJetStreamLimits (entry, settings);
            } else if (harmless.contains (key)) {
                _options.ignored.push_back (entry.position + ": jetstream " + key);
            } else if (!entry.usedAsVariable) {
                fail (entry,
                later.contains (key) ? "jetstream " + key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
        _options.jetStream = on ? std::optional (settings) : std::nullopt;
    }

    static void readJetStreamLimits (const ConfigValue& value, JetStreamSettings& settings) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "limits must be a block in braces");
        }
        for (const auto& [originalKey, entry] : *map) {
            static const std::unordered_set<std::string> later{
                "max_ack_pending", "max_ha_assets", "max_request_batch"
            };
            const std::string key = lowerCase (originalKey);
            if (key == "duplicate_window") {
                settings.maxDuplicateWindow =
                std::chrono::nanoseconds (duration (key, entry)).count ();
            } else if (key == "batch") {
                readBatchLimits (entry, settings.batches);
            } else if (!entry.usedAsVariable) {
                fail (entry,
                later.contains (key) ? "jetstream limits " + key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
    }

    static void readBatchLimits (const ConfigValue& value, BatchLimits& limits) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "batch must be a block in braces");
        }
        for (const auto& [originalKey, entry] : *map) {
            const std::string key = lowerCase (originalKey);
            const auto count      = [&key, &entry] {
                return static_cast<size_t> (
                number (key, entry, 1, std::numeric_limits<int32_t>::max ()));
            };
            if (key == "max_inflight_per_stream") {
                limits.maxPerStream = limits.maxFastPerStream = count ();
            } else if (key == "max_inflight_total") {
                limits.maxTotal = limits.maxFastTotal = count ();
            } else if (key == "max_msgs") {
                limits.maxMessages = count ();
            } else if (key == "timeout") {
                limits.timeout =
                std::chrono::nanoseconds (duration (key, entry)).count ();
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
    }

    static void readAccountLimits (const ConfigValue& value, AccountLimits& limits) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "limits must be a block in braces");
        }
        // Unlike for the whole server, 0 really means none.
        const auto limit = [] (const std::string& key, const ConfigValue& entry) {
            const int64_t result =
            number (key, entry, -1, std::numeric_limits<int32_t>::max ());
            return result == -1 ? std::nullopt : std::optional<size_t> (result);
        };
        for (const auto& [originalKey, entry] : *map) {
            const std::string key = lowerCase (originalKey);
            if (key == "max_connections" || key == "max_conn") {
                limits.maxConnections = limit (key, entry);
            } else if (key == "max_subscriptions" || key == "max_subs") {
                limits.maxSubscriptions = limit (key, entry);
                // nats-server disconnects everybody then.
                if (limits.maxSubscriptions == 0) {
                    fail (entry, key + " must be at least 1, or -1 for no limit");
                }
            } else if (key == "max_payload" || key == "max_pay") {
                limits.maxPayload = limit (key, entry);
            } else if (key == "max_leafnodes" || key == "max_leafs") {
                // There are none.
                limit (key, entry);
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
    }

    static const ConfigValue::Array& list (const std::string& key, const ConfigValue& value) {
        const auto* result = std::get_if<ConfigValue::Array> (&value.data);
        if (!result) {
            fail (value, key + " must be a list in brackets");
        }
        return *result;
    }
    static const ConfigValue::Map& block (std::string_view name, const ConfigValue& value) {
        const auto* result = std::get_if<ConfigValue::Map> (&value.data);
        if (!result) {
            fail (value, std::string (name) + " must be a block in braces");
        }
        return *result;
    }

    // Reads "stream" or "service", with `read` for its value.
    template <typename Read>
    static bool readKind (const std::string& key,
    const ConfigValue& value,
    std::optional<bool>& isService,
    Read&& read) {
        if (key != "stream" && key != "service") {
            return false;
        }
        if (isService) {
            fail (value, "use either stream or service");
        }
        isService = key == "service";
        read (value);
        return true;
    }

    // Like {stream: "a.>"}, or {service: "b.*", accounts: [A]}.
    static void readExport (const ConfigValue& value, AccountSettings& account) {
        ExportSettings result;
        std::optional<bool> isService;
        // Where a setting is that only services have.
        const ConfigValue* onlyService = nullptr;
        bool hasResponse               = false;
        bool hasThreshold              = false;
        for (const auto& [originalKey, entry] : block ("an export", value)) {
            const std::string key = lowerCase (originalKey);
            if (readKind (key, entry, isService, [&result, &key] (const ConfigValue& subject) {
                    result.subject = text (key, subject);
                })) {
                continue;
            }
            if (key == "accounts") {
                result.accounts.emplace ();
                for (const auto& name : list (key, entry)) {
                    result.accounts->push_back (text ("an account", name));
                }
                // nats-server allows every account then.
                if (result.accounts->empty ()) {
                    fail (entry, "accounts can not be empty, leave it out to allow all");
                }
            } else if (key == "account_token_position") {
                result.accountPosition = static_cast<size_t> (
                number (key, entry, 0, std::numeric_limits<int32_t>::max ()));
            } else if (key == "response" || key == "response_type") {
                const std::string type = lowerCase (text (key, entry));
                if (type == "stream" || type == "chunk" || type == "chunked") {
                    result.service.manyAnswers = true;
                } else if (type != "single" && type != "singleton") {
                    fail (entry, key + " must be single, stream or chunked");
                }
                if (std::exchange (hasResponse, true)) {
                    fail (entry, "the response type is there twice");
                }
                onlyService = &entry;
            } else if (key == "threshold" || key == "response_threshold" ||
            key == "response_max_time" || key == "response_time") {
                if (std::exchange (hasThreshold, true)) {
                    fail (entry, "the threshold is there twice");
                }
                text (key, entry);
                result.service.expires = duration (key, entry);
                onlyService            = &entry;
            } else if (key == "allow_trace") {
                // There is nothing to trace messages with.
                boolean (key, entry);
                onlyService = &entry;
            } else if (!entry.usedAsVariable) {
                fail (entry,
                key == "latency" ? "latency of a service is not supported yet" :
                                   "unknown setting: " + originalKey);
            }
        }
        if (!isService) {
            fail (value, "an export needs a stream or a service");
        }
        if (onlyService && !*isService) {
            fail (*onlyService, "this setting is only for a service");
        }
        // nats-server ignores the accounts then.
        if (result.accounts && result.accountPosition > 0) {
            fail (value, "use either accounts or account_token_position");
        }
        result.isService = *isService;
        account.exports.push_back (std::move (result));
    }

    // Like {stream: {account: A, subject: "a.>"}, prefix: x}, or
    // {service: {account: A, subject: b}, to: c}.
    static void readImport (const ConfigValue& value, AccountSettings& account) {
        ImportSettings result;
        std::optional<bool> isService;
        const ConfigValue* prefix = nullptr;
        const ConfigValue* trace  = nullptr;
        for (const auto& [originalKey, entry] : block ("an import", value)) {
            const std::string key = lowerCase (originalKey);
            if (readKind (key, entry, isService, [&] (const ConfigValue& source) {
                    readImportSource (key, source, result);
                })) {
                continue;
            }
            if (key == "to") {
                result.localSubject = text (key, entry);
            } else if (key == "prefix") {
                text (key, entry);
                prefix = &entry;
            } else if (key == "share") {
                // nats-server ignores it for a stream.
                result.share = boolean (key, entry);
            } else if (key == "allow_trace") {
                boolean (key, entry);
                trace = &entry;
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
        if (!isService) {
            fail (value, "an import needs a stream or a service");
        }
        result.isService = *isService;
        if (prefix && (result.isService || !result.localSubject.empty ())) {
            fail (*prefix, "prefix is only for a stream, and without to");
        }
        if (trace && result.isService) {
            fail (*trace, "allow_trace is only for a stream here");
        }
        if (prefix) {
            const std::string name = text ("prefix", *prefix);
            if (name.find_first_of ("*>$") != std::string::npos || name.contains ("{{")) {
                fail (*prefix, "prefix can not have wildcards");
            }
            if (!name.empty ()) {
                result.localSubject =
                name + (name.ends_with ('.') ? "" : ".") + result.subject;
            }
        }
        account.imports.push_back (std::move (result));
    }

    static void readImportSource (const std::string& name,
    const ConfigValue& value,
    ImportSettings& import) {
        for (const auto& [originalKey, entry] : block (name, value)) {
            const std::string key = lowerCase (originalKey);
            if (key == "account") {
                import.account = text (key, entry);
            } else if (key == "subject") {
                import.subject = text (key, entry);
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
        if (import.account.empty () || import.subject.empty ()) {
            fail (value, name + " needs an account and a subject");
        }
    }

    // Like {a: b, "c.*": "d.$1", e: [{destination: f, weight: 20%}]}.
    static void readMappings (const ConfigValue& value, std::vector<SubjectMapping>& mappings) {
        for (const auto& [source, entry] : block ("mappings", value)) {
            if (entry.usedAsVariable) {
                continue;
            }
            std::vector<SubjectMapping::Destination> destinations;
            if (const auto* subject = std::get_if<std::string> (&entry.data)) {
                destinations.push_back ({ *subject });
            } else if (const auto* all = std::get_if<ConfigValue::Array> (&entry.data)) {
                for (const auto& item : *all) {
                    readDestination (item, destinations);
                }
            } else {
                readDestination (entry, destinations);
            }
            try {
                mappings.emplace_back (source, destinations);
            } catch (const std::invalid_argument& e) {
                fail (entry, e.what ());
            }
        }
    }

    static void readDestination (const ConfigValue& value,
    std::vector<SubjectMapping::Destination>& destinations) {
        SubjectMapping::Destination result;
        bool hasWeight  = false;
        bool hasCluster = false;
        for (const auto& [originalKey, entry] : block ("a destination", value)) {
            const std::string key = lowerCase (originalKey);
            if (key == "dest" || key == "destination") {
                result.subject = text (key, entry);
            } else if (key == "weight") {
                result.weight = weight (key, entry);
                hasWeight     = true;
            } else if (key == "cluster") {
                text (key, entry);
                hasCluster = true;
            } else {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
        if (result.subject.empty () || !hasWeight) {
            fail (value, "a destination needs a subject and a weight");
        }
        // This server is in no cluster.
        if (!hasCluster) {
            destinations.push_back (std::move (result));
        }
    }

    // A number, or a text like "20%".
    static unsigned weight (const std::string& key, const ConfigValue& value) {
        if (const auto* percent = std::get_if<std::string> (&value.data)) {
            std::string_view digits = *percent;
            if (digits.ends_with ('%')) {
                digits.remove_suffix (1);
            }
            unsigned result{};
            const auto [end, error] =
            std::from_chars (digits.data (), digits.data () + digits.size (), result);
            if (error != std::errc{} ||
            end != digits.data () + digits.size () || result > 100) {
                fail (value, key + " must be from 0% to 100%");
            }
            return result;
        }
        return static_cast<unsigned> (number (key, value, 0, 100));
    }

    // Names must be unique, also when some of them are keys.
    struct ListedUser {
        User user;
        bool hasKey{};
    };
    using Users = std::map<std::string, ListedUser>;

    void addUsers (const ConfigValue& value,
    Users users,
    const std::string& account,
    const std::shared_ptr<const Permissions>& standard) {
        for (auto& [name, entry] : users) {
            auto& [user, hasKey] = entry;
            user.account         = account;
            if (!user.permissions) {
                user.permissions = standard;
            }
            if (credentials.users.contains (name) || credentials.keyUsers.contains (name)) {
                fail (value, "there are two users with the name " + name);
            }
            (hasKey ? credentials.keyUsers : credentials.users).emplace (name, std::move (user));
        }
    }

    static Users readUsers (const ConfigValue& value) {
        const auto* array = std::get_if<ConfigValue::Array> (&value.data);
        if (!array || array->empty ()) {
            fail (value, "users must be a list with at least one user");
        }
        Users result;
        for (const auto& entry : *array) {
            readUser (entry, result);
        }
        return result;
    }

    static void readUser (const ConfigValue& value, Users& users) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "every user must be a block in braces");
        }
        std::string name;
        std::string publicKey;
        User user;
        for (const auto& [originalKey, entry] : *map) {
            const std::string key = lowerCase (originalKey);
            if (key == "user" || key == "username") {
                name = text (key, entry);
            } else if (key == "nkey") {
                publicKey = text (key, entry);
                if (publicKey.starts_with ("UPQ")) {
                    fail (entry, "post-quantum nkeys are not supported yet");
                }
                if (!decodeKey (KeyKind::User, publicKey)) {
                    fail (entry, "nkey must be the public key of a user (U...)");
                }
            } else if (key == "pass" || key == "password") {
                user.password = text (key, entry);
                // Most likely an unset variable.
                if (user.password->empty ()) {
                    fail (entry, "the password can not be empty");
                }
            } else if (key == "permission" || key == "permissions" || key == "authorization") {
                user.permissions = readPermissions (entry);
            } else if (key == "allowed_connection_types" ||
            key == "connection_types" || key == "clients") {
                readConnectionTypes (key, entry, user);
            } else if (!entry.usedAsVariable && !isSwitchedOff (key, entry)) {
                static const std::unordered_set<std::string> later{
                    "proxy_required"
                };
                fail (entry,
                later.contains (key) ? key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
        const bool hasKey = !publicKey.empty ();
        if (hasKey && (!name.empty () || user.password)) {
            fail (value, "a user with an nkey can not have a name or a password");
        }
        if (hasKey) {
            name = publicKey;
        }
        if (name.empty ()) {
            fail (value, "every user needs a name or an nkey");
        }
        if (!users.emplace (name, ListedUser{ std::move (user), hasKey }).second) {
            fail (value, "there are two users with the name " + name);
        }
    }

    // There are no other kinds of connections yet.
    static void
    readConnectionTypes (const std::string& key, const ConfigValue& value, User& user) {
        static const std::unordered_set<std::string> known{ "standard", "websocket",
            "leafnode", "leafnode_ws", "mqtt", "mqtt_ws", "in_process" };
        user.enabled = user.enabledForWebSocket = false;
        const bool isList = std::holds_alternative<ConfigValue::Array> (value.data);
        for (const auto& type :
        isList ? texts (key, value) : std::vector{ text (key, value) }) {
            const std::string name = lowerCase (type);
            if (!known.contains (name)) {
                fail (value, "unknown connection type: " + type);
            }
            user.enabled |= name == "standard";
            user.enabledForWebSocket |= name == "websocket";
        }
    }

    static std::shared_ptr<const Permissions> readPermissions (const ConfigValue& value) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "permissions must be a block in braces");
        }
        PermissionRules rules;
        for (const auto& [originalKey, entry] : *map) {
            const std::string key = lowerCase (originalKey);
            if (key == "publish" || key == "pub" || key == "import") {
                readRules (key, entry, rules.publishAllow, rules.publishDeny);
            } else if (key == "subscribe" || key == "sub" || key == "export") {
                readRules (key, entry, rules.subscribeAllow, rules.subscribeDeny);
            } else if (key == "allow_responses" || key == "publish_allow_responses") {
                rules.responses = readResponses (key, entry);
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
        try {
            return std::make_shared<const Permissions> (std::move (rules));
        } catch (const std::invalid_argument& e) {
            fail (value, e.what ());
        }
    }

    // Either a block with "allow" and "deny", or only what is allowed.
    static void readRules (const std::string& key,
    const ConfigValue& value,
    std::optional<std::vector<std::string>>& allow,
    std::vector<std::string>& deny) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            allow = allowedSubjects (key, value);
            return;
        }
        for (const auto& [originalKey, entry] : *map) {
            const std::string name = lowerCase (originalKey);
            if (name == "allow") {
                allow = allowedSubjects (key + " allow", entry);
            } else if (name == "deny") {
                deny = subjects (key + " deny", entry);
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
    }

    static std::vector<std::string>
    subjects (const std::string& key, const ConfigValue& value) {
        if (const auto* single = std::get_if<std::string> (&value.data)) {
            return { *single };
        }
        const auto* array = std::get_if<ConfigValue::Array> (&value.data);
        return array && array->empty () ? std::vector<std::string>{} : texts (key, value);
    }

    static std::vector<std::string>
    allowedSubjects (const std::string& key, const ConfigValue& value) {
        auto result = subjects (key, value);
        // For nats-server that means everything, which nobody would expect.
        if (result.empty ()) {
            fail (value, key + " is empty: to allow nothing, use deny: \">\"");
        }
        return result;
    }

    static std::optional<PermissionRules::Responses>
    readResponses (const std::string& key, const ConfigValue& value) {
        PermissionRules::Responses result;
        if (const auto* on = std::get_if<bool> (&value.data)) {
            return *on ? std::optional (result) : std::nullopt;
        }
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, key + " must be true, false or a block in braces");
        }
        for (const auto& [originalKey, entry] : *map) {
            const std::string name = lowerCase (originalKey);
            // For both, 0 is the default and less means no limit.
            if (name == "max" || name == "max_msgs" || name == "max_messages" ||
            name == "max_responses") {
                const int64_t count =
                number (name, entry, std::numeric_limits<int32_t>::min (),
                std::numeric_limits<int32_t>::max ());
                result.maxMessages = count == 0 ? result.maxMessages : count;
            } else if (name == "expires" || name == "expiration" || name == "ttl") {
                const std::string& time = text (name, entry);
                const bool isNegative   = time.starts_with ('-');
                const auto parsed       = parseShortDuration (
                std::string_view (time).substr (isNegative ? 1 : 0));
                if (!parsed) {
                    fail (entry, name + " must be a duration such as \"30s\"");
                }
                if (parsed->count () != 0) {
                    result.expires = isNegative ? -*parsed : *parsed;
                }
            } else if (!entry.usedAsVariable) {
                fail (entry, "unknown setting: " + originalKey);
            }
        }
        return result;
    }

    static std::vector<std::string> texts (const std::string& key, const ConfigValue& value) {
        const auto* array = std::get_if<ConfigValue::Array> (&value.data);
        if (!array) {
            fail (value, key + " must be a list");
        }
        // Would mean the default, which can be more open than expected.
        if (array->empty ()) {
            fail (value, key + " can not be empty");
        }
        std::vector<std::string> result;
        for (const auto& entry : *array) {
            result.push_back (text (key, entry));
        }
        return result;
    }

    static TlsSettings readTls (const ConfigValue& value, bool& fromCertificate) {
        const auto* map = std::get_if<ConfigValue::Map> (&value.data);
        if (!map) {
            fail (value, "tls must be a block in braces");
        }
        TlsSettings settings;
        for (const auto& [originalKey, entry] : *map) {
            readTlsSetting (settings, fromCertificate, originalKey, entry);
        }
        if (fromCertificate) {
            settings.clientCertificate = TlsSettings::ClientCertificate::Required;
        }
        return settings;
    }

    static void readTlsSetting (TlsSettings& settings,
    bool& fromCertificate,
    const std::string& originalKey,
    const ConfigValue& value) {
        const std::string key = lowerCase (originalKey);

        if (key == "cert_file") {
            settings.certFile = text (key, value);
        } else if (key == "key_file") {
            settings.keyFile = text (key, value);
        } else if (key == "ca_file") {
            settings.caFile = text (key, value);
        } else if (key == "verify") {
            const auto* word = std::get_if<std::string> (&value.data);
            using enum TlsSettings::ClientCertificate;
            if (word && *word != "optional") {
                fail (value, "verify must be true, false or optional");
            }
            settings.clientCertificate = word ? Optional :
            boolean (key, value)              ? Required :
                                                Ignored;
        } else if (key == "verify_and_map") {
            fromCertificate = boolean (key, value);
        } else if (key == "timeout") {
            const auto* seconds = std::get_if<int64_t> (&value.data);
            // 0 means the default.
            settings.timeout = seconds && *seconds == 0 ? TlsSettings{}.timeout :
                                                          duration (key, value);
        } else if (key == "min_version") {
            const auto& version = text (key, value);
            if (version != "1.2" && version != "1.3") {
                fail (value, "min_version must be \"1.2\" or \"1.3\"");
            }
            settings.onlyTls13 = version == "1.3";
        } else if (key == "cipher_suites") {
            settings.cipherSuites = texts (key, value);
        } else if (key == "curve_preferences") {
            settings.curves = texts (key, value);
        } else if (key == "pinned_certs") {
            for (auto& pinned : texts (key, value)) {
                std::ranges::transform (pinned, pinned.begin (),
                [] (unsigned char c) { return std::tolower (c); });
                if (pinned.size () != 64 ||
                pinned.find_first_not_of ("0123456789abcdef") != std::string::npos) {
                    fail (value, "pinned_certs must be SHA-256 sums in hexadecimal");
                }
                settings.pinnedKeys.insert (std::move (pinned));
            }
        } else if (key == "handshake_first" || key == "first" || key == "immediate") {
            readHandshakeFirst (settings, key, value);
        } else if (key == "insecure") {
            // Only has a meaning when the server connects to others.
            boolean (key, value);
        } else if (!value.usedAsVariable && !isSwitchedOff (key, value)) {
            static const std::unordered_set<std::string> later{
                "verify_cert_and_check_known_urls", "allow_insecure_cipher_suites",
                "connection_rate_limit", "cert_store", "cert_match_by", "cert_match",
                "ca_certs_match", "cert_match_skip_invalid", "ocsp_peer", "certs", "certificates"
            };
            fail (value,
            later.contains (key) ? "tls " + key + " is not supported yet" :
                                   "unknown setting: " + originalKey);
        }
    }

    // Switching off what is not supported yet is fine.
    static bool isSwitchedOff (const std::string& key, const ConfigValue& value) {
        static const std::unordered_set<std::string> switches{
            "verify_cert_and_check_known_urls", "allow_insecure_cipher_suites", "ocsp_peer"
        };
        const auto* on = std::get_if<bool> (&value.data);
        return on && !*on && switches.contains (key);
    }

    static void readHandshakeFirst (TlsSettings& settings,
    const std::string& key,
    const ConfigValue& value) {
        settings.fallbackDelay = {};
        if (const auto* word = std::get_if<std::string> (&value.data)) {
            // How long to wait for the handshake.
            const auto delay = *word == "auto" || *word == "auto_fallback" ?
            milliseconds (50) :
            parseShortDuration (*word).value_or (milliseconds (0));
            if (delay <= milliseconds (0)) {
                fail (value, key + " must be true, false, auto or a duration such as \"300ms\"");
            }
            settings.fallbackDelay  = delay;
            settings.handshakeFirst = true;
        } else {
            settings.handshakeFirst = boolean (key, value);
        }
    }

    void readWebSocket (const ConfigValue& value) {
        WebSocketSettings settings;
        // Must not be off only because somebody forgot it.
        std::optional<int64_t> port;
        bool withoutTls = false;
        // The order in the file is not known here, so neither can replace the other.
        if (std::exchange (hasWebSocket, true)) {
            fail (value, "websocket is there twice");
        }
        for (const auto& [originalKey, entry] : block ("websocket", value)) {
            const std::string key = lowerCase (originalKey);
            if (key == "listen") {
                const Address address = listen (entry);
                port                  = address.port;
                settings.address =
                address.host.empty () ? settings.address : address.host;
            } else if (key == "port") {
                port = number (key, entry, -1, std::numeric_limits<uint16_t>::max ());
            } else if (key == "host" || key == "net") {
                settings.address = text (key, entry);
                if (settings.address.empty ()) {
                    fail (entry, "the address can not be empty");
                }
            } else if (key == "tls") {
                webSocketTls = readTls (entry, settings.credentials.fromCertificate);
            } else if (key == "no_tls") {
                withoutTls = boolean (key, entry);
            } else if (key == "same_origin") {
                settings.sameOrigin = boolean (key, entry);
            } else if (key == "allowed_origins" || key == "allowed_origin" ||
            key == "allow_origins" || key == "allow_origin" ||
            key == "origins" || key == "origin") {
                readOrigins (key, entry, settings);
            } else if (key == "handshake_timeout") {
                settings.handshakeTimeout = duration (key, entry);
            } else if (key == "ping_interval") {
                settings.pingInterval = duration (key, entry);
            } else if (key == "compress" || key == "compression") {
                // Clients do without when the server does not offer it.
                if (boolean (key, entry)) {
                    _options.ignored.push_back (entry.position + ": websocket " + key);
                }
            } else if (key == "authorization" || key == "authentication") {
                readWebSocketLogin (entry, settings);
            } else if (key == "no_auth_user") {
                settings.credentials.defaultUser = text (key, entry);
            } else if (key == "user_cookie") {
                settings.userCookie = cookie (key, entry);
            } else if (key == "pass_cookie") {
                settings.passwordCookie = cookie (key, entry);
            } else if (key == "token_cookie") {
                settings.tokenCookie = cookie (key, entry);
            } else if (key == "headers") {
                readHeaders (entry, settings);
            } else if (!entry.usedAsVariable) {
                static const std::unordered_set<std::string> later{ "advertise", "jwt_cookie" };
                fail (entry,
                later.contains (key) ? "websocket " + key + " is not supported yet" :
                                       "unknown setting: " + originalKey);
            }
        }
        if (!port) {
            fail (value, "websocket needs a port");
        }
        if (*port == 0) {
            webSocketTls.reset ();
            return;
        }
        if (!webSocketTls && !withoutTls) {
            fail (value, "websocket needs tls, or no_tls: true");
        }
        settings.port = *port == -1 ? 0 : static_cast<uint16_t> (*port);
        webSocket     = std::move (settings);
    }

    // A single text or a list.
    static void readOrigins (const std::string& key,
    const ConfigValue& value,
    WebSocketSettings& settings) {
        const bool isList = std::holds_alternative<ConfigValue::Array> (value.data);
        for (const auto& url :
        isList ? texts (key, value) : std::vector{ text (key, value) }) {
            auto origin = Origin::parse (url);
            if (!origin || (origin->scheme != "http" && origin->scheme != "https")) {
                fail (value, "an allowed origin must be like \"https://example.com\": " + url);
            }
            settings.allowedOrigins.push_back (std::move (*origin));
        }
    }

    static std::string cookie (const std::string& key, const ConfigValue& value) {
        const std::string& name = text (key, value);
        if (!isHttpToken (name)) {
            fail (value, key + " must be the name of a cookie");
        }
        return name;
    }

    static void readHeaders (const ConfigValue& value, WebSocketSettings& settings) {
        for (const auto& [name, entry] : block ("headers", value)) {
            static const std::unordered_set<std::string> own{ "host",
                "content-length", "connection", "upgrade", "nats-no-masking" };
            const std::string key = lowerCase (name);
            if (!isHttpToken (name) || own.contains (key) ||
            key.starts_with ("sec-websocket-")) {
                fail (entry, "websocket can not send the header " + name);
            }
            const std::string& content = text (name, entry);
            // Would begin another header.
            if (std::ranges::any_of (content, [] (unsigned char c) {
                    return (c < 0x20 && c != '\t') || c == 0x7f;
                })) {
                fail (entry, "a header can not have control characters");
            }
            settings.headers += name + ": " + content + "\r\n";
        }
    }

    static void readWebSocketLogin (const ConfigValue& value, WebSocketSettings& settings) {
        Credentials& login = settings.credentials;
        for (const auto& [originalKey, entry] : block ("authorization", value)) {
            const std::string key = lowerCase (originalKey);
            if (key == "user" || key == "username") {
                login.user = text (key, entry);
            } else if (key == "pass" || key == "password") {
                login.password = text (key, entry);
            } else if (key == "token") {
                login.token = text (key, entry);
            } else if (key == "timeout") {
                settings.loginTimeout = duration (key, entry);
            } else if (!entry.usedAsVariable) {
                fail (entry,
                key == "users" ?
                "users must be in the authorization outside of websocket" :
                "unknown setting: " + originalKey);
            }
        }
        // A forgotten value must not leave the server open.
        if (!login.required () && !settings.loginTimeout) {
            fail (value, "authorization needs a token, or a user and a password");
        }
    }

    // Clients do not notice that these are missing.
    static bool isHarmless (const std::string& key) {
        static const std::unordered_set<std::string> keys{ "trace", "trace_verbose",
            "trace_headers", "logtime", "logtime_utc", "log_size_limit", "log_max_num",
            "syslog", "remote_syslog", "prof_port", "max_traced_msg_len",
            "connect_error_reports", "reconnect_error_reports", "write_deadline" };
        return keys.contains (key);
    }
    static bool isKnown (const std::string& key) {
        static const std::unordered_set<std::string> keys{ "client_advertise",
            "cluster", "default_js_domain", "default_sentinel",
            "disable_sublist_cache", "gateway", "leaf", "leafnodes", "max_sub_tokens",
            "max_subscription_tokens", "mqtt", "msg_trace", "no_header_support",
            "no_sys_acc", "no_system_account", "ocsp", "ocsp_cache", "operator",
            "operators", "roots", "resolver", "resolver_preload", "resolver_tls",
            "server_tags", "strict_mode", "trusted", "trusted_keys" };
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
    TlsCertificate,
    TlsKey,
    TlsAuthorities,
    StoreDirectory,
    HttpPort,
    HttpsPort,
    IgnoredValue,
    // From here on without a value.
    Debug,
    Tls,
    TlsVerify,
    JetStream,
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
        { "tls", Flag::Tls },
        { "tlscert", Flag::TlsCertificate },
        { "tlskey", Flag::TlsKey },
        { "tlsverify", Flag::TlsVerify },
        { "tlscacert", Flag::TlsAuthorities },
        { "js", Flag::JetStream },
        { "jetstream", Flag::JetStream },
        { "D", Flag::Debug },
        { "debug", Flag::Debug },
        { "t", Flag::Test },
        { "h", Flag::Help },
        { "help", Flag::Help },
        { "v", Flag::Version },
        { "version", Flag::Version },
        // Clients do not notice that these are missing.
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
        { "sd", Flag::StoreDirectory },
        { "store_dir", Flag::StoreDirectory },
        { "m", Flag::HttpPort },
        { "http_port", Flag::HttpPort },
        { "ms", Flag::HttpsPort },
        { "https_port", Flag::HttpsPort },
        // These would change what clients can do.
        { "routes", Flag::Unsupported },
        { "cluster", Flag::Unsupported },
        { "cluster_name", Flag::Unsupported },
        { "cluster_listen", Flag::Unsupported },
        { "cluster_advertise", Flag::Unsupported },
        { "no_advertise", Flag::Unsupported },
        { "connect_retries", Flag::Unsupported },
        { "client_advertise", Flag::Unsupported },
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
            const bool isOptional = *flag == Flag::TlsVerify && argument.value == "optional";
            if (argument.value != "true" && argument.value != "false" && !isOptional) {
                throw OptionsError (argument.name +
                (*flag == Flag::TlsVerify ?
                " can only be true, false or optional" :
                " can only be true or false"));
            }
        }
        result.push_back (std::move (argument));
    }
    return result;
}

void readConfigFile (ConfigReader& reader, Options& options, const Environment& environment) {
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
    // It would get lost when there is no login otherwise.
    if (!reader.credentials.defaultUser.empty ()) {
        validate (reader.credentials);
    }
    options.credentials.overrideWith (reader.credentials);
}

// Every argument replaces only its own setting of the configuration file.
// nats-server forgets the others too, so that a new certificate would silently
// switch off the check of client certificates.
void applyTlsArguments (const std::vector<Argument>& given, std::optional<TlsSettings>& tls) {
    TlsSettings settings = tls.value_or (TlsSettings{});
    bool found           = false;
    for (const auto& [flag, name, value] : given) {
        using enum TlsSettings::ClientCertificate;
        switch (flag) {
        case Flag::Tls:
            if (value == "false") {
                tls.reset ();
                return;
            }
            break;
        case Flag::TlsCertificate: settings.certFile = value; break;
        case Flag::TlsKey: settings.keyFile = value; break;
        case Flag::TlsAuthorities: settings.caFile = value; break;
        case Flag::TlsVerify:
            settings.clientCertificate = value == "optional" ? Optional :
            value == "true"                                  ? Required :
                                                               Ignored;
            break;
        default: continue;
        }
        found = true;
    }
    if (found) {
        tls = std::move (settings);
    }
}

std::shared_ptr<const TlsContext> makeTls (TlsSettings settings) {
    try {
        return std::make_shared<const TlsContext> (std::move (settings));
    } catch (const TlsError& e) {
        throw OptionsError (e.what ());
    }
}

// What the block for WebSocket does not have is the same as for other clients.
Credentials credentialsForWebSocket (const Credentials& own, const Credentials& others) {
    if (own.required ()) {
        if (others.hasUsers ()) {
            throw OptionsError ("websocket can not have a user or token of its "
                                "own when there are users");
        }
        if (!own.defaultUser.empty ()) {
            throw OptionsError ("websocket can not have a no_auth_user "
                                "together with a user or token");
        }
        return own;
    }
    Credentials result = others;
    for (auto* users : { &result.users, &result.keyUsers }) {
        for (auto& [name, user] : *users) {
            user.enabled = user.enabledForWebSocket;
        }
    }
    if (!own.defaultUser.empty ()) {
        result.defaultUser = own.defaultUser;
    }
    result.fromCertificate = own.fromCertificate;
    return result;
}

void finishWebSocket (ConfigReader& reader, Options& options) {
    if (!reader.webSocket) {
        return;
    }
    options.webSocket = std::move (reader.webSocket);
    auto& settings    = *options.webSocket;
    settings.credentials =
    credentialsForWebSocket (settings.credentials, options.credentials);
    try {
        validate (settings.credentials);
    } catch (const OptionsError& e) {
        throw OptionsError (std::string ("websocket: ") + e.what ());
    }
    if (reader.webSocketTls) {
        settings.tls = makeTls (std::move (*reader.webSocketTls));
    }
}

int64_t parseHttpPort (const std::string& name, std::string_view text) {
    return text == "-1" ?
    -1 :
    parseNumber<uint16_t> (name, text, std::numeric_limits<uint16_t>::max ());
}

// Somebody who only sets up users for the system account still wants the others
// to come in without a login, like in nats-server.
void addDefaultUser (const ConfigReader& reader, Options& options) {
    Credentials& credentials = options.credentials;
    const auto isSystem      = [&options] (const auto& entry) {
        return entry.second.account == options.monitoring.systemAccount;
    };
    if (!credentials.hasUsers () || !credentials.defaultUser.empty () ||
    reader.hasAuthorization () || !std::ranges::all_of (credentials.users, isSystem) ||
    !std::ranges::all_of (credentials.keyUsers, isSystem) ||
    std::ranges::any_of (options.accounts, [&options] (const AccountSettings& account) {
        return account.name != Accounts::GLOBAL &&
        account.name != options.monitoring.systemAccount;
    })) {
        return;
    }
    credentials.defaultUser = "nats-" + randomText (8);
    credentials.users.emplace (credentials.defaultUser, User{});
}

void finishMonitoring (const ConfigReader& reader, Options& options) {
    const auto& [host, port] = reader.https.port != 0 ? reader.https : reader.http;
    if (reader.http.port != 0 && reader.https.port != 0) {
        throw OptionsError (
        fmt::format ("can't specify both HTTP ({}) and HTTPs ({}) ports",
        reader.http.port, reader.https.port));
    }
    if (port == 0) {
        return;
    }
    auto& settings = options.monitoring.http.emplace ();
    // The same networks as for clients, unless there is another one.
    settings.address = host.value_or (options.address);
    settings.port    = port == -1 ? 0 : static_cast<uint16_t> (port);
    if (const size_t start = reader.httpBasePath.find_first_not_of ('/');
        start != std::string::npos) {
        settings.basePath = "/" + reader.httpBasePath.substr (start);
        settings.basePath.erase (settings.basePath.find_last_not_of ('/') + 1);
    }
    if (reader.https.port != 0) {
        if (!options.tls) {
            throw OptionsError ("TLS cert and key required for HTTPS");
        }
        // Those who watch the server need no certificate of a client.
        TlsSettings tls       = options.tls->settings ();
        tls.clientCertificate = TlsSettings::ClientCertificate::Ignored;
        tls.pinnedKeys.clear ();
        settings.tls = makeTls (std::move (tls));
    }
}

void checkJetStream (const Options& options) {
    int64_t left = options.jetStream ? options.jetStream->maxMemory : 0;
    // By default it depends on the free space.
    int64_t storageLeft =
    options.jetStream ? options.jetStream->maxStorage.value_or (INT64_MAX) : 0;
    for (const auto& account : options.accounts) {
        if (!account.jetStream) {
            continue;
        }
        // Its clients would only get errors.
        if (!options.jetStream) {
            throw OptionsError ("the account " + account.name +
            " uses jetstream, which is not turned on");
        }
        const int64_t wanted = account.jetStream->maxMemory.value_or (0);
        if (wanted > left) {
            throw OptionsError (
            "the accounts may use more memory for jetstream than the server");
        }
        left -= wanted;
        const int64_t storage = account.jetStream->maxStorage.value_or (0);
        if (storage > storageLeft) {
            throw OptionsError ("the accounts may use more disk space for "
                                "jetstream than the server");
        }
        storageLeft -= storage;
    }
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
    ConfigReader reader (options);
    if (!options.configFile.empty ()) {
        readConfigFile (reader, options, environment);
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
        case Flag::JetStream:
            if (value == "false") {
                options.jetStream.reset ();
            } else if (!options.jetStream) {
                options.jetStream.emplace ();
            }
            break;
        case Flag::StoreDirectory:
            // Most likely an unset variable in a script.
            if (value.empty ()) {
                throw OptionsError (name + " needs the name of a directory");
            }
            reader.storeDirectory = value;
            break;
        case Flag::HttpPort:
            reader.http.port = parseHttpPort (name, value);
            break;
        case Flag::HttpsPort:
            reader.https.port = parseHttpPort (name, value);
            break;
        case Flag::Test: options.testConfig = value == "true"; break;
        case Flag::Ignored:
        case Flag::IgnoredValue:
            options.debug |= value == "true" && name.find ('D') != std::string::npos;
            options.ignored.push_back (name);
            break;
        case Flag::Tls:
        case Flag::TlsCertificate:
        case Flag::TlsKey:
        case Flag::TlsAuthorities:
        case Flag::TlsVerify:
        case Flag::Unsupported:
        case Flag::Config:
        case Flag::Help:
        case Flag::Version: break;
        }
    }
    if (credentials.required () && options.credentials.hasUsers ()) {
        throw OptionsError ("the configuration file has users, so --user, "
                            "--pass and --auth do not work");
    }
    options.credentials.overrideWith (credentials);
    validate (options.credentials);
    addDefaultUser (reader, options);
    finishWebSocket (reader, options);
    checkPasswords (options.credentials,
    options.webSocket ? &options.webSocket->credentials : nullptr);
    // nats-server lets everybody in then.
    const bool hasAccounts =
    std::ranges::any_of (options.accounts, [&] (const AccountSettings& account) {
        return account.name != Accounts::GLOBAL &&
        account.name != options.monitoring.systemAccount;
    });
    if (hasAccounts && !options.credentials.required ()) {
        throw OptionsError ("accounts need users, or a login for the others");
    }

    if (options.jetStream) {
        options.jetStream->directory = reader.storeDirectory;
    }
    checkJetStream (options);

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
    applyTlsArguments (given, reader.tls);
    // Also without users, or with a login from the command line.
    if (reader.credentials.fromCertificate) {
        if (!reader.tls) {
            throw OptionsError ("verify_and_map needs TLS");
        }
        if (reader.tls->clientCertificate == TlsSettings::ClientCertificate::Ignored) {
            throw OptionsError ("verify_and_map needs client certificates");
        }
    }
    if (reader.tls) {
        reader.tls->allowPlain = reader.allowPlain;
        if (!reader.hasLoginTimeout) {
            options.limits.loginTimeout = reader.tls->timeout + std::chrono::seconds (1);
        }
        options.tls = makeTls (std::move (*reader.tls));
    }
    finishMonitoring (reader, options);
    return options;
}

} // namespace stanxx
