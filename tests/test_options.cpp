#include "certificates.h"
#include "options.h"
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <map>

using namespace stanxx;

namespace {

using Variables = std::map<std::string, std::string>;

Options parse (const std::vector<const char*>& arguments, const Variables& variables = {}) {
    return parseOptions (arguments, [&variables] (const char* name) -> const char* {
        const auto it = variables.find (name);
        return it == variables.end () ? nullptr : it->second.c_str ();
    });
}

std::string errorOf (const std::vector<const char*>& arguments,
const Variables& variables = {}) {
    try {
        parse (arguments, variables);
    } catch (const OptionsError& e) {
        return e.what ();
    }
    return "no error";
}

// Writes a configuration file that exists for one test.
class ConfigFile {
    public:
    explicit ConfigFile (const std::string& text)
    : _path (std::filesystem::temp_directory_path () /
      ("stanxx_options_" + std::to_string (::getpid ()) + ".conf")) {
        std::ofstream (_path) << text;
    }
    ~ConfigFile () {
        std::filesystem::remove (_path);
    }
    std::string path () const {
        return _path.string ();
    }

    private:
    std::filesystem::path _path;
};

Options parseConfigText (const std::string& text,
std::vector<const char*> arguments = {},
const Variables& variables         = {}) {
    const ConfigFile file (text);
    const std::string path = file.path ();
    arguments.insert (arguments.end (), { "-c", path.c_str () });
    return parse (arguments, variables);
}

// Without the name of the file.
std::string configErrorOf (const std::string& text) {
    const ConfigFile file (text);
    const std::string path  = file.path ();
    const std::string error = errorOf ({ "-c", path.c_str () });
    return error.starts_with (path) ? error.substr (path.size ()) : error;
}

} // namespace

TEST (Options, Defaults) {
    const Options options = parse ({});
    EXPECT_EQ (options.address, "0.0.0.0");
    EXPECT_EQ (options.port, 4222);
    EXPECT_EQ (options.threads, 0u);
    EXPECT_FALSE (options.credentials.required ());
    EXPECT_FALSE (options.help);
}

TEST (Options, AcceptsEveryForm) {
    for (const auto& arguments : std::vector<std::vector<const char*>>{
         { "-a", "127.0.0.1", "-p", "5000", "--threads", "3", "--user", "bob", "--pass", "a=b" },
         { "--addr=127.0.0.1", "--port=5000", "--threads=3", "--user=bob", "--pass=a=b" } }) {
        const Options options = parse (arguments);
        EXPECT_EQ (options.address, "127.0.0.1");
        EXPECT_EQ (options.port, 5000);
        EXPECT_EQ (options.threads, 3u);
        EXPECT_EQ (options.credentials.user, "bob");
        EXPECT_EQ (options.credentials.password, "a=b");
    }
    EXPECT_EQ (parse ({ "--auth", "t0ken" }).credentials.token, "t0ken");
    EXPECT_TRUE (parse ({ "-h" }).help);
    EXPECT_TRUE (parse ({ "--help" }).help);
}

TEST (Options, ReadsSecretsFromTheEnvironment) {
    const Variables user{ { "STANXX_USER", "bob" }, { "STANXX_PASS", "s3cret" } };
    EXPECT_EQ (parse ({}, user).credentials.user, "bob");
    EXPECT_EQ (parse ({}, user).credentials.password, "s3cret");
    EXPECT_EQ (parse ({ "--pass", "other" }, user).credentials.password, "other");
    EXPECT_EQ (parse ({}, { { "STANXX_TOKEN", "t0ken" } }).credentials.token, "t0ken");
}

TEST (Options, RejectsBadNumbers) {
    for (const auto* port : { "", "abc", "65536", "-2", "42x" }) {
        EXPECT_EQ (errorOf ({ "-p", port }),
        "invalid value for -p: \"" + std::string (port) + "\"");
    }
    EXPECT_EQ (errorOf ({ "--threads", "1025" }), "invalid value for --threads: \"1025\"");
}

TEST (Options, RejectsUnknownAndIncompleteOptions) {
    EXPECT_EQ (errorOf ({ "--bogus" }), "unknown option: --bogus");
    EXPECT_EQ (errorOf ({ "file" }), "unknown option: file");
    EXPECT_EQ (errorOf ({ "--port" }), "--port needs a value");
    // Most likely an unset variable in a script.
    EXPECT_EQ (errorOf ({ "-c", "" }), "-c needs the name of a file");
    EXPECT_EQ (errorOf ({ "--config=" }), "--config needs the name of a file");
    EXPECT_EQ (errorOf ({ "-c", "", "-t" }), "-c needs the name of a file");
}

// A mistake must stop the server instead of leaving it open.
TEST (Options, RejectsIncompleteCredentials) {
    const std::string pair =
    "a user needs a password, and a password needs a user";
    EXPECT_EQ (errorOf ({ "--user", "bob" }), pair);
    EXPECT_EQ (errorOf ({}, { { "STANXX_PASS", "x" } }), pair);
    EXPECT_EQ (errorOf ({ "--auth", "t", "--user", "u", "--pass", "p" }),
    "use either a token or a user with a password, not both");
    const std::string empty = "the user, password and token can not be empty";
    EXPECT_EQ (errorOf ({ "--auth=" }), empty);
    EXPECT_EQ (errorOf ({}, { { "STANXX_TOKEN", "" } }), empty);
    EXPECT_EQ (errorOf ({ "--user", "bob", "--pass", "" }), empty);
}

TEST (Options, ArgumentsReplaceTheOtherKindOfLoginFromTheEnvironment) {
    const Variables token{ { "STANXX_TOKEN", "t0ken" } };
    const auto user = parse ({ "--user", "bob", "--pass", "s3cret" }, token).credentials;
    EXPECT_EQ (user.user, "bob");
    EXPECT_EQ (user.password, "s3cret");
    EXPECT_FALSE (user.token.has_value ());

    const Variables pair{ { "STANXX_USER", "bob" }, { "STANXX_PASS", "s3cret" } };
    const auto auth = parse ({ "--auth", "t0ken" }, pair).credentials;
    EXPECT_EQ (auth.token, "t0ken");
    EXPECT_FALSE (auth.user.has_value ());
    EXPECT_FALSE (auth.password.has_value ());

    // One from each place is still a pair.
    const auto mixed = parse ({ "--user", "eve" }, pair).credentials;
    EXPECT_EQ (mixed.user, "eve");
    EXPECT_EQ (mixed.password, "s3cret");
}

TEST (Options, RejectsConflictsAndMistakesThatArgumentsDoNotSettle) {
    const std::string both =
    "use either a token or a user with a password, not both";
    const Variables all{ { "STANXX_TOKEN", "t" }, { "STANXX_USER", "u" },
        { "STANXX_PASS", "p" } };
    EXPECT_EQ (errorOf ({}, all), both);
    EXPECT_EQ (errorOf ({ "--auth", "t", "--user", "u", "--pass", "p" }, all), both);
    // Must not quietly fall back to the token.
    EXPECT_EQ (errorOf ({ "--user", "bob" }, { { "STANXX_TOKEN", "t" } }),
    "a user needs a password, and a password needs a user");
    EXPECT_EQ (errorOf ({ "--auth=" }, { { "STANXX_USER", "u" }, { "STANXX_PASS", "p" } }),
    "the user, password and token can not be empty");
}

TEST (Options, FollowsTheFlagRulesOfNatsServer) {
    const Options options = parse ({ "-addr=::1", "--p", "-1", "-n", "one", "-DV", "-l",
    "a.log", "-P", "a.pid", "--ports_file_dir", "/tmp", "-m", "8222", "-T=false" });
    EXPECT_EQ (options.address, "::1");
    EXPECT_EQ (options.port, 0);
    EXPECT_EQ (options.name, "one");
    EXPECT_TRUE (options.debug);
    EXPECT_EQ (options.logFile, "a.log");
    EXPECT_EQ (options.pidFile, "a.pid");
    EXPECT_EQ (options.portsFileDirectory, "/tmp");
    EXPECT_EQ (options.ignored, (std::vector<std::string>{ "-DV", "-T" }));
    ASSERT_TRUE (options.monitoring.http);
    EXPECT_EQ (options.monitoring.http->port, 8222);
    EXPECT_FALSE (parse ({ "-D=false" }).debug);
    EXPECT_TRUE (parse ({ "-v" }).showVersion);
}

TEST (Options, RejectsWhatClientsWouldMiss) {
    EXPECT_EQ (errorOf ({ "-cluster", "x" }), "-cluster is not supported yet");
    EXPECT_EQ (errorOf ({ "--tlscert=x" }), "TLS needs both a certificate and its key");
    EXPECT_EQ (errorOf ({ "--tlsverify" }), "TLS needs both a certificate and its key");
    EXPECT_EQ (errorOf ({ "--tlsverify=maybe" }),
    "--tlsverify can only be true, false or optional");
    EXPECT_EQ (errorOf ({ "-D=maybe" }), "-D can only be true or false");
    EXPECT_EQ (errorOf ({ "-n", "a b" }), "the server name can not contain spaces");
    EXPECT_EQ (errorOf ({ "-t" }), "-t needs a configuration file");
    EXPECT_EQ (errorOf ({ "-c", "/no/such/file" }),
    "can not read the configuration file /no/such/file");
}

TEST (Options, ReadsTheConfigurationFile) {
    const Options options = parseConfigText (R"(
        listen: localhost:5000
        server_name: "one"
        max_connections: 10
        max_subscriptions: 20
        max_payload: 2MB
        max_control_line: 1kb
        max_pending: 3000000
        ping_interval: "1m30s"
        ping_max: 5
        lame_duck_duration: 40
        lame_duck_grace_period: "500ms"
        debug: true
        log_file: "a.log"
        pid_file: "a.pid"
        ports_file_dir: "/tmp"
        http_port: 8222
        SECRET: s3cret
        authorization { user: bob, password: $SECRET, timeout: 1.5 }
    )");
    EXPECT_EQ (options.address, "localhost");
    EXPECT_EQ (options.port, 5000);
    EXPECT_EQ (options.name, "one");
    EXPECT_EQ (options.limits.maxConnections, 10u);
    EXPECT_EQ (options.limits.maxSubscriptions, 20u);
    EXPECT_EQ (options.limits.parser.maxPayload, 2u * 1024 * 1024);
    EXPECT_EQ (options.limits.parser.maxControlLine, 1024u);
    EXPECT_EQ (options.limits.maxPending, 3000000u);
    EXPECT_EQ (options.limits.pingInterval, std::chrono::seconds (90));
    EXPECT_EQ (options.limits.maxUnansweredPings, 5);
    EXPECT_EQ (options.limits.lameDuckDuration, std::chrono::seconds (40));
    EXPECT_EQ (options.limits.lameDuckGracePeriod, std::chrono::milliseconds (500));
    EXPECT_EQ (options.limits.loginTimeout, std::chrono::milliseconds (1500));
    EXPECT_TRUE (options.debug);
    EXPECT_EQ (options.logFile, "a.log");
    EXPECT_EQ (options.pidFile, "a.pid");
    EXPECT_EQ (options.portsFileDirectory, "/tmp");
    EXPECT_EQ (options.credentials.user, "bob");
    EXPECT_EQ (options.credentials.password, "s3cret");
    EXPECT_TRUE (options.ignored.empty ());
    ASSERT_TRUE (options.monitoring.http);
    EXPECT_EQ (options.monitoring.http->port, 8222);
}

TEST (Options, ReadsOtherFormsOfSettings) {
    EXPECT_EQ (parseConfigText ("listen: 5000").port, 5000);
    EXPECT_EQ (parseConfigText ("listen: \"[::1]:-1\"").address, "::1");
    EXPECT_EQ (parseConfigText ("listen: \":5000\"").address, "0.0.0.0");
    EXPECT_EQ (parseConfigText ("Port: -1, host: a").port, 0);
    EXPECT_EQ (parseConfigText ("max_connections: -1").limits.maxConnections, 0u);
    EXPECT_EQ (parseConfigText ("max_connections: 0").limits.maxConnections, 65536u);
    EXPECT_EQ (parseConfigText ("max_payload: 0").limits.parser.maxPayload, 1048576u);
    EXPECT_EQ (parseConfigText ("authorization { token: x }").credentials.token, "x");
}

TEST (Options, ArgumentsWinOverTheFileAndTheFileOverTheEnvironment) {
    const std::string text =
    "port: 1000\nserver_name: file\nauthorization { token: file }";
    const Variables variables{ { "STANXX_USER", "bob" }, { "STANXX_PASS", "x" } };
    const Options file = parseConfigText (text, {}, variables);
    EXPECT_EQ (file.credentials.token, "file");
    EXPECT_FALSE (file.credentials.user.has_value ());
    const Options both =
    parseConfigText (text, { "-p", "2000", "--user", "a", "--pass", "b" });
    EXPECT_EQ (both.port, 2000);
    EXPECT_EQ (both.name, "file");
    EXPECT_EQ (both.credentials.user, "a");
    EXPECT_FALSE (both.credentials.token.has_value ());
}

TEST (Options, RejectsBadConfigurations) {
    for (const auto& [text, error] :
    std::vector<std::pair<std::string, std::string>>{ { "\nbogus: 1", ":2: unknown setting: bogus" },
    { "cluster {}", ":1: cluster is not supported yet" },
    { "jetstream: 5", ":1: jetstream must be enabled, disabled, or a block in braces" },
    { "jetstream: foo", ":1: jetstream must be enabled, disabled, or a block in braces" },
    { "jetstream { max_mem: x }", ":1: max_mem must be a size such as 10M" },
    { "jetstream { max_mem: \"\" }", ":1: max_mem must be a size such as 10M" },
    { "jetstream { max_mem: \"9999999999T\" }", ":1: max_mem must be a size such as 10M" },
    { "jetstream { max_mem: 1.5 }", ":1: max_mem must be a whole number without quotes" },
    { "jetstream { max_buffered_size: -1 }", ":1: max_buffered_size is out of range" },
    { "jetstream { domain: x }", ":1: jetstream domain is not supported yet" },
    { "jetstream { x: 1 }", ":1: unknown setting: x" },
    { "jetstream { limits: 1 }", ":1: limits must be a block in braces" },
    { "jetstream { limits { max_request_batch: 1 } }",
    ":1: jetstream limits max_request_batch is not supported yet" },
    { "jetstream { limits { x: 1 } }", ":1: unknown setting: x" },
    { "jetstream { limits { batch: 1 } }", ":1: batch must be a block in braces" },
    { "jetstream { limits { batch { x: 1 } } }", ":1: unknown setting: x" },
    { "jetstream { limits { batch { max_msgs: 0 } } }", ":1: max_msgs is out of range" },
    { "tls { cert_file: a }", "TLS needs both a certificate and its key" },
    { "tls: true", ":1: tls must be a block in braces" },
    { "tls { bogus: 1 }", ":1: unknown setting: bogus" },
    { "tls { verify_and_map: 1 }", ":1: verify_and_map must be true or false" },
    { "tls { certs: [] }", ":1: tls certs is not supported yet" },
    { "tls { verify: maybe }", ":1: verify must be true, false or optional" },
    { "tls { min_version: \"1.1\" }", ":1: min_version must be \"1.2\" or \"1.3\"" },
    { "tls { pinned_certs: [] }", ":1: pinned_certs can not be empty" },
    { "tls { cipher_suites: X }", ":1: cipher_suites must be a list" },
    { "tls { pinned_certs: [ \"12\" ] }", ":1: pinned_certs must be SHA-256 sums in hexadecimal" },
    { "tls { handshake_first: later }", ":1: handshake_first must be true, false, auto or a duration such as \"300ms\"" },
    { "port: \"4222\"", ":1: port must be a whole number without quotes" },
    { "port: 70000", ":1: port is out of range" },
    { "listen: localhost", ":1: listen must be a port, or a host and a port such as \"localhost:4222\"" },
    { "listen: \"a:b\"", ":1: invalid value for listen: \"b\"" },
    { "server_name: 12", ":1: server_name must be a text; numbers and words like \"yes\" need quotes" },
    { "debug: 1", ":1: debug must be true or false" },
    { "host: \"\"", "the address can not be empty" },
    { "ping_interval: \"5\"", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: \"5 s\"", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: 0", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: \"9999999h\"", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: \"nanms\"", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: \"1snan(1)s\"", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: \"infs\"", ":1: ping_interval must be a duration such as \"30s\"" },
    { "ping_interval: true", ":1: ping_interval must be a duration such as \"30s\"" },
    { "lame_duck_duration: \"3s\"", ":1: lame_duck_duration must be at least 30 seconds" },
    { "lame_duck_duration: \"30s\"\nlame_duck_grace_period: \"30s\"",
    "lame_duck_grace_period must be shorter than lame_duck_duration" },
    { "max_payload: 100MB", "max_payload can not be higher than max_pending" },
    { "authorization: true", ":1: authorization must be a block in braces" },
    { "authorization {\n user: a }", "a user needs a password, and a password needs a user" },
    { "authorization {\n nkeys: [] }", ":2: unknown setting: nkeys" },
    { "authorization {\n x: 1 }", ":2: unknown setting: x" },
    { "authorization {}", ":1: authorization needs a token, a user and a password, or users" },
    { "authorization { user: a, password: $2a$11$abcdefg }",
    "an encrypted (bcrypt) password or token is not complete" },
    { "port 1 2", ":1: expected a new line or a comma, but got '2'" } }) {
        EXPECT_EQ (configErrorOf (text), error) << text;
    }
    EXPECT_TRUE (configErrorOf ("# nothing").ends_with (" is empty"));
}

// Like in nats-server: 0 is the default port, and only -1 a free one.
TEST (Options, PortZeroIsTheDefaultPort) {
    EXPECT_EQ (parse ({ "-p", "0" }).port, 4222);
    EXPECT_EQ (parse ({ "-p", "-1" }).port, 0);
    for (const auto* text : { "port: 0", "listen: 0", "listen: \"localhost:0\"" }) {
        EXPECT_EQ (parseConfigText (text).port, 4222) << text;
    }
}

// Most likely an unset variable. It would open the server to all networks.
TEST (Options, RejectsAnEmptyAddress) {
    EXPECT_EQ (errorOf ({ "-a", "" }), "the address can not be empty");
    EXPECT_EQ (errorOf ({ "--net=" }), "the address can not be empty");
}

TEST (Options, TlsFromTheConfigurationFile) {
    const Certificates files;
    const std::string pair = "cert_file: \"" + files.certificate ("server") +
    "\", key_file: \"" + files.key ("server") + "\"";
    const std::string ca  = "ca_file: \"" + files.certificate ("ca") + "\"";
    const std::string pin = std::string (63, '0') + "A";

    EXPECT_FALSE (parse ({}).tls);
    const Options simple = parseConfigText ("tls { " + pair + ", timeout: 0 }");
    EXPECT_EQ (simple.tls->settings ().timeout, std::chrono::seconds (2));
    EXPECT_FALSE (simple.tls->settings ().allowPlain);
    // Counts from the end of the handshake, but nats-server gives more time too.
    EXPECT_EQ (simple.limits.loginTimeout, std::chrono::seconds (3));

    const Options full = parseConfigText (
    "allow_non_tls: true\nauthorization { token: t, timeout: 7 }\n"
    "tls { " +
    pair + ", " + ca +
    ", verify: true, timeout: 1.5, min_version: \"1.3\", "
    "cipher_suites: [ TLS_AES_128_GCM_SHA256 ], curve_preferences: [ CurveP256 "
    "], "
    "pinned_certs: [ \"" +
    pin +
    "\" ], handshake_first: 300ms, insecure: false, "
    "verify_and_map: false }");
    const TlsSettings& settings = full.tls->settings ();
    EXPECT_EQ (full.limits.loginTimeout, std::chrono::seconds (7));
    EXPECT_TRUE (settings.allowPlain);
    EXPECT_TRUE (settings.onlyTls13);
    EXPECT_EQ (settings.clientCertificate, TlsSettings::ClientCertificate::Required);
    EXPECT_EQ (settings.timeout, std::chrono::milliseconds (1500));
    EXPECT_EQ (settings.pinnedKeys, (std::set<std::string>{ std::string (63, '0') + "a" }));
    EXPECT_TRUE (settings.handshakeFirst);
    EXPECT_EQ (settings.fallbackDelay, std::chrono::milliseconds (300));

    for (const auto& [value, first, delay] :
    { std::tuple{ "true", true, 0 }, { "off", false, 0 }, { "auto", true, 50 } }) {
        const Options options =
        parseConfigText ("tls { " + pair + ", first: " + value + " }");
        EXPECT_EQ (options.tls->settings ().handshakeFirst, first) << value;
        EXPECT_EQ (options.tls->settings ().fallbackDelay, std::chrono::milliseconds (delay))
        << value;
    }
}

TEST (Options, TlsArgumentsReplaceSettings) {
    const Certificates files;
    const std::string certificate = files.certificate ("server"),
                      key = files.key ("server"), ca = files.certificate ("ca");
    const std::string config =
    "tls { cert_file: nowhere, key_file: nowhere, timeout: 5, verify: true }";
    EXPECT_FALSE (parseConfigText (config, { "--tls=false", "--tlscert", "x" }).tls);
    const Options options       = parseConfigText (config,
          { "--tlscert", certificate.c_str (), "--tlskey", key.c_str (), "--tls",
          "--tlscacert", ca.c_str (), "--tlsverify=optional" });
    const TlsSettings& settings = options.tls->settings ();
    EXPECT_EQ (settings.certFile, certificate);
    EXPECT_EQ (settings.clientCertificate, TlsSettings::ClientCertificate::Optional);
    EXPECT_EQ (settings.timeout, std::chrono::seconds (5));
}

TEST (Options, TlsArgumentsKeepTheOtherSettings) {
    const Certificates files;
    const std::string certificate      = files.certificate ("server"),
                      key              = files.key ("server"),
                      otherCertificate = files.certificate ("client"),
                      otherKey = files.key ("client"), ca = files.certificate ("ca");
    const std::string config = "tls { cert_file: \"" + certificate +
    "\", key_file: \"" + key + "\", ca_file: \"" + ca +
    "\", verify: true, min_version: \"1.3\", "
    "cipher_suites: [ TLS_AES_128_GCM_SHA256 ], curve_preferences: [ CurveP256 "
    "] }";
    for (const auto& arguments :
    std::vector<std::vector<const char*>>{ { "--tls" }, { "--tlscacert", ca.c_str () },
    { "--tlscert", otherCertificate.c_str (), "--tlskey", otherKey.c_str () } }) {
        const Options options       = parseConfigText (config, arguments);
        const TlsSettings& settings = options.tls->settings ();
        const bool replaced         = arguments.size () == 4;
        EXPECT_EQ (settings.certFile, replaced ? otherCertificate : certificate);
        EXPECT_EQ (settings.keyFile, replaced ? otherKey : key);
        EXPECT_EQ (settings.caFile, ca);
        EXPECT_EQ (settings.clientCertificate, TlsSettings::ClientCertificate::Required);
        EXPECT_TRUE (settings.onlyTls13);
        EXPECT_EQ (settings.cipherSuites.size (), 1u);
        EXPECT_EQ (settings.curves.size (), 1u);
    }
    const std::string pinned = config.substr (0, config.size () - 1) +
    ", pinned_certs: [ \"" + std::string (64, '0') + "\" ] }";
    EXPECT_TRUE (parseConfigText (pinned).tls);
    EXPECT_THROW (parseConfigText (pinned, { "--tlsverify=false" }), OptionsError);
    // Only when asked to.
    EXPECT_EQ (
    parseConfigText (config, { "--tlsverify=false" }).tls->settings ().clientCertificate,
    TlsSettings::ClientCertificate::Ignored);
}

TEST (Options, Users) {
    const auto options      = parseConfigText (R"(
        SUBS = ["a.*", "b q1"]
        no_auth_user: guest
        authorization {
            default_permissions: { publish: "d", subscribe: { deny: "x" } }
            users = [
                { user: bob, password: "$2b$04$abcdefghijklmnopqrstuuLZYjhNQAOdpbzt4WxWlUHjv1wsyH5DG",
                  permissions: { publish: { allow: ["p.>"], deny: "p.no" }, subscribe: $SUBS,
                                 allow_responses: { max: 5, expires: "1m" } } }
                { username: guest }
                { user: web, pass: w, allowed_connection_types: [WEBSOCKET], permission: { pub: ["q"] } }
                { user: tcp, pass: t, connection_types: ["Standard", "mqtt"], permission: {} }
            ]
        })");
    const auto& credentials = options.credentials;
    EXPECT_EQ (credentials.defaultUser, "guest");
    ASSERT_EQ (credentials.users.size (), 4u);

    const auto& bob = credentials.users.at ("bob");
    EXPECT_TRUE (credentials.hasEncrypted ());
    EXPECT_TRUE (bob.enabled);
    EXPECT_TRUE (bob.permissions->mayPublish ("p.x"));
    EXPECT_FALSE (bob.permissions->mayPublish ("p.no"));
    EXPECT_FALSE (bob.permissions->mayPublish ("d"));
    EXPECT_TRUE (bob.permissions->maySubscribe ("a.b", ""));
    EXPECT_TRUE (bob.permissions->maySubscribe ("b", "q1"));
    EXPECT_FALSE (bob.permissions->maySubscribe ("b", ""));
    EXPECT_EQ (bob.permissions->responses ()->maxMessages, 5);
    EXPECT_EQ (bob.permissions->responses ()->expires, std::chrono::minutes (1));

    const auto& guest = credentials.users.at ("guest");
    EXPECT_FALSE (guest.password);
    EXPECT_TRUE (guest.permissions->mayPublish ("d"));
    EXPECT_FALSE (guest.permissions->mayPublish ("e"));
    EXPECT_FALSE (guest.permissions->maySubscribe ("x", ""));
    EXPECT_FALSE (guest.permissions->responses ());

    EXPECT_FALSE (credentials.users.at ("web").enabled);
    EXPECT_FALSE (credentials.users.at ("web").permissions->mayPublish ("d"));
    EXPECT_TRUE (credentials.users.at ("tcp").enabled);
    // An empty block is still one of its own.
    EXPECT_TRUE (credentials.users.at ("tcp").permissions->mayPublish ("z"));
}

TEST (Options, Responses) {
    const auto responses = [] (const std::string& value) {
        return parseConfigText (
        "authorization { users = [ { user: a, password: b, permissions: { "
        "allow_responses: " +
        value + " } } ] }")
        .credentials.users.at ("a")
        .permissions->responses ();
    };
    EXPECT_FALSE (responses ("false"));
    for (const auto* value : { "true", "{}", "{ max: 0, ttl: \"0s\" }" }) {
        EXPECT_EQ (responses (value)->maxMessages, 1) << value;
        EXPECT_EQ (responses (value)->expires, std::chrono::minutes (2)) << value;
    }
    EXPECT_LT (responses ("{ max_msgs: -1 }")->maxMessages, 0);
    EXPECT_LT (responses ("{ expiration: \"-1s\" }")->expires.count (), 0);
}

const std::string KEY =
"UCFIRY65OQE7DFP5KLNS2PF2LVZMUZYJX4OZIEQ36N2IQANUB5XVZ45L";

TEST (Options, UsersWithKeys) {
    const std::string config = R"(
        no_auth_user: %
        authorization {
            default_permissions: { publish: "d" }
            users = [ { nkey: % }, { user: bob, password: b } ]
        }
        accounts { A { users: [
            { nkey: UCATS5YOVB6ROX2WUNKGNQ2MP3GMXDMKSG2O4N5CLX3A6W4PZGZZJPJO, permissions: {}, clients: [MQTT] }
        ] } })";
    std::string text;
    for (const char c : config) {
        text += c == '%' ? KEY : std::string (1, c);
    }
    const auto credentials = parseConfigText (text).credentials;
    EXPECT_EQ (credentials.defaultUser, KEY);
    EXPECT_EQ (credentials.users.size (), 1u);
    ASSERT_EQ (credentials.keyUsers.size (), 2u);
    const auto& first = credentials.keyUsers.at (KEY);
    EXPECT_TRUE (first.enabled);
    EXPECT_EQ (first.account, "$G");
    EXPECT_FALSE (first.permissions->mayPublish ("a"));
    const auto& second = credentials.keyUsers.begin ()->second;
    EXPECT_FALSE (second.enabled);
    EXPECT_EQ (second.account, "A");
    EXPECT_TRUE (second.permissions->mayPublish ("a"));

    const ConfigFile file ("authorization { users = [ { nkey: " + KEY + " } ] }");
    const std::string path = file.path ();
    EXPECT_TRUE (errorOf ({ "-c", path.c_str (), "--auth", "x" }).starts_with ("the configuration file has users"));
}

TEST (Options, RejectsBadUsers) {
    const std::string user = "{ user: a, password: b }";
    const auto users       = [] (const std::string& list) {
        return "authorization { users = [ " + list + " ] }";
    };
    const auto rules = [&users] (const std::string& text) {
        return users ("{ user: a, password: b, permissions: { " + text + " } }");
    };
    for (const auto& [text, error] :
    std::vector<std::pair<std::string, std::string>>{
    { users (""), ":1: users must be a list with at least one user" },
    { "authorization { users: a }", ":1: users must be a list with at least one user" },
    { users ("a"), ":1: every user must be a block in braces" },
    { users ("{ password: b }"), ":1: every user needs a name or an nkey" },
    { users ("{ user: \"\", password: b }"), ":1: every user needs a name or an nkey" },
    { users ("{ user: a }"), "the user a needs a password" },
    { users ("{ user: a, password: \"\" }"), ":1: the password can not be empty" },
    { users ("{ user: a, password: \"$2a$11$short\" }"),
    "an encrypted (bcrypt) password or token is not complete" },
    { users (user + ", " + user), ":1: there are two users with the name a" },
    { users ("{ user: a, x: 1 }"), ":1: unknown setting: x" },
    { users ("{ nkey: a }"), ":1: nkey must be the public key of a user (U...)" },
    { users ("{ nkey: \"\", user: a, password: b }"), ":1: nkey must be the public key of a user (U...)" },
    { users ("{ nkey: UPQ2AAAA }"), ":1: post-quantum nkeys are not supported yet" },
    { users ("{ nkey: " + KEY + ", user: a }"), ":1: a user with an nkey can not have a name or a password" },
    { users ("{ nkey: " + KEY + ", password: a }"),
    ":1: a user with an nkey can not have a name or a password" },
    { users ("{ nkey: " + KEY + ", proxy_required: true }"), ":1: proxy_required is not supported yet" },
    { users ("{ nkey: " + KEY + " }, { user: " + KEY + ", password: b }"),
    ":1: there are two users with the name " + KEY },
    { "accounts { A { users: [ { nkey: " + KEY + " } ] } }\n" + users ("{ nkey: " + KEY + " }"),
    ":2: there are two users with the name " + KEY },
    { "authorization { token: x, users = [ { nkey: " + KEY + " } ] }",
    ":1: use either users, or a single user or token" },
    { users ("{ user: a, clients: [ X ] }"), ":1: unknown connection type: X" },
    { "authorization { user: x, password: y, users = [ " + user + " ] }",
    ":1: use either users, or a single user or token" },
    { "authorization { token: x, permissions: {} }", ":1: permissions only work with users = [...]" },
    { users (user) + "\nno_auth_user: z", "no_auth_user must be one of the users" },
    { "no_auth_user: z", "no_auth_user must be one of the users" },
    { "no_auth_user: z\nauthorization { token: x }", "no_auth_user must be one of the users" },
    { users ("{ user: a, password: b, permissions: x }"), ":1: permissions must be a block in braces" },
    { rules ("x: 1"), ":1: unknown setting: x" },
    { rules ("publish: { x: 1 }"), ":1: unknown setting: x" },
    { rules ("publish: 1"), ":1: publish must be a list" },
    { rules ("publish: \"a..b\""), ":1: \"a..b\" is not a valid subject" },
    { rules ("publish: \"a b\""), ":1: \"a b\" is not a valid subject" },
    { rules ("subscribe: \"a b c\""), ":1: \"a b c\" has no valid queue group" },
    { rules ("publish: []"), ":1: publish is empty: to allow nothing, use deny: \">\"" },
    { rules ("subscribe: { allow: [] }"), ":1: subscribe allow is empty: to allow nothing, use deny: \">\"" },
    { rules ("allow_responses: 1"), ":1: allow_responses must be true, false or a block in braces" },
    { rules ("allow_responses: { max: x }"), ":1: max must be a whole number without quotes" },
    { rules ("allow_responses: { ttl: \"x\" }"), ":1: ttl must be a duration such as \"30s\"" },
    { rules ("allow_responses: { x: 1 }"), ":1: unknown setting: x" } }) {
        EXPECT_EQ (configErrorOf (text), error) << text;
    }
    EXPECT_EQ (configErrorOf (rules ("subscribe: { deny: [] }")), "no error");
}

TEST (Options, UsersAndOtherLogins) {
    const std::string users =
    "authorization { users = [ { user: a, password: b } ] }";
    const ConfigFile file (users);
    const std::string path = file.path ();
    EXPECT_EQ (errorOf ({ "-c", path.c_str (), "--user", "x", "--pass", "y" }),
    "the configuration file has users, so --user, --pass and --auth do not "
    "work");
    const auto options = parse ({ "-c", path.c_str () }, { { "STANXX_TOKEN", "t" } });
    EXPECT_FALSE (options.credentials.token);
    EXPECT_EQ (options.credentials.users.size (), 1u);
}

TEST (Options, UsersFromCertificates) {
    const Certificates certificates;
    const std::string tls = "tls { cert_file: \"" + certificates.certificate ("server") +
    "\", key_file: \"" + certificates.key ("server") + "\", ca_file: \"" +
    certificates.certificate ("ca") + "\", verify_and_map: true }\n";
    const std::string users =
    "authorization { users = [ { user: \"CN=client\" } ] }";
    const auto options = parseConfigText (tls + users);
    EXPECT_TRUE (options.credentials.fromCertificate);
    EXPECT_EQ (options.tls->settings ().clientCertificate,
    TlsSettings::ClientCertificate::Required);

    const ConfigFile file (tls + users);
    const std::string path = file.path ();
    EXPECT_EQ (errorOf ({ "-c", path.c_str (), "--tls=false" }), "verify_and_map needs TLS");
    // Nobody would be asked for a certificate.
    EXPECT_EQ (errorOf ({ "-c", path.c_str (), "--tlsverify=false" }),
    "verify_and_map needs client certificates");
    EXPECT_EQ (errorOf ({ "-c", path.c_str (), "--tlsverify" }), "no error");
    // Without users it only means verify.
    EXPECT_EQ (configErrorOf (tls), "no error");
    // It must not get lost without a notice either.
    const ConfigFile withoutUsers (tls);
    const std::string other = withoutUsers.path ();
    EXPECT_EQ (errorOf ({ "-c", other.c_str (), "--tls=false" }), "verify_and_map needs TLS");
    EXPECT_EQ (errorOf ({ "-c", other.c_str (), "--tlsverify=false", "--auth", "t" }),
    "verify_and_map needs client certificates");
}

TEST (Options, ConnectionTypesOfUsers) {
    const auto enabled = [] (const std::string& types) {
        return parseConfigText ("authorization { users = [ { user: a, "
                                "password: p, allowed_connection_types: " +
        types + " } ] }")
        .credentials.users.at ("a")
        .enabled;
    };
    EXPECT_TRUE (enabled ("STANDARD"));
    EXPECT_TRUE (enabled ("[ MQTT, standard ]"));
    EXPECT_FALSE (enabled ("WEBSOCKET"));
    EXPECT_THROW (enabled ("[]"), OptionsError);
    EXPECT_THROW (enabled ("other"), OptionsError);
}

TEST (Options, Accounts) {
    const auto options = parseConfigText (R"(
        no_auth_user: guest
        shared: 5
        Accounts {
            A {
                users: [ { user: a, password: p }, { user: a2, password: p, permissions: { publish: x } } ]
                default_permissions: { publish: "ok" }
                limits { max_conn: 0, max_subs: 2, max_payload: $shared, max_leafs: 3 }
                jetstream: disabled
            }
            "B b" { users: [ { user: guest } ], limits { max_connections: -1, max_payload: 1K }, jetstream: false }
            EMPTY {}
        }
        AUTHORIZATION { timeout: 1, default_permissions: { publish: "auth" }, users: [ { user: c, password: p } ] }
    )");
    ASSERT_EQ (options.accounts.size (), 3u);
    const auto find = [&options] (const std::string& name) {
        return std::ranges::find (options.accounts, name, &AccountSettings::name)
        ->limits;
    };
    EXPECT_EQ (find ("A").maxConnections, 0u);
    EXPECT_EQ (find ("A").maxSubscriptions, 2u);
    EXPECT_EQ (find ("A").maxPayload, 5u);
    EXPECT_FALSE (find ("B b").maxConnections);
    EXPECT_FALSE (find ("B b").maxSubscriptions);
    EXPECT_EQ (find ("B b").maxPayload, 1000u);
    const auto& users = options.credentials.users;
    EXPECT_EQ (options.credentials.defaultUser, "guest");
    EXPECT_EQ (users.at ("a").account, "A");
    EXPECT_EQ (users.at ("guest").account, "B b");
    EXPECT_EQ (users.at ("c").account, "$G");
    // Every block has its own default.
    EXPECT_TRUE (users.at ("a").permissions->mayPublish ("ok"));
    EXPECT_FALSE (users.at ("a").permissions->mayPublish ("auth"));
    EXPECT_TRUE (users.at ("a2").permissions->mayPublish ("x"));
    EXPECT_FALSE (users.at ("guest").permissions);
    EXPECT_TRUE (users.at ("c").permissions->mayPublish ("auth"));

    const auto names =
    parseConfigText ("accounts: [ A, B ]\nauthorization { token: t }");
    EXPECT_EQ (names.accounts.size (), 2u);
    EXPECT_EQ (names.credentials.token, "t");
    // A login from somewhere else is enough, too.
    EXPECT_EQ (
    parseConfigText ("accounts { A {} }", { "--auth", "t" }).accounts.size (), 1u);
}

TEST (Options, InvalidAccounts) {
    const std::string user = "users: [ { user: a, password: p } ]";
    const auto account     = [&user] (const std::string& more) {
        return "accounts { A { " + user + ", " + more + " } }";
    };
    for (const auto& [config, error] :
    std::vector<std::pair<std::string, std::string>>{
    { "accounts: A", ":1: accounts must be a block in braces, or a list of names" },
    { "accounts {}", ":1: accounts can not be empty" },
    { "accounts { A {} }", "accounts need users, or a login for the others" },
    { "accounts: [ A ]", "accounts need users, or a login for the others" },
    { "accounts: [ A, A ]", ":1: there are two accounts with the name A" },
    { "accounts: [ 5 ]", ":1: an account must be a text; numbers and words like \"yes\" need quotes" },
    { "accounts: [ \"\" ]", ":1: every account needs a name" },
    { "accounts { A: 5 }", ":1: the account A must be a block in braces" },
    { "accounts { \"$G\" { " + user + " } }", ":1: $G is the account of all users without another one" },
    { "accounts { A { users: [] } }", ":1: users must be a list with at least one user" },
    { "accounts { A { " + user + " }, B { " + user + " } }", ":1: there are two users with the name a" },
    { "accounts { A { " + user + " } }\nauthorization { " + user + " }",
    ":2: there are two users with the name a" },
    { "accounts { A { " + user + " } }\nauthorization { token: t }",
    ":2: use either users, or a single user or token" },
    { "accounts { A { " + user + " } }\nauthorization { user: b, password: p }",
    ":2: use either users, or a single user or token" },
    { "accounts { A { default_permissions: {} } }", ":1: default_permissions only work with users = [...]" },
    { "accounts { A { users: [ { user: a } ] } }", "the user a needs a password" },
    { "accounts { A { " + user + " } }\nno_auth_user: b", "no_auth_user must be one of the users" },
    { account ("x: 1"), ":1: unknown setting: x" },
    { account ("jetstream: enabled"), "the account A uses jetstream, which is not turned on" },
    { account ("jetstream { x: 1 }"), ":1: unknown setting: x" },
    { account ("jetstream { max_streams: x }"), ":1: max_streams must be a whole number without quotes" },
    { account ("jetstream { max_streams: 0 }"), ":1: max_streams can not be 0, use -1 for no limit" },
    { account ("jetstream { max_consumers: 0 }"), ":1: max_consumers can not be 0, use -1 for no limit" },
    { account ("jetstream { mem_max_stream_bytes: 0 }"),
    ":1: mem_max_stream_bytes can not be 0, use -1 for no limit" },
    { account ("jetstream { disk_max_stream_bytes: 0 }"),
    ":1: disk_max_stream_bytes can not be 0, use -1 for no limit" },
    { account ("jetstream { cluster_traffic: owner }"), ":1: account cluster_traffic is not supported yet" },
    { account ("jetstream { max_mem: 2K }") + "\njetstream { max_mem: 1K }",
    "the accounts may use more memory for jetstream than the server" },
    { account ("imports: 5"), ":1: imports must be a list in brackets" },
    { account ("exports: [5]"), ":1: an export must be a block in braces" },
    { account ("imports: [5]"), ":1: an import must be a block in braces" },
    { account ("exports: [{accounts: [A]}]"), ":1: an export needs a stream or a service" },
    { account ("exports: [{stream: a, service: a}]"), ":1: use either stream or service" },
    { account ("exports: [{stream: 5}]"),
    ":1: stream must be a text; numbers and words like \"yes\" need quotes" },
    { account ("exports: [{stream: a, x: 1}]"), ":1: unknown setting: x" },
    { account ("exports: [{stream: a, accounts: []}]"),
    ":1: accounts can not be empty, leave it out to allow all" },
    { account ("exports: [{stream: a, accounts: [B]}]"),
    ":1: account A: exports to B, but there is no such account" },
    { account ("exports: [{stream: \"a.*\", accounts: [A], "
               "account_token_position: 2}]"),
    ":1: use either accounts or account_token_position" },
    { account ("exports: [{stream: a, account_token_position: 1}]"),
    ":1: account A: the export of \"a\" needs a * at account_token_position" },
    { account ("exports: [{stream: a, account_token_position: 2}]"),
    ":1: account A: the export of \"a\" needs a * at account_token_position" },
    { account ("exports: [{stream: a, response: single}]"), ":1: this setting is only for a service" },
    { account ("exports: [{service: a, response: many}]"), ":1: response must be single, stream or chunked" },
    { account ("exports: [{service: a, response: single, response_type: "
               "single}]"),
    ":1: the response type is there twice" },
    { account ("exports: [{service: a, threshold: 5}]"), ":1: threshold must be a text; numbers and words like \"yes\" need quotes" },
    { account ("exports: [{service: a, threshold: \"0s\"}]"),
    ":1: threshold must be a duration such as \"30s\"" },
    { account ("exports: [{service: a, threshold: \"1s\", response_time: "
               "\"1s\"}]"),
    ":1: the threshold is there twice" },
    { account ("exports: [{service: a, latency: b}]"), ":1: latency of a service is not supported yet" },
    { account ("exports: [{stream: a..b}]"), ":1: account A: \"a..b\" is not a valid subject to export" },
    { account ("exports: [{stream: a}, {stream: a}]"), ":1: account A: exports \"a\" twice" },
    { account ("imports: [{to: b}]"), ":1: an import needs a stream or a service" },
    { account ("imports: [{stream: a}]"), ":1: stream must be a block in braces" },
    { account ("imports: [{stream: {account: B}}]"), ":1: stream needs an account and a subject" },
    { account ("imports: [{stream: {account: B, subject: b, x: 1}}]"), ":1: unknown setting: x" },
    { account ("imports: [{stream: {account: B, subject: b}, x: 1}]"), ":1: unknown setting: x" },
    { account ("imports: [{stream: {account: B, subject: b}, to: a, prefix: "
               "a}]"),
    ":1: prefix is only for a stream, and without to" },
    { account ("imports: [{service: {account: B, subject: b}, prefix: a}]"),
    ":1: prefix is only for a stream, and without to" },
    { account ("imports: [{stream: {account: B, subject: b}, prefix: "
               "\"a.*\"}]"),
    ":1: prefix can not have wildcards" },
    { account ("imports: [{service: {account: B, subject: b}, allow_trace: "
               "true}]"),
    ":1: allow_trace is only for a stream here" },
    { account ("imports: [{service: {account: B, subject: b}}]"),
    ":1: account A: the import of \"b\" from B is not possible: there is no "
    "such account" },
    { account ("mappings: 5"), ":1: mappings must be a block in braces" },
    { account ("mappings { a: 5 }"), ":1: a destination must be a block in braces" },
    { account ("mappings { a: [ { weight: 5 } ] }"), ":1: a destination needs a subject and a weight" },
    { account ("mappings { a: [ { dest: b } ] }"), ":1: a destination needs a subject and a weight" },
    { account ("mappings { a: [ { dest: b, weight: 5, x: 1 } ] }"), ":1: unknown setting: x" },
    { account ("mappings { a: [ { dest: b, weight: 101% } ] }"), ":1: weight must be from 0% to 100%" },
    { account ("mappings { a: [ { dest: b, weight: 101 } ] }"), ":1: weight is out of range" },
    { account ("mappings { a: \"b.$1\" }"), ":1: \"$1\" does not refer to a * of the source" },
    { account ("limits: 5"), ":1: limits must be a block in braces" },
    { account ("limits { x: 1 }"), ":1: unknown setting: x" },
    { account ("limits { max_conn: -2 }"), ":1: max_conn is out of range" },
    { account ("limits { max_subs: 0 }"), ":1: max_subs must be at least 1, or -1 for no limit" },
    { account ("limits { max_payload: x }"),
    ":1: max_payload must be a whole number without quotes" } }) {
        const std::string actual = configErrorOf (config);
        EXPECT_TRUE (actual.ends_with (error)) << config << "\n" << actual;
    }
}

TEST (Options, JetStream) {
    EXPECT_FALSE (parse ({}).jetStream);
    EXPECT_EQ (parse ({ "-js" }).jetStream, JetStreamSettings{});
    EXPECT_FALSE (parse ({ "--jetstream=false" }).jetStream);
    EXPECT_EQ (parse ({ "-js", "-sd", "/a" }).jetStream->directory, "/a");
    // Does nothing without streams.
    EXPECT_FALSE (parse ({ "-sd", "/a" }).jetStream);
    EXPECT_TRUE (parseConfigText ("jetstream: enabled").jetStream);
    EXPECT_TRUE (parseConfigText ("jetstream {}").jetStream);
    EXPECT_FALSE (parseConfigText ("jetstream: false").jetStream);
    EXPECT_FALSE (parseConfigText ("jetstream { enabled: false }").jetStream);

    const auto options = parseConfigText (R"(
        jetstream {
            store_dir: "/tmp"
            max_mem: 10MB
            max_file: 1GB
            sync_interval: "30s"
            strict: false
            max_buffered_size: "1K"
            limits { duplicate_window: "2m", batch { max_inflight_per_stream: 1, max_inflight_total: 2, max_msgs: 3, timeout: "4s" } }
        }
    )");
    EXPECT_EQ (options.jetStream,
    (JetStreamSettings{ .maxMemory = 10 * 1024 * 1024,
    .maxStorage                    = 1024 * 1024 * 1024,
    .directory                     = "/tmp",
    .syncInterval                  = std::chrono::seconds (30),
    .maxDuplicateWindow            = 120'000'000'000,
    .maxQueued                     = 1024,
    .batches = { .maxPerStream = 1, .maxTotal = 2, .maxFastPerStream = 1, .maxFastTotal = 2, .maxMessages = 3, .timeout = 4'000'000'000 },
    .strict = false }));
    EXPECT_TRUE (options.ignored.empty ());
    const auto always = parseConfigText (
    "store_dir: /x\njetstream { sync_interval: Always, max_file: -1 }")
                        .jetStream;
    EXPECT_TRUE (always->syncAlways);
    EXPECT_EQ (always->directory, "/x");
    EXPECT_FALSE (always->maxStorage);
    for (const char* name : { "max_mem", "max_mem_store", "max_memory_store" }) {
        EXPECT_EQ (parseConfigText ("jetstream { " + std::string (name) + ": 5 }")
                   .jetStream->maxMemory,
        5);
    }
    for (const char* name : { "max_file", "max_file_store" }) {
        EXPECT_EQ (parseConfigText ("jetstream { " + std::string (name) + ": 5 }")
                   .jetStream->maxStorage,
        5);
    }
    EXPECT_TRUE (configErrorOf ("jetstream { sync: 0 }").contains ("sync must be a duration"));
    EXPECT_TRUE (
    configErrorOf ("store_dir: a\njetstream { store_dir: b }").ends_with ("store_dir is there twice"));
    EXPECT_TRUE (configErrorOf ("store_dir: \"\"").ends_with ("store_dir can not be empty"));
    EXPECT_THROW (parse ({ "-sd", "" }), OptionsError);
    // Like leaving them out.
    EXPECT_EQ (
    parseConfigText ("jetstream { max_mem: -1, max_buffered_size: 0 }").jetStream,
    JetStreamSettings{});
}

TEST (Options, JetStreamForAccounts) {
    const auto options = parseConfigText (R"(
        jetstream: true
        accounts {
            A { users: [ { user: a, password: p } ], jetstream: enabled }
            B {
                users: [ { user: b, password: p } ]
                jetstream {
                    max_mem: "1K", max_file: 2K, max_streams: 3, max_consumers: 4
                    max_ack_pending: 5, max_bytes_required: true
                    mem_max_stream_bytes: 6, disk_max_stream_bytes: 7
                }
            }
            C { users: [ { user: c, password: p } ], jetstream { max_mem: 0, max_streams: -1 } }
            D { users: [ { user: d, password: p } ], jetstream: disabled }
        }
    )");
    ASSERT_EQ (options.accounts.size (), 4);
    const auto limits = [&options] (const char* name) {
        return std::ranges::find (options.accounts, name, &AccountSettings::name)
        ->jetStream;
    };
    ASSERT_TRUE (limits ("A"));
    EXPECT_FALSE (limits ("A")->maxMemory);
    EXPECT_EQ (limits ("B")->maxMemory, 1024);
    EXPECT_EQ (limits ("B")->maxStorage, 2000);
    EXPECT_EQ (limits ("B")->maxStreams, 3);
    EXPECT_EQ (limits ("B")->maxConsumers, 4);
    EXPECT_EQ (limits ("B")->maxAckPending, 5);
    EXPECT_TRUE (limits ("B")->maxBytesRequired);
    EXPECT_EQ (limits ("B")->maxMemoryStreamBytes, 6);
    EXPECT_EQ (limits ("B")->maxStorageStreamBytes, 7);
    // Really none, unlike for the whole server.
    EXPECT_EQ (limits ("C")->maxMemory, 0);
    EXPECT_FALSE (limits ("C")->maxStreams);
    EXPECT_FALSE (limits ("D"));
}

TEST (Options, SharingBetweenAccounts) {
    const auto options = parseConfigText (R"(
mappings { foo: bar }
accounts {
  A {
    users: [ { user: a, password: p } ]
    exports: [
      { stream: "s.>" }
      { stream: "t.*", account_token_position: 2 }
      { service: q, accounts: [ B ], response_type: Chunked, threshold: "5s", allow_trace: true }
      { service: r, response: singleton }
    ]
  }
  B {
    imports: [
      { stream: { account: A, subject: "s.a" }, prefix: x, share: true, allow_trace: true }
      { stream: { account: A, subject: "s.b" }, prefix: "x." }
      { stream: { account: A, subject: "s.c" }, prefix: "" }
      { stream: { account: A, subject: "t.B" }, to: t }
      { service: { account: A, subject: q }, to: ask, share: true }
    ]
    maps {
      "m.*": "n.$1"
      one: { destination: two, weight: 100 }
      three: [ { dest: four, weight: 40%, cluster: c }, { dest: five, weight: "100%" } ]
    }
  }
}
)");
    ASSERT_EQ (options.accounts.size (), 3u);
    const auto& a = options.accounts[0];
    const auto& b = options.accounts[1];
    const auto& g = options.accounts[2];
    ASSERT_EQ (a.exports.size (), 4u);
    EXPECT_FALSE (a.exports[0].isService);
    EXPECT_FALSE (a.exports[0].accounts);
    EXPECT_EQ (a.exports[1].accountPosition, 2u);
    EXPECT_TRUE (a.exports[2].isService);
    EXPECT_EQ (a.exports[2].accounts, std::vector<std::string>{ "B" });
    EXPECT_TRUE (a.exports[2].service.manyAnswers);
    EXPECT_EQ (a.exports[2].service.expires, std::chrono::seconds (5));
    EXPECT_FALSE (a.exports[3].service.manyAnswers);
    EXPECT_EQ (a.exports[3].service.expires, std::chrono::minutes (2));
    ASSERT_EQ (b.imports.size (), 5u);
    EXPECT_EQ (b.imports[0].localSubject, "x.s.a");
    EXPECT_EQ (b.imports[1].localSubject, "x.s.b");
    EXPECT_EQ (b.imports[2].localSubject, "");
    EXPECT_EQ (b.imports[3].localSubject, "t");
    EXPECT_EQ (b.imports[4].localSubject, "ask");
    EXPECT_TRUE (b.imports[4].isService && b.imports[4].share);
    ASSERT_EQ (b.mappings.size (), 3u);
    const auto map = [] (const AccountSettings& account, const std::string& subject) {
        return Account (account).map (subject);
    };
    EXPECT_EQ (map (b, "m.x"), "n.x");
    EXPECT_EQ (map (b, "one"), "two");
    EXPECT_EQ (map (b, "three"), "five");
    EXPECT_EQ (map (b, "foo"), "foo");
    EXPECT_EQ (g.name, "$G");
    EXPECT_EQ (map (g, "foo"), "bar");
    // These need no login.
    EXPECT_EQ (parseConfigText ("mappings { foo: bar }").accounts.size (), 1u);
}

TEST (Options, WebSocket) {
    const Options options = parseConfigText (R"(
        websocket {
            listen: "localhost:-1", no_tls: true, same_origin: true
            allowed_origins: ["https://a.com", "http://b.com:81"]
            handshake_timeout: 3, ping_interval: "5s", compression: true
            authorization { user: bob, password: b, timeout: 4 }
            user_cookie: u, pass_cookie: p, token_cookie: t
            headers { X-A: "b" }
        })");
    ASSERT_TRUE (options.webSocket);
    const auto& settings = *options.webSocket;
    EXPECT_EQ (settings.address, "localhost");
    EXPECT_EQ (settings.port, 0);
    EXPECT_FALSE (settings.tls);
    EXPECT_TRUE (settings.sameOrigin);
    EXPECT_EQ (settings.allowedOrigins,
    (std::vector<Origin>{ { "https", "a.com", "443" }, { "http", "b.com", "81" } }));
    EXPECT_EQ (settings.handshakeTimeout, std::chrono::seconds (3));
    EXPECT_EQ (settings.pingInterval, std::chrono::seconds (5));
    EXPECT_EQ (settings.loginTimeout, std::chrono::seconds (4));
    EXPECT_EQ (settings.credentials.user, "bob");
    EXPECT_EQ (settings.credentials.password, "b");
    EXPECT_EQ (settings.userCookie + settings.passwordCookie + settings.tokenCookie, "upt");
    EXPECT_EQ (settings.headers, "X-A: b\r\n");
    EXPECT_FALSE (options.credentials.required ());
    ASSERT_EQ (options.ignored.size (), 1);
    EXPECT_TRUE (options.ignored[0].ends_with ("websocket compression"));

    const Options others = parseConfigText (R"(ws { port: 8080, host: "::1", no_tls: true, origin: "http://a.com"
        authorization { token: t } })");
    EXPECT_EQ (others.port, 4222);
    EXPECT_EQ (others.webSocket->port, 8080);
    EXPECT_EQ (others.webSocket->address, "::1");
    EXPECT_EQ (others.webSocket->credentials.token, "t");
    EXPECT_EQ (others.webSocket->allowedOrigins.size (), 1);

    // Like in nats-server, 0 turns it off.
    EXPECT_FALSE (parseConfigText ("websocket { port: 0 }").webSocket);
    EXPECT_FALSE (parseConfigText ("port: 1").webSocket);
}

TEST (Options, WebSocketUsesTheSameUsers) {
    const std::string users = R"(authorization { users: [
        { user: bob, password: b }, { user: web, password: w, clients: [WEBSOCKET] }
        { user: tcp, password: t, clients: STANDARD }, { user: guest, password: g } ] }
        no_auth_user: bob
        )";
    const Options same = parseConfigText (users + "websocket { port: 1, no_tls: true }");
    const auto& webSocket = same.webSocket->credentials;
    EXPECT_TRUE (webSocket.users.at ("bob").enabled);
    EXPECT_TRUE (webSocket.users.at ("web").enabled);
    EXPECT_FALSE (webSocket.users.at ("tcp").enabled);
    EXPECT_FALSE (same.credentials.users.at ("web").enabled);
    EXPECT_TRUE (same.credentials.users.at ("tcp").enabled);
    EXPECT_EQ (webSocket.defaultUser, "bob");

    const Options other = parseConfigText (
    users + "websocket { port: 1, no_tls: true, no_auth_user: guest }");
    EXPECT_EQ (other.webSocket->credentials.defaultUser, "guest");
    EXPECT_EQ (other.credentials.defaultUser, "bob");

    // Only the command line has a login.
    const Options argument =
    parseConfigText ("websocket { port: 1, no_tls: true }", { "--auth", "t" });
    EXPECT_EQ (argument.webSocket->credentials.token, "t");
}

TEST (Options, WebSocketWithTls) {
    const Certificates certificates;
    const std::string files = "cert_file: \"" + certificates.certificate ("server") +
    "\", key_file: \"" + certificates.key ("server") + "\", ca_file: \"" +
    certificates.certificate ("ca") + "\"";
    // Only these clients can do without a password.
    const Options options =
    parseConfigText ("authorization { users: [{ user: bob }] }\n"
                     "websocket { port: 1, tls { " +
    files + ", verify_and_map: true } }");
    EXPECT_FALSE (options.tls);
    ASSERT_TRUE (options.webSocket->tls);
    EXPECT_EQ (options.webSocket->tls->settings ().clientCertificate,
    TlsSettings::ClientCertificate::Required);
    EXPECT_TRUE (options.webSocket->credentials.fromCertificate);
    EXPECT_FALSE (options.credentials.fromCertificate);

    const Options global = parseConfigText ("tls { " + files +
    ", verify_and_map: true }\nauthorization { users: [{ user: bob }] }\n"
    "websocket { port: 1, no_tls: true }");
    EXPECT_FALSE (global.webSocket->credentials.fromCertificate);
    EXPECT_FALSE (global.webSocket->tls);
    EXPECT_NE (configErrorOf ("websocket { port: 1, tls { cert_file: "
                              "\"/none\", key_file: \"/none\" } }"),
    "no error");
}

TEST (Options, UsersWithoutAPasswordMustBeAbleToLogIn) {
    const Certificates certificates;
    const std::string tls = "tls { cert_file: \"" + certificates.certificate ("server") +
    "\", key_file: \"" + certificates.key ("server") + "\", ca_file: \"" +
    certificates.certificate ("ca") + "\", verify_and_map: true }";
    const auto errorWith = [] (const std::string& types, const std::string& more) {
        return configErrorOf (
        "authorization { users: [{ user: bob, clients: [" + types +
        "] }, { user: eve, password: e }] }\n" + more);
    };
    const auto isMissing = [] (const std::string& error) {
        return error.find ("the user bob needs a password") != std::string::npos;
    };
    // Only one of the two entrances knows users from their certificates.
    const std::string onlyWebSocket = "websocket { port: 1, " + tls + " }";
    EXPECT_EQ (errorWith ("WEBSOCKET", onlyWebSocket), "no error");
    EXPECT_EQ (errorWith ("STANDARD, WEBSOCKET", onlyWebSocket), "no error");
    EXPECT_TRUE (isMissing (errorWith ("STANDARD", onlyWebSocket)));
    const std::string onlyOthers = tls + "\nwebsocket { port: 1, no_tls: true }";
    EXPECT_EQ (errorWith ("STANDARD", onlyOthers), "no error");
    EXPECT_TRUE (isMissing (errorWith ("WEBSOCKET", onlyOthers)));
    // The same for the default user.
    const std::string webDefault =
    "websocket { port: 1, no_tls: true, no_auth_user: bob }";
    EXPECT_EQ (errorWith ("WEBSOCKET", webDefault), "no error");
    EXPECT_TRUE (isMissing (errorWith ("STANDARD", webDefault)));
    EXPECT_EQ (errorWith ("STANDARD", "no_auth_user: bob"), "no error");
    EXPECT_TRUE (isMissing (errorWith ("WEBSOCKET", "no_auth_user: bob")));
}

TEST (Options, InvalidWebSocket) {
    const auto errorWith = [] (const std::string& more, const std::string& before = "") {
        return configErrorOf (before + "websocket { port: 1, no_tls: true\n" + more + "\n}");
    };
    const auto has = [] (const std::string& error, const std::string& text) {
        return error.find (text) != std::string::npos ?
        testing::AssertionSuccess () :
        testing::AssertionFailure () << error;
    };
    EXPECT_TRUE (has (configErrorOf ("websocket: true"), "block"));
    EXPECT_TRUE (has (configErrorOf ("websocket { no_tls: true }"), "needs a port"));
    EXPECT_TRUE (has (configErrorOf ("websocket { port: 1 }"), "needs tls"));
    EXPECT_TRUE (has (configErrorOf ("websocket { listen: \"a:b\" }"), "listen"));
    // Which one counts would be a matter of luck.
    EXPECT_TRUE (has (errorWith ("", "ws { port: 0 }\n"), "there twice"));
    EXPECT_TRUE (
    has (configErrorOf ("websocket { port: 0 }\nws { port: 1, no_tls: true }"), "there twice"));
    EXPECT_TRUE (has (errorWith ("host: \"\""), "can not be empty"));
    EXPECT_TRUE (has (errorWith ("x: 1"), "unknown setting: x"));
    EXPECT_TRUE (has (errorWith ("jwt_cookie: a"), "not supported yet"));
    EXPECT_TRUE (has (errorWith ("advertise: a"), "not supported yet"));
    EXPECT_TRUE (has (errorWith ("user_cookie: \"a b\""), "name of a cookie"));
    EXPECT_TRUE (has (errorWith ("pass_cookie: \"\""), "name of a cookie"));
    EXPECT_TRUE (has (errorWith ("origin: a.com"), "allowed origin"));
    EXPECT_TRUE (has (errorWith ("origins: [\"ftp://a.com\"]"), "allowed origin"));
    EXPECT_TRUE (has (errorWith ("origins: []"), "empty"));
    EXPECT_TRUE (has (errorWith ("headers { Upgrade: a }"), "can not send"));
    EXPECT_TRUE (has (errorWith ("headers { Sec-WebSocket-A: a }"), "can not send"));
    EXPECT_TRUE (has (errorWith ("headers { \"a b\": a }"), "can not send"));
    EXPECT_TRUE (has (errorWith ("headers { a: \"b\\r\\nc\" }"), "control characters"));
    EXPECT_TRUE (has (errorWith ("authorization { }"), "needs a token"));
    EXPECT_TRUE (has (errorWith ("authorization { user: a }"), "websocket: a user needs"));
    EXPECT_TRUE (has (errorWith ("authorization { users: [] }"), "outside"));
    EXPECT_TRUE (has (errorWith ("authorization { x: 1 }"), "unknown setting"));
    EXPECT_TRUE (has (errorWith ("no_auth_user: a"), "no_auth_user must be"));
    EXPECT_TRUE (has (errorWith ("authorization { token: a }\nno_auth_user: b"), "together"));
    EXPECT_TRUE (has (errorWith ("authorization { token: a }",
                      "authorization { users: [{ user: a, password: b }] }\n"),
    "when there are users"));
    EXPECT_TRUE (has (errorWith ("", "authorization { users: [{ user: a }] }\n"),
    "needs a password"));
}

TEST (Options, Monitoring) {
    EXPECT_FALSE (parse ({}).monitoring.http);
    EXPECT_FALSE (parseConfigText ("http_port: 0").monitoring.http);
    Options options = parse ({ "-a", "127.0.0.1", "-m", "8222" });
    ASSERT_TRUE (options.monitoring.http);
    EXPECT_EQ (options.monitoring.http->address, "127.0.0.1");
    EXPECT_EQ (options.monitoring.http->port, 8222);
    EXPECT_EQ (options.monitoring.http->basePath, "");
    EXPECT_FALSE (options.monitoring.http->tls);
    EXPECT_EQ (parse ({ "--http_port", "-1" }).monitoring.http->port, 0);

    options = parseConfigText ("http: \"localhost:1234\"\nhttp_base_path: "
                               "\"mon/\"\nmax_closed_clients: 5");
    EXPECT_EQ (options.monitoring.http->address, "localhost");
    EXPECT_EQ (options.monitoring.http->port, 1234);
    EXPECT_EQ (options.monitoring.http->basePath, "/mon");
    EXPECT_EQ (options.monitoring.maxClosed, 5u);
    EXPECT_TRUE (options.ignored.empty ());
    options = parseConfigText ("monitor_port: 1\nmax_closed_clients: 0", { "-m", "2" });
    EXPECT_EQ (options.monitoring.http->port, 2);
    EXPECT_EQ (options.monitoring.maxClosed, 10000u);

    EXPECT_TRUE (errorOf ({ "-m", "70000" }).contains ("-m"));
    EXPECT_EQ (configErrorOf ("http: 1\nhttps: 2"),
    "can't specify both HTTP (1) and HTTPs (2) ports");
    EXPECT_EQ (configErrorOf ("https_port: 2"), "TLS cert and key required for HTTPS");
    EXPECT_EQ (errorOf ({ "-ms", "2" }), "TLS cert and key required for HTTPS");
}

TEST (Options, MonitoringWithTls) {
    const Certificates certificates;
    const Options options = parseConfigText ("https: 5\ntls { cert_file: \"" +
    certificates.certificate ("server") + "\", key_file: \"" + certificates.key ("server") +
    "\", ca_file: \"" + certificates.certificate ("ca") + "\", verify: true }");
    ASSERT_TRUE (options.monitoring.http && options.monitoring.http->tls);
    EXPECT_EQ (options.monitoring.http->port, 5);
    // Only for clients of NATS.
    EXPECT_EQ (options.tls->settings ().clientCertificate,
    TlsSettings::ClientCertificate::Required);
    EXPECT_EQ (options.monitoring.http->tls->settings ().clientCertificate,
    TlsSettings::ClientCertificate::Ignored);
}

TEST (Options, SystemAccount) {
    const std::string system = "$SYS { users: [ { user: s, password: p } ] }";
    EXPECT_EQ (parse ({}).monitoring.systemAccount, "$SYS");
    // The others come in as before.
    Options options = parseConfigText ("accounts { " + system + " }");
    EXPECT_TRUE (options.credentials.defaultUser.starts_with ("nats-"));
    const auto& user = options.credentials.users.at (options.credentials.defaultUser);
    EXPECT_EQ (user.account, "$G");
    EXPECT_FALSE (user.password);
    // But not when there is somebody else who can log in.
    options = parseConfigText (
    "accounts { " + system + ", A { users: [ { user: a, password: p } ] } }");
    EXPECT_EQ (options.credentials.defaultUser, "");
    options = parseConfigText ("accounts { S { users: [ { user: s, password: p "
                               "} ] } }\nsystem_account: S");
    EXPECT_EQ (options.monitoring.systemAccount, "S");
    EXPECT_TRUE (options.credentials.defaultUser.starts_with ("nats-"));
    EXPECT_EQ (configErrorOf ("accounts { $SYS {} }"), "no error");

    EXPECT_NE (configErrorOf ("system_account: X"), "no error");
    EXPECT_NE (configErrorOf ("system_account: \"$G\""), "no error");
    EXPECT_NE (configErrorOf (
               "jetstream: {}\naccounts { $SYS { jetstream: enabled, users: "
               "[ { user: s, password: p } ] } }"),
    "no error");
}
