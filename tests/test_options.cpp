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
    EXPECT_EQ (options.ignored, (std::vector<std::string>{ "-DV", "-m", "-T" }));
    EXPECT_FALSE (parse ({ "-D=false" }).debug);
    EXPECT_TRUE (parse ({ "-v" }).showVersion);
}

TEST (Options, RejectsWhatClientsWouldMiss) {
    EXPECT_EQ (errorOf ({ "-js" }), "-js is not supported yet");
    EXPECT_EQ (errorOf ({ "-sd", "/tmp" }), "-sd is not supported yet");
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
    EXPECT_EQ (options.ignored.size (), 1u);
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
    { "jetstream: true", ":1: jetstream is not supported yet" },
    { "tls { cert_file: a }", "TLS needs both a certificate and its key" },
    { "tls: true", ":1: tls must be a block in braces" },
    { "tls { bogus: 1 }", ":1: unknown setting: bogus" },
    { "tls { verify_and_map: true }", ":1: tls verify_and_map is not supported yet" },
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
    { "authorization {\n users: [] }", ":2: authorization users is not supported yet" },
    { "authorization {\n x: 1 }", ":2: unknown setting: x" },
    { "authorization {}", ":1: authorization needs a token, or a user and a password" },
    { "authorization { user: a, password: $2a$11$abcdefg }",
    "encrypted (bcrypt) passwords and tokens are not supported yet" },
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
