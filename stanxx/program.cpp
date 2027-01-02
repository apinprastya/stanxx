#include "program.h"
#include "options.h"
#include "server.h"
#include "unused_memory.h"
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>
#include <spdlog/sinks/basic_file_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

namespace stanxx {

namespace {

constexpr const char* VERSION = "0.0.1";

// A file that exists while the server runs.
class TemporaryFile {
    public:
    TemporaryFile (std::filesystem::path path, const std::string& content)
    : _path (std::move (path)) {
        std::ofstream file (_path);
        file << content;
        file.close ();
        if (!file) {
            throw std::runtime_error ("can not write " + _path.string ());
        }
    }
    ~TemporaryFile () {
        std::error_code ignored;
        std::filesystem::remove (_path, ignored);
    }
    TemporaryFile (const TemporaryFile&)            = delete;
    TemporaryFile& operator= (const TemporaryFile&) = delete;

    private:
    std::filesystem::path _path;
};

void startLogging (const Options& options) {
    spdlog::sink_ptr sink;
    if (options.logFile.empty ()) {
        sink = std::make_shared<spdlog::sinks::stderr_color_sink_mt> ();
    } else {
        sink = std::make_shared<spdlog::sinks::basic_file_sink_mt> (options.logFile);
    }
    auto logger = std::make_shared<spdlog::logger> ("", std::move (sink));
    logger->set_pattern ("[%P] %Y/%m/%d %H:%M:%S.%f [%^%l%$] %v");
    logger->set_level (options.debug ? spdlog::level::debug : spdlog::level::info);
    logger->flush_on (spdlog::level::info);
    spdlog::set_default_logger (std::move (logger));
}

// The address that a client on this machine can use.
std::string localUrl (const std::string& scheme, const std::string& address, uint16_t port) {
    std::string host = address;
    if (host == "0.0.0.0" || host == "::") {
        host = "127.0.0.1";
    } else if (host.find (':') != std::string::npos) {
        host = "[" + host + "]";
    }
    return scheme + "://" + host + ":" + std::to_string (port);
}

void serve (const Options& options, const std::string& programName) {
    Server server (options.limits, options.threads, options.credentials,
    options.name, options.tls, options.accounts, options.jetStream,
    options.webSocket, options.monitoring);
    const bool tlsRequired = options.tls && !options.tls->settings ().allowPlain;
    server.listen (options.address, options.port);

    const auto& webSocket = options.webSocket;
    const std::string webSocketScheme = webSocket && webSocket->tls ? "wss" : "ws";

    const auto& http             = options.monitoring.http;
    const std::string httpScheme = http && http->tls ? "https" : "http";

    const std::string pid = std::to_string (::getpid ());
    std::optional<TemporaryFile> pidFile, portsFile;
    if (!options.pidFile.empty ()) {
        pidFile.emplace (options.pidFile, pid);
    }
    if (!options.portsFileDirectory.empty ()) {
        nlohmann::json ports{ { "nats",
        nlohmann::json::array (
        { localUrl (tlsRequired ? "tls" : "nats", options.address, server.port ()) }) } };
        if (webSocket) {
            ports["websocket"] = nlohmann::json::array (
            { localUrl (webSocketScheme, webSocket->address, server.webSocketPort ()) });
        }
        if (http) {
            ports["monitoring"] = nlohmann::json::array (
            { localUrl (httpScheme, http->address, server.httpPort ()) });
        }
        portsFile.emplace (std::filesystem::path (options.portsFileDirectory) /
        (programName + "_" + pid + ".ports"),
        ports.dump ());
    }

    for (const auto& name : options.ignored) {
        spdlog::warn ("{} is not supported yet, ignored", name);
    }
    if (!options.credentials.defaultUser.empty ()) {
        spdlog::warn (
        "No login needed: without one, clients are the user \"{}\"",
        options.credentials.defaultUser);
    }
    if (!options.credentials.required ()) {
        spdlog::warn (
        "No login needed: anyone who can connect has full access");
    }
    spdlog::info ("Listening for client connections on {}:{}", options.address,
    server.port ());
    if (tlsRequired) {
        spdlog::info ("TLS required for client connections");
    }
    if (webSocket) {
        spdlog::info ("Listening for websocket clients on {}://{}:{}",
        webSocketScheme, webSocket->address, server.webSocketPort ());
        if (!webSocket->tls) {
            spdlog::warn ("WebSocket without TLS: anyone on the way can read "
                          "passwords and messages");
        }
        if (webSocket->credentials.defaultUser != options.credentials.defaultUser) {
            spdlog::warn (
            "Without a login, websocket clients are the user \"{}\"",
            webSocket->credentials.defaultUser);
        }
    }
    if (http) {
        spdlog::info ("Monitoring is on {}://{}:{}{}, without a login",
        httpScheme, http->address, server.httpPort (), http->basePath);
    }
    spdlog::info ("Server is ready");
    const MemoryKeeper memoryKeeper;
    server.run ();
    spdlog::info ("Server stopped");
}

} // namespace

int runProgram (std::span<const char* const> commandLine, const Environment& environment) {
    const std::string name = commandLine.empty () ?
    "stanxx-server" :
    std::filesystem::path (commandLine[0]).filename ().string ();
    Options options;
    try {
        options = parseOptions (commandLine.subspan (commandLine.empty () ? 0 : 1), environment);
    } catch (const OptionsError& e) {
        std::fprintf (stderr, "%s: %s\nTry --help.\n", name.c_str (), e.what ());
        return 2;
    }
    if (options.help) {
        std::fputs (OPTIONS_HELP, stdout);
        return 0;
    }
    if (options.showVersion) {
        std::printf ("stanxx-server v%s (tells clients: nats-server %s)\n",
        VERSION, Info{}.version.c_str ());
        return 0;
    }
    if (options.testConfig) {
        std::printf ("%s: configuration file %s is valid\n", name.c_str (),
        options.configFile.c_str ());
        return 0;
    }

    try {
        startLogging (options);
        serve (options, name);
    } catch (const std::exception& e) {
        std::fprintf (stderr, "%s: can not run on %s port %d: %s\n",
        name.c_str (), options.address.c_str (), options.port, e.what ());
        return 1;
    }
    return 0;
}

} // namespace stanxx
