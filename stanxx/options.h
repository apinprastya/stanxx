#pragma once

#include "account.h"
#include "config.h"
#include "credentials.h"
#include "jetstream.h"
#include "monitoring.h"
#include "tls.h"
#include "transport_tcp.h"
#include "websocket.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

namespace stanxx {

// The settings of the server program.
struct Options {
    std::string address = "0.0.0.0";
    uint16_t port       = 4222;
    // Empty means a random one.
    std::string name;
    // 0 means one per CPU.
    size_t threads = 0;
    Credentials credentials;
    // The global one is only there when it has settings.
    std::vector<AccountSettings> accounts;
    ConnectionLimits limits;
    // Nothing when there are no streams.
    std::optional<JetStreamSettings> jetStream;
    // Null without TLS.
    std::shared_ptr<const TlsContext> tls;
    // Nothing without WebSocket.
    std::optional<WebSocketSettings> webSocket;
    MonitoringSettings monitoring;

    // Empty means the standard error output.
    std::string logFile;
    bool debug{};
    std::string pidFile;
    // Where to write a file with the address, for programs that start a server
    // on a random port.
    std::string portsFileDirectory;

    std::string configFile;
    // Only do this, and then exit.
    bool help{};
    bool showVersion{};
    bool testConfig{};

    // Settings that were given but do nothing yet.
    std::vector<std::string> ignored;
};

class OptionsError : public std::runtime_error {
    public:
    using std::runtime_error::runtime_error;
};

extern const char* const OPTIONS_HELP;

// Takes the arguments without the program name. Arguments win over the
// configuration file, and that wins over the environment. Names and formats are
// those of nats-server. Throws OptionsError when something is not valid, or
// when leaving it out would change what clients can do.
Options parseOptions (std::span<const char* const> arguments, const Environment& environment);

} // namespace stanxx
