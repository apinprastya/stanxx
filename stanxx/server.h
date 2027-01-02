#pragma once

#include "account.h"
#include "jetstream.h"
#include "monitoring.h"
#include "system.h"
#include "transport_tcp.h"

#include <asio.hpp>
#include <cstdint>
#include <optional>
#include <string>

namespace stanxx {

class Server {
    public:
    // Uses one thread per CPU when threads is 0, and a random unique name when
    // that is empty.
    explicit Server (ConnectionLimits limits   = {},
    size_t threads                             = 0,
    Credentials credentials                    = {},
    std::string name                           = {},
    std::shared_ptr<const TlsContext> tls      = {},
    std::vector<AccountSettings> accounts      = {},
    std::optional<JetStreamSettings> jetStream = {},
    std::optional<WebSocketSettings> webSocket = {},
    MonitoringSettings monitoring              = {});

    // Also takes a host name. Throws when the address can not be used. Port 0
    // picks a free port. The addresses for WebSocket and HTTP are in their settings.
    void listen (const std::string& address, uint16_t port);
    uint16_t port () const;
    // 0 without WebSocket.
    uint16_t webSocketPort () const;
    // 0 without monitoring over HTTP.
    uint16_t httpPort () const;

    // Returns after stop (), SIGINT or SIGTERM, once all connections are
    // closed. SIGUSR2 starts the lame duck mode.
    void run ();

    // Can be called from any thread.
    void stop ();

    // Moves the clients to other servers before it stops. Can be called from
    // any thread.
    void startLameDuckMode ();

    private:
    // Comes first, because connections use it until they are destroyed.
    Accounts _accounts;
    TransportTcp _transport;
    // Uses the threads of the transport.
    std::optional<JetStream> _jetStream;
    // Uses all of them.
    std::optional<System> _system;
    // Catches signals from the start: those before run () are handled then.
    asio::signal_set _signals;
    bool _isStopping{};

    void waitForSignal ();
};
} // namespace stanxx
