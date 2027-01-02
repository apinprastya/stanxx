#pragma once

#include "account.h"
#include "jetstream.h"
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
    std::optional<WebSocketSettings> webSocket = {});

    // Also takes a host name. Throws when the address can not be used. Port 0
    // picks a free port. The address for WebSocket is in its settings.
    void listen (const std::string& address, uint16_t port);
    uint16_t port () const;
    // 0 without WebSocket.
    uint16_t webSocketPort () const;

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
    // Catches signals from the start: those before run () are handled then.
    asio::signal_set _signals;

    void waitForSignal ();
};
} // namespace stanxx
