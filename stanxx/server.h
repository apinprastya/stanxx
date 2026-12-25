#pragma once

#include "subscriber.h"
#include "transport_tcp.h"

#include <asio.hpp>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <string>

namespace stanxx {

struct Info {
    std::string id{
        "NCEUKVMQR4KCNGMKEAIEFS5OF4VMI34DXCTZ5HBFR4YSLETPHFDEWIRQ"
    };
    std::string name{ id };
    std::string version{ "2.11.0-dev" };
    int proto{ 1 };
    std::string host{ "0.0.0.0" };
    int port{};
    bool headers{ true };
    size_t maxPayload{ ParserLimits{}.maxPayload };
    std::string clientIp{};
    uint64_t clientId{};
    bool authRequired{};

    friend void to_json (nlohmann::json& j, const Info& p) {
        j = nlohmann::json{
            { "server_id", p.id },
            { "server_name", p.name },
            { "version", p.version },
            { "proto", p.proto },
            { "host", p.host },
            { "port", p.port },
            { "headers", p.headers },
            { "max_payload", p.maxPayload },
            { "client_ip", p.clientIp },
            { "client_id", p.clientId },
        };
        // Left out when it is off, like nats-server does.
        if (p.authRequired) {
            j["auth_required"] = true;
        }
    }
};

class Server {
    public:
    // Uses one thread per CPU when threads is 0.
    explicit Server (ConnectionLimits limits = {},
    size_t threads                           = 0,
    Credentials credentials                  = {});

    // Also takes a host name. Throws when the address can not be used. Port 0
    // picks a free port.
    void listen (const std::string& address, uint16_t port);
    uint16_t port () const;

    // Returns after stop (), SIGINT or SIGTERM, once all connections are closed.
    void run ();

    // Can be called from any thread.
    void stop ();

    private:
    // Comes first, because connections use it until they are destroyed.
    SubscriberManager _subscriberManager;
    TransportTcp _transport;
    asio::signal_set _signals;
};
} // namespace stanxx
