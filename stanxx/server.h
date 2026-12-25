#pragma once

#include "transport_tcp.h"

#include <asio.hpp>
#include <cstdint>
#include <memory>
#include <nlohmann/json.hpp>
#include <string>

namespace stanxx {

class SubscriberManager;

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
    }
};

class SubscriberManagerHandler {
    public:
    virtual ~SubscriberManagerHandler ()               = default;
    virtual SubscriberManager* getSubscriberManager () = 0;
};

class Server : public SubscriberManagerHandler {
    public:
    explicit Server (ConnectionLimits limits = {});
    ~Server () override;

    // Throws when the address can not be used. Port 0 picks a free port.
    void listen (const std::string& address, uint16_t port);
    uint16_t port () const;

    // Returns after stop (), SIGINT or SIGTERM, once all connections are closed.
    void run ();

    // Can be called from any thread.
    void stop ();

    inline SubscriberManager* getSubscriberManager () override {
        return _subscribeManager.get ();
    }

    private:
    // Connections use the manager until they are destroyed, and unfinished
    // ones are only destroyed along with the io_context. So it must come first.
    std::unique_ptr<SubscriberManager> _subscribeManager;
    asio::io_context _ioContext;
    asio::signal_set _signals;
    TransportTcp _transport;
};
} // namespace stanxx
