#pragma once

#include "parser.h"
#include <cstdint>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>

namespace stanxx {

// A random public key for a server in the format of NATS ("N..."). Clients only
// use it to tell servers apart, so nobody has the private key.
std::string makeServerId ();

// What the server tells a client about itself and the connection.
struct Info {
    std::string id;
    std::string name;
    // The nats-server version whose features clients may expect. Some of them
    // do not even ask for a feature of a newer version.
    std::string version{ "2.14.0-dev" };
    int proto{ 1 };
    std::string host{ "0.0.0.0" };
    int port{};
    bool headers{ true };
    size_t maxPayload{ ParserLimits{}.maxPayload };
    std::string clientIp{};
    uint64_t clientId{};
    bool authRequired{};
    // Clients must use TLS, or may use it.
    bool tlsRequired{};
    bool tlsAvailable{};
    // They must also show a certificate.
    bool tlsVerify{};
    // What clients must sign when they log in with a key. Only in their first INFO.
    std::string nonce{};
    // Set in the INFO that follows the first PING of a client.
    bool connectInfo{};
    std::string account;
    // The level of the JetStream features. Nothing when it is off.
    std::optional<int> jetStreamLevel{};
    // The server is about to shut down: clients should move to another one.
    bool lameDuck{};

    friend void to_json (nlohmann::json& j, const Info& p) {
        j = nlohmann::json{
            { "server_id", p.id },
            { "server_name", p.name },
            { "version", p.version },
            { "proto", p.proto },
            // The Go version of nats-server. Some clients refuse an INFO without.
            { "go", "none, built with C++" },
            { "host", p.host },
            { "port", p.port },
            { "headers", p.headers },
            { "max_payload", p.maxPayload },
            { "client_ip", p.clientIp },
            { "client_id", p.clientId },
        };
        // Left out when they are off, like nats-server does.
        if (p.authRequired) {
            j["auth_required"] = true;
        }
        if (!p.nonce.empty ()) {
            j["nonce"] = p.nonce;
        }
        if (p.tlsRequired) {
            j["tls_required"] = true;
        }
        if (p.tlsAvailable) {
            j["tls_available"] = true;
        }
        if (p.tlsVerify) {
            j["tls_verify"] = true;
        }
        if (p.connectInfo) {
            j["connect_info"]   = true;
            j["remote_account"] = p.account;
        }
        if (p.jetStreamLevel) {
            j["jetstream"] = true;
            j["api_lvl"]   = *p.jetStreamLevel;
        }
        if (p.lameDuck) {
            j["ldm"] = true;
        }
    }
};

} // namespace stanxx
