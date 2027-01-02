#pragma once

#include "timestamp.h"
#include "traffic.h"
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace stanxx {

// Why connections end. The texts are those of nats-server.
namespace close_cause {
inline constexpr const char* BY_CLIENT     = "Client Closed";
inline constexpr const char* LOGIN_TIMEOUT = "Authentication Timeout";
inline constexpr const char* LOGIN_FAILED  = "Authentication Failure";
inline constexpr const char* TLS_FAILED    = "TLS Handshake Failure";
inline constexpr const char* SLOW          = "Slow Consumer (Pending Bytes)";
inline constexpr const char* WRITE_ERROR   = "Write Error";
inline constexpr const char* READ_ERROR    = "Read Error";
inline constexpr const char* STALE         = "Stale Connection";
inline constexpr const char* PROTOCOL      = "Protocol Violation";
inline constexpr const char* SERVER_FULL   = "Maximum Connections Exceeded";
inline constexpr const char* ACCOUNT_FULL =
"Maximum Account Connections Exceeded";
inline constexpr const char* LARGE_PAYLOAD = "Maximum Message Payload Exceeded";
inline constexpr const char* LONG_CONTROL_LINE =
"Maximum Control Line Exceeded";
inline constexpr const char* NEEDS_HEADERS = "No Responders Requires Headers";
inline constexpr const char* SHUTDOWN      = "Server Shutdown";
inline constexpr const char* KICKED        = "Kicked";
} // namespace close_cause

struct SubscriptionInfo {
    std::string subject;
    std::string queue;
    std::string id;
    uint64_t messages{};
    // 0 means no limit.
    uint64_t maxMessages{};
};

// Everything that others may know about a client. A copy, so any thread can use it.
struct ConnectionInfo {
    uint64_t id{};
    std::string ip;
    uint16_t port{};
    bool isWebSocket{};
    Timestamp start{};
    Timestamp lastActivity{};
    // Nothing while it is open.
    std::optional<Timestamp> stop{};
    std::string reason{};
    std::optional<int64_t> roundTrip{};

    size_t pending{};
    Counts received{};
    Counts sent{};
    // How often it had to wait for a slow receiver.
    uint64_t stalls{};

    std::string name{};
    std::string language{};
    std::string version{};
    std::string user{};
    // The global one before the login.
    std::string account{};

    // Empty without TLS.
    std::string tlsVersion{};
    std::string tlsCipherSuite{};
    bool tlsFirst{};
    struct Certificate {
        std::string subject;
        // SHA-256, of the public key and of all.
        std::string keyHash;
        std::string hash;
    };
    std::vector<Certificate> certificates{};

    size_t subscriptionCount{};
    // Not always asked for.
    std::vector<SubscriptionInfo> subscriptions{};
};

// Hears about clients from the threads of their connections, so it must not do
// much there.
class ConnectionObserver {
    public:
    virtual ~ConnectionObserver () = default;
    // After each CONNECT that worked.
    virtual void loggedIn (ConnectionInfo info) = 0;
    // The account has more or fewer connections than before.
    virtual void accountChanged (const std::string& account, size_t connections) = 0;
    virtual void disconnected (ConnectionInfo info) = 0;
};

} // namespace stanxx
