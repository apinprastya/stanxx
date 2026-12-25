#pragma once

#include "client.h"
#include "message_sink.h"
#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace stanxx {

class SubscriberManagerHandler;

struct ConnectionLimits {
    // A client that lets more unsent data than this pile up is disconnected.
    size_t maxPending = 64 * 1024 * 1024;
    // How long a closing connection may take to send what is still queued.
    std::chrono::milliseconds flushTimeout{ 2000 };
    // A client that stays silent for this many PINGs is disconnected.
    std::chrono::milliseconds pingInterval{ std::chrono::minutes (2) };
    int maxUnansweredPings = 2;
};

// One client socket. Must be owned by a shared_ptr: every pending operation
// holds a reference, so the connection lives until the last one has finished.
class Connection : public MessageSink, public std::enable_shared_from_this<Connection> {
    public:
    Connection (asio::ip::tcp::socket socket,
    uint64_t id,
    SubscriberManagerHandler* handler,
    ConnectionLimits limits);

    // Serves the client until it leaves, breaks the protocol or is closed.
    // Queued output may still be on its way when this returns.
    asio::awaitable<void> run ();

    // Stops reading, sends what is queued and then closes the socket.
    void close ();

    void queue (std::vector<char>&& data) override;

    private:
    asio::ip::tcp::socket _socket;
    asio::steady_timer _flushTimer;
    asio::steady_timer _pingTimer;
    ConnectionLimits _limits;
    // Empty once reading has ended, so that nothing is delivered any more.
    std::optional<Client> _client;
    std::vector<std::vector<char>> _queued;
    std::vector<std::vector<char>> _writing;
    // Bytes in _queued and _writing.
    size_t _pending{};
    bool _closeWhenFlushed{};

    asio::awaitable<void> read ();
    void schedulePing ();
    void write ();
    void written (const asio::error_code& error);
    void closeSocket ();
};

class TransportTcp {
    public:
    TransportTcp (asio::io_context& ioContext, SubscriberManagerHandler* handler, ConnectionLimits limits);

    // Throws when the address can not be used. Port 0 picks a free port.
    void listen (const std::string& address, uint16_t port);
    uint16_t port () const;

    // Stops accepting and closes all connections.
    void stop ();

    private:
    asio::io_context& _ioContext;
    SubscriberManagerHandler* _handler;
    ConnectionLimits _limits;
    asio::ip::tcp::acceptor _acceptor;
    uint64_t _lastId{};
    std::unordered_map<uint64_t, std::shared_ptr<Connection>> _connections;

    asio::awaitable<void> accept ();
    asio::awaitable<void> serve (asio::ip::tcp::socket socket);
};

} // namespace stanxx
