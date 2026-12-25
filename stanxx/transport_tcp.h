#pragma once

#include "client.h"
#include "message_sink.h"
#include "output.h"
#include "shard.h"
#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace stanxx {

struct ConnectionLimits {
    // A client that lets more unsent data than this pile up is disconnected.
    // Publishers are already slowed down from a quarter of it.
    size_t maxPending = 64 * 1024 * 1024;
    // How long a publisher waits, after each read, for a client that can not
    // keep up. Short, so that one stuck client does not hold up the others.
    std::chrono::milliseconds maxStall{ 10 };
    // How long a closing connection may take to send what is still queued.
    std::chrono::milliseconds flushTimeout{ 2000 };
    // A client that stays silent for this many PINGs is disconnected.
    std::chrono::milliseconds pingInterval{ std::chrono::minutes (2) };
    int maxUnansweredPings = 2;
    // How long a client may take to log in.
    std::chrono::milliseconds loginTimeout{ 2000 };
};

struct Worker;

// One client socket. Must be owned by a shared_ptr: every pending operation
// holds a reference, so the connection lives until the last one has finished.
// Everything runs on the thread of its worker.
class Connection : public MessageSink, public std::enable_shared_from_this<Connection> {
    public:
    Connection (asio::ip::tcp::socket socket,
    uint64_t id,
    Worker& worker,
    ConnectionLimits limits,
    const Credentials& credentials);

    // Serves the client until it leaves, breaks the protocol or is closed.
    // Queued output may still be on its way when this returns.
    asio::awaitable<void> run (std::string greeting);

    // Stops reading, sends what is queued and then closes the socket.
    void close ();

    // The bytes must already be included in Output::pending.
    void queue (Buffer&& data) override;

    private:
    asio::ip::tcp::socket _socket;
    asio::steady_timer _flushTimer;
    asio::steady_timer _pingTimer;
    asio::steady_timer _loginTimer;
    Worker& _worker;
    ConnectionLimits _limits;
    std::shared_ptr<Output> _output;
    // Empty once reading has ended, so that nothing is delivered any more.
    std::optional<Client> _client;
    std::vector<Buffer> _queued;
    std::vector<Buffer> _writing;
    bool _closeWhenFlushed{};

    asio::awaitable<void> read ();
    asio::awaitable<void> waitFor (std::shared_ptr<Output> congested);
    void schedulePing ();
    void limitLoginTime ();
    void write ();
    void written (const asio::error_code& error);
    void closeSocket ();
};

// One thread with its connections. The order of the members matters:
// destroying the io_context destroys unfinished connections, which use the shard.
struct Worker {
    Worker (size_t index, size_t count, SubscriberManager& manager, size_t maxPending, Shard::Transfer transfer);

    Shard shard;
    // Shared by all connections, because each read is processed at once.
    std::vector<char> readBuffer;
    asio::io_context ioContext;
    asio::executor_work_guard<asio::io_context::executor_type> keepRunning;
    std::unordered_map<uint64_t, std::shared_ptr<Connection>> connections;
    bool stopping{};
};

class TransportTcp {
    public:
    // Uses one thread per CPU when threads is 0.
    TransportTcp (SubscriberManager& manager,
    ConnectionLimits limits,
    size_t threads,
    Credentials credentials = {});
    ~TransportTcp ();

    // Also takes a host name. Throws when the address can not be used. Port 0
    // picks a free port.
    void listen (const std::string& address, uint16_t port);
    uint16_t port () const {
        return _port;
    }

    // Uses the calling thread too. Returns after stop (), once all connections
    // are closed.
    void run ();

    // Stops accepting and closes all connections. Call it on context ().
    void stop ();

    // Belongs to the thread that calls run ().
    asio::io_context& context () {
        return _workers.front ()->ioContext;
    }

    private:
    ConnectionLimits _limits;
    // Comes before the workers, because their connections use it.
    const Credentials _credentials;
    std::vector<std::unique_ptr<Worker>> _workers;
    asio::ip::tcp::acceptor _acceptor;
    std::string _address;
    uint16_t _port{};

    asio::awaitable<void> accept ();
    asio::awaitable<void> serve (Worker& worker, asio::ip::tcp::socket socket, uint64_t id);
};

} // namespace stanxx
