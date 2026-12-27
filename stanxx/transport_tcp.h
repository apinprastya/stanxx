#pragma once

#include "client.h"
#include "message_sink.h"
#include "output.h"
#include "shard.h"
#include "tls.h"
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

namespace stanxx {

struct ConnectionLimits {
    // Further clients are turned away. 0 means no limit.
    size_t maxConnections = 64 * 1024;
    // Per client. 0 means no limit.
    size_t maxSubscriptions = 0;
    ParserLimits parser{};
    // A client that lets more unsent data than this pile up is disconnected.
    // Publishers are already slowed down from a quarter of it.
    size_t maxPending = 64 * 1024 * 1024;
    // How long a publisher waits, after each read, for a client that can not
    // keep up. Short, so that one stuck client does not hold up the others.
    std::chrono::milliseconds maxStall{ 10 };
    // How long closing a connection may take. That includes sending what is still
    // queued, and after an error, waiting for the client to close its side.
    std::chrono::milliseconds flushTimeout{ 2000 };
    // A client that stays silent for this many PINGs is disconnected.
    std::chrono::milliseconds pingInterval{ std::chrono::minutes (2) };
    int maxUnansweredPings = 2;
    // How long a client may take to log in.
    std::chrono::milliseconds loginTimeout{ 2000 };
    // Lame duck mode: how long to wait before closing the first client, and
    // until when, in total, all of them must be closed.
    std::chrono::milliseconds lameDuckGracePeriod{ std::chrono::seconds (10) };
    std::chrono::milliseconds lameDuckDuration{ std::chrono::minutes (2) };
};

struct Worker;

// One client socket. Must be owned by a shared_ptr: every pending operation
// holds a reference, so the connection lives until the last one has finished.
// Everything runs on the thread of its worker.
class Connection : public MessageSink, public std::enable_shared_from_this<Connection> {
    public:
    Connection (asio::ip::tcp::socket socket,
    Info info,
    Worker& worker,
    ConnectionLimits limits,
    const ClientSettings& settings,
    const TlsContext* tls);

    // Serves the client until it leaves, breaks the protocol or is closed.
    // Returns when the socket is closed.
    asio::awaitable<void> run ();
    // Sends the client away with an error instead. With `linger`, gives it time
    // to read that. Returns when the socket is closed.
    asio::awaitable<void> refuse (std::string error, bool linger);

    void announceLameDuck ();

    // Stops reading, sends what is queued and then closes the socket.
    void close ();
    bool isClosing () const {
        return _closing;
    }

    // The bytes must already be included in Output::pending.
    void queue (Buffer&& data) override;

    private:
    asio::ip::tcp::socket _socket;
    asio::steady_timer _flushTimer;
    asio::steady_timer _pingTimer;
    asio::steady_timer _loginTimer;
    // Never expires, but is cancelled when the socket is closed.
    asio::steady_timer _closed;
    Worker& _worker;
    ConnectionLimits _limits;
    // Null when nobody can use TLS.
    const TlsContext* _tlsContext;
    // Set once this client uses TLS.
    std::optional<TlsSession> _tls;
    bool _infoAfterTls{};
    std::shared_ptr<Output> _output;
    // Ends waiting for input, but nothing else.
    asio::cancellation_signal _stopReading;
    bool _failed{};
    // Empty once reading has ended, so that nothing is delivered any more.
    std::optional<Client> _client;
    std::vector<Buffer> _queued;
    // What the current write sends. With TLS, what is still to be encrypted
    // from _nextToEncrypt on, and the result.
    std::vector<Buffer> _writing;
    size_t _nextToEncrypt{};
    Buffer _encrypted;
    // How much of Output::pending the current write covers.
    size_t _inFlight{};
    bool _isWriting{};
    bool _closeWhenFlushed{};
    // The client may still be sending, and must get to read why it has to go.
    bool _linger{};
    // Other threads only look whether their work still makes sense.
    std::atomic<bool> _closing{};

    // Sends the INFO at the right time, and finds out whether to use TLS.
    asio::awaitable<void> chooseTls ();
    asio::awaitable<bool> hasInputWithin (std::chrono::milliseconds time);
    void startSession ();
    asio::awaitable<void> read ();
    // Both return false when the connection must be closed.
    bool handleInput (std::string_view data);
    bool handleEncrypted (std::string_view data);
    asio::awaitable<bool> checkPassword ();
    asio::awaitable<void> waitFor (std::shared_ptr<Output> congested);
    void startClosing ();
    asio::awaitable<void> finish ();
    void flushed ();
    void discardInput ();
    // Like close (), but makes sure that the client can read the error that it
    // was sent.
    void closeAfterError ();
    void schedulePing ();
    void limitLoginTime ();
    void limitHandshakeTime ();
    void write ();
    void encrypt ();
    void written (const asio::error_code& error);
    void closeSocket ();
};

// One thread with its connections. The order of the members matters:
// destroying the io_context destroys unfinished connections, which use the shard.
struct Worker {
    Worker (size_t index, size_t count, Accounts& accounts, size_t maxPending, Shard::Transfer transfer);

    // How many connections there are. Can be read from any thread.
    std::atomic<size_t> connectionCount{};
    Shard shard;
    // Shared by all connections, because each read is processed at once.
    std::vector<char> readBuffer;
    // The same for what TLS decrypts: one record at a time.
    std::vector<char> decryptBuffer;
    // For work that takes too long for this thread. Null when there is none.
    asio::thread_pool* helpers{};
    asio::io_context ioContext;
    asio::executor_work_guard<asio::io_context::executor_type> keepRunning;
    std::unordered_map<uint64_t, std::shared_ptr<Connection>> connections;
    // How many of the connections are only there to be refused.
    size_t refused{};
    bool lameDuck{};
    bool stopping{};
};

// Counts a connection for its worker as long as it exists.
struct CountConnection {
    void operator() (Worker* worker) const;
};
using ConnectionTicket = std::unique_ptr<Worker, CountConnection>;

class TransportTcp {
    public:
    // Uses one thread per CPU when threads is 0, and the server id as the name
    // when that is empty. `withStorage` adds threads for streams.
    TransportTcp (Accounts& accounts,
    ConnectionLimits limits,
    size_t threads,
    Credentials credentials               = {},
    std::string name                      = {},
    std::shared_ptr<const TlsContext> tls = {},
    bool withStorage                      = false);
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

    // Stops accepting, asks the clients to move to another server, and closes
    // them one after the other, so that they do not all arrive there at the
    // same moment. Calls `finished` at the end, which should call stop (). Call
    // it on context ().
    void startLameDuckMode (std::function<void ()> finished);

    const std::string& name () const {
        return _info.name;
    }
    // These have no connections.
    std::span<const std::unique_ptr<Worker>> storageWorkers () const {
        return std::span (_workers).subspan (_connectionWorkers);
    }

    // Belongs to the thread that calls run ().
    asio::io_context& context () {
        return _workers.front ()->ioContext;
    }

    private:
    ConnectionLimits _limits;
    // Comes before the workers, because their connections use it.
    const ClientSettings _settings;
    const std::shared_ptr<const TlsContext> _tls;
    // What all clients are told.
    Info _info;
    // How many workers have connections. They come first.
    const size_t _connectionWorkers;
    std::vector<std::unique_ptr<Worker>> _workers;
    // Checks encrypted passwords. Ends before the workers, which get the results.
    std::optional<asio::thread_pool> _helpers;
    asio::ip::tcp::acceptor _acceptor;
    asio::steady_timer _lameDuckTimer;
    bool _lameDuck{};
    bool _stopping{};
    uint16_t _port{};

    asio::awaitable<void> accept ();
    // Turns the client away when it has no ticket.
    asio::awaitable<void>
    serve (Worker& worker, ConnectionTicket ticket, asio::ip::tcp::socket socket, uint64_t id);
    asio::awaitable<void> closeSlowly (std::function<void ()> finished);
    size_t connectionCount () const;
};

} // namespace stanxx
