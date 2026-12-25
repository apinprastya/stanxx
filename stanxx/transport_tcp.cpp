#include "transport_tcp.h"
#include "server.h"
#include <algorithm>
#include <nlohmann/json.hpp>
#include <span>
#include <spdlog/spdlog.h>
#include <thread>

namespace stanxx {

Connection::Connection (asio::ip::tcp::socket socket,
uint64_t id,
Worker& worker,
ConnectionLimits limits,
const Credentials& credentials)
: _socket (std::move (socket)), _flushTimer (_socket.get_executor ()),
  _pingTimer (_socket.get_executor ()), _loginTimer (_socket.get_executor ()),
  _worker (worker), _limits (limits),
  _output (std::make_shared<Output> (worker.shard.index (), worker.shard.count (), this)) {
    _client.emplace (std::to_string (id), worker.shard, _output, &credentials);
}

asio::awaitable<void> Connection::run (std::string greeting) {
    const auto self = shared_from_this ();
    _worker.shard.write (_output, greeting);
    _worker.shard.flush ();
    schedulePing ();
    limitLoginTime ();
    try {
        co_await read ();
    } catch (const std::exception& e) {
        spdlog::error ("connection failed: {}", e.what ());
    }

    _pingTimer.cancel ();
    _loginTimer.cancel ();
    _client.reset ();
    // Includes a final error message.
    _worker.shard.flush ();
    _output->closed   = true;
    _output->sink     = nullptr;
    _closeWhenFlushed = true;
    if (_writing.empty ()) {
        closeSocket ();
        co_return;
    }
    _flushTimer.expires_after (_limits.flushTimeout);
    _flushTimer.async_wait ([self] (const asio::error_code& error) {
        if (!error) {
            self->closeSocket ();
        }
    });
}

asio::awaitable<void> Connection::read () {
    asio::error_code error;
    _socket.non_blocking (true, error);
    auto& buffer = _worker.readBuffer;
    while (true) {
        const size_t length = _socket.read_some (asio::buffer (buffer), error);
        if (error && error != asio::error::would_block) {
            co_return;
        }
        if (!error) {
            if (!_client->read (std::span<const char> (buffer.data (), length))) {
                co_return;
            }
            _worker.shard.flush ();
            if (auto congested = _worker.shard.takeCongested ()) {
                co_await waitFor (std::move (congested));
            }
            if (length == buffer.size ()) {
                // There is probably more, but the others get a turn first.
                co_await asio::post (_socket.get_executor (), asio::use_awaitable);
                continue;
            }
        }
        co_await _socket.async_wait (
        asio::socket_base::wait_read, asio::as_tuple (asio::use_awaitable));
    }
}

asio::awaitable<void> Connection::waitFor (std::shared_ptr<Output> congested) {
    asio::steady_timer timer (_socket.get_executor ());
    const auto deadline = std::chrono::steady_clock::now () + _limits.maxStall;
    while (_worker.shard.isCongested (*congested) &&
    std::chrono::steady_clock::now () < deadline) {
        timer.expires_after (std::chrono::microseconds (100));
        co_await timer.async_wait (asio::use_awaitable);
    }
}

void Connection::schedulePing () {
    _pingTimer.expires_after (_limits.pingInterval);
    _pingTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
        // The timer can expire just before it is cancelled.
        if (error || !self->_client) {
            return;
        }
        const bool alive = self->_client->keepAlive (self->_limits.maxUnansweredPings);
        self->_worker.shard.flush ();
        if (alive) {
            self->schedulePing ();
        } else {
            self->close ();
        }
    });
}

void Connection::limitLoginTime () {
    if (_client->isLoggedIn ()) {
        return;
    }
    _loginTimer.expires_after (_limits.loginTimeout);
    _loginTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
        if (error || !self->_client || self->_client->isLoggedIn ()) {
            return;
        }
        self->_client->sendError ("Authentication Timeout");
        self->_worker.shard.flush ();
        self->close ();
    });
}

void Connection::close () {
    // Ends the pending read with "end of file". Cancelling the socket instead
    // would also cancel the write.
    asio::error_code ignored;
    _socket.shutdown (asio::socket_base::shutdown_receive, ignored);
}

void Connection::queue (Buffer&& data) {
    if (!_socket.is_open ()) {
        return;
    }
    // A publisher can have given up on this client already.
    if (_output->closed || _output->pending > _limits.maxPending) {
        spdlog::error (
        "slow consumer: {} bytes pending, closing the connection",
        _output->pending.load ());
        closeSocket ();
        return;
    }
    _queued.push_back (std::move (data));
    if (_writing.empty ()) {
        write ();
    }
}

// Sends everything queued so far. Whatever is queued in the meantime goes out
// together in the next write.
void Connection::write () {
    _writing.swap (_queued);
    std::vector<asio::const_buffer> buffers;
    buffers.reserve (_writing.size ());
    for (const auto& data : _writing) {
        buffers.push_back (asio::buffer (data.data (), data.size ()));
    }
    asio::async_write (_socket, std::move (buffers),
    [self = shared_from_this ()] (
    const asio::error_code& error, size_t) { self->written (error); });
}

void Connection::written (const asio::error_code& error) {
    for (const auto& data : _writing) {
        _output->pending -= data.size ();
    }
    _writing.clear ();
    if (error) {
        closeSocket ();
    } else if (!_queued.empty ()) {
        write ();
    } else if (_closeWhenFlushed) {
        closeSocket ();
    }
}

// Pending operations end with an error, which also ends run ().
void Connection::closeSocket () {
    _output->closed = true;
    asio::error_code ignored;
    _socket.shutdown (asio::socket_base::shutdown_both, ignored);
    _socket.close (ignored);
    _flushTimer.cancel ();
    _queued.clear ();
}

Worker::Worker (size_t index, size_t count, SubscriberManager& manager, size_t maxPending, Shard::Transfer transfer)
: shard (index, count, manager, maxPending, std::move (transfer)),
  readBuffer (64 * 1024),
  // The hint says that only one thread runs it.
  ioContext (1), keepRunning (ioContext.get_executor ()) {
}

namespace {

std::vector<std::unique_ptr<Worker>> makeWorkers (std::vector<std::unique_ptr<Worker>>& workers,
SubscriberManager& manager,
const ConnectionLimits& limits,
size_t threads) {
    std::vector<std::unique_ptr<Worker>> result;
    const auto transfer = [&workers] (size_t target, std::vector<Delivery>&& deliveries) {
        asio::post (workers[target]->ioContext,
        [deliveries = std::move (deliveries)] () mutable {
            Shard::handOver (std::move (deliveries));
        });
    };
    for (size_t i = 0; i < threads; i++) {
        result.push_back (
        std::make_unique<Worker> (i, threads, manager, limits.maxPending, transfer));
    }
    return result;
}

} // namespace

TransportTcp::TransportTcp (SubscriberManager& manager,
ConnectionLimits limits,
size_t threads,
Credentials credentials)
: _limits (limits), _credentials (std::move (credentials)),
  _workers (makeWorkers (_workers,
  manager,
  limits,
  threads > 0 ? threads : std::max (1u, std::thread::hardware_concurrency ()))),
  _acceptor (context ()) {
}

TransportTcp::~TransportTcp () = default;

void TransportTcp::listen (const std::string& address, uint16_t port) {
    asio::ip::tcp::resolver resolver (context ());
    const auto found = resolver.resolve (
    address, std::to_string (port), asio::ip::tcp::resolver::passive);
    _acceptor = asio::ip::tcp::acceptor (context (), found.begin ()->endpoint ());
    _address = address;
    _port    = _acceptor.local_endpoint ().port ();
    asio::co_spawn (context (), accept (), asio::detached);
}

void TransportTcp::run () {
    std::vector<std::jthread> threads;
    for (size_t i = 1; i < _workers.size (); i++) {
        threads.emplace_back (
        [&worker = *_workers[i]] { worker.ioContext.run (); });
    }
    context ().run ();
}

void TransportTcp::stop () {
    asio::error_code ignored;
    _acceptor.close (ignored);
    for (auto& worker : _workers) {
        asio::post (worker->ioContext, [&worker = *worker] {
            worker.stopping = true;
            for (const auto& [id, connection] : worker.connections) {
                connection->close ();
            }
            worker.keepRunning.reset ();
        });
    }
}

asio::awaitable<void> TransportTcp::accept () {
    uint64_t lastId = 0;
    while (_acceptor.is_open ()) {
        // Spreads the connections evenly over the threads.
        Worker& worker       = *_workers[lastId % _workers.size ()];
        auto [error, socket] = co_await _acceptor.async_accept (
        worker.ioContext, asio::as_tuple (asio::use_awaitable));
        if (!error) {
            asio::co_spawn (worker.ioContext,
            serve (worker, std::move (socket), ++lastId), asio::detached);
        } else if (_acceptor.is_open ()) {
            // For example out of file descriptors: wait instead of spinning.
            spdlog::error ("accept error: {}", error.message ());
            asio::steady_timer timer (context (), std::chrono::milliseconds (100));
            co_await timer.async_wait (asio::use_awaitable);
        }
    }
}

asio::awaitable<void>
TransportTcp::serve (Worker& worker, asio::ip::tcp::socket socket, uint64_t id) {
    asio::error_code error;
    const auto remote = socket.remote_endpoint (error);
    if (error || worker.stopping) {
        co_return;
    }
    socket.set_option (asio::ip::tcp::no_delay (true), error);

    Info info;
    info.host         = _address;
    info.authRequired = _credentials.required ();
    info.port         = _port;
    info.clientId     = id;
    info.clientIp     = remote.address ().to_string ();

    const auto connection = std::make_shared<Connection> (
    std::move (socket), id, worker, _limits, _credentials);
    worker.connections.emplace (id, connection);
    co_await connection->run ("INFO " + nlohmann::json (info).dump () + "\r\n");
    worker.connections.erase (id);
}

} // namespace stanxx
