#include "transport_tcp.h"
#include "server.h"
#include <nlohmann/json.hpp>
#include <span>
#include <spdlog/spdlog.h>

namespace stanxx {

Connection::Connection (asio::ip::tcp::socket socket,
uint64_t id,
SubscriberManagerHandler* handler,
ConnectionLimits limits)
: _socket (std::move (socket)), _flushTimer (_socket.get_executor ()),
  _pingTimer (_socket.get_executor ()), _limits (limits) {
    _client.emplace (std::to_string (id), 0, this, handler);
}

asio::awaitable<void> Connection::run () {
    const auto self = shared_from_this ();
    schedulePing ();
    try {
        co_await read ();
    } catch (const std::exception& e) {
        spdlog::error ("connection failed: {}", e.what ());
    }

    _pingTimer.cancel ();
    _client.reset ();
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
    std::vector<char> buffer (64 * 1024);
    while (true) {
        const auto [error, length] = co_await _socket.async_read_some (
        asio::buffer (buffer), asio::as_tuple (asio::use_awaitable));
        if (error || !_client->read (std::span<const char> (buffer.data (), length))) {
            co_return;
        }
    }
}

void Connection::schedulePing () {
    _pingTimer.expires_after (_limits.pingInterval);
    _pingTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
        // The timer can expire just before it is cancelled.
        if (error || !self->_client) {
            return;
        }
        if (self->_client->keepAlive (self->_limits.maxUnansweredPings)) {
            self->schedulePing ();
        } else {
            self->close ();
        }
    });
}

void Connection::close () {
    // Ends the pending read with "end of file". Cancelling the socket instead
    // would also cancel the write.
    asio::error_code ignored;
    _socket.shutdown (asio::socket_base::shutdown_receive, ignored);
}

void Connection::queue (std::vector<char>&& data) {
    if (!_socket.is_open ()) {
        return;
    }
    _pending += data.size ();
    if (_pending > _limits.maxPending) {
        spdlog::error (
        "slow consumer: {} bytes pending, closing the connection", _pending);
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
        buffers.push_back (asio::buffer (data));
    }
    asio::async_write (_socket, std::move (buffers),
    [self = shared_from_this ()] (
    const asio::error_code& error, size_t) { self->written (error); });
}

void Connection::written (const asio::error_code& error) {
    for (const auto& data : _writing) {
        _pending -= data.size ();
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
    asio::error_code ignored;
    _socket.shutdown (asio::socket_base::shutdown_both, ignored);
    _socket.close (ignored);
    _flushTimer.cancel ();
    _queued.clear ();
}

TransportTcp::TransportTcp (asio::io_context& ioContext,
SubscriberManagerHandler* handler,
ConnectionLimits limits)
: _ioContext (ioContext), _handler (handler), _limits (limits), _acceptor (ioContext) {
}

void TransportTcp::listen (const std::string& address, uint16_t port) {
    _acceptor =
    asio::ip::tcp::acceptor (_ioContext, { asio::ip::make_address (address), port });
    asio::co_spawn (_ioContext, accept (), asio::detached);
}

uint16_t TransportTcp::port () const {
    return _acceptor.local_endpoint ().port ();
}

void TransportTcp::stop () {
    asio::error_code ignored;
    _acceptor.close (ignored);
    for (const auto& [id, connection] : _connections) {
        connection->close ();
    }
}

asio::awaitable<void> TransportTcp::accept () {
    while (_acceptor.is_open ()) {
        auto [error, socket] =
        co_await _acceptor.async_accept (asio::as_tuple (asio::use_awaitable));
        if (!error) {
            asio::co_spawn (_ioContext, serve (std::move (socket)), asio::detached);
        } else if (_acceptor.is_open ()) {
            // For example out of file descriptors: wait instead of spinning.
            spdlog::error ("accept error: {}", error.message ());
            asio::steady_timer timer (_ioContext, std::chrono::milliseconds (100));
            co_await timer.async_wait (asio::use_awaitable);
        }
    }
}

asio::awaitable<void> TransportTcp::serve (asio::ip::tcp::socket socket) {
    asio::error_code error;
    const auto remote = socket.remote_endpoint (error);
    if (error || !_acceptor.is_open ()) {
        co_return;
    }
    socket.set_option (asio::ip::tcp::no_delay (true), error);

    const uint64_t id = ++_lastId;
    Info info;
    info.port     = port ();
    info.clientId = id;
    info.clientIp = remote.address ().to_string ();

    const auto connection =
    std::make_shared<Connection> (std::move (socket), id, _handler, _limits);
    _connections.emplace (id, connection);
    const std::string greeting = "INFO " + nlohmann::json (info).dump () + "\r\n";
    connection->queue (std::vector<char> (greeting.begin (), greeting.end ()));
    co_await connection->run ();
    _connections.erase (id);
}

} // namespace stanxx
