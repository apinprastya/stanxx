#include "transport_tcp.h"
#include <algorithm>
#include <fmt/format.h>
#include <span>
#include <spdlog/spdlog.h>
#include <thread>

namespace stanxx {

namespace {

// Per thread.
constexpr size_t MAX_LINGERING_REFUSALS = 64;

// Encrypted data is a copy, so there is only as much as one write can use.
constexpr size_t MAX_ENCRYPTED = 64 * 1024;
// Output that TLS makes on its own, which a client could ask for endlessly.
constexpr size_t MAX_TLS_REPLIES = 256 * 1024;
// Of a closed connection, so that the list of those stays small.
constexpr size_t MAX_KEPT_SUBSCRIPTIONS = 100;

} // namespace

Connection::Connection (asio::ip::tcp::socket socket, Info info, Worker& worker, const Entrance& entrance)
: _socket (std::move (socket)), _flushTimer (_socket.get_executor ()),
  _pingTimer (_socket.get_executor ()), _loginTimer (_socket.get_executor ()),
  _closed (_socket.get_executor (), std::chrono::steady_clock::time_point::max ()),
  _worker (worker), _limits (entrance.limits), _tlsContext (entrance.tls.get ()),
  _webSocketSettings (entrance.webSocket ? &*entrance.webSocket : nullptr),
  _observer (entrance.settings.observer),
  _output (std::make_shared<Output> (worker.shard.index (), worker.shard.count (), this)) {
    asio::error_code ignored;
    _remotePort       = _socket.remote_endpoint (ignored).port ();
    _output->clientId = info.clientId;
    _client.emplace (std::move (info), worker.shard, _output, entrance.settings);
    if (_webSocketSettings) {
        _upgrade.emplace (*_webSocketSettings);
    }
}

asio::awaitable<void> Connection::run () {
    const auto self = shared_from_this ();
    try {
        asio::error_code ignored;
        _socket.non_blocking (true, ignored);
        co_await chooseTls ();
        if (isHandshakeMissing ()) {
            limitHandshakeTime ();
        } else {
            startSession ();
        }
        co_await read ();
    } catch (const std::exception& e) {
        spdlog::error ("connection failed: {}", e.what ());
    }
    co_await finish ();
}

asio::awaitable<void> Connection::chooseTls () {
    const auto* settings = _tlsContext ? &_tlsContext->settings () : nullptr;
    // Everything else, also the INFO, comes after the request for WebSocket.
    if (_upgrade) {
        if (settings) {
            _tls.emplace (*_tlsContext);
        }
        co_return;
    }
    if (settings && settings->handshakeFirst) {
        _infoAfterTls = true;
        if (settings->fallbackDelay.count () > 0) {
            _infoAfterTls = co_await hasInputWithin (settings->fallbackDelay);
        }
    }
    if (_infoAfterTls) {
        _tls.emplace (*_tlsContext);
        co_return;
    }
    _client->sendInfo ();
    _worker.shard.flush ();
    if (!settings) {
        co_return;
    }
    if (settings->allowPlain) {
        // The first byte tells. A client that says nothing for so long does not
        // want TLS.
        char first = 0;
        asio::error_code error;
        if (!co_await hasInputWithin (settings->timeout) ||
        _socket.receive (asio::buffer (&first, 1), asio::socket_base::message_peek, error) != 1 ||
        first != TlsSession::FIRST_BYTE) {
            co_return;
        }
    }
    _tls.emplace (*_tlsContext);
}

// Also returns true when the client has left or the connection is closed,
// because reading tells that.
asio::awaitable<bool> Connection::hasInputWithin (std::chrono::milliseconds time) {
    const auto deadline = std::chrono::steady_clock::now () + time;
    while (std::chrono::steady_clock::now () < deadline) {
        _loginTimer.expires_at (deadline);
        _loginTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
            if (!error) {
                self->_stopReading.emit (asio::cancellation_type::all);
            }
        });
        const auto [error] = co_await _socket.async_wait (asio::socket_base::wait_read,
        asio::bind_cancellation_slot (
        _stopReading.slot (), asio::as_tuple (asio::use_awaitable)));
        _loginTimer.cancel ();
        // Waiting on a closed socket would end at once, again and again.
        if (!error || !_socket.is_open ()) {
            co_return true;
        }
    }
    co_return false;
}

void Connection::startSession () {
    schedulePing ();
    limitLoginTime ();
}

asio::awaitable<void> Connection::refuse (std::string error, bool linger) {
    const auto self = shared_from_this ();
    if (_upgrade) {
        // Nothing can be sent before the request.
        if (linger) {
            _refusal = std::move (error);
            co_await run ();
        } else {
            co_await finish ();
        }
        co_return;
    }
    if (!_tlsContext || !_tlsContext->settings ().handshakeFirst) {
        _client->sendInfo ();
    }
    _client->sendError (error);
    _linger = linger;
    setCause (close_cause::SERVER_FULL);
    co_await finish ();
}

asio::awaitable<void> Connection::finish () {
    startClosing ();
    _pingTimer.cancel ();
    _loginTimer.cancel ();
    if (_webSocket) {
        _webSocket->closeAfter (_client->closeReason ());
    }
    auto info = _worker.stopping ? std::nullopt : describe (MAX_KEPT_SUBSCRIPTIONS);
    // Tells how many others the account has left.
    _client->leave ();
    _client.reset ();
    if (info && _observer) {
        info->stop = currentTime ();
        _observer->disconnected (std::move (*info));
    }
    // Includes a final error message.
    _worker.shard.flush ();
    if (_webSocket) {
        queueRaw (_webSocket->takeClose ());
    }
    _output->closed   = true;
    _output->sink     = nullptr;
    _closeWhenFlushed = true;
    if (!_isWriting) {
        flushed ();
    }
    while (_socket.is_open ()) {
        co_await _closed.async_wait (asio::as_tuple (asio::use_awaitable));
    }
}

std::optional<ConnectionInfo> Connection::describe (size_t maxListed) const {
    if (!_client || _upgrade) {
        return std::nullopt;
    }
    ConnectionInfo result = _client->describe (maxListed);
    result.port           = _remotePort;
    result.lastActivity   = _lastActivity;
    result.reason         = _client->closeCause ();
    result.pending        = _output->pending;
    result.stalls         = _stalls;
    if (_tls) {
        _tls->describe (result);
        result.tlsFirst = _infoAfterTls;
    }
    return result;
}

void Connection::setCause (const char* cause) {
    if (_client && std::string_view (_client->closeCause ()) == close_cause::BY_CLIENT) {
        _client->setCloseCause (cause);
    }
}

// Every way to close a connection starts here. Whatever happens after this, the
// socket is closed in time.
void Connection::startClosing () {
    if (_closing) {
        return;
    }
    _closing = true;
    _flushTimer.expires_after (_limits.flushTimeout);
    _flushTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
        if (!error) {
            self->closeSocket ();
        }
    });
}

// Everything is sent, so the connection can be closed.
void Connection::flushed () {
    // This one more thing comes back here once it is sent.
    if (_tls && _tls->close ()) {
        write ();
        if (_isWriting) {
            return;
        }
    }
    if (!_linger || !_socket.is_open ()) {
        closeSocket ();
        return;
    }
    // Closing a socket that still gets data resets the connection, and that
    // makes the other side lose what it has not read yet. So first only tell
    // the client that nothing follows, and wait until it leaves.
    asio::error_code ignored;
    _socket.shutdown (asio::socket_base::shutdown_send, ignored);
    discardInput ();
}

void Connection::discardInput () {
    _socket.async_read_some (asio::buffer (_worker.readBuffer),
    [self = shared_from_this ()] (const asio::error_code& error, size_t) {
        if (error) {
            self->closeSocket ();
        } else {
            self->discardInput ();
        }
    });
}

void Connection::announceLameDuck () {
    if (_client) {
        _client->announceLameDuck ();
        _worker.shard.flush ();
    }
}

bool Connection::askToLeave () {
    const bool understood = _client && _client->askToLeave ();
    _worker.shard.flush ();
    return understood;
}

asio::awaitable<void> Connection::read () {
    asio::error_code error;
    auto& buffer = _worker.readBuffer;
    while (!_failed) {
        const size_t length = _socket.read_some (asio::buffer (buffer), error);
        if (error && error != asio::error::would_block) {
            if (error != asio::error::eof) {
                setCause (close_cause::READ_ERROR);
            }
            co_return;
        }
        if (!error) {
            _lastActivity = currentTime ();
            if (!handleInput ({ buffer.data (), length })) {
                _failed = true;
                break;
            }
            while (_client->slowCheck ()) {
                if (!co_await checkPassword ()) {
                    _failed = true;
                    break;
                }
            }
            if (_failed) {
                break;
            }
            _worker.shard.flush ();
            if (auto congested = _worker.shard.takeCongested ()) {
                _stalls++;
                _worker.stalls += 1;
                co_await waitFor (std::move (congested));
            }
            if (length == buffer.size ()) {
                // There is probably more, but the others get a turn first.
                co_await asio::post (_socket.get_executor (), asio::use_awaitable);
                continue;
            }
            // The connection may have failed while this waited.
            if (_failed) {
                break;
            }
        }
        co_await _socket.async_wait (asio::socket_base::wait_read,
        asio::bind_cancellation_slot (
        _stopReading.slot (), asio::as_tuple (asio::use_awaitable)));
    }
    _linger = true;
}

// Returns false when the connection must be closed.
asio::awaitable<bool> Connection::checkPassword () {
    _loginTimer.cancel ();
    // Others may be waiting for what is written so far.
    _worker.shard.flush ();
    const bool passed = co_await asio::co_spawn (
    *_worker.helpers,
    [self = shared_from_this (), &check = *_client->slowCheck ()] () -> asio::awaitable<bool> {
        co_return !self->_closing && check.passes ();
    },
    asio::use_awaitable);
    // Closing does not wait for an answer.
    co_return !_failed && !_closing && _client->finishLogin (passed);
}

bool Connection::handleInput (std::span<char> data) {
    return _tls ? handleEncrypted ({ data.data (), data.size () }) :
                  handleDecrypted (data);
}

bool Connection::handleDecrypted (std::span<char> data) {
    if (_upgrade) {
        return handleUpgrade ({ data.data (), data.size () });
    }
    if (!_webSocket) {
        return _client->read (data);
    }
    while (const auto content = _webSocket->next (data)) {
        if (content->empty ()) {
            queueRaw (_webSocket->takeReplies ());
            return true;
        }
        if (!_client->read (*content)) {
            return false;
        }
    }
    queueRaw (_webSocket->takeReplies ());
    if (!_webSocket->error ().empty ()) {
        spdlog::error ("WebSocket error: {}", _webSocket->error ());
    }
    return false;
}

bool Connection::handleUpgrade (std::string_view data) {
    const auto result = _upgrade->read (data);
    queueRaw (_upgrade->takeResponse ());
    if (result == WebSocketUpgrade::Result::Incomplete) {
        return true;
    }
    if (result == WebSocketUpgrade::Result::Refused) {
        spdlog::error ("WebSocket handshake error: {}", _upgrade->error ());
        return false;
    }
    _webSocket.emplace (_upgrade->isMasked (), _upgrade->isBrowser ());
    _client->setCookies (_upgrade->takeCookies ());
    _upgrade.reset ();
    _loginTimer.cancel ();
    _client->sendInfo ();
    if (!_refusal.empty ()) {
        _client->sendError (_refusal);
        _webSocket->closeAfter (_refusal);
        return false;
    }
    startSession ();
    return true;
}

bool Connection::handleEncrypted (std::string_view data) {
    _tls->receive (data);
    if (!_tls->isReady ()) {
        const bool valid = _tls->handshake ();
        if (_tls->isReady ()) {
            _client->setCertificate (_tls->certificateNames ());
            if (!_upgrade) {
                _loginTimer.cancel ();
                if (_infoAfterTls) {
                    _client->sendInfoAfterTls ();
                }
                startSession ();
            }
        }
        // The next step of the handshake, or why it failed.
        write ();
        if (!valid) {
            setCause (close_cause::TLS_FAILED);
            spdlog::error ("TLS handshake error: {}", _tls->error ());
        }
        if (!valid || !_tls->isReady ()) {
            return valid;
        }
    }
    auto& buffer = _worker.decryptBuffer;
    while (const auto size = _tls->read (buffer)) {
        if (*size == 0) {
            write ();
            return _tls->outputSize () < MAX_TLS_REPLIES;
        }
        if (!handleDecrypted ({ buffer.data (), *size })) {
            return false;
        }
    }
    if (!_tls->error ().empty ()) {
        // Tells the client why.
        write ();
        spdlog::error ("TLS error: {}", _tls->error ());
    }
    return false;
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
        if (error || !self->_client || self->_closing) {
            return;
        }
        const bool alive = self->_client->keepAlive (self->_limits.maxUnansweredPings);
        self->_worker.shard.flush ();
        if (alive) {
            self->schedulePing ();
        } else {
            self->_worker.staleConnections += 1;
            self->closeAfterError ();
        }
    });
}

bool Connection::isHandshakeMissing () const {
    return _upgrade || (_tls && !_tls->isReady ());
}

// For TLS and WebSocket together.
void Connection::limitHandshakeTime () {
    _loginTimer.expires_after (_webSocketSettings ? _webSocketSettings->handshakeTimeout :
                                                    _tlsContext->settings ().timeout);
    _loginTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
        if (!error && !self->_closing && self->isHandshakeMissing ()) {
            spdlog::error ("{} handshake timeout", self->_upgrade ? "WebSocket" : "TLS");
            self->setCause (close_cause::TLS_FAILED);
            self->closeAfterError ();
        }
    });
}

void Connection::limitLoginTime () {
    if (!_client->isLoginMissing ()) {
        return;
    }
    _loginTimer.expires_after (_limits.loginTimeout);
    _loginTimer.async_wait ([self = shared_from_this ()] (const asio::error_code& error) {
        if (error || !self->_client || self->_closing || !self->_client->isLoginMissing ()) {
            return;
        }
        self->_client->sendError ("Authentication Timeout");
        self->setCause (close_cause::LOGIN_TIMEOUT);
        if (self->_webSocket) {
            self->_webSocket->closeAfter ("Authentication Timeout");
        }
        self->_worker.shard.flush ();
        self->closeAfterError ();
    });
}

// Leaves the socket open for input: flushed () must see when the client leaves.
void Connection::closeAfterError () {
    startClosing ();
    _failed = true;
    _stopReading.emit (asio::cancellation_type::all);
}

void Connection::close () {
    close (1001, close_cause::SHUTDOWN);
}

void Connection::kick () {
    close (1011, close_cause::KICKED);
}

void Connection::close (uint16_t status, const char* cause) {
    setCause (cause);
    startClosing ();
    if (_webSocket) {
        _webSocket->close (status, cause);
    }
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
        _worker.slowConsumers += 1;
        if (_client && _client->account ()) {
            _client->account ()->slowConsumers++;
        }
        setCause (close_cause::SLOW);
        closeSocket ();
        return;
    }
    _lastActivity = currentTime ();
    if (_webSocket) {
        _output->pending += _webSocket->wrap (std::move (data), _queued);
    } else {
        _queued.push_back (std::move (data));
    }
    write ();
}

void Connection::queueRaw (Buffer&& data) {
    if (data.empty () || !_socket.is_open ()) {
        return;
    }
    _output->pending += data.size ();
    // A client can ask for endless answers without reading them.
    if (_output->pending > _limits.maxPending) {
        setCause (close_cause::SLOW);
        closeSocket ();
        return;
    }
    _queued.push_back (std::move (data));
    write ();
}

// Sends what is queued so far, unless a write is under way. Whatever is queued
// in the meantime goes out together in the next write.
void Connection::write () {
    if (_isWriting || !_socket.is_open ()) {
        return;
    }
    std::vector<asio::const_buffer> buffers;
    if (_tls) {
        encrypt ();
        if (_encrypted.empty ()) {
            return;
        }
        buffers.push_back (asio::buffer (_encrypted.data (), _encrypted.size ()));
    } else {
        if (_queued.empty ()) {
            return;
        }
        _writing.swap (_queued);
        buffers.reserve (_writing.size ());
        for (const auto& data : _writing) {
            buffers.push_back (asio::buffer (data.data (), data.size ()));
            _inFlight += data.size ();
        }
    }
    _isWriting = true;
    asio::async_write (_socket, std::move (buffers),
    [self = shared_from_this ()] (
    const asio::error_code& error, size_t) { self->written (error); });
}

// Fills _encrypted with the next part.
void Connection::encrypt () {
    // Before the handshake is complete, and after an error, TLS only sends
    // messages of its own.
    if (_tls->isOpen () && _writing.empty ()) {
        _writing.swap (_queued);
    }
    while (_tls->isOpen () && _nextToEncrypt < _writing.size () && _inFlight < MAX_ENCRYPTED) {
        const Buffer data = std::move (_writing[_nextToEncrypt++]);
        _inFlight += data.size ();
        _tls->write (data.view ());
    }
    if (_nextToEncrypt == _writing.size ()) {
        _writing.clear ();
        _nextToEncrypt = 0;
    }
    _encrypted = _tls->takeOutput ();
}

void Connection::written (const asio::error_code& error) {
    _isWriting = false;
    _output->pending -= std::exchange (_inFlight, 0);
    // Not what the client uses by now: the INFO goes out before TLS starts.
    if (_encrypted.empty ()) {
        _writing.clear ();
    }
    _encrypted = {};
    if (error) {
        setCause (close_cause::WRITE_ERROR);
        closeSocket ();
        return;
    }
    write ();
    if (!_isWriting && _closeWhenFlushed) {
        flushed ();
    }
}

// Pending operations end with an error, which also ends run ().
void Connection::closeSocket () {
    _output->closed = true;
    asio::error_code ignored;
    _socket.shutdown (asio::socket_base::shutdown_both, ignored);
    _socket.close (ignored);
    _flushTimer.cancel ();
    _closed.cancel ();
    _queued.clear ();
}

Worker::Worker (size_t index, size_t count, Accounts& accounts, size_t maxPending, Shard::Transfer transfer)
: shard (index, count, accounts, maxPending, std::move (transfer)),
  readBuffer (64 * 1024), decryptBuffer (16 * 1024),
  // The hint says that only one thread runs it.
  ioContext (1), keepRunning (ioContext.get_executor ()) {
}

void CountConnection::operator() (Worker* worker) const {
    worker->connectionCount--;
}

namespace {

std::vector<std::unique_ptr<Worker>> makeWorkers (std::vector<std::unique_ptr<Worker>>& workers,
Accounts& accounts,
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
        std::make_unique<Worker> (i, threads, accounts, limits.maxPending, transfer));
    }
    return result;
}

Entrance makeEntrance (ConnectionLimits limits, WebSocketSettings webSocket) {
    limits.pingInterval = webSocket.pingInterval.value_or (limits.pingInterval);
    limits.loginTimeout = webSocket.loginTimeout.value_or (limits.loginTimeout);
    return { limits,
        { webSocket.credentials, limits.parser, limits.maxSubscriptions, true },
        webSocket.tls, std::move (webSocket) };
}

} // namespace

TransportTcp::TransportTcp (Accounts& accounts,
ConnectionLimits limits,
size_t threads,
Credentials credentials,
std::string name,
std::shared_ptr<const TlsContext> tls,
bool withStorage,
std::optional<WebSocketSettings> webSocket)
: _plain{ limits, { std::move (credentials), limits.parser, limits.maxSubscriptions },
      std::move (tls) },
  _webSocket (webSocket ? std::optional (makeEntrance (limits, std::move (*webSocket))) :
                          std::nullopt),
  _connectionWorkers (
  threads > 0 ? threads : std::max (1u, std::thread::hardware_concurrency ())),
  _workers (makeWorkers (_workers,
  accounts,
  limits,
  // The last one is for the system.
  _connectionWorkers + (withStorage ? std::max<size_t> (1, _connectionWorkers / 4) : 0) + 1)),
  _acceptor (context ()), _webSocketAcceptor (context ()),
  _lameDuckTimer (context ()) {
    Info& info = _plain.info;
    if (withStorage) {
        info.jetStreamLevel = JETSTREAM_API_LEVEL;
    }
    info.id   = makeServerId ();
    info.name = name.empty () ? info.id : std::move (name);
    if (_webSocket) {
        _webSocket->info = info;
        // For nats-server, TLS is both here.
        _webSocket->info.tlsRequired = _webSocket->info.tlsAvailable =
        _webSocket->tls != nullptr;
    }
    if (_plain.tls) {
        info.tlsRequired  = !_plain.tls->settings ().allowPlain;
        info.tlsAvailable = _plain.tls->settings ().allowPlain;
    }
    bool hasEncrypted = false;
    for (Entrance* entrance : { &_plain, _webSocket ? &*_webSocket : nullptr }) {
        if (!entrance) {
            continue;
        }
        const auto& allowed = entrance->settings.credentials;
        hasEncrypted |= allowed.hasEncrypted ();
        entrance->info.tlsVerify = entrance->tls &&
        entrance->tls->settings ().clientCertificate ==
        TlsSettings::ClientCertificate::Required;
        // Finds a missing account now, and not when somebody logs in.
        for (const auto* users : { &allowed.users, &allowed.keyUsers }) {
            for (const auto& [name, user] : *users) {
                accounts.at (user.account);
            }
        }
    }
    if (hasEncrypted) {
        // Not on every CPU, so that many logins leave room for other clients.
        _helpers.emplace (std::max<size_t> (1, _connectionWorkers / 2));
        for (auto& worker : _workers) {
            worker->helpers = &*_helpers;
        }
    }
}

TransportTcp::~TransportTcp () = default;

void TransportTcp::listen (const std::string& address, uint16_t port) {
    listen (_acceptor, _plain, address, port);
    if (_webSocket) {
        const WebSocketSettings& settings = *_webSocket->webSocket;
        try {
            listen (_webSocketAcceptor, *_webSocket, settings.address, settings.port);
        } catch (const std::exception& e) {
            throw std::runtime_error (fmt::format (
            "websocket on {} port {}: {}", settings.address, settings.port, e.what ()));
        }
    }
}

void TransportTcp::listen (asio::ip::tcp::acceptor& acceptor,
Entrance& entrance,
const std::string& address,
uint16_t port) {
    asio::ip::tcp::resolver resolver (context ());
    const auto found = resolver.resolve (
    address, std::to_string (port), asio::ip::tcp::resolver::passive);
    acceptor = asio::ip::tcp::acceptor (context (), found.begin ()->endpoint ());
    entrance.info.host = address;
    entrance.info.port = acceptor.local_endpoint ().port ();
    asio::co_spawn (context (), accept (acceptor, entrance), asio::detached);
}

void TransportTcp::stopAccepting () {
    asio::error_code ignored;
    _acceptor.close (ignored);
    _webSocketAcceptor.close (ignored);
}

void TransportTcp::run () {
    std::vector<std::jthread> threads;
    for (size_t i = 1; i < _workers.size (); i++) {
        threads.emplace_back (
        [&worker = *_workers[i]] { worker.ioContext.run (); });
    }
    context ().run ();
}

size_t TransportTcp::connectionCount () const {
    size_t count = 0;
    for (const auto& worker : _workers) {
        count += worker->connectionCount;
    }
    return count;
}

void TransportTcp::setObserver (ConnectionObserver& observer) {
    _plain.settings.observer = &observer;
    if (_webSocket) {
        _webSocket->settings.observer = &observer;
    }
}

void TransportTcp::describeConnections (size_t maxListed,
std::function<void (std::vector<ConnectionInfo>)> done) {
    struct Collected {
        std::function<void (std::vector<ConnectionInfo>)> done;
        std::vector<ConnectionInfo> all;
        size_t missing;
    };
    const auto collected = std::make_shared<Collected> (
    std::move (done), std::vector<ConnectionInfo>{}, _connectionWorkers);
    for (const auto& worker : connectionWorkers ()) {
        asio::post (worker->ioContext, [this, &worker = *worker, maxListed, collected] {
            std::vector<ConnectionInfo> found;
            found.reserve (worker.connections.size ());
            for (const auto& [id, connection] : worker.connections) {
                if (auto info = connection->describe (maxListed)) {
                    found.push_back (std::move (*info));
                }
            }
            asio::post (systemWorker ().ioContext,
            [collected, found = std::move (found)] () mutable {
                std::ranges::move (found, std::back_inserter (collected->all));
                if (--collected->missing == 0) {
                    collected->done (std::move (collected->all));
                }
            });
        });
    }
}

void TransportTcp::withConnection (uint64_t id,
std::function<bool (Connection&)> work,
std::function<void (std::optional<bool>)> done) {
    struct Search {
        std::function<void (std::optional<bool>)> done;
        std::optional<bool> result;
        size_t missing;
    };
    const auto search =
    std::make_shared<Search> (std::move (done), std::nullopt, _connectionWorkers);
    for (const auto& worker : connectionWorkers ()) {
        asio::post (worker->ioContext, [this, &worker = *worker, id, work, search] {
            const auto it = worker.connections.find (id);
            const auto result =
            it == worker.connections.end () || it->second->isClosing () ?
            std::nullopt :
            std::optional (work (*it->second));
            asio::post (systemWorker ().ioContext, [search, result] {
                search->result = result ? result : search->result;
                if (--search->missing == 0) {
                    search->done (search->result);
                }
            });
        });
    }
}

void TransportTcp::startLameDuckMode (std::function<void ()> finished) {
    if (_lameDuck || _stopping) {
        return;
    }
    _lameDuck = true;
    stopAccepting ();
    for (auto& worker : _workers) {
        asio::post (worker->ioContext, [&worker = *worker] {
            worker.lameDuck = true;
            for (const auto& [id, connection] : worker.connections) {
                connection->announceLameDuck ();
            }
        });
    }
    asio::co_spawn (context (), closeSlowly (std::move (finished)), asio::detached);
}

asio::awaitable<void> TransportTcp::closeSlowly (std::function<void ()> finished) {
    // This starts a moment later, and stop () only cancels a running timer.
    if (_stopping) {
        co_return;
    }
    // Returns false when stop () was called in the meantime.
    const auto wait = [this] (std::chrono::nanoseconds time) -> asio::awaitable<bool> {
        _lameDuckTimer.expires_after (time);
        co_await _lameDuckTimer.async_wait (asio::as_tuple (asio::use_awaitable));
        co_return !_stopping;
    };
    const auto deadline = std::chrono::steady_clock::now () + _plain.limits.lameDuckDuration;
    size_t left = connectionCount ();
    if (left > 0) {
        if (!co_await wait (_plain.limits.lameDuckGracePeriod)) {
            co_return;
        }
        left = std::max<size_t> (1, connectionCount ());
        const auto interval =
        std::min<std::chrono::nanoseconds> (std::chrono::seconds (1),
        std::chrono::nanoseconds (_plain.limits.lameDuckDuration - _plain.limits.lameDuckGracePeriod) /
        left);
        size_t next = 0;
        while (connectionCount () > 0 && std::chrono::steady_clock::now () < deadline) {
            // Takes turns between the threads that still have connections.
            Worker& worker = *_workers[next++ % _connectionWorkers];
            if (worker.connectionCount == 0) {
                continue;
            }
            asio::post (worker.ioContext, [&worker] {
                for (const auto& [id, connection] : worker.connections) {
                    if (!connection->isClosing ()) {
                        connection->close ();
                        return;
                    }
                }
            });
            if (!co_await wait (interval)) {
                co_return;
            }
        }
    }
    finished ();
}

void TransportTcp::stop () {
    _stopping = true;
    _lameDuckTimer.cancel ();
    stopAccepting ();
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

asio::awaitable<void> TransportTcp::accept (asio::ip::tcp::acceptor& acceptor,
const Entrance& entrance) {
    const size_t limit = entrance.limits.maxConnections;
    while (acceptor.is_open ()) {
        // Spreads the connections evenly over the threads.
        Worker& worker       = *_workers[_nextWorker++ % _connectionWorkers];
        auto [error, socket] = co_await acceptor.async_accept (
        worker.ioContext, asio::as_tuple (asio::use_awaitable));
        if (!error) {
            _totalConnections++;
            ConnectionTicket ticket;
            // Connections are only added here and on this thread, so the limit
            // holds for both kinds together.
            if (limit == 0 || connectionCount () < limit) {
                worker.connectionCount++;
                ticket.reset (&worker);
            }
            asio::co_spawn (worker.ioContext,
            serve (worker, std::move (ticket), std::move (socket), ++_lastId, entrance),
            asio::detached);
        } else if (acceptor.is_open ()) {
            // For example out of file descriptors: wait instead of spinning.
            spdlog::error ("accept error: {}", error.message ());
            asio::steady_timer timer (context (), std::chrono::milliseconds (100));
            co_await timer.async_wait (asio::use_awaitable);
        }
    }
}

asio::awaitable<void> TransportTcp::serve (Worker& worker,
ConnectionTicket ticket,
asio::ip::tcp::socket socket,
uint64_t id,
const Entrance& entrance) {
    asio::error_code error;
    const auto remote = socket.remote_endpoint (error);
    if (error || worker.stopping) {
        co_return;
    }
    socket.set_option (asio::ip::tcp::no_delay (true), error);

    Info info     = entrance.info;
    info.clientId = id;
    info.clientIp = remote.address ().to_string ();
    // Accepted just before, so the announcement did not reach it.
    info.lameDuck = worker.lameDuck;

    const auto connection = std::make_shared<Connection> (
    std::move (socket), std::move (info), worker, entrance);
    worker.connections.emplace (id, connection);
    if (!ticket) {
        spdlog::error ("maximum connections exceeded");
        // These are not part of the limit, so there must be another one.
        const bool linger = worker.refused < MAX_LINGERING_REFUSALS;
        worker.refused++;
        co_await connection->refuse ("maximum connections exceeded", linger);
        worker.refused--;
    } else {
        co_await connection->run ();
    }
    worker.connections.erase (id);
}

} // namespace stanxx
