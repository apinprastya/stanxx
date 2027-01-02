#include "server.h"
#include <csignal>
#include <spdlog/spdlog.h>

namespace stanxx {

Server::Server (ConnectionLimits limits,
size_t threads,
Credentials credentials,
std::string name,
std::shared_ptr<const TlsContext> tls,
std::vector<AccountSettings> accounts,
std::optional<JetStreamSettings> jetStream,
std::optional<WebSocketSettings> webSocket,
MonitoringSettings monitoring)
: _accounts (std::move (accounts), monitoring.systemAccount),
  _transport (_accounts,
  limits,
  threads,
  std::move (credentials),
  std::move (name),
  std::move (tls),
  jetStream.has_value (),
  std::move (webSocket)),
  _signals (_transport.context (), SIGINT, SIGTERM, SIGUSR2) {
    if (jetStream) {
        jetStream->maxPayload = limits.parser.maxPayload;
        jetStream->maxAnswer  = limits.maxPending;
        std::vector<StorageThread> threads;
        for (const auto& worker : _transport.storageWorkers ()) {
            threads.push_back ({ worker->shard, worker->ioContext });
        }
        _jetStream.emplace (_accounts, *jetStream, _transport.name (), threads);
    }
    _system.emplace (_transport, _accounts, _jetStream ? &*_jetStream : nullptr,
    std::move (monitoring));
    // Would end the program otherwise. nats-server uses them to read its
    // configuration again and to reopen the log file.
    _signals.add (SIGHUP);
    _signals.add (SIGUSR1);
}

void Server::listen (const std::string& address, uint16_t port) {
    _transport.listen (address, port);
    _system->listen ();
}

uint16_t Server::port () const {
    return _transport.port ();
}

uint16_t Server::httpPort () const {
    return _system->httpPort ();
}

uint16_t Server::webSocketPort () const {
    return _transport.webSocketPort ();
}

void Server::run () {
    waitForSignal ();
    _transport.run ();
}

void Server::waitForSignal () {
    _signals.async_wait ([this] (const asio::error_code& error, int signal) {
        if (error) {
            return;
        }
        if (signal == SIGINT || signal == SIGTERM) {
            stop ();
            return;
        }
        if (signal == SIGUSR2) {
            spdlog::info (
            "Entering lame duck mode, stop accepting new clients");
            startLameDuckMode ();
        } else {
            spdlog::warn ("Reloading is not supported yet, signal ignored");
        }
        waitForSignal ();
    });
}

void Server::startLameDuckMode () {
    asio::post (_transport.context (), [this] {
        _system->announceLameDuck ();
        _transport.startLameDuckMode ([this] { stop (); });
    });
}

void Server::stop () {
    asio::post (_transport.context (), [this] {
        if (std::exchange (_isStopping, true)) {
            return;
        }
        _signals.cancel ();
        // Those who watch the server must hear of it before they are closed.
        _system->announceShutdown ([this] {
            asio::post (_transport.context (), [this] {
                if (_jetStream) {
                    _jetStream->stop ();
                }
                _transport.stop ();
            });
        });
    });
}

} // namespace stanxx
