#include "server.h"
#include <csignal>

namespace stanxx {

Server::Server (ConnectionLimits limits, size_t threads, Credentials credentials)
: _transport (_subscriberManager, limits, threads, std::move (credentials)),
  _signals (_transport.context ()) {
}

void Server::listen (const std::string& address, uint16_t port) {
    _transport.listen (address, port);
}

uint16_t Server::port () const {
    return _transport.port ();
}

void Server::run () {
    _signals.add (SIGINT);
    _signals.add (SIGTERM);
    _signals.async_wait ([this] (const asio::error_code& error, int) {
        if (!error) {
            stop ();
        }
    });
    _transport.run ();
}

void Server::stop () {
    asio::post (_transport.context (), [this] {
        _signals.cancel ();
        _transport.stop ();
    });
}

} // namespace stanxx
