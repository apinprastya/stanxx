#include "server.h"
#include "subscriber.h"
#include <csignal>

namespace stanxx {

Server::Server (ConnectionLimits limits)
: _subscribeManager (std::make_unique<SubscriberManager> ()),
  _signals (_ioContext), _transport (_ioContext, this, limits) {
}

Server::~Server () = default;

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
    _ioContext.run ();
}

void Server::stop () {
    asio::post (_ioContext, [this] {
        _signals.cancel ();
        _transport.stop ();
    });
}

} // namespace stanxx
