#pragma once

#include "account.h"
#include "connection_info.h"
#include "jetstream.h"
#include "monitoring.h"
#include "transport_tcp.h"
#include <cstdint>
#include <functional>
#include <memory>

namespace stanxx {

// Everything for those who watch the server: the events and requests of the
// system account, what other accounts can ask about themselves, and the pages
// over HTTP. Runs on a thread of its own, so that it never holds up clients.
class System {
    public:
    // All must outlive this. JetStream can be null. Create and destroy this
    // while no thread runs.
    System (TransportTcp& transport, Accounts& accounts, JetStream* jetStream, MonitoringSettings settings);
    ~System ();

    // Throws when the address for HTTP can not be used.
    void listen ();
    // 0 without HTTP.
    uint16_t httpPort () const;

    // These can be called from any thread.
    void announceLameDuck ();
    // Tells everybody, and calls `done` on the same thread, before the
    // connections are closed. No events come after that.
    void announceShutdown (std::function<void ()> done);

    private:
    class Impl;
    std::unique_ptr<Impl> _impl;
};

} // namespace stanxx
