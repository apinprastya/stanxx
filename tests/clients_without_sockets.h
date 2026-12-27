#pragma once

#include "client.h"
#include "shard.h"
#include "subscriber.h"
#include <string>
#include <utility>

namespace stanxx {

// What the clients of one thread share.
struct Hub {
    Accounts accounts{};
    Shard shard{ 0, 1, accounts, SIZE_MAX, {} };
};

struct TestClient : public MessageSink {
    std::string received;
    size_t largestPart{};
    Hub& hub;
    std::shared_ptr<Output> output = std::make_shared<Output> (0, 1, this);
    ClientSettings settings;
    Client client;

    explicit TestClient (Hub& hub,
    const std::string& options = "{\"verbose\":false}",
    ClientSettings settings    = {})
    : hub (hub), settings (std::move (settings)),
      client (Info{}, hub.shard, output, this->settings) {
        if (!options.empty ()) {
            send ("CONNECT " + options + "\r\n");
        }
    }
    void queue (Buffer&& data) override {
        largestPart = std::max (largestPart, data.size ());
        received += data.view ();
    }
    bool send (std::string_view input) {
        const bool result = client.read (std::span (input.data (), input.size ()));
        hub.shard.flush ();
        return result;
    }
    std::string take () {
        hub.shard.flush ();
        return std::exchange (received, {});
    }
};

} // namespace stanxx
