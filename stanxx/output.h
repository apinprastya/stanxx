#pragma once

#include "buffer.h"
#include "message_sink.h"
#include "traffic.h"
#include <atomic>
#include <cstddef>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace stanxx {

struct Output;

// Finds out who has to handle a request. Used by all threads.
class RequestRouter {
    public:
    virtual ~RequestRouter () = default;
    struct Target {
        // Null when it is the receiver itself.
        std::shared_ptr<Output> output{};
        // Whether it has to know who sent the request. That takes time.
        bool needsSender = true;
    };
    // Nothing when nobody answers.
    virtual std::optional<Target> findTarget (std::string_view subject) const = 0;
};

struct InternalQueue {
    // From here on, only learns that there was a message.
    size_t maxSize;
    // Set when the messages are requests. Those also say who sent them.
    const RequestRouter* router{};
};

// The part of a client that other shards may use. It outlives the client while
// subscriptions or messages under way still refer to it.
struct Output {
    Output (size_t shard,
    size_t shardCount,
    MessageSink* sink,
    std::optional<InternalQueue> internal = {})
    : shard (shard), sink (sink), internal (internal), slots (shardCount) {
    }

    // The shard that owns the client.
    const size_t shard;
    // Only for the owning shard. Null once the client is gone.
    MessageSink* sink;
    // Only for parts of the server. They get each InternalMessage as it is, and
    // are never closed for being slow.
    const std::optional<InternalQueue> internal;
    // Of the client. 0 for parts of the server.
    uint64_t clientId{};
    // The client understands HMSG.
    std::atomic<bool> headers{};
    // New messages are pointless.
    std::atomic<bool> closed{};
    // Bytes handed over to the client that the socket has not taken yet.
    alignas (CACHE_LINE) std::atomic<size_t> pending{};

    // What each shard has collected for this client. A shard only touches its
    // own slot, so adding a message needs no synchronisation.
    struct alignas (CACHE_LINE) Slot {
        Buffer buffer;
        // The messages for clients in it.
        Counts counts;
    };
    std::vector<Slot> slots;
    // Only for the owning shard: what the client got, and where its account
    // counts that. Apart from what publishers read for every message.
    alignas (CACHE_LINE) Counts sent{};
    OwnCounts* accountSent{};
};

} // namespace stanxx
