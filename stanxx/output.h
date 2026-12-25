#pragma once

#include "buffer.h"
#include "message_sink.h"
#include <atomic>
#include <cstddef>
#include <vector>

namespace stanxx {

inline constexpr size_t CACHE_LINE = 64;

// The part of a client that other shards may use. It outlives the client while
// subscriptions or messages under way still refer to it.
struct Output {
    Output (size_t shard, size_t shardCount, MessageSink* sink)
    : shard (shard), sink (sink), slots (shardCount) {
    }

    // The shard that owns the client.
    const size_t shard;
    // Only for the owning shard. Null once the client is gone.
    MessageSink* sink;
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
    };
    std::vector<Slot> slots;
};

} // namespace stanxx
