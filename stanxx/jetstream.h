#pragma once

#include "account.h"
#include "shard.h"
#include "stream.h"
#include <asio.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace stanxx {

struct JetStreamSettings {
    // Three quarters of the memory of this machine.
    static int64_t defaultMaxMemory ();

    // For the messages of all streams together.
    int64_t maxMemory = defaultMaxMemory ();
    // Nanoseconds. 0 means no limit.
    int64_t maxDuplicateWindow{};
    // Per stream, how much may wait to be stored. More is refused.
    size_t maxQueued = 128 * 1024 * 1024;
    // The same for the requests of an account.
    size_t maxQueuedRequests = 64 * 1024 * 1024;
    // Requests must not have unknown fields.
    bool strict = true;

    bool operator== (const JetStreamSettings&) const = default;
};

// A thread for streams. Runs `context`, and is the one that uses `shard`.
struct StorageThread {
    Shard& shard;
    asio::io_context& context;
};

// The streams of all accounts, and the requests that manage them. To the rest
// of the server these are subscribers like any other, on threads without
// connections.
class JetStream {
    public:
    // There must be at least one thread. Create and destroy this while they do
    // not run.
    JetStream (Accounts& accounts,
    const JetStreamSettings& settings,
    std::string serverName,
    std::span<const StorageThread> threads);
    ~JetStream ();

    // Lets the threads end. Can be called from any thread.
    void stop ();

    private:
    class Impl;
    std::unique_ptr<Impl> _impl;
};

} // namespace stanxx
