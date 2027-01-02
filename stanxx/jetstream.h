#pragma once

#include "account.h"
#include "shard.h"
#include "stream.h"
#include <asio.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace stanxx {

struct JetStreamSettings {
    // Three quarters of the memory of this machine.
    static int64_t defaultMaxMemory ();
    static constexpr std::chrono::minutes DEFAULT_SYNC_INTERVAL{ 2 };

    // For the messages of all streams together.
    int64_t maxMemory = defaultMaxMemory ();
    // The same in files. By default three quarters of the free space.
    std::optional<int64_t> maxStorage{};
    // Where the files are. Empty means a temporary directory.
    std::filesystem::path directory{};
    // How long a confirmed message can get lost when the power fails.
    std::chrono::nanoseconds syncInterval = DEFAULT_SYNC_INTERVAL;
    // Then none gets lost, but publishing is slower.
    bool syncAlways{};
    // Nanoseconds. 0 means no limit.
    int64_t maxDuplicateWindow{};
    // Per stream, how much may wait to be stored. More is refused.
    size_t maxQueued = 128 * 1024 * 1024;
    // The same for the requests of an account.
    size_t maxQueuedRequests = 64 * 1024 * 1024;
    // Of a message, also in a backup.
    size_t maxPayload = 1024 * 1024;
    // About how much a client can get with one request, unless it asks for a
    // limit itself. More would not fit into the queue of the client.
    size_t maxAnswer = 64 * 1024 * 1024;
    // How long a client can take for the next step of a backup.
    std::chrono::milliseconds maxPause = std::chrono::seconds (5);
    BatchLimits batches{};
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
    // not run. Loads the streams that are in files. Throws std::exception when
    // the directory can not be used.
    JetStream (Accounts& accounts,
    const JetStreamSettings& settings,
    std::string serverName,
    std::span<const StorageThread> threads);
    ~JetStream ();

    // Lets the threads end. Can be called from any thread.
    void stop ();

    // What to tell those who watch the server. Without any of it, only sums.
    struct Query {
        // Only this one. Empty for all.
        std::string account{};
        bool accounts{};
        bool streams{};
        bool consumers{};
        bool directConsumers{};
        bool config{};
        // Of the accounts.
        size_t offset{};
        size_t limit = 1024;
    };
    // Call `done` on one of the threads, or never when they end. Can be called
    // from any thread.
    void describe (Query query, std::function<void (nlohmann::json)> done);

    struct HealthQuery {
        // Empty for all. A stream needs an account, and a consumer a stream.
        std::string account{};
        std::string stream{};
        std::string consumer{};
    };
    struct Problem {
        int status;
        // What nats-server calls it.
        std::string type;
        std::string account{};
        std::string stream{};
        std::string consumer{};
        std::string text;
    };
    void findProblems (HealthQuery query, std::function<void (std::vector<Problem>)> done);

    private:
    class Impl;
    std::unique_ptr<Impl> _impl;
};

} // namespace stanxx
