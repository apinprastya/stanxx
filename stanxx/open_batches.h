#pragma once

#include "timestamp.h"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace stanxx {

struct BatchLimits {
    // How many can be open at the same time.
    size_t maxPerStream = 50;
    size_t maxTotal     = 1000;
    // The same for fast batches, which need much less memory.
    size_t maxFastPerStream = 1000;
    size_t maxFastTotal     = 50'000;
    // Of one batch.
    size_t maxMessages = 1000;
    // Nanoseconds from one message to the next.
    int64_t timeout = 10'000'000'000;

    bool operator== (const BatchLimits&) const = default;
};

// The same for all streams of the server, on any thread.
struct SharedBatches {
    BatchLimits limits{};
    // For all batches of one stream, in bytes.
    size_t maxSize = 128 * 1024 * 1024;
    std::atomic<size_t> open{};
    std::atomic<size_t> openFast{};
};

// The batches of one stream that wait for their last message. They are only in
// memory: a restart forgets them, and nobody was told that they are stored.
class OpenBatches {
    public:
    struct Message {
        std::string subject;
        std::string headers;
        std::string data;
    };
    // To tell others about.
    struct Abandoned {
        std::string id;
        const char* reason;
    };

    explicit OpenBatches (std::shared_ptr<SharedBatches> shared)
    : _shared (std::move (shared)) {
    }
    ~OpenBatches () {
        clear ();
    }
    OpenBatches (const OpenBatches&)            = delete;
    OpenBatches& operator= (const OpenBatches&) = delete;

    // For a message with `id` in its headers. Returns the whole batch when this
    // is its end. Throws JetStreamError, and then the batch is usually gone.
    std::optional<std::vector<Message>> add (std::string_view id,
    std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp now);
    // Nobody hears about these.
    void clear ();
    // Ends those without news for too long.
    void expire (Timestamp now);
    // When to call that, or INT64_MAX.
    Timestamp nextExpiry () const;

    std::vector<Abandoned> takeAbandoned () {
        return std::exchange (_abandoned, {});
    }

    private:
    struct Batch {
        std::vector<Message> messages{};
        size_t size{};
        // Of the last message.
        Timestamp time{};
    };
    using Batches = std::map<std::string, Batch, std::less<>>;

    std::shared_ptr<SharedBatches> _shared;
    Batches _batches;
    // Of all together.
    size_t _size{};
    std::vector<Abandoned> _abandoned;

    Batches::iterator open (std::string_view id);
    Batches::iterator close (Batches::iterator batch);
};

} // namespace stanxx
