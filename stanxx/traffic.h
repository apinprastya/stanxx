#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace stanxx {

inline constexpr size_t CACHE_LINE = 64;

struct Counts {
    uint64_t messages{};
    // Without the command and the line ends, but with the headers.
    uint64_t bytes{};

    Counts& operator+= (const Counts& other) {
        messages += other.messages;
        bytes += other.bytes;
        return *this;
    }
};

// A number that one thread changes and all can read. That is as fast as a plain one.
class OwnCounter {
    public:
    void operator+= (uint64_t more) {
        set (*this + more);
    }
    void set (uint64_t value) {
        _value.store (value, std::memory_order_relaxed);
    }
    operator uint64_t () const {
        return _value.load (std::memory_order_relaxed);
    }

    private:
    std::atomic<uint64_t> _value{};
};

struct OwnCounts {
    OwnCounter messages;
    OwnCounter bytes;

    void operator+= (const Counts& more) {
        messages += more.messages;
        bytes += more.bytes;
    }
    operator Counts () const {
        return { messages, bytes };
    }
};

// What one thread counts for one account.
struct alignas (CACHE_LINE) ShardCounters {
    // From clients and to them.
    OwnCounts received;
    OwnCounts sent;
    // Of the cache with the routes: how often it did not know a subject, how
    // many it knows, and how many subscribers those have.
    OwnCounter lookups;
    OwnCounter cached;
    OwnCounter cachedReceivers;
    OwnCounter mostReceivers;
};

// The sum for an account or for all.
struct Traffic {
    Counts received;
    Counts sent;
    uint64_t lookups{};
    uint64_t cached{};
    uint64_t cachedReceivers{};
    uint64_t mostReceivers{};

    Traffic& operator+= (const Traffic& other) {
        received += other.received;
        sent += other.sent;
        lookups += other.lookups;
        cached += other.cached;
        cachedReceivers += other.cachedReceivers;
        mostReceivers = std::max (mostReceivers, other.mostReceivers);
        return *this;
    }
};

} // namespace stanxx
