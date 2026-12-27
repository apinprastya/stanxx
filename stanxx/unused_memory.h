#pragma once

#include <chrono>
#include <cstddef>
#include <optional>
#include <thread>

namespace stanxx {

// Decides when to give memory back to the system that is freed, but kept by the
// allocator for later. Doing that takes a moment, and needing it again as well.
// So it waits until a lot stays unused.
class UnusedMemory {
    public:
    struct Usage {
        // What the system counts for this program.
        size_t resident{};
        size_t used{};
    };

    // Less than this is not worth it.
    static constexpr size_t MIN_UNUSED = 32 * 1024 * 1024;

    // Call it from time to time. True when it is time to give memory back. Then
    // call released () afterwards.
    bool check (const Usage& usage);
    // What is left can not be given back, because it is in small pieces.
    void released (const Usage& usage);

    private:
    // At the last check, unless that was the first one or memory was given back.
    std::optional<size_t> _unused;
    size_t _rest{};
};

// Null when it is not known on this system.
std::optional<UnusedMemory::Usage> readMemoryUsage ();

// Gives back unused memory as long as it exists, on a thread of its own: this
// can take milliseconds.
class MemoryKeeper {
    public:
    explicit MemoryKeeper (std::chrono::milliseconds interval = std::chrono::seconds (10));

    private:
    std::jthread _thread;
};

} // namespace stanxx
