#include "unused_memory.h"
#include <gtest/gtest.h>
#include <memory>
#include <thread>
#include <vector>

using namespace stanxx;

namespace {

constexpr size_t MB = 1024 * 1024;

} // namespace

TEST (UnusedMemory, WaitsUntilALotStaysUnused) {
    UnusedMemory memory;
    EXPECT_FALSE (memory.check ({ 100 * MB, 10 * MB }));
    // Was needed again.
    EXPECT_FALSE (memory.check ({ 100 * MB, 90 * MB }));
    EXPECT_FALSE (memory.check ({ 100 * MB, 10 * MB }));
    EXPECT_TRUE (memory.check ({ 100 * MB, 10 * MB }));
}

TEST (UnusedMemory, IgnoresSmallParts) {
    UnusedMemory memory;
    for (int i = 0; i < 3; i++) {
        EXPECT_FALSE (memory.check ({ 40 * MB, 10 * MB }));
        EXPECT_FALSE (memory.check ({ 1100 * MB, 1000 * MB }));
        // Not possible, but the numbers are not from the same moment.
        EXPECT_FALSE (memory.check ({ 10 * MB, 20 * MB }));
    }
}

TEST (UnusedMemory, DoesNotTryTheSameAgain) {
    UnusedMemory memory;
    memory.check ({ 200 * MB, 10 * MB });
    EXPECT_TRUE (memory.check ({ 200 * MB, 10 * MB }));
    // Most of it can not be given back.
    memory.released ({ 150 * MB, 10 * MB });
    for (int i = 0; i < 3; i++) {
        EXPECT_FALSE (memory.check ({ 160 * MB, 10 * MB }));
    }
    EXPECT_FALSE (memory.check ({ 200 * MB, 10 * MB }));
    EXPECT_TRUE (memory.check ({ 200 * MB, 10 * MB }));
    memory.released ({ 150 * MB, 10 * MB });
    // By now, it was used.
    EXPECT_FALSE (memory.check ({ 150 * MB, 140 * MB }));
    EXPECT_FALSE (memory.check ({ 150 * MB, 10 * MB }));
    EXPECT_TRUE (memory.check ({ 150 * MB, 10 * MB }));
}

// The sanitizers have an allocator of their own.
#if defined(__GLIBC__) && !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
TEST (UnusedMemory, IsGivenBack) {
    const auto fill = [] {
        std::vector<std::unique_ptr<char[]>> blocks;
        for (size_t i = 0; i < 100 * MB / 1000; i++) {
            // Clears it, so that it is really there.
            blocks.push_back (std::make_unique<char[]> (1000));
        }
        return blocks;
    };
    auto blocks     = fill ();
    const auto last = std::make_unique<char[]> (1000);
    ASSERT_GT (readMemoryUsage ()->used, 90 * MB);
    ASSERT_GT (readMemoryUsage ()->resident, 90 * MB);
    blocks.clear ();
    ASSERT_LT (readMemoryUsage ()->used, 50 * MB);
    // The last one keeps the system from doing that on its own.
    ASSERT_GT (readMemoryUsage ()->resident, 90 * MB);
    const MemoryKeeper keeper (std::chrono::milliseconds (5));
    for (int i = 0; i < 1000 && readMemoryUsage ()->resident > 50 * MB; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    }
    EXPECT_LT (readMemoryUsage ()->resident, 50 * MB);
}
#endif

TEST (MemoryKeeper, EndsAtOnce) {
    const auto start = std::chrono::steady_clock::now ();
    {
        const MemoryKeeper keeper (std::chrono::hours (1));
        const MemoryKeeper busy (std::chrono::milliseconds (1));
        std::this_thread::sleep_for (std::chrono::milliseconds (30));
    }
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::seconds (30));
}
