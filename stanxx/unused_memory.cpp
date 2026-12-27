#include "unused_memory.h"
#include <algorithm>
#include <condition_variable>
#include <fstream>
#include <mutex>
#include <spdlog/spdlog.h>
#include <unistd.h>
#include <utility>
#ifdef __GLIBC__
#include <malloc.h>
#endif

namespace stanxx {

bool UnusedMemory::check (const Usage& usage) {
    const size_t now = usage.resident - std::min (usage.used, usage.resident);
    // What is only free for a moment is not worth it.
    const size_t unused = std::min (now, std::exchange (_unused, now).value_or (0));
    _rest = std::min (_rest, now);
    return unused - std::min (_rest, unused) > std::max (MIN_UNUSED, usage.used / 8);
}

void UnusedMemory::released (const Usage& usage) {
    _rest = usage.resident - std::min (usage.used, usage.resident);
    _unused.reset ();
}

std::optional<UnusedMemory::Usage> readMemoryUsage () {
#ifdef __GLIBC__
    std::ifstream file ("/proc/self/statm");
    size_t all = 0, resident = 0;
    if (file >> all >> resident) {
        const auto memory = ::mallinfo2 ();
        return UnusedMemory::Usage{ resident * static_cast<size_t> (::sysconf (_SC_PAGESIZE)),
            memory.uordblks + memory.hblkhd };
    }
#endif
    return std::nullopt;
}

MemoryKeeper::MemoryKeeper (std::chrono::milliseconds interval)
: _thread ([interval] (std::stop_token stop) {
      using Clock = std::chrono::steady_clock;
      UnusedMemory unused;
      std::mutex mutex;
      std::condition_variable_any condition;
      std::unique_lock lock (mutex);
      Clock::duration pause = interval;
      while (true) {
          condition.wait_for (lock, stop, pause, [] { return false; });
          const auto start = Clock::now ();
          const auto usage = readMemoryUsage ();
          if (stop.stop_requested () || !usage) {
              return;
          }
#ifdef __GLIBC__
          if (unused.check (*usage)) {
              ::malloc_trim (0);
              const auto after = readMemoryUsage ().value_or (*usage);
              unused.released (after);
              spdlog::debug ("Gave back {} MB of unused memory",
              (usage->resident - std::min (usage->resident, after.resident)) >> 20);
          }
#endif
          // A thread may have to wait for memory meanwhile. That is usually far below a
          // millisecond, but 0.1 seconds with very many small free pieces.
          pause = std::max<Clock::duration> (interval, (Clock::now () - start) * 3000);
      }
  }) {
}

} // namespace stanxx
