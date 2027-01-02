#pragma once

#include "timestamp.h"
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

namespace stanxx {

inline constexpr const char* SCHEDULE      = "Nats-Schedule";
inline constexpr const char* SCHEDULE_NEXT = "Nats-Schedule-Next";
inline constexpr const char* SCHEDULER     = "Nats-Scheduler";

// When a stream should send a message: once, at intervals, or at the times of a
// cron pattern with seconds.
class Schedule {
    public:
    // Null when the headers have none. Throws JetStreamError.
    static std::optional<Schedule> read (std::string_view headers);

    bool repeats () const {
        return !std::holds_alternative<Once> (_pattern);
    }
    // The time after this one. When that is over as well, all until `now` are
    // left out. Null when there is none within about five years.
    std::optional<Timestamp> next (Timestamp time, Timestamp now) const;
    // In the time zone of the schedule.
    std::string format (Timestamp time) const;

    private:
    struct Once {
        Timestamp time;
    };
    struct Every {
        int64_t interval;
    };
    // A bit for each possible value, and the highest one for a star.
    struct Cron {
        uint64_t seconds{};
        uint64_t minutes{};
        uint64_t hours{};
        uint64_t days{};
        uint64_t months{};
        uint64_t weekdays{};
        // Null for UTC.
        const std::chrono::time_zone* zone{};
    };
    std::variant<Once, Every, Cron> _pattern;

    template <typename Pattern>
    explicit Schedule (Pattern pattern) : _pattern (std::move (pattern)) {
    }
    static std::optional<Cron> parseCron (std::string_view text);
    static std::optional<Timestamp> next (const Cron& cron, Timestamp time);
};

} // namespace stanxx
