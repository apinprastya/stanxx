#pragma once

#include "subject.h"
#include "timestamp.h"
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace stanxx {

// When the schedules of one stream are due. Each subject has at most one. Those
// whose message is gone can still be here, so look for it first.
class PendingSchedules {
    public:
    struct Entry {
        // Of the message with the schedule.
        uint64_t sequence{};
        Timestamp time{};
        // It was sent before, so files must remember the time.
        bool wasSent{};

        bool operator== (const Entry&) const = default;
    };
    using Entries = std::unordered_map<std::string, Entry, SubjectHash, std::equal_to<>>;

    // With `canTakeBack`, remembers all changes until keep ().
    explicit PendingSchedules (bool canTakeBack) : _canTakeBack (canTakeBack) {
    }
    PendingSchedules (const PendingSchedules&)            = delete;
    PendingSchedules& operator= (const PendingSchedules&) = delete;

    bool empty () const {
        return _entries.empty ();
    }
    size_t size () const {
        return _entries.size ();
    }
    // Replaces the one of this subject.
    void set (std::string_view subject, Entry entry);
    void remove (std::string_view subject);
    const Entry* find (std::string_view subject) const;

    // The next one. Of those at the same time, the oldest message. Null when
    // there are none.
    const Entries::value_type* first () const {
        return _order.empty () ? nullptr : _order.begin ()->second;
    }

    // The subjects that have changed, with what was there before, or null.
    // Some can be there twice.
    using Changes = std::vector<std::pair<std::string, std::optional<Entry>>>;
    const Changes& changes () const {
        return _changes;
    }
    void keep () {
        _changes.clear ();
    }
    void takeBack ();

    // Forgets those without a message, but only when there can be many. So it
    // costs little to call this often.
    void trim (const std::function<bool (std::string_view subject, uint64_t sequence)>& isThere);

    private:
    const bool _canTakeBack;
    Entries _entries;
    std::map<std::pair<Timestamp, uint64_t>, const Entries::value_type*> _order;
    Changes _changes;
    size_t _trimAt = 1024;

    void change (std::string_view subject, const std::optional<Entry>& entry);
};

} // namespace stanxx
