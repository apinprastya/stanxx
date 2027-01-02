#include "pending_schedules.h"
#include <algorithm>
#include <ranges>

namespace stanxx {

void PendingSchedules::change (std::string_view subject, const std::optional<Entry>& entry) {
    auto it = _entries.find (subject);
    if (it != _entries.end ()) {
        _order.erase ({ it->second.time, it->second.sequence });
    }
    if (!entry) {
        if (it != _entries.end ()) {
            _entries.erase (it);
        }
        return;
    }
    if (it == _entries.end ()) {
        it = _entries.emplace (subject, *entry).first;
    }
    it->second = *entry;
    _order.emplace (std::pair (entry->time, entry->sequence), &*it);
}

void PendingSchedules::set (std::string_view subject, Entry entry) {
    if (_canTakeBack) {
        const Entry* before = find (subject);
        _changes.emplace_back (subject, before ? std::optional (*before) : std::nullopt);
    }
    change (subject, entry);
}

void PendingSchedules::remove (std::string_view subject) {
    const Entry* before = find (subject);
    if (!before) {
        return;
    }
    // Can be the name in the entry itself.
    const std::string name (subject);
    if (_canTakeBack) {
        _changes.emplace_back (name, *before);
    }
    change (name, std::nullopt);
}

const PendingSchedules::Entry* PendingSchedules::find (std::string_view subject) const {
    const auto it = _entries.find (subject);
    return it == _entries.end () ? nullptr : &it->second;
}

void PendingSchedules::takeBack () {
    for (const auto& [subject, before] : _changes | std::views::reverse) {
        change (subject, before);
    }
    _changes.clear ();
}

void PendingSchedules::trim (
const std::function<bool (std::string_view subject, uint64_t sequence)>& isThere) {
    if (_entries.size () < _trimAt) {
        return;
    }
    std::vector<std::string> gone;
    for (const auto& [subject, entry] : _entries) {
        if (!isThere (subject, entry.sequence)) {
            gone.push_back (subject);
        }
    }
    for (const auto& subject : gone) {
        remove (subject);
    }
    constexpr size_t FEW = 1024;
    _trimAt              = std::max (FEW, 2 * _entries.size ());
}

} // namespace stanxx
