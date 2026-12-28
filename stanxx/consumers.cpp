#include "consumers.h"
#include "stream.h"
#include <algorithm>

namespace stanxx {

Consumers::Consumers (Stream& stream, ConsumerOutput& output)
: _stream (stream), _output (output) {
    _stream.setObserver (this);
}

Consumers::~Consumers () {
    _stream.setObserver (nullptr);
}

Consumers::Entry* Consumers::entryOf (std::string_view name) const {
    const auto it = _all.find (name);
    return it == _all.end () ? nullptr : it->second.get ();
}

const Consumer* Consumers::find (std::string_view name) const {
    const Entry* entry = entryOf (name);
    return entry ? &entry->consumer : nullptr;
}

std::vector<std::string> Consumers::names () const {
    std::vector<std::string> result;
    result.reserve (_all.size ());
    for (const auto& [name, entry] : _all) {
        result.push_back (name);
    }
    return result;
}

void Consumers::addFilter (Entry& entry) {
    for (const auto& subject : entry.consumer.filter ().subjects ()) {
        _filtered.insert (subject, &entry);
        _filterCount++;
    }
    entry.seen        = _stored;
    entry.seenRemoved = _removedBefore + _removed.size ();
}

void Consumers::removeFilter (Entry& entry) {
    for (const auto& subject : entry.consumer.filter ().subjects ()) {
        _filtered.remove (subject, &entry);
        _filterCount--;
    }
}

Consumer& Consumers::add (const std::string& name, ConsumerConfig config, Timestamp now) {
    auto& entry = *_all
                   .emplace (name,
                   std::unique_ptr<Entry> (new Entry{ Consumer (_stream.config (),
                   name, std::move (config), _stream.messages (), _output, now) }))
                   .first->second;
    addFilter (entry);
    updateWake (entry);
    _changes.push_back (name);
    _stream.consumerCount = _all.size ();
    return entry.consumer;
}

void Consumers::configure (const std::string& name, ConsumerConfig config, Timestamp now) {
    Entry& entry = *entryOf (name);
    update (entry);
    removeFilter (entry);
    entry.consumer.configure (std::move (config), now);
    addFilter (entry);
    makeReady (entry);
    updateWake (entry);
}

void Consumers::close (Entry& entry) {
    entry.consumer.sendActionEvent ("DELETED", "delete");
    entry.consumer.close ("409 Consumer Deleted");
}

bool Consumers::remove (std::string_view name) {
    const auto it = _all.find (name);
    if (it == _all.end ()) {
        return false;
    }
    Entry& entry = *it->second;
    close (entry);
    removeFilter (entry);
    _wakes.erase ({ entry.wakeAt, &entry });
    std::erase (_ready, &entry);
    _changes.push_back (it->first);
    _all.erase (it);
    _stream.consumerCount = _all.size ();
    return true;
}

void Consumers::removeAll () {
    for (const auto& [name, entry] : _all) {
        close (*entry);
    }
    _wakes.clear ();
    _ready.clear ();
    _filtered    = {};
    _filterCount = 0;
    _all.clear ();
    _stream.consumerCount = 0;
}

nlohmann::json Consumers::info (std::string_view name, bool serverMetadata, Timestamp now) {
    Entry& entry = *entryOf (name);
    update (entry);
    return entry.consumer.info (serverMetadata, now);
}

void Consumers::makeReady (Entry& entry) {
    if (!entry.isReady) {
        entry.isReady = true;
        _ready.push_back (&entry);
    }
}

void Consumers::update (Entry& entry) {
    const bool hasFilter = !entry.consumer.filter ().subjects ().empty ();
    if (!hasFilter) {
        entry.consumer.addStored (_stored - std::exchange (entry.seen, _stored), _lastSequence);
    }
    const uint64_t total = _removedBefore + _removed.size ();
    if (entry.seenRemoved == total) {
        return;
    }
    const auto removed =
    std::span (std::as_const (_removed)).subspan (entry.seenRemoved - _removedBefore);
    entry.seenRemoved = total;
    if (!hasFilter) {
        entry.consumer.countRemoved (removed, _isRemovedSorted);
    }
    if (entry.consumer.noteRemoved (removed, _isRemovedSorted)) {
        makeReady (entry);
    }
}

void Consumers::updateRemoved () {
    if (_removed.empty ()) {
        return;
    }
    for (const auto& [name, entry] : _all) {
        update (*entry);
    }
    _removedBefore += _removed.size ();
    _removed.clear ();
    _isRemovedSorted = true;
}

void Consumers::updateWake (Entry& entry) {
    // One that is too early does no harm, so this changes little.
    const Timestamp next = entry.consumer.nextWake ();
    if (next < entry.wakeAt) {
        _wakes.erase ({ entry.wakeAt, &entry });
        entry.wakeAt = next;
        _wakes.emplace (next, &entry);
    }
}

void Consumers::pull (std::string_view name,
std::string_view reply,
std::string_view request,
Timestamp now) {
    if (Entry* entry = entryOf (name)) {
        update (*entry);
        entry->consumer.pull (reply, request, now);
        makeReady (*entry);
    }
}

void Consumers::acknowledge (std::string_view name,
std::string_view subject,
std::string_view reply,
std::string_view content,
Timestamp now) {
    if (Entry* entry = entryOf (name)) {
        update (*entry);
        entry->consumer.acknowledge (subject, reply, content, now);
        makeReady (*entry);
    }
}

std::vector<std::string> Consumers::wake (Timestamp now) {
    std::vector<Entry*> due;
    while (!_wakes.empty () && _wakes.begin ()->first <= now) {
        due.push_back (_wakes.begin ()->second);
        due.back ()->wakeAt = INT64_MAX;
        _wakes.erase (_wakes.begin ());
    }
    std::vector<std::string> inactive;
    for (Entry* entry : due) {
        update (*entry);
        entry->consumer.wake (now);
        if (entry->consumer.isInactive ()) {
            inactive.push_back (entry->consumer.name ());
        }
        makeReady (*entry);
        updateWake (*entry);
    }
    return inactive;
}

bool Consumers::run (Timestamp now) {
    updateRemoved ();
    if (_announced != _stored) {
        _announced = _stored;
        for (const auto& [name, entry] : _all) {
            if (entry->consumer.filter ().subjects ().empty () &&
            entry->consumer.hasRequests ()) {
                makeReady (*entry);
            }
        }
    }
    // For all together, and for each until the next one gets its turn.
    constexpr Consumer::Budget ALL{ 8192, 1024 * 1024 }, ONE{ 128, 256 * 1024 };
    Consumer::Budget left = ALL;
    // Even those that send nothing need some time.
    for (size_t turns = 0; !_ready.empty () && !left.isUsedUp () && turns < 1024; turns++) {
        Entry& entry = *_ready.front ();
        _ready.pop_front ();
        entry.isReady = false;
        update (entry);
        Consumer::Budget turn = ONE;
        const bool hasMore    = entry.consumer.deliver (turn, now);
        left.messages -= std::min (left.messages, ONE.messages - turn.messages);
        left.bytes -= std::min (left.bytes, ONE.bytes - turn.bytes);
        if (hasMore) {
            makeReady (entry);
        }
        updateWake (entry);
    }
    return !_ready.empty ();
}

void Consumers::stored (uint64_t sequence, std::string_view subject) {
    _stored++;
    _lastSequence = sequence;
    if (_filterCount == 0) {
        return;
    }
    _filtered.matchTokens (splitTokens (subject), [this, sequence] (Entry* entry) {
        // Filters of one consumer can overlap, but the message counts once.
        if (entry->seen != _stored) {
            entry->seen = _stored;
            entry->consumer.addStored (1, sequence);
            if (entry->consumer.hasRequests ()) {
                makeReady (*entry);
            }
        }
    });
}

void Consumers::removed (uint64_t sequence, std::string_view subject) {
    if (_all.empty ()) {
        return;
    }
    // Millions can end at the same time.
    if (_removed.size () >= MAX_REMOVED) {
        updateRemoved ();
    }
    _isRemovedSorted &= _removed.empty () || _removed.back () < sequence;
    _removed.push_back (sequence);
    if (_filterCount == 0) {
        return;
    }
    const uint64_t number = _removedBefore + _removed.size ();
    _filtered.matchTokens (splitTokens (subject), [number, sequence] (Entry* entry) {
        if (entry->counted != number) {
            entry->counted = number;
            entry->consumer.countRemoved (sequence);
        }
    });
}

void Consumers::purged (std::string_view filter) {
    const Timestamp now = currentTime ();
    for (const auto& [name, entry] : _all) {
        update (*entry);
        entry->consumer.notePurged (filter, now);
        makeReady (*entry);
    }
}

void Consumers::takenBack () {
    for (const auto& [name, entry] : _all) {
        update (*entry);
        entry->consumer.recount ();
    }
}

} // namespace stanxx
