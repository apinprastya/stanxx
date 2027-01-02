#include "consumers.h"
#include "jetstream_error.h"
#include "stream.h"
#include <algorithm>

namespace stanxx {

Consumers::Consumers (Stream& stream, ConsumerOutput& output, Timestamp now)
: _stream (stream), _output (output),
  _isReleasing (stream.config ().retention != StreamConfig::Retention::Limits) {
    _stream.setObserver (this);
    _stream.setInterest (
    [this] (std::string_view subject) { return isWanted (subject); });
    try {
        load (now);
    } catch (...) {
        _stream.setObserver (nullptr);
        _stream.setInterest (nullptr);
        throw;
    }
}

Consumers::~Consumers () {
    _stream.setObserver (nullptr);
    _stream.setInterest (nullptr);
}

void Consumers::load (Timestamp now) {
    ConsumerLog::Content content = _stream.takeConsumers ();
    const uint64_t last          = _stream.messages ().state ().lastSequence;
    // Also when the consumer that had them is not there any more.
    bool wasAhead = std::ranges::any_of (
    content.released, [last] (uint64_t sequence) { return sequence > last; });
    for (const auto& saved : content.consumers) {
        _lastId = std::max (_lastId, saved.id);
    }
    for (auto& saved : content.consumers) {
        // Maybe this version knows more settings than the one that wrote it.
        setMetadata (saved.config);
        if (saved.id == 0 && isSaved (saved.config)) {
            saved.id = ++_lastId;
        }
        if (content.isFromBackup &&
        saved.config.replay == ConsumerConfig::ReplayPolicy::Original) {
            // Backups do not tell, so all that are there now are old.
            saved.state.replayEnd = last;
        }
        wasAhead |= fitToStream (saved.state, saved.config, last);
        Entry& entry = insert (
        Consumer (_stream.config (), saved, _stream.messages (), _output, now),
        saved.id);
        // Maybe some messages are gone.
        makeReady (entry);
    }
    if (_isReleasing) {
        _released = std::move (content.released);
        // Maybe the last one was not finished. A backup can have messages that
        // the consumers have confirmed.
        const bool isChanged = content.isUnchecked ||
        (content.hasOtherConsumers &&
        _stream.config ().retention == StreamConfig::Retention::Interest);
        if ((isChanged && !content.isDamaged) || content.isFromBackup) {
            _toCheck = 0;
        }
        // Maybe a consumer is missing, and its client creates it again. The
        // next start does it.
        _isUnchecked = isChanged && content.isDamaged;
        // Now, because only the old files tell what was released.
        while (removeReleased ()) {
        }
    }
    const auto* log = _stream.consumerLog ();
    if (!log || !content.exists || log->isStarted ()) {
        return;
    }
    // New messages get the numbers of lost ones, and then it is too late to
    // notice that. So this must be safe before.
    if (!startLog (wasAhead || content.isFromBackup)) {
        if (content.isFromBackup) {
            throw JetStreamError (500, 10062, "restore failed: " + log->error ());
        }
        _needsStart = true;
    }
}

Consumers::Entry* Consumers::entryOf (std::string_view name) const {
    const auto it = _all.find (name);
    return it == _all.end () ? nullptr : it->second.get ();
}

const Consumer* Consumers::find (std::string_view name) const {
    const Entry* entry = entryOf (name);
    return entry ? &entry->consumer : nullptr;
}

std::vector<std::string> Consumers::names (bool direct) const {
    std::vector<std::string> result;
    result.reserve (_all.size ());
    for (const auto& [name, entry] : _all) {
        if (entry->consumer.config ().isDirect == direct) {
            result.push_back (name);
        }
    }
    return result;
}

std::vector<const ConsumerConfig*> Consumers::limited () const {
    std::vector<const ConsumerConfig*> result;
    for (const auto& [name, entry] : _all) {
        if (entry->consumer.config ().isLimited ()) {
            result.push_back (&entry->consumer.config ());
        }
    }
    return result;
}

void Consumers::updateCount () {
    _stream.consumerCount = names ().size ();
}

void Consumers::addFilter (Entry& entry) {
    for (const auto& subject : entry.consumer.filter ().subjects ()) {
        _filtered.insert (subject, &entry);
        _filterCount++;
    }
    if (entry.consumer.filter ().subjects ().empty ()) {
        _unfiltered.push_back (&entry);
    }
    if (entry.consumer.hasOthers ()) {
        _withOthers.insert (&entry);
    }
    entry.seen        = _stored;
    entry.seenRemoved = _removedBefore + _removed.size ();
}

void Consumers::removeFilter (Entry& entry) {
    for (const auto& subject : entry.consumer.filter ().subjects ()) {
        _filtered.remove (subject, &entry);
        _filterCount--;
    }
    std::erase (_unfiltered, &entry);
    _withOthers.erase (&entry);
}

Consumers::Entry& Consumers::insert (Consumer consumer, uint64_t id) {
    const std::string name = consumer.name ();
    Entry& entry =
    *_all
     .emplace (name, std::unique_ptr<Entry> (new Entry{ std::move (consumer), id }))
     .first->second;
    entry.consumer.record (id > 0);
    entry.consumer.release (_isReleasing);
    addFilter (entry);
    updateWake (entry);
    _changes.push_back (name);
    updateCount ();
    return entry;
}

Consumer& Consumers::add (const std::string& name, ConsumerConfig config, Timestamp now) {
    Consumer consumer (_stream.config (), name, std::move (config),
    _stream.messages (), _output, now);
    uint64_t id = 0;
    if (isSaved (consumer.config ())) {
        id = ++_lastId;
        _records.addConsumer ({ id, name, consumer.config (), consumer.state () });
        require (consumer.config (), 10104, "error creating store for consumer");
    }
    return insert (std::move (consumer), id).consumer;
}

void Consumers::configure (const std::string& name, ConsumerConfig config, Timestamp now) {
    Entry& entry = *entryOf (name);
    const bool hasNewFilter =
    config.allFilters () != entry.consumer.config ().allFilters ();
    if (entry.id > 0) {
        SavedConsumer saved = savedFrom (entry);
        if (hasNewFilter) {
            saved.state.filterStart = saved.state.next;
        }
        saved.config = config;
        _records.addConsumer (saved);
        require (config, 10012, "error writing store for consumer");
    }
    update (entry);
    removeFilter (entry);
    entry.consumer.configure (std::move (config), now);
    addFilter (entry);
    if (entry.id > 0 && entry.consumer.positions ().isLastPerSubject) {
        // Has other messages now. When this fails, all are written later.
        _records.addConsumer (savedFrom (entry));
        write (false);
    }
    if (hasNewFilter && _stream.config ().retention == StreamConfig::Retention::Interest) {
        _toCheck = 0;
    }
    _changes.push_back (name);
    makeReady (entry);
    updateWake (entry);
}

uint64_t Consumers::reset (std::string_view name, uint64_t sequence) {
    Entry& entry = *entryOf (name);
    update (entry);
    const ConsumerState state = entry.consumer.stateAfterReset (sequence);
    if (entry.id > 0) {
        SavedConsumer saved{ entry.id, entry.consumer.name (),
            entry.consumer.config (), state };
        _records.addConsumer (saved);
        require (saved.config, 10012, "error writing store for consumer");
    }
    entry.consumer.reset (state);
    if (_stream.config ().retention == StreamConfig::Retention::Interest) {
        // Those that it skips.
        _toCheck = 0;
    }
    makeReady (entry);
    updateWake (entry);
    return state.start;
}

void Consumers::unpin (std::string_view name, std::string_view group) {
    Entry& entry = *entryOf (name);
    entry.consumer.unpin (group, "admin");
    makeReady (entry);
}

void Consumers::close (Entry& entry) {
    entry.consumer.sendActionEvent ("DELETED", "delete");
    entry.consumer.close ("409 Consumer Deleted");
}

void Consumers::erase (Entry& entry) {
    close (entry);
    removeFilter (entry);
    _wakes.erase ({ entry.wakeAt, &entry });
    std::erase (_ready, &entry);
    std::erase (_unsettled, &entry);
    collectReleased (entry);
    _needing = _needing == &entry ? nullptr : _needing;
    if (_stream.config ().retention == StreamConfig::Retention::Interest) {
        _toCheck = 0;
    }
    const std::string name = entry.consumer.name ();
    _changes.push_back (name);
    _all.erase (name);
    updateCount ();
}

bool Consumers::remove (std::string_view name) {
    Entry* entry = entryOf (name);
    if (!entry) {
        return false;
    }
    if (entry->id > 0) {
        _records.addRemoval (entry->id);
        require (entry->consumer.config (), 10012, "error writing store for consumer");
    }
    erase (*entry);
    return true;
}

void Consumers::removeInactive (const std::vector<std::string>& names) {
    for (const auto& name : names) {
        if (Entry* entry = entryOf (name)) {
            if (entry->id > 0) {
                // When this fails, a new file without it is written later.
                _records.addRemoval (entry->id);
                write (false);
            }
            erase (*entry);
        }
    }
}

void Consumers::removeAll () {
    for (const auto& [name, entry] : _all) {
        close (*entry);
    }
    _wakes.clear ();
    _ready.clear ();
    _unsettled.clear ();
    _answers.clear ();
    _unfiltered.clear ();
    _withOthers.clear ();
    _needing     = nullptr;
    _needsStart  = false;
    _filtered    = {};
    _filterCount = 0;
    _all.clear ();
    _stream.consumerCount = 0;
}

std::vector<SavedConsumer> Consumers::save () const {
    std::vector<SavedConsumer> result;
    result.reserve (_all.size ());
    for (const auto& [name, entry] : _all) {
        if (!entry->consumer.config ().isDirect) {
            result.push_back (savedFrom (*entry));
        }
    }
    return result;
}

void Consumers::updateRetention () {
    const auto retention = _stream.config ().retention;
    const bool wasReleasing =
    std::exchange (_isReleasing, retention != StreamConfig::Retention::Limits);
    if (_isReleasing == wasReleasing) {
        return;
    }
    for (const auto& [name, entry] : _all) {
        entry->consumer.release (_isReleasing);
    }
    _released.clear ();
    // All messages from before.
    _toCheck = _isReleasing ? std::optional<uint64_t> (0) : std::nullopt;
    if (_toCheck && _stream.consumerLog ()) {
        // When this fails, the next file says it.
        _records.addUnchecked ();
        write (true);
    }
}

nlohmann::json Consumers::info (std::string_view name, bool serverMetadata, Timestamp now) {
    Entry& entry = *entryOf (name);
    update (entry);
    nlohmann::json result = entry.consumer.info (serverMetadata, now);
    // It has looked who listens.
    makeReady (entry);
    updateWake (entry);
    return result;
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
        if (entry->consumer.acknowledge (subject, reply, content, now)) {
            if (entry->id > 0) {
                _answers.emplace_back (reply);
            } else {
                _output.sendStatus (reply, "");
            }
        }
        noteChange (*entry);
        makeReady (*entry);
    }
}

bool Consumers::hasReader (std::string_view subject) const {
    return !subject.empty () && _output.findReader (subject) != ConsumerOutput::Reader::None;
}

void Consumers::checkListener (std::string_view name, Timestamp now) {
    if (Entry* entry = entryOf (name)) {
        entry->consumer.checkListener (now);
        makeReady (*entry);
        updateWake (*entry);
    }
}

void Consumers::answerFlowControl (std::string_view name,
std::string_view subject,
std::string_view headers,
Timestamp now) {
    if (Entry* entry = entryOf (name)) {
        update (*entry);
        entry->consumer.answerFlowControl (subject, headers, now);
        noteChange (*entry);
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
        noteChange (*entry);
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
        for (Entry* entry : _unfiltered) {
            if (entry->consumer.isWaiting ()) {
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
        noteChange (entry);
        left.messages -= std::min (left.messages, ONE.messages - turn.messages);
        left.bytes -= std::min (left.bytes, ONE.bytes - turn.bytes);
        if (hasMore) {
            makeReady (entry);
        }
        updateWake (entry);
    }
    return !_ready.empty ();
}

// Saving.

bool Consumers::isSaved (const ConsumerConfig& config) const {
    return _stream.consumerLog () && !config.inMemory && !config.isDirect;
}

SavedConsumer Consumers::savedFrom (const Entry& entry) {
    return { entry.id, entry.consumer.name (), entry.consumer.config (),
        entry.consumer.state () };
}

void Consumers::noteChange (Entry& entry) {
    if (!entry.isUnsettled && (entry.id > 0 || _isReleasing) && entry.consumer.hasChanged ()) {
        entry.isUnsettled = true;
        _unsettled.push_back (&entry);
    }
}

void Consumers::collectReleased (Entry& entry) {
    const auto released = entry.consumer.takeReleased ();
    _released.insert (_released.end (), released.begin (), released.end ());
}

bool Consumers::startLog (bool sync) {
    ConsumerLog::Records all;
    for (const auto& [name, entry] : _all) {
        if (entry->id > 0) {
            all.addConsumer (savedFrom (*entry));
        }
    }
    auto& log = *_stream.consumerLog ();
    std::function<bool ()> syncStream;
    if (_toCheck || !_released.empty () || _isUnchecked) {
        // Otherwise only the old file tells that this is not finished.
        all.addUnchecked ();
    } else if (_isReleasing && log.hasOld ()) {
        syncStream = _stream.syncLater ();
    }
    if (!log.start (all, sync, std::move (syncStream))) {
        return false;
    }
    for (const auto& [name, entry] : _all) {
        entry->consumer.forgetChanges ();
    }
    _needsStart = false;
    return true;
}

bool Consumers::write (bool sync) {
    auto& log    = *_stream.consumerLog ();
    bool isSaved = (log.isStarted () && !_needsStart) || startLog (sync);
    if (isSaved && !_records.empty ()) {
        isSaved = log.append (_records, sync);
    }
    _records.clear ();
    // After an error it is not clear what is in the file.
    _needsStart = !isSaved;
    return isSaved;
}

void Consumers::require (const ConsumerConfig& config, int code, const char* what) {
    // Nobody expects much of those that end on their own.
    if (!write (!config.durable.empty ())) {
        throw JetStreamError (
        500, code, std::string (what) + ": " + _stream.consumerLog ()->error ());
    }
}

bool Consumers::saveChanges (Timestamp now) {
    if (!hasUnsaved ()) {
        return true;
    }
    if (now < _nextTry) {
        return false;
    }
    for (Entry* entry : std::exchange (_unsettled, {})) {
        entry->isUnsettled = false;
        collectReleased (*entry);
        if (entry->id > 0) {
            const auto changes = entry->consumer.takeChanges ();
            _records.addChanges (entry->id, entry->consumer.positions (), changes);
        }
        entry->consumer.forgetChanges ();
    }
    if ((_records.empty () && !_needsStart) ||
    write (_stream.syncsAlways () && !_answers.empty ())) {
        return true;
    }
    // Clients try again when they get no answer.
    _answers.clear ();
    _nextTry = after (now, 1'000'000'000);
    return false;
}

bool Consumers::settle (Timestamp now) {
    if (!saveChanges (now)) {
        return false;
    }
    for (const auto& reply : _answers) {
        _output.sendStatus (reply, "");
    }
    _answers.clear ();
    const bool hasMore = removeReleased ();
    const auto* log    = _stream.consumerLog ();
    // Not in the middle, because then the next start has to check all again.
    if (!hasMore && log && log->isLarge () && now >= _nextTry && !startLog (false)) {
        // The old one is still good.
        _nextTry = after (now, 1'000'000'000);
    }
    return hasMore;
}

// What somebody needs.

bool Consumers::isWanted (std::string_view subject) const {
    const uint64_t next = _stream.messages ().state ().lastSequence + 1;
    if (std::ranges::any_of (_unfiltered,
        [next] (const Entry* entry) { return entry->consumer.needs (next); })) {
        return true;
    }
    bool result = false;
    if (_filterCount > 0) {
        _filtered.matchTokens (splitTokens (subject), [&result, next] (const Entry* entry) {
            result = result || entry->consumer.needs (next);
        });
    }
    return result;
}

bool Consumers::isDone (uint64_t sequence, std::string_view subject) const {
    bool result = std::ranges::any_of (_unfiltered, [sequence] (const Entry* entry) {
        return entry->consumer.isDoneWith (sequence);
    });
    if (!result && _filterCount > 0) {
        _filtered.matchTokens (
        splitTokens (subject), [&result, sequence] (const Entry* entry) {
            result = result || entry->consumer.isDoneWith (sequence);
        });
    }
    return result;
}

bool Consumers::isNeeded (uint64_t sequence, std::string_view subject) {
    if (_needing && _needing->consumer.filter ().matches (subject) &&
    _needing->consumer.needs (sequence)) {
        return true;
    }
    const Entry* found = nullptr;
    const auto check   = [&found, sequence] (const Entry* entry) {
        if (!found && entry->consumer.needs (sequence)) {
            found = entry;
        }
        return found != nullptr;
    };
    if (!std::ranges::any_of (_unfiltered, check) && _filterCount > 0) {
        _filtered.matchTokens (splitTokens (subject), check);
    }
    if (found) {
        _needing = found;
        return true;
    }
    // Open messages stay also after the filter has changed.
    std::erase_if (_withOthers,
    [] (const Entry* entry) { return !entry->consumer.hasOthers (); });
    return std::ranges::any_of (_withOthers,
    [sequence] (const Entry* entry) { return entry->consumer.isOpen (sequence); });
}

bool Consumers::removeReleased () {
    if (!_isReleasing || (_released.empty () && !_toCheck)) {
        return false;
    }
    const auto retention = _stream.config ().retention;
    if (_toCheck && _all.empty ()) {
        _toCheck.reset ();
        // In a work queue, messages wait for a consumer.
        if (retention == StreamConfig::Retention::Interest) {
            _released.clear ();
            _stream.releaseAll ();
            return false;
        }
    }
    const auto& messages = _stream.messages ();
    std::vector<uint64_t> unneeded;
    for (const uint64_t sequence : std::exchange (_released, {})) {
        const auto subject = messages.findSubject (sequence);
        if (subject && !isNeeded (sequence, *subject)) {
            unneeded.push_back (sequence);
        }
    }
    if (_toCheck) {
        // Others want to use the thread too.
        size_t left = 64 * 1024;
        std::optional<uint64_t> next;
        messages.visitSubjects (*_toCheck, [&] (uint64_t sequence, std::string_view subject) {
            if (left-- == 0) {
                next = sequence;
                return false;
            }
            // In a work queue, only what a consumer had can go.
            if (!isNeeded (sequence, subject) &&
            (retention == StreamConfig::Retention::Interest || isDone (sequence, subject))) {
                unneeded.push_back (sequence);
            }
            return true;
        });
        _toCheck = next;
    }
    if (!unneeded.empty ()) {
        std::ranges::sort (unneeded);
        const auto same = std::ranges::unique (unneeded);
        unneeded.erase (same.begin (), same.end ());
        _isRemoving = true;
        _stream.release (unneeded);
        _isRemoving = false;
    }
    return _toCheck.has_value ();
}

// Changes of the stream.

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
            if (entry->consumer.isWaiting ()) {
                makeReady (*entry);
            }
        }
    });
}

void Consumers::removed (uint64_t sequence, std::string_view subject) {
    // Nobody waits for those that are removed here.
    if (_all.empty () || _isRemoving) {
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
        noteChange (*entry);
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
