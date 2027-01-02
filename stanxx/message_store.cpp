#include "message_store.h"
#include "message_headers.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <ranges>
#include <set>
#include <utility>

namespace stanxx {

namespace {

bool isEverything (std::string_view filter) {
    return filter.empty () || filter == ">";
}

// The content of a message in memory. With headers, their size comes first.
uint64_t makeContent (std::string_view headers, std::string_view data) {
    const auto headerSize = static_cast<uint32_t> (headers.size ());
    const size_t field    = headerSize > 0 ? sizeof (headerSize) : 0;
    const size_t size     = field + headers.size () + data.size ();
    if (size == 0) {
        return 0;
    }
    auto content = std::make_unique_for_overwrite<char[]> (size);
    std::memcpy (content.get (), &headerSize, field);
    std::ranges::copy (headers, content.get () + field);
    std::ranges::copy (data, content.get () + field + headerSize);
    return reinterpret_cast<uintptr_t> (content.release ());
}

const char* contentAt (uint64_t place) {
    return reinterpret_cast<const char*> (static_cast<uintptr_t> (place));
}

} // namespace

MessageStore::~MessageStore () {
    if (!_log) {
        deleteContents ();
    }
}

void MessageStore::deleteContents () {
    for (auto message = _index.from (0); message;
         message      = _index.from (message->sequence + 1)) {
        delete[] contentAt (message->place);
    }
}

MessageStore::MessageStore (const StreamConfig& config, std::optional<MessageLog::Settings> log)
: _needsScheduled (config.allowsSchedules) {
    if (config.firstSequence > 0) {
        clear (config.firstSequence);
    }
    if (log) {
        _log.emplace (std::move (*log), static_cast<MessageLog::Index&> (*this));
        _log->load ();
    }
    configure (config);
    markFlushed ();
}

void MessageStore::markFlushed () {
    _evicted.clear ();
    _flushedFirst    = _state.firstSequence;
    _flushedSequence = _state.lastSequence;
    _flushedTime     = _state.lastTime;
}

void MessageStore::load (const LogMessage& message, const LogEntry& entry, MessageLog::Place place) {
    append (message.subject,
    { message.sequence, message.time, toNumber (place), entry.size, 0, entry.headerSize > 0 });
    addTimeToLive (message.sequence, message.time, entry.timeToLive);
    if (_needsScheduled && entry.hasSchedule != 0) {
        _scheduled.push_back (message.sequence);
    }
}

std::optional<MessageLog::Place> MessageStore::unload (uint64_t sequence) {
    const auto place = placeOf (sequence);
    remove (sequence);
    return place;
}

void MessageStore::finishLoading (const MessageLog::State& state) {
    for (auto message = _index.from (0); message && message->sequence < state.firstSequence;
         message = _index.from (0)) {
        remove (*message);
    }
    _state.lastSequence = state.nextSequence - 1;
    _state.lastTime     = state.lastTime;
    if (_state.messages == 0) {
        // A stream that was never used starts at 0.
        _state.firstSequence =
        _state.lastSequence > 0 ? state.nextSequence : state.firstSequence;
    }
}

std::optional<MessageLog::Place> MessageStore::placeOf (uint64_t sequence) const {
    const auto message = _index.at (sequence);
    return message ? std::optional (placeOf (*message)) : std::nullopt;
}

void MessageStore::move (uint32_t file,
const std::vector<std::pair<uint64_t, uint32_t>>& offsets) {
    std::vector<std::pair<uint64_t, uint64_t>> places;
    places.reserve (offsets.size ());
    for (const auto& [sequence, offset] : offsets) {
        places.emplace_back (sequence, toNumber ({ file, offset }));
    }
    _index.move (places);
}

MessageLog::State MessageStore::logState () const {
    return { _state.firstSequence, _state.lastSequence + 1, _state.lastTime };
}

std::optional<uint64_t> MessageStore::flush () {
    if (!_log || _log->flush ()) {
        markFlushed ();
        return std::nullopt;
    }
    const uint64_t failed = _flushedSequence + 1;
    auto* const observer  = std::exchange (_observer, nullptr);
    for (auto message = _index.from (failed); message; message = _index.from (failed)) {
        remove (*message);
    }
    _state.lastSequence = _flushedSequence;
    _state.lastTime     = _flushedTime;
    // Others will get these numbers.
    std::erase_if (_expiries,
    [failed] (const Expiry& expiry) { return expiry.second >= failed; });
    std::ranges::make_heap (_expiries, std::greater ());
    _firstAging = 0;
    restoreEvicted ();
    if (_state.messages == 0) {
        // A stream that was never used can start at 0 or 1.
        _state.firstSequence = _state.lastSequence > 0 ? _state.lastSequence + 1 : _flushedFirst;
    }
    _log->forget (failed);
    _observer = observer;
    if (observer) {
        observer->takenBack ();
    }
    return failed;
}

void MessageStore::configure (const StreamConfig& config) {
    _maxMessages          = config.maxMessages;
    _maxBytes             = config.maxBytes;
    _maxPerSubject        = config.maxMessagesPerSubject;
    _discardNew           = config.discard == StreamConfig::Discard::New;
    _discardNewPerSubject = config.discardNewPerSubject;
    _allowsTtl            = config.allowsTtl;
    enforceLimits ();
    // Can remove subjects, but always leaves at least one message of each.
    for (auto& [name, subject] : _subjects) {
        enforceLimit (subject);
    }
}

std::optional<StoredMessage> MessageStore::view (const Message& message) const {
    const std::string_view subject = subjectOf (message);
    if (_log) {
        const auto found = _log->read (placeOf (message), message.size);
        // Also a damaged index could lead to another one.
        if (!found || found->sequence != message.sequence) {
            return std::nullopt;
        }
        return StoredMessage{ message.sequence, message.time, subject,
            found->headers, found->data };
    }
    const char* content = contentAt (message.place);
    uint32_t headerSize = 0;
    if (message.hasHeaders) {
        std::memcpy (&headerSize, content, sizeof (headerSize));
        content += sizeof (headerSize);
    }
    const size_t size = message.size - sizeOf (subject, "", "");
    return StoredMessage{ message.sequence, message.time, subject,
        { content, headerSize }, { content + headerSize, size - headerSize } };
}

// Only when new messages are refused, instead of removing old ones.
std::optional<MessageStore::Error>
MessageStore::check (const Subject* subject, uint64_t size, bool isRollup) const {
    // Then the oldest one of the subject makes room.
    const bool replaces = _maxPerSubject > 0 && subject &&
    subject->sequences.size () >= static_cast<uint64_t> (_maxPerSubject);
    if (replaces && _discardNewPerSubject && !isRollup) {
        return Error::MaxMessagesPerSubject;
    }
    if (_maxMessages > 0 &&
    _state.messages >= static_cast<uint64_t> (_maxMessages) && !replaces) {
        return Error::MaxMessages;
    }
    if (_maxBytes > 0 && _state.bytes + size > static_cast<uint64_t> (_maxBytes) &&
    (!replaces || _index.at (subject->sequences.front ())->size < size)) {
        return Error::MaxBytes;
    }
    return std::nullopt;
}

// Like in nats-server, nothing makes room for a batch.
std::optional<MessageStore::Error> MessageStore::checkBatch (uint64_t messages,
uint64_t bytes,
std::string_view subject,
uint64_t ofSubject,
bool isRollup) const {
    const auto isAbove = [] (uint64_t number, int64_t limit) {
        return limit > 0 && number > static_cast<uint64_t> (limit);
    };
    if (!_discardNew) {
        return std::nullopt;
    }
    if (isAbove (_state.messages + messages, _maxMessages)) {
        return Error::MaxMessages;
    }
    if (isAbove (_state.bytes + bytes, _maxBytes)) {
        return Error::MaxBytes;
    }
    const auto it = _subjects.find (subject);
    const uint64_t before = it == _subjects.end () ? 0 : it->second.sequences.size ();
    if (_discardNewPerSubject && !isRollup && isAbove (before + ofSubject, _maxPerSubject)) {
        return Error::MaxMessagesPerSubject;
    }
    return std::nullopt;
}

std::expected<uint64_t, MessageStore::Error> MessageStore::store (std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp time,
const Options& options) {
    const uint64_t size = sizeOf (subject, headers, data);
    if (_discardNew && !options.ignoresLimits) {
        const auto it = _subjects.find (subject);
        if (const auto error = check (it == _subjects.end () ? nullptr : &it->second,
            size, options.isRollup)) {
            return std::unexpected (*error);
        }
    }
    if (isTooLarge (size) || (_log && subject.size () > MAX_SUBJECT)) {
        return std::unexpected (Error::TooLarge);
    }
    const uint64_t sequence = _state.lastSequence + 1;
    const uint64_t place    = _log ?
       toNumber (_log->add ({ sequence, time, subject, headers, data })) :
       makeContent (headers, data);
    Subject& entry          = append (subject,
             { sequence, time, place, static_cast<uint32_t> (size), 0, !headers.empty () });
    if (options.timeToLive != 0) {
        addTimeToLive (sequence, time, options.timeToLive);
    }
    enforceLimit (entry);
    enforceLimits ();
    return sequence;
}

void MessageStore::skipTo (uint64_t sequence) {
    _state.lastSequence = sequence - 1;
    if (_state.messages == 0) {
        _state.firstSequence = sequence;
    }
}

void MessageStore::leaveGap (uint64_t last) {
    skipTo (last + 1);
    if (_log) {
        _log->skip (last);
    }
}

uint64_t MessageStore::skip (Timestamp time) {
    const uint64_t sequence = _state.lastSequence + 1;
    skipTo (sequence + 1);
    _state.lastTime = time;
    if (_log) {
        _log->skip (sequence);
    }
    return sequence;
}

MessageStore::Subjects::value_type& MessageStore::addSubject (std::string_view name) {
    if (const auto it = _subjects.find (name); it != _subjects.end ()) {
        return *it;
    }
    auto& result = *_subjects.emplace (name, Subject{}).first;
    if (_freeNumbers.empty ()) {
        result.second.number = static_cast<uint32_t> (_names.size ());
        _names.push_back (&result);
    } else {
        result.second.number = _freeNumbers.back ();
        _freeNumbers.pop_back ();
        _names[result.second.number] = &result;
    }
    return result;
}

MessageStore::Subject& MessageStore::append (std::string_view subject, Message message) {
    Subject& entry  = addSubject (subject).second;
    message.subject = entry.number;
    entry.sequences.append (message.sequence);
    _index.append (message);
    if (_state.messages++ == 0) {
        _state.firstSequence = message.sequence;
    }
    _state.bytes += message.size;
    _state.lastSequence = message.sequence;
    _state.lastTime     = message.time;
    if (_observer) {
        _observer->stored (message.sequence, subject);
    }
    return entry;
}

void MessageStore::enforceLimit (Subject& subject) {
    while (_maxPerSubject > 0 &&
    subject.sequences.size () > static_cast<uint64_t> (_maxPerSubject)) {
        replace (*_index.at (subject.sequences.front ()));
    }
}

void MessageStore::replace (const Message& message) {
    if (_log) {
        _log->willReplace (placeOf (message));
    }
    evict (message);
}

void MessageStore::replaceOlder (std::optional<std::string_view> subject, uint64_t sequence) {
    while (true) {
        std::optional<Message> message;
        if (!subject) {
            message = _index.from (0);
        } else if (const auto it = _subjects.find (*subject); it != _subjects.end ()) {
            message = _index.at (it->second.sequences.front ());
        }
        if (!message || message->sequence >= sequence) {
            return;
        }
        replace (*message);
    }
}

void MessageStore::addTimeToLive (uint64_t sequence, Timestamp time, int32_t timeToLive) {
    constexpr int64_t SECOND = 1'000'000'000;
    if (timeToLive == KEEP_FOREVER) {
        if (_keptForever.empty () || sequence > _keptForever.back ()) {
            _keptForever.append (sequence);
        } else {
            _keptForever.insert (sequence);
        }
    } else if (timeToLive > 0) {
        _expiries.emplace_back (after (time, timeToLive * SECOND), sequence);
        std::ranges::push_heap (_expiries, std::greater ());
        trimExpiries ();
    }
}

// Messages can be replaced long before their time is over.
void MessageStore::trimExpiries () {
    constexpr size_t FEW = 1024;
    if (_expiries.size () > FEW + 2 * _state.messages) {
        std::erase_if (_expiries,
        [this] (const Expiry& expiry) { return !contains (expiry.second); });
        std::ranges::make_heap (_expiries, std::greater ());
    }
}

void MessageStore::enforceLimits () {
    // Those that refuse new messages never remove old ones, not even when the
    // limit was lowered. The same as in nats-server.
    if (_discardNew) {
        return;
    }
    while ((_maxMessages > 0 && _state.messages > static_cast<uint64_t> (_maxMessages)) ||
    (_maxBytes > 0 && _state.bytes > static_cast<uint64_t> (_maxBytes))) {
        evict (*_index.from (0));
    }
}

void MessageStore::remove (Message message) {
    take (message);
    if (!_log) {
        delete[] contentAt (message.place);
    }
}

void MessageStore::evict (const Message& message) {
    // New ones are only taken back.
    if (!_log || message.sequence > _flushedSequence) {
        remove (message);
        return;
    }
    _evicted.push_back ({ message, std::string (subjectOf (message)) });
    take (message);
}

// After the new messages are gone.
void MessageStore::restoreEvicted () {
    std::vector<MessageLog::Restored> restored;
    // The last one first.
    for (auto& [message, name] : _evicted | std::views::reverse) {
        Subject& entry  = addSubject (name).second;
        message.subject = entry.number;
        entry.sequences.insert (message.sequence);
        _index.insert (message);
        restored.push_back ({ message.sequence, placeOf (message), message.size });
        _state.messages++;
        _state.bytes += message.size;
        // Only the files still know it.
        if (const auto old = message.hasHeaders ? view (message) : std::nullopt) {
            addTimeToLive (message.sequence, message.time,
            readTimeToLive (old->headers).value_or (0));
        }
    }
    _evicted.clear ();
    _state.firstSequence = _index.first ().value_or (_state.firstSequence);
    _log->restore (std::move (restored));
}

void MessageStore::take (const Message& message) {
    if (_observer) {
        _observer->removed (message.sequence, subjectOf (message));
    }
    _state.messages--;
    _state.bytes -= message.size;
    if (_log) {
        _log->remove (message.sequence, placeOf (message), message.size);
    }
    auto& [name, subject] = *_names[message.subject];
    subject.sequences.remove (message.sequence);
    if (subject.sequences.empty ()) {
        _names[message.subject] = nullptr;
        _freeNumbers.push_back (message.subject);
        _subjects.erase (_subjects.find (name));
    }
    _index.remove (message.sequence);
    if (!_keptForever.empty () &&
    _keptForever.next (message.sequence) == message.sequence) {
        _keptForever.remove (message.sequence);
    }
    if (message.sequence == _state.firstSequence) {
        _state.firstSequence = _index.first ().value_or (_state.lastSequence + 1);
    }
}

bool MessageStore::remove (uint64_t sequence) {
    const auto message = _index.at (sequence);
    if (message) {
        remove (*message);
    }
    return message.has_value ();
}

std::optional<MessageStore::Location> MessageStore::locate (uint64_t sequence) const {
    const auto message = _log ? _index.at (sequence) : std::nullopt;
    return message ? std::optional (Location{ placeOf (*message), message->size }) :
                     std::nullopt;
}

MessageStore::State MessageStore::state () const {
    State result    = _state;
    result.subjects = _subjects.size ();
    if (const auto first = _index.from (0)) {
        result.firstTime = first->time;
    }
    return result;
}

std::vector<uint64_t> MessageStore::deleted () const {
    std::vector<uint64_t> result;
    uint64_t expected = _state.firstSequence;
    for (auto message = _index.from (0); message; message = _index.from (expected)) {
        for (; expected < message->sequence; expected++) {
            result.push_back (expected);
        }
        expected++;
    }
    for (; _state.messages > 0 && expected <= _state.lastSequence; expected++) {
        result.push_back (expected);
    }
    return result;
}

std::optional<StoredMessage> MessageStore::find (uint64_t sequence) const {
    const auto message = _index.at (sequence);
    return message ? view (*message) : std::nullopt;
}

template <typename Visitor>
void MessageStore::visitSubjects (std::string_view filter, Visitor&& visit) const {
    if (!hasWildcards (filter)) {
        if (const auto it = _subjects.find (filter); it != _subjects.end ()) {
            visit (it->second);
        }
        return;
    }
    for (const auto& [name, subject] : _subjects) {
        if (matchesPattern (name, filter)) {
            visit (subject);
        }
    }
}

std::optional<MessageStore::Message> MessageStore::last (std::string_view filter) const {
    // Like in nats-server, this finds nothing when the last one was removed.
    if (isEverything (filter)) {
        return _index.at (_state.lastSequence);
    }
    uint64_t result = 0;
    visitSubjects (filter, [&result] (const Subject& subject) {
        result = std::max (result, subject.sequences.back ());
    });
    return _index.at (result);
}

std::optional<StoredMessage> MessageStore::findLast (std::string_view filter) const {
    const auto message = last (filter);
    return message ? view (*message) : std::nullopt;
}

uint64_t MessageStore::findLastSequence (std::string_view filter) const {
    const auto message = last (filter);
    return message ? message->sequence : 0;
}

std::optional<StoredMessage>
MessageStore::findNext (std::string_view filter, uint64_t start) const {
    const auto message = next (filter, start);
    return message ? view (*message) : std::nullopt;
}

std::optional<MessageStore::Message>
MessageStore::next (std::string_view filter, uint64_t start) const {
    if (!isEverything (filter) && !hasWildcards (filter)) {
        const auto it = _subjects.find (filter);
        const auto sequence =
        it == _subjects.end () ? std::nullopt : it->second.sequences.next (start);
        return sequence ? _index.at (*sequence) : std::nullopt;
    }
    for (auto message = _index.from (start); message;
         message      = _index.from (message->sequence + 1)) {
        if (isEverything (filter) || matchesPattern (subjectOf (*message), filter)) {
            return message;
        }
    }
    return std::nullopt;
}

void MessageStore::visit (std::string_view filter,
uint64_t start,
const std::function<bool (const StoredMessage*)>& visit) const {
    const auto show = [this, &visit] (const Message& message) {
        const auto found = view (message);
        return visit (found ? &*found : nullptr);
    };
    if (isEverything (filter) || hasWildcards (filter)) {
        for (auto message = next (filter, start); message && show (*message);) {
            message = next (filter, message->sequence + 1);
        }
    } else if (const auto it = _subjects.find (filter); it != _subjects.end ()) {
        it->second.sequences.visit (
        start, [&] (uint64_t sequence) { return show (*_index.at (sequence)); });
    }
}

uint64_t MessageStore::count (std::string_view filter, uint64_t start) const {
    if (!isEverything (filter)) {
        uint64_t result = 0;
        visitSubjects (filter, [&result, start] (const Subject& subject) {
            result += subject.sequences.size () - subject.sequences.countBefore (start);
        });
        return result;
    }
    return _state.messages - _index.countBefore (start);
}

template <typename Visitor>
void MessageStore::visitSubjects (const SubjectFilter& filter, Visitor&& visit) const {
    if (filter.isWithoutWildcards () || filter.subjects ().size () == 1) {
        for (const auto& subject : filter.subjects ()) {
            visitSubjects (subject, visit);
        }
        return;
    }
    // Several can match the same subject.
    for (const auto& [name, subject] : _subjects) {
        if (filter.matches (name)) {
            visit (subject);
        }
    }
}

uint64_t MessageStore::count (const SubjectFilter& filter, uint64_t start) const {
    if (filter.isEverything ()) {
        return count (">", start);
    }
    uint64_t result = 0;
    visitSubjects (filter, [&result, start] (const Subject& subject) {
        result += subject.sequences.size () - subject.sequences.countBefore (start);
    });
    return result;
}

uint64_t MessageStore::findFirstSequence (std::string_view filter) const {
    uint64_t result = UINT64_MAX;
    visitSubjects (filter, [&result] (const Subject& subject) {
        result = std::min (result, subject.sequences.front ());
    });
    return result == UINT64_MAX ? 0 : result;
}

// Asks every subject, so it takes the same time wherever the messages are.
std::vector<uint64_t>
MessageStore::collect (const SubjectFilter& filter, uint64_t start, size_t limit) const {
    std::vector<uint64_t> result;
    uint64_t end        = UINT64_MAX;
    const auto keepLess = [&result, &end, limit] {
        const auto last = result.begin () + static_cast<ptrdiff_t> (limit);
        std::ranges::nth_element (result, last);
        end = *last;
        result.resize (limit);
    };
    visitSubjects (filter, [&] (const Subject& subject) {
        size_t added = 0;
        subject.sequences.visit (start, [&] (uint64_t sequence) {
            if (sequence >= end || added++ == limit) {
                return false;
            }
            result.push_back (sequence);
            return true;
        });
        if (result.size () > 16 * limit) {
            keepLess ();
        }
    });
    if (result.size () > limit) {
        keepLess ();
    }
    std::ranges::sort (result);
    return result;
}

MessageStore::Matches MessageStore::findMatches (const SubjectFilter& filter,
uint64_t start,
uint64_t expected) const {
    constexpr size_t LIMIT = 1024, MAX_STEPS = 16 * 1024;
    Matches result;
    result.end = _state.lastSequence + 1;
    if (start >= result.end || expected == 0) {
        result.end = std::max (start, result.end);
        return result;
    }
    // Looking at one message after the other is best when many of them match.
    const uint64_t distance = result.end - std::max (start, _state.firstSequence);
    const uint64_t steps = distance / expected * std::min (expected, LIMIT);
    const uint64_t subjects =
    filter.isWithoutWildcards () ? filter.subjects ().size () : _subjects.size ();
    if (!filter.isEverything () && steps > 2 * subjects) {
        result.sequences = collect (filter, start, LIMIT);
        if (result.sequences.size () == LIMIT) {
            result.end = result.sequences.back () + 1;
        }
        return result;
    }
    size_t step = 0;
    for (auto message = _index.from (start); message;
         message      = _index.from (message->sequence + 1)) {
        if (step++ == MAX_STEPS || result.sequences.size () == LIMIT) {
            result.end = message->sequence;
            break;
        }
        if (filter.isEverything () || filter.matches (subjectOf (*message))) {
            result.sequences.push_back (message->sequence);
        }
    }
    return result;
}

std::optional<std::vector<uint64_t>> MessageStore::findLastOfEach (
const std::vector<std::string>& filters,
uint64_t end,
size_t limit) const {
    // Several filters can find the same. Never has more than one too many.
    std::set<uint64_t> found;
    const auto isTooMuch = [&found, limit] { return found.size () > limit; };
    const auto add       = [&found, end] (const Subject& subject) {
        if (const auto last = end < UINT64_MAX ?
              subject.sequences.previous (end + 1) :
              std::optional (subject.sequences.back ())) {
            found.insert (*last);
        }
    };
    size_t patterns = 0;
    std::string_view pattern;
    SubjectTree<char> tree;
    for (const std::string_view filter :
    std::set<std::string_view> (filters.begin (), filters.end ())) {
        if (!hasWildcards (filter)) {
            visitSubjects (filter, add);
        } else if (tree.insert (filter, 0)) {
            patterns++;
            pattern = filter;
        }
        if (isTooMuch () || patterns > limit) {
            return std::nullopt;
        }
    }
    if (patterns == 0) {
        return std::vector (found.begin (), found.end ());
    }
    // Looks only once at every subject, for all filters together.
    for (const auto& [name, subject] : _subjects) {
        bool matches = false;
        if (patterns == 1) {
            // The same, but faster.
            matches = matchesPattern (name, pattern);
        } else {
            tree.matchTokens (
            splitTokens (name), [&matches] (char) { matches = true; });
        }
        if (matches) {
            add (subject);
        }
        if (isTooMuch ()) {
            return std::nullopt;
        }
    }
    return std::vector (found.begin (), found.end ());
}

uint64_t MessageStore::sequenceAt (Timestamp time) const {
    const auto message = _index.since (time);
    return message ? message->sequence : _state.lastSequence + 1;
}

std::map<std::string, uint64_t> MessageStore::countSubjects (std::string_view filter) const {
    std::map<std::string, uint64_t> result;
    visitSubjects (filter, [&] (const Subject& subject) {
        result.emplace (_names[subject.number]->first, subject.sequences.size ());
    });
    return result;
}

uint64_t MessageStore::purge (std::string_view filter, uint64_t sequence, uint64_t keep) {
    auto* const observer  = std::exchange (_observer, nullptr);
    const uint64_t purged = purgeSome (filter, sequence, keep);
    _observer             = observer;
    if (observer) {
        observer->purged (filter);
    }
    return purged;
}

uint64_t MessageStore::purgeSome (std::string_view filter, uint64_t sequence, uint64_t keep) {
    // There is nothing before the first one.
    if (sequence == 1) {
        return 0;
    }
    if (isEverything (filter) && keep == 0) {
        return sequence == 0 ? clear (_state.lastSequence + 1) : compact (sequence);
    }
    uint64_t left = 0;
    if (isEverything (filter)) {
        left = _state.messages;
    } else {
        visitSubjects (filter,
        [&left] (const Subject& subject) { left += subject.sequences.size (); });
    }
    left -= std::min (left, keep);
    uint64_t purged = 0;
    for (uint64_t start = 0; purged < left; purged++) {
        const auto message = next (filter, start);
        if (sequence > 0 && message->sequence >= sequence) {
            break;
        }
        start = message->sequence + 1;
        remove (*message);
    }
    return purged;
}

uint64_t MessageStore::compact (uint64_t sequence) {
    if (_state.firstSequence > sequence) {
        return 0;
    }
    if (sequence > _state.lastSequence) {
        return clear (sequence);
    }
    uint64_t purged = 0;
    for (auto message                                     = _index.from (0);
         message && message->sequence < sequence; message = _index.from (0)) {
        remove (*message);
        purged++;
    }
    return purged;
}

uint64_t MessageStore::clear (uint64_t nextSequence) {
    const uint64_t purged = _state.messages;
    if (!_log) {
        deleteContents ();
    }
    _index.clear ();
    _subjects.clear ();
    _names          = {};
    _freeNumbers    = {};
    _expiries       = {};
    _keptForever    = {};
    _firstAging     = 0;
    _state.messages = _state.bytes = 0;
    _state.firstSequence           = nextSequence;
    _state.lastSequence            = nextSequence - 1;
    if (_log) {
        _log->clear ();
        markFlushed ();
    }
    return purged;
}

const MessageStore::Expiry* MessageStore::firstExpiry () {
    while (!_expiries.empty () && !contains (_expiries.front ().second)) {
        std::ranges::pop_heap (_expiries, std::greater ());
        _expiries.pop_back ();
    }
    return _allowsTtl && !_expiries.empty () ? &_expiries.front () : nullptr;
}

std::optional<MessageStore::Message> MessageStore::firstAging () {
    auto message = _index.from (_firstAging);
    while (message && !_keptForever.empty () &&
    _keptForever.next (message->sequence) == message->sequence) {
        message = _index.from (message->sequence + 1);
    }
    _firstAging = message ? message->sequence : _state.lastSequence + 1;
    return message;
}

std::optional<uint64_t> MessageStore::findExpired (Timestamp now, int64_t maxAge) {
    if (maxAge > 0) {
        if (const auto message = firstAging (); message && message->time <= now - maxAge) {
            return message->sequence;
        }
    }
    const Expiry* const next = firstExpiry ();
    return next && next->first <= now ? std::optional (next->second) : std::nullopt;
}

std::optional<Timestamp> MessageStore::nextExpiry (int64_t maxAge) {
    std::optional<Timestamp> result;
    if (const auto message = maxAge > 0 ? firstAging () : std::nullopt) {
        result = after (message->time, maxAge);
    }
    if (const Expiry* const next = firstExpiry ()) {
        result = std::min (result.value_or (INT64_MAX), next->first);
    }
    return result;
}

void MessageStore::expire (Timestamp now, int64_t maxAge) {
    while (const auto sequence = findExpired (now, maxAge)) {
        remove (*sequence);
    }
}

} // namespace stanxx
