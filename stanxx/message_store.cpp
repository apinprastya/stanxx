#include "message_store.h"
#include <bit>
#include <cstring>
#include <new>
#include <ranges>
#include <set>
#include <utility>

namespace stanxx {

namespace {

bool isEverything (std::string_view filter) {
    return filter.empty () || filter == ">";
}

} // namespace

MessageStore::MessageStore (const StreamConfig& config,
std::optional<MessageLog::Settings> log) {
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

void MessageStore::load (const LogMessage& message,
uint32_t size,
uint32_t headerSize,
MessageLog::Place place) {
    const auto dataSize = static_cast<uint32_t> (
    size - recordSize (message.subject.size (), headerSize, 0));
    append (message.subject, message.sequence, message.time, headerSize,
    dataSize, sizeof (place))
    .place () = place;
}

std::optional<MessageLog::Place> MessageStore::unload (uint64_t sequence) {
    const auto place = placeOf (sequence);
    remove (sequence);
    return place;
}

void MessageStore::finishLoading (const MessageLog::State& state) {
    for (const auto* message = from (0);
         message && message->sequence < state.firstSequence; message = from (0)) {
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
    const auto* message = at (sequence);
    return message ? std::optional (message->place ()) : std::nullopt;
}

void MessageStore::move (uint64_t sequence, MessageLog::Place place) {
    at (sequence)->place () = place;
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
    for (const auto* message = from (failed); message; message = from (failed)) {
        remove (*message);
    }
    _state.lastSequence = _flushedSequence;
    _state.lastTime     = _flushedTime;
    restoreEvicted ();
    if (_state.messages == 0) {
        // A stream that was never used can start at 0 or 1.
        _state.firstSequence = _state.lastSequence > 0 ? _state.lastSequence + 1 : _flushedFirst;
    }
    _log->forget (failed);
    return failed;
}

void MessageStore::configure (const StreamConfig& config) {
    _maxMessages          = config.maxMessages;
    _maxBytes             = config.maxBytes;
    _maxPerSubject        = config.maxMessagesPerSubject;
    _discardNew           = config.discard == StreamConfig::Discard::New;
    _discardNewPerSubject = config.discardNewPerSubject;
    enforceLimits ();
    // Can remove subjects, but always leaves at least one message of each.
    for (auto& [name, subject] : _subjects) {
        enforceLimit (subject);
    }
}

std::optional<StoredMessage> MessageStore::view (const Message& message) const {
    if (_log) {
        const auto found =
        _log->read (message.place (), static_cast<uint32_t> (sizeOf (message)));
        // Also a damaged index could lead to another one.
        if (!found || found->sequence != message.sequence) {
            return std::nullopt;
        }
        return StoredMessage{ message.sequence, message.time,
            message.subject->name, found->headers, found->data };
    }
    const auto content = message.content ();
    return StoredMessage{ message.sequence, message.time, message.subject->name,
        content.substr (0, message.headerSize), content.substr (message.headerSize) };
}

uint64_t MessageStore::sizeOf (const Message& message) const {
    const uint64_t content = size_t{ message.headerSize } + message.dataSize;
    return _log ?
    recordSize (message.subject->name.size (), message.headerSize, message.dataSize) :
    message.subject->name.size () + content + 16;
}

// Only when new messages are refused, instead of removing old ones.
std::optional<MessageStore::Error>
MessageStore::check (const Subject* subject, uint64_t size) const {
    // Then the oldest one of the subject makes room.
    const bool replaces = _maxPerSubject > 0 && subject &&
    subject->count >= static_cast<uint64_t> (_maxPerSubject);
    if (replaces && _discardNewPerSubject) {
        return Error::MaxMessagesPerSubject;
    }
    if (_maxMessages > 0 &&
    _state.messages >= static_cast<uint64_t> (_maxMessages) && !replaces) {
        return Error::MaxMessages;
    }
    if (_maxBytes > 0 && _state.bytes + size > static_cast<uint64_t> (_maxBytes) &&
    (!replaces || sizeOf (*subject->first) < size)) {
        return Error::MaxBytes;
    }
    return std::nullopt;
}

std::expected<uint64_t, MessageStore::Error> MessageStore::store (std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp time,
bool isRestored) {
    const uint64_t size = sizeOf (subject, headers, data);
    if (_discardNew && !isRestored) {
        const auto it = _subjects.find (subject);
        if (const auto error = check (it == _subjects.end () ? nullptr : &it->second, size)) {
            return std::unexpected (*error);
        }
    }
    const uint64_t sequence = _state.lastSequence + 1;
    const auto headerSize   = static_cast<uint32_t> (headers.size ());
    const auto dataSize     = static_cast<uint32_t> (data.size ());
    Subject* entry{};
    if (_log) {
        if (size > MAX_RECORD || subject.size () > UINT16_MAX) {
            return std::unexpected (Error::TooLarge);
        }
        const auto place = _log->add ({ sequence, time, subject, headers, data });
        auto& message =
        append (subject, sequence, time, headerSize, dataSize, sizeof (place));
        message.place () = place;
        entry            = message.subject;
    } else {
        auto& message = append (subject, sequence, time, headerSize, dataSize,
        headers.size () + data.size ());
        char* content = reinterpret_cast<char*> (&message + 1);
        if (!headers.empty ()) {
            std::memcpy (content, headers.data (), headers.size ());
        }
        if (!data.empty ()) {
            std::memcpy (content + headers.size (), data.data (), data.size ());
        }
        entry = message.subject;
    }
    enforceLimit (*entry);
    enforceLimits ();
    return sequence;
}

void MessageStore::skipTo (uint64_t sequence) {
    _state.lastSequence = sequence - 1;
    if (_state.messages == 0) {
        _state.firstSequence = sequence;
    }
}

MessageStore::Message& MessageStore::append (std::string_view subject,
uint64_t sequence,
Timestamp time,
uint32_t headerSize,
uint32_t dataSize,
size_t extraSize) {
    auto it = _subjects.find (subject);
    if (it == _subjects.end ()) {
        it              = _subjects.emplace (subject, Subject{}).first;
        it->second.name = it->first;
    }
    Subject& entry = it->second;
    void* memory   = ::operator new (sizeof (Message) + extraSize);
    std::unique_ptr<Message, Free> owner (new (memory)
    Message{ sequence, time, &entry, entry.last, nullptr, headerSize, dataSize });
    Message& message = *owner;

    (entry.last ? entry.last->next : entry.first) = &message;
    entry.last                                    = &message;
    entry.count++;
    const uint64_t key = sequence / BLOCK_SIZE;
    if (_blocks.empty () || _blocks.rbegin ()->first != key) {
        _blocks.try_emplace (_blocks.end (), key);
    }
    Block& block                          = _blocks.rbegin ()->second;
    block.messages[sequence % BLOCK_SIZE] = std::move (owner);
    block.used |= 1u << sequence % BLOCK_SIZE;

    if (_state.messages++ == 0) {
        _state.firstSequence = sequence;
    }
    _state.bytes += sizeOf (message);
    _state.lastSequence = sequence;
    _state.lastTime     = time;
    return message;
}

void MessageStore::enforceLimit (Subject& subject) {
    while (_maxPerSubject > 0 && subject.count > static_cast<uint64_t> (_maxPerSubject)) {
        if (_log) {
            _log->willReplace (subject.first->place ());
        }
        evict (*subject.first);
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
        evict (*from (0));
    }
}

MessageStore::Message* MessageStore::at (uint64_t sequence) const {
    const auto it = _blocks.find (sequence / BLOCK_SIZE);
    return it == _blocks.end () ? nullptr :
                                  it->second.messages[sequence % BLOCK_SIZE].get ();
}

const MessageStore::Message* MessageStore::from (uint64_t sequence) const {
    auto it = _blocks.lower_bound (sequence / BLOCK_SIZE);
    if (it != _blocks.end () && it->first == sequence / BLOCK_SIZE) {
        const uint32_t used = it->second.used >> sequence % BLOCK_SIZE;
        if (used != 0) {
            return it->second
            .messages[sequence % BLOCK_SIZE + std::countr_zero (used)]
            .get ();
        }
        ++it;
    }
    // There are no empty blocks.
    return it == _blocks.end () ?
    nullptr :
    it->second.messages[std::countr_zero (it->second.used)].get ();
}

void MessageStore::remove (const Message& message) {
    take (message);
}

void MessageStore::evict (const Message& message) {
    // New ones are only taken back.
    if (!_log || message.sequence > _flushedSequence) {
        remove (message);
        return;
    }
    std::string subject (message.subject->name);
    _evicted.push_back ({ take (message), std::move (subject) });
}

// After the new messages are gone.
void MessageStore::restoreEvicted () {
    std::vector<MessageLog::Restored> restored;
    // The last one first. Each was the oldest one of its subject.
    for (auto& [message, name] : _evicted | std::views::reverse) {
        const auto it     = _subjects.try_emplace (std::move (name)).first;
        Subject& entry    = it->second;
        entry.name        = it->first;
        message->subject  = &entry;
        message->previous = nullptr;
        message->next     = entry.first;
        (entry.first ? entry.first->previous : entry.last) = message.get ();
        entry.first                                        = message.get ();
        entry.count++;
        const uint64_t sequence = message->sequence, size = sizeOf (*message);
        restored.push_back ({ sequence, message->place (), static_cast<uint32_t> (size) });
        _state.messages++;
        _state.bytes += size;
        Block& block = _blocks[sequence / BLOCK_SIZE];
        block.used |= 1u << sequence % BLOCK_SIZE;
        block.messages[sequence % BLOCK_SIZE] = std::move (message);
    }
    _evicted.clear ();
    if (const auto* first = from (0)) {
        _state.firstSequence = first->sequence;
    }
    _log->restore (std::move (restored));
}

std::unique_ptr<MessageStore::Message, MessageStore::Free> MessageStore::take (
const Message& message) {
    const uint64_t sequence = message.sequence;
    Subject& subject        = *message.subject;
    _state.messages--;
    _state.bytes -= sizeOf (message);
    if (_log) {
        _log->remove (sequence, message.place (), static_cast<uint32_t> (sizeOf (message)));
    }

    (message.previous ? message.previous->next : subject.first) = message.next;
    (message.next ? message.next->previous : subject.last) = message.previous;
    if (--subject.count == 0) {
        _subjects.erase (_subjects.find (subject.name));
    }

    const auto block = _blocks.find (sequence / BLOCK_SIZE);
    auto result = std::move (block->second.messages[sequence % BLOCK_SIZE]);
    block->second.used &= ~(1u << sequence % BLOCK_SIZE);
    if (block->second.used == 0) {
        _blocks.erase (block);
    }
    if (sequence == _state.firstSequence) {
        const auto* first = from (0);
        _state.firstSequence = first ? first->sequence : _state.lastSequence + 1;
    }
    return result;
}

bool MessageStore::remove (uint64_t sequence) {
    const auto* message = at (sequence);
    if (message) {
        remove (*message);
    }
    return message;
}

std::optional<MessageStore::Location> MessageStore::locate (uint64_t sequence) const {
    const auto* message = _log ? at (sequence) : nullptr;
    return message ? std::optional (Location{ message->place (),
                     static_cast<uint32_t> (sizeOf (*message)) }) :
                     std::nullopt;
}

MessageStore::State MessageStore::state () const {
    State result    = _state;
    result.subjects = _subjects.size ();
    if (const auto* first = from (0)) {
        result.firstTime = first->time;
    }
    return result;
}

std::vector<uint64_t> MessageStore::deleted () const {
    std::vector<uint64_t> result;
    uint64_t expected = _state.firstSequence;
    for (const auto* message = from (0); message; message = from (expected)) {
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
    const auto* message = at (sequence);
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

const MessageStore::Message* MessageStore::last (std::string_view filter) const {
    // Like in nats-server, this finds nothing when the last one was removed.
    if (isEverything (filter)) {
        return at (_state.lastSequence);
    }
    const Message* result = nullptr;
    visitSubjects (filter, [&result] (const Subject& subject) {
        if (!result || subject.last->sequence > result->sequence) {
            result = subject.last;
        }
    });
    return result;
}

std::optional<StoredMessage> MessageStore::findLast (std::string_view filter) const {
    const auto* message = last (filter);
    return message ? view (*message) : std::nullopt;
}

uint64_t MessageStore::findLastSequence (std::string_view filter) const {
    const auto* message = last (filter);
    return message ? message->sequence : 0;
}

std::optional<StoredMessage>
MessageStore::findNext (std::string_view filter, uint64_t start) const {
    const auto* message = next (filter, start);
    return message ? view (*message) : std::nullopt;
}

const MessageStore::Message* MessageStore::next (std::string_view filter, uint64_t start) const {
    if (!isEverything (filter) && !hasWildcards (filter)) {
        const auto it = _subjects.find (filter);
        return it == _subjects.end () ? nullptr : it->second.from (start).message;
    }
    for (const auto* message = from (start); message;
         message             = from (message->sequence + 1)) {
        if (isEverything (filter) || matchesPattern (message->subject->name, filter)) {
            return message;
        }
    }
    return nullptr;
}

// From both ends, because clients often want the newest ones.
MessageStore::Subject::Position MessageStore::Subject::from (uint64_t sequence) const {
    const Message* front = first;
    const Message* back  = nullptr;
    const Message* next  = last;
    for (uint64_t before = 0, after = 0; true; before++, after++) {
        if (!front || front->sequence >= sequence) {
            return { front, before };
        }
        if (!next || next->sequence < sequence) {
            return { back, count - after };
        }
        front = front->next;
        back  = std::exchange (next, next->previous);
    }
}

void MessageStore::visit (std::string_view filter,
uint64_t start,
const std::function<bool (const StoredMessage*)>& visit) const {
    const bool isOneSubject = !isEverything (filter) && !hasWildcards (filter);
    for (const auto* message = next (filter, start); message;) {
        const auto found = view (*message);
        if (!visit (found ? &*found : nullptr)) {
            return;
        }
        message = isOneSubject ? message->next : next (filter, message->sequence + 1);
    }
}

uint64_t MessageStore::count (std::string_view filter, uint64_t start) const {
    if (!isEverything (filter)) {
        uint64_t result = 0;
        visitSubjects (filter, [&result, start] (const Subject& subject) {
            result += subject.count - subject.from (start).index;
        });
        return result;
    }
    if (start <= _state.firstSequence || start > _state.lastSequence) {
        return start <= _state.firstSequence ? _state.messages : 0;
    }
    // Goes through the smaller part.
    const uint64_t key = start / BLOCK_SIZE;
    const auto middle  = _blocks.lower_bound (key);
    const bool isLate = start - _state.firstSequence > _state.lastSequence - start;
    uint64_t result = 0;
    for (auto it = isLate ? middle : _blocks.begin ();
         it != (isLate ? _blocks.end () : middle); ++it) {
        result += std::popcount (it->second.used);
    }
    const uint32_t before = middle != _blocks.end () && middle->first == key ?
    middle->second.used & ((1u << start % BLOCK_SIZE) - 1) :
    0;
    return isLate ? result - std::popcount (before) :
                    _state.messages - result - std::popcount (before);
}

std::optional<std::vector<uint64_t>> MessageStore::findLastOfEach (
const std::vector<std::string>& filters,
uint64_t end,
size_t limit) const {
    // Several filters can find the same. Never has more than one too many.
    std::set<uint64_t> found;
    const auto isTooMuch = [&found, limit] { return found.size () > limit; };
    const auto add       = [&found, end] (const Subject& subject) {
        const auto* after = end < UINT64_MAX ? subject.from (end + 1).message : nullptr;
        if (const auto* message = after ? after->previous : subject.last) {
            found.insert (message->sequence);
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
    for (const auto& [key, block] : _blocks) {
        // The last message says whether the whole block is too old.
        if (block.messages[BLOCK_SIZE - 1 - std::countl_zero (block.used)]->time < time) {
            continue;
        }
        for (const auto& message : block.messages) {
            if (message && message->time >= time) {
                return message->sequence;
            }
        }
    }
    return _state.lastSequence + 1;
}

std::map<std::string, uint64_t> MessageStore::countSubjects (std::string_view filter) const {
    std::map<std::string, uint64_t> result;
    visitSubjects (filter, [&result] (const Subject& subject) {
        result.emplace (subject.name, subject.count);
    });
    return result;
}

uint64_t MessageStore::purge (std::string_view filter, uint64_t sequence, uint64_t keep) {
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
        visitSubjects (
        filter, [&left] (const Subject& subject) { left += subject.count; });
    }
    left -= std::min (left, keep);
    uint64_t purged = 0;
    for (uint64_t start = 0; purged < left; purged++) {
        const auto* message = next (filter, start);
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
    for (const auto* message                              = from (0);
         message && message->sequence < sequence; message = from (0)) {
        remove (*message);
        purged++;
    }
    return purged;
}

uint64_t MessageStore::clear (uint64_t nextSequence) {
    const uint64_t purged = _state.messages;
    _subjects.clear ();
    _blocks.clear ();
    _state.messages = _state.bytes = 0;
    _state.firstSequence           = nextSequence;
    _state.lastSequence            = nextSequence - 1;
    if (_log) {
        _log->clear ();
        markFlushed ();
    }
    return purged;
}

void MessageStore::expire (Timestamp time) {
    for (const auto* message = from (0); message && message->time <= time;
         message             = from (0)) {
        remove (*message);
    }
}

std::optional<Timestamp> MessageStore::oldest () const {
    const auto* message = from (0);
    return message ? std::optional (message->time) : std::nullopt;
}

} // namespace stanxx
