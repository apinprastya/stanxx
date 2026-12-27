#include "memory_store.h"
#include <bit>
#include <cstring>
#include <new>

namespace stanxx {

namespace {

bool isEverything (std::string_view filter) {
    return filter.empty () || filter == ">";
}

} // namespace

MemoryStore::MemoryStore (const StreamConfig& config) {
    if (config.firstSequence > 0) {
        clear (config.firstSequence);
    }
    configure (config);
}

void MemoryStore::configure (const StreamConfig& config) {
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

StoredMessage MemoryStore::view (const Message& message) {
    const auto content = message.content ();
    return { message.sequence, message.time, message.subject->name,
        content.substr (0, message.headerSize), content.substr (message.headerSize) };
}

uint64_t MemoryStore::sizeOf (const Message& message) {
    const auto stored = view (message);
    return sizeOf (stored.subject, stored.headers, stored.data);
}

// Only when new messages are refused, instead of removing old ones.
std::optional<MemoryStore::Error>
MemoryStore::check (const Subject* subject, uint64_t size) const {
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

std::expected<uint64_t, MemoryStore::Error> MemoryStore::store (std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp time) {
    const uint64_t size = sizeOf (subject, headers, data);
    auto it             = _subjects.find (subject);
    if (_discardNew) {
        if (const auto error = check (it == _subjects.end () ? nullptr : &it->second, size)) {
            return std::unexpected (*error);
        }
    }
    if (it == _subjects.end ()) {
        it              = _subjects.emplace (subject, Subject{}).first;
        it->second.name = it->first;
    }
    Subject& entry          = it->second;
    const uint64_t sequence = _state.lastSequence + 1;

    void* memory = ::operator new (sizeof (Message) + headers.size () + data.size ());
    std::unique_ptr<Message, Free> message (new (memory) Message{ sequence,
    time, &entry, entry.last, nullptr, static_cast<uint32_t> (headers.size ()),
    static_cast<uint32_t> (data.size ()) });
    char* content = reinterpret_cast<char*> (message.get () + 1);
    if (!headers.empty ()) {
        std::memcpy (content, headers.data (), headers.size ());
    }
    if (!data.empty ()) {
        std::memcpy (content + headers.size (), data.data (), data.size ());
    }

    (entry.last ? entry.last->next : entry.first) = message.get ();
    entry.last                                    = message.get ();
    entry.count++;
    const uint64_t key = sequence / BLOCK_SIZE;
    if (_blocks.empty () || _blocks.rbegin ()->first != key) {
        _blocks.try_emplace (_blocks.end (), key);
    }
    Block& block                          = _blocks.rbegin ()->second;
    block.messages[sequence % BLOCK_SIZE] = std::move (message);
    block.used |= 1u << sequence % BLOCK_SIZE;

    if (_state.messages++ == 0) {
        _state.firstSequence = sequence;
    }
    _state.bytes += size;
    _state.lastSequence = sequence;
    _state.lastTime     = time;
    enforceLimit (entry);
    enforceLimits ();
    return sequence;
}

void MemoryStore::enforceLimit (Subject& subject) {
    while (_maxPerSubject > 0 && subject.count > static_cast<uint64_t> (_maxPerSubject)) {
        remove (*subject.first);
    }
}

void MemoryStore::enforceLimits () {
    // Those that refuse new messages never remove old ones, not even when the
    // limit was lowered. The same as in nats-server.
    if (_discardNew) {
        return;
    }
    while ((_maxMessages > 0 && _state.messages > static_cast<uint64_t> (_maxMessages)) ||
    (_maxBytes > 0 && _state.bytes > static_cast<uint64_t> (_maxBytes))) {
        remove (*from (0));
    }
}

const MemoryStore::Message* MemoryStore::at (uint64_t sequence) const {
    const auto it = _blocks.find (sequence / BLOCK_SIZE);
    return it == _blocks.end () ? nullptr :
                                  it->second.messages[sequence % BLOCK_SIZE].get ();
}

const MemoryStore::Message* MemoryStore::from (uint64_t sequence) const {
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

void MemoryStore::remove (const Message& message) {
    const uint64_t sequence = message.sequence;
    Subject& subject        = *message.subject;
    _state.messages--;
    _state.bytes -= sizeOf (message);

    (message.previous ? message.previous->next : subject.first) = message.next;
    (message.next ? message.next->previous : subject.last) = message.previous;
    if (--subject.count == 0) {
        _subjects.erase (_subjects.find (subject.name));
    }

    const auto block = _blocks.find (sequence / BLOCK_SIZE);
    block->second.messages[sequence % BLOCK_SIZE].reset ();
    block->second.used &= ~(1u << sequence % BLOCK_SIZE);
    if (block->second.used == 0) {
        _blocks.erase (block);
    }
    if (sequence == _state.firstSequence) {
        const auto* first = from (0);
        _state.firstSequence = first ? first->sequence : _state.lastSequence + 1;
    }
}

bool MemoryStore::remove (uint64_t sequence) {
    const auto* message = at (sequence);
    if (message) {
        remove (*message);
    }
    return message;
}

MemoryStore::State MemoryStore::state () const {
    State result    = _state;
    result.subjects = _subjects.size ();
    if (const auto* first = from (0)) {
        result.firstTime = first->time;
    }
    return result;
}

std::vector<uint64_t> MemoryStore::deleted () const {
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

std::optional<StoredMessage> MemoryStore::find (uint64_t sequence) const {
    const auto* message = at (sequence);
    return message ? std::optional (view (*message)) : std::nullopt;
}

template <typename Visitor>
void MemoryStore::visitSubjects (std::string_view filter, Visitor&& visit) const {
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

std::optional<StoredMessage> MemoryStore::findLast (std::string_view filter) const {
    // Like in nats-server, this finds nothing when the last one was removed.
    if (isEverything (filter)) {
        return find (_state.lastSequence);
    }
    const Message* last = nullptr;
    visitSubjects (filter, [&last] (const Subject& subject) {
        if (!last || subject.last->sequence > last->sequence) {
            last = subject.last;
        }
    });
    return last ? std::optional (view (*last)) : std::nullopt;
}

std::optional<StoredMessage>
MemoryStore::findNext (std::string_view filter, uint64_t start) const {
    if (!isEverything (filter) && !hasWildcards (filter)) {
        const auto it = _subjects.find (filter);
        const Message* message = it == _subjects.end () ? nullptr : it->second.first;
        while (message && message->sequence < start) {
            message = message->next;
        }
        return message ? std::optional (view (*message)) : std::nullopt;
    }
    for (const auto* message = from (start); message;
         message             = from (message->sequence + 1)) {
        if (isEverything (filter) || matchesPattern (message->subject->name, filter)) {
            return view (*message);
        }
    }
    return std::nullopt;
}

uint64_t MemoryStore::sequenceAt (Timestamp time) const {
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

std::map<std::string, uint64_t> MemoryStore::countSubjects (std::string_view filter) const {
    std::map<std::string, uint64_t> result;
    visitSubjects (filter, [&result] (const Subject& subject) {
        result.emplace (subject.name, subject.count);
    });
    return result;
}

uint64_t MemoryStore::purge (std::string_view filter, uint64_t sequence, uint64_t keep) {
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
    for (uint64_t next = 0; purged < left; purged++) {
        const auto message = findNext (filter, next);
        if (sequence > 0 && message->sequence >= sequence) {
            break;
        }
        next = message->sequence + 1;
        remove (message->sequence);
    }
    return purged;
}

uint64_t MemoryStore::compact (uint64_t sequence) {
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

uint64_t MemoryStore::clear (uint64_t nextSequence) {
    const uint64_t purged = _state.messages;
    _subjects.clear ();
    _blocks.clear ();
    _state.messages = _state.bytes = 0;
    _state.firstSequence           = nextSequence;
    _state.lastSequence            = nextSequence - 1;
    return purged;
}

void MemoryStore::expire (Timestamp time) {
    for (const auto* message = from (0); message && message->time <= time;
         message             = from (0)) {
        remove (*message);
    }
}

std::optional<Timestamp> MemoryStore::oldest () const {
    const auto* message = from (0);
    return message ? std::optional (message->time) : std::nullopt;
}

} // namespace stanxx
