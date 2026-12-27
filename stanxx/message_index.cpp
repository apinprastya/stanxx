#include "message_index.h"
#include "packed.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <iterator>

namespace stanxx {

namespace {

constexpr size_t FIELDS = 4;
using Fields            = std::array<uint64_t, FIELDS>;

Fields toFields (const MessageIndex::Message& message) {
    return { static_cast<uint64_t> (message.time), message.place, message.subject,
        uint64_t{ message.size } << 1 | (message.hasHeaders ? 1 : 0) };
}

template <typename Visitor> void visitBits (uint64_t bits, Visitor&& visit) {
    for (; bits != 0; bits &= bits - 1) {
        visit (static_cast<uint64_t> (std::countr_zero (bits)));
    }
}

} // namespace

// The rows follow, each with all fields as differences from `lowest`.
struct MessageIndex::Header {
    // Which messages have a row. Some can be removed since then.
    uint64_t stored;
    Fields lowest;
    std::array<uint8_t, FIELDS> width;
    uint32_t rowSize;
};

void MessageIndex::clear () {
    _blocks.clear ();
    _last = _blocks.end ();
    _tail.reset ();
    _size = 0;
}

void MessageIndex::pack (Block& block, const Rows& rows) {
    Header header{ .stored = block.used, .lowest = {}, .width = {}, .rowSize = 0 };
    header.lowest.fill (UINT64_MAX);
    Fields highest{};
    visitBits (block.used, [&] (uint64_t position) {
        const Fields fields = toFields (rows[position]);
        for (size_t i = 0; i < FIELDS; i++) {
            header.lowest[i] = std::min (header.lowest[i], fields[i]);
            highest[i]       = std::max (highest[i], fields[i]);
        }
    });
    for (size_t i = 0; i < FIELDS; i++) {
        header.width[i] = packedWidth (highest[i] - header.lowest[i]);
        header.rowSize += header.width[i];
    }
    block.packed = std::make_unique_for_overwrite<char[]> (sizeof (header) +
    size_t{ header.rowSize } * std::popcount (block.used) + PACKED_PADDING);
    char* out    = block.packed.get ();
    std::memcpy (out, &header, sizeof (header));
    out += sizeof (header);
    visitBits (block.used, [&] (uint64_t position) {
        const Fields fields = toFields (rows[position]);
        for (size_t i = 0; i < FIELDS; i++) {
            writePacked (out, fields[i] - header.lowest[i]);
            out += header.width[i];
        }
    });
}

MessageIndex::Message MessageIndex::read (Blocks::const_iterator block, uint64_t position) const {
    if (!block->second.packed) {
        return (*_tail)[position];
    }
    Header header;
    std::memcpy (&header, block->second.packed.get (), sizeof (header));
    const size_t row = std::popcount (header.stored & ((uint64_t{ 1 } << position) - 1));
    const char* in =
    block->second.packed.get () + sizeof (header) + row * header.rowSize;
    Fields fields;
    for (size_t i = 0; i < FIELDS; i++) {
        fields[i] = header.lowest[i] + readPacked (in, header.width[i]);
        in += header.width[i];
    }
    return { block->first * BLOCK_SIZE + position, static_cast<Timestamp> (fields[0]),
        fields[1], static_cast<uint32_t> (fields[3] >> 1),
        static_cast<uint32_t> (fields[2]), (fields[3] & 1) != 0 };
}

void MessageIndex::unpack (Blocks::const_iterator block, Rows& rows) const {
    visitBits (block->second.used,
    [&] (uint64_t position) { rows[position] = read (block, position); });
}

MessageIndex::Blocks::const_iterator MessageIndex::find (uint64_t key) const {
    // Old messages go first.
    if (_blocks.empty () || key <= _blocks.begin ()->first) {
        return _last = _blocks.begin ();
    }
    if (_last != _blocks.end () && _last->first <= key) {
        if (_last->first == key) {
            return _last;
        }
        const auto next = std::next (_last);
        if (next == _blocks.end () || next->first >= key) {
            _last = next;
            return next;
        }
    }
    return _last = _blocks.lower_bound (key);
}

void MessageIndex::append (const Message& message) {
    const uint64_t key = message.sequence / BLOCK_SIZE;
    if (!_tail) {
        _tail = std::make_unique<Rows> ();
    }
    if (_blocks.empty () || _blocks.rbegin ()->first != key) {
        if (!_blocks.empty () && !_blocks.rbegin ()->second.packed) {
            pack (_blocks.rbegin ()->second, *_tail);
        }
        _blocks.try_emplace (_blocks.end (), key);
    }
    Block& block = _blocks.rbegin ()->second;
    if (block.packed) {
        // Newer ones than this were removed.
        unpack (std::prev (_blocks.end ()), *_tail);
        block.packed.reset ();
    }
    (*_tail)[message.sequence % BLOCK_SIZE] = message;
    block.used |= uint64_t{ 1 } << message.sequence % BLOCK_SIZE;
    _size++;
}

void MessageIndex::insert (const Message& message) {
    const uint64_t key = message.sequence / BLOCK_SIZE;
    if (_blocks.empty () || _blocks.rbegin ()->first < key) {
        append (message);
        return;
    }
    _size++;
    const auto it      = _blocks.try_emplace (key).first;
    Block& block       = it->second;
    const uint64_t bit = uint64_t{ 1 } << message.sequence % BLOCK_SIZE;
    if (block.used != 0 && !block.packed) {
        (*_tail)[message.sequence % BLOCK_SIZE] = message;
        block.used |= bit;
        return;
    }
    Rows rows;
    unpack (it, rows);
    rows[message.sequence % BLOCK_SIZE] = message;
    block.used |= bit;
    pack (block, rows);
}

void MessageIndex::remove (uint64_t sequence) {
    _size--;
    const uint64_t key = sequence / BLOCK_SIZE;
    const bool isFirst = _blocks.begin ()->first == key;
    // Usually, this was just looked at.
    const auto found = find (key);
    // Erases nothing, and gives an iterator that can change the block.
    const auto it = _blocks.erase (found, found);
    Block& block  = it->second;
    block.used &= ~(uint64_t{ 1 } << sequence % BLOCK_SIZE);
    if (block.used == 0) {
        if (_last == it) {
            _last = _blocks.end ();
        }
        _blocks.erase (it);
        return;
    }
    // The first one is usually gone soon.
    if (block.packed && !isFirst) {
        uint64_t stored;
        std::memcpy (&stored, block.packed.get (), sizeof (stored));
        if (std::popcount (block.used) * 4 <= std::popcount (stored)) {
            Rows rows;
            unpack (it, rows);
            pack (block, rows);
        }
    }
}

void MessageIndex::move (std::span<const std::pair<uint64_t, uint64_t>> places) {
    Rows rows;
    while (!places.empty ()) {
        const uint64_t key  = places.front ().first / BLOCK_SIZE;
        const auto it       = _blocks.find (key);
        const bool isPacked = it->second.packed != nullptr;
        Rows& changed       = isPacked ? rows : *_tail;
        if (isPacked) {
            unpack (it, rows);
        }
        for (; !places.empty () && places.front ().first / BLOCK_SIZE == key;
             places = places.subspan (1)) {
            changed[places.front ().first % BLOCK_SIZE].place = places.front ().second;
        }
        if (isPacked) {
            pack (it->second, rows);
        }
    }
}

std::optional<MessageIndex::Message> MessageIndex::at (uint64_t sequence) const {
    const auto it           = find (sequence / BLOCK_SIZE);
    const uint64_t position = sequence % BLOCK_SIZE;
    if (it == _blocks.end () || it->first != sequence / BLOCK_SIZE ||
    (it->second.used >> position & 1) == 0) {
        return std::nullopt;
    }
    return read (it, position);
}

std::optional<MessageIndex::Message> MessageIndex::from (uint64_t sequence) const {
    auto it = find (sequence / BLOCK_SIZE);
    if (it != _blocks.end () && it->first == sequence / BLOCK_SIZE) {
        const uint64_t position = sequence % BLOCK_SIZE;
        if (const uint64_t used = it->second.used >> position; used != 0) {
            return read (it, position + std::countr_zero (used));
        }
        ++it;
    }
    return it == _blocks.end () ?
    std::nullopt :
    std::optional (read (it, std::countr_zero (it->second.used)));
}

std::optional<MessageIndex::Message> MessageIndex::since (Timestamp time) const {
    for (auto it = _blocks.begin (); it != _blocks.end (); ++it) {
        // The last message says whether the whole block is too old.
        const uint64_t used = it->second.used;
        if (read (it, BLOCK_SIZE - 1 - std::countl_zero (used)).time < time) {
            continue;
        }
        for (uint64_t left = used; true; left &= left - 1) {
            const auto message = read (it, std::countr_zero (left));
            if (message.time >= time) {
                return message;
            }
        }
    }
    return std::nullopt;
}

uint64_t MessageIndex::countBefore (uint64_t sequence) const {
    if (_blocks.empty ()) {
        return 0;
    }
    const uint64_t key  = sequence / BLOCK_SIZE;
    const auto middle   = _blocks.lower_bound (key);
    const uint64_t bits = middle != _blocks.end () && middle->first == key ?
    middle->second.used & ((uint64_t{ 1 } << sequence % BLOCK_SIZE) - 1) :
    0;
    // Goes through the smaller part.
    const bool isLate = key > (_blocks.begin ()->first + _blocks.rbegin ()->first) / 2;
    uint64_t sum = 0;
    for (auto it = isLate ? middle : _blocks.begin ();
         it != (isLate ? _blocks.end () : middle); ++it) {
        sum += std::popcount (it->second.used);
    }
    return (isLate ? _size - sum : sum) + std::popcount (bits);
}

} // namespace stanxx
