#include "sequence_list.h"
#include <algorithm>
#include <array>
#include <bit>
#include <iterator>
#include <utility>

namespace stanxx {

size_t SequenceList::Chunk::countBefore (uint64_t sequence) const {
    size_t low = 0, high = count;
    while (low < high) {
        const size_t middle = (low + high) / 2;
        if (at (middle) < sequence) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    return low;
}

size_t SequenceList::Chunk::copy (uint64_t* out) const {
    for (size_t i = 0; i < count; i++) {
        out[i] = at (i);
    }
    return count;
}

void SequenceList::Chunk::assign (std::span<const uint64_t> sequences) {
    base                 = sequences.front ();
    start                = 0;
    count                = static_cast<uint8_t> (sequences.size ());
    const uint64_t range = sequences.back () - base;
    if (range == sequences.size () - 1) {
        width = room = 0;
        data.reset ();
        return;
    }
    width = packedWidth (range);
    if (sequences.size () * width <= sizeof (inside)) {
        room   = static_cast<uint8_t> (sizeof (inside) / width);
        inside = 0;
        data.reset ();
        for (size_t i = 0; i < sequences.size (); i++) {
            inside |= (sequences[i] - base) << i * width * 8;
        }
        return;
    }
    // Nothing is smaller than 24 bytes for the system.
    room = static_cast<uint8_t> (std::clamp<size_t> (
    std::max<size_t> (std::bit_ceil (sequences.size ()), (24 - PACKED_PADDING) / width),
    1, SIZE));
    data = std::make_unique_for_overwrite<char[]> (size_t{ room } * width + PACKED_PADDING);
    for (size_t i = 0; i < sequences.size (); i++) {
        writePacked (data.get () + i * width, sequences[i] - base);
    }
}

bool SequenceList::Chunk::append (uint64_t sequence) {
    const size_t end    = size_t{ start } + count;
    const uint64_t more = sequence - base;
    if (count > 0 && end < SIZE) {
        if (width == 0 && more == end) {
            count++;
            return true;
        }
        if (width > 0 && end < room && packedWidth (more) <= width) {
            if (data) {
                writePacked (data.get () + end * width, more);
            } else {
                // One that was removed can still be there.
                const size_t shift = end * width * 8;
                inside = lowBytes (inside, end * width) | more << shift;
            }
            count++;
            return true;
        }
    }
    // One that is only used up at the front can start again.
    if (end == SIZE && count > SIZE / 2) {
        return false;
    }
    std::array<uint64_t, SIZE> all;
    const size_t size = copy (all.data ());
    all[size]         = sequence;
    assign (std::span (all).first (size + 1));
    return true;
}

void SequenceList::Chunk::remove (uint64_t sequence) {
    const size_t index = front () == sequence ? 0 : countBefore (sequence);
    if (index > 0 && index + 1 < count) {
        std::array<uint64_t, SIZE> all;
        const size_t size = copy (all.data ());
        std::copy (all.begin () + index + 1, all.begin () + size, all.begin () + index);
        assign (std::span (all).first (size - 1));
        return;
    }
    start += index == 0 ? 1 : 0;
    count--;
    if (count <= 1) {
        // Needs no memory.
        *this = { .base = count == 1 ? front () : 0, .count = count };
    }
}

size_t SequenceList::find (uint64_t sequence) const {
    const auto it = std::partition_point (_full.begin () + _first, _full.end (),
    [sequence] (const Chunk& chunk) { return chunk.back () < sequence; });
    return it - _full.begin ();
}

void SequenceList::append (uint64_t sequence) {
    if (!_open.append (sequence)) {
        _full.push_back (std::exchange (_open, {}));
        _open.append (sequence);
    }
    _size++;
}

void SequenceList::insert (uint64_t sequence) {
    if (empty () || back () < sequence) {
        append (sequence);
        return;
    }
    const size_t index = find (sequence);
    Chunk& chunk       = index < _full.size () ? _full[index] : _open;
    std::array<uint64_t, Chunk::SIZE + 1> all;
    size_t size         = chunk.copy (all.data ());
    const size_t before = chunk.countBefore (sequence);
    std::copy_backward (all.begin () + before, all.begin () + size, all.begin () + size + 1);
    all[before] = sequence;
    size++;
    _size++;
    if (size <= Chunk::SIZE) {
        chunk.assign (std::span (all).first (size));
        return;
    }
    chunk.assign (std::span (all).subspan (size / 2, size - size / 2));
    Chunk half;
    half.assign (std::span (all).first (size / 2));
    _full.insert (_full.begin () + index, std::move (half));
}

void SequenceList::removeChunk (size_t index) {
    if (index > _first) {
        _full.erase (_full.begin () + index);
        return;
    }
    _full[index] = {};
    _first++;
    // Not every time, because there can be many.
    if (_first * 2 >= _full.size ()) {
        _full.erase (_full.begin (), _full.begin () + _first);
        _first = 0;
        if (_full.size () < _full.capacity () / 4) {
            _full.shrink_to_fit ();
        }
    }
}

void SequenceList::remove (uint64_t sequence) {
    const size_t index = front () == sequence ? _first : find (sequence);
    Chunk& chunk       = index < _full.size () ? _full[index] : _open;
    chunk.remove (sequence);
    _size--;
    if (chunk.count == 0 && index < _full.size ()) {
        removeChunk (index);
    }
}

std::optional<uint64_t> SequenceList::next (uint64_t sequence) const {
    if (empty () || back () < sequence) {
        return std::nullopt;
    }
    const size_t index = find (sequence);
    const Chunk& chunk = index < _full.size () ? _full[index] : _open;
    return chunk.at (chunk.countBefore (sequence));
}

std::optional<uint64_t> SequenceList::previous (uint64_t sequence) const {
    if (empty () || front () >= sequence) {
        return std::nullopt;
    }
    const size_t index  = find (sequence);
    const Chunk& chunk  = index < _full.size () ? _full[index] : _open;
    const size_t before = chunk.countBefore (sequence);
    return before > 0 ? chunk.at (before - 1) : _full[index - 1].back ();
}

size_t SequenceList::countBefore (uint64_t sequence) const {
    const size_t index = find (sequence);
    const auto sum     = [this] (size_t from, size_t to) {
        size_t result = 0;
        for (size_t i = from; i < to; i++) {
            result += _full[i].count;
        }
        return result;
    };
    const Chunk& chunk = index < _full.size () ? _full[index] : _open;
    // Goes through the smaller part.
    const size_t before = index - _first < _full.size () - index ?
    sum (_first, index) :
    _size - _open.count - sum (index, _full.size ());
    return before + chunk.countBefore (sequence);
}

} // namespace stanxx
