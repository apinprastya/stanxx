#pragma once

#include "packed.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace stanxx {

// Rising numbers in little memory: usually 1 to 3 bytes for each, and nothing
// for those that follow each other. Fast at both ends, and for searching.
class SequenceList {
    public:
    size_t size () const {
        return _size;
    }
    bool empty () const {
        return _size == 0;
    }
    // Only when it is not empty.
    uint64_t front () const {
        return (_first < _full.size () ? _full[_first] : _open).front ();
    }
    uint64_t back () const {
        return (_open.count > 0 ? _open : _full.back ()).back ();
    }

    // Must be above all others.
    void append (uint64_t sequence);
    // Anywhere. Must not be there yet.
    void insert (uint64_t sequence);
    // Must be there.
    void remove (uint64_t sequence);

    // The first one from `sequence` on.
    std::optional<uint64_t> next (uint64_t sequence) const;
    // Calls visit (number) for each from `sequence` on, until that returns false.
    template <typename Visitor>
    void visit (uint64_t sequence, Visitor&& visit) const {
        size_t chunk = find (sequence);
        size_t start =
        (chunk < _full.size () ? _full[chunk] : _open).countBefore (sequence);
        for (; chunk <= _full.size (); chunk++, start = 0) {
            const Chunk& from = chunk < _full.size () ? _full[chunk] : _open;
            for (size_t i = start; i < from.count; i++) {
                if (!visit (from.at (i))) {
                    return;
                }
            }
        }
    }
    // The last one before `sequence`.
    std::optional<uint64_t> previous (uint64_t sequence) const;
    // How many come before `sequence`.
    size_t countBefore (uint64_t sequence) const;

    private:
    // Up to 64 numbers, as differences from `base`.
    struct Chunk {
        static constexpr size_t SIZE = 64;

        uint64_t base{};
        // When they follow each other, `width` is 0 and neither is used. A few
        // are in `inside`, the first one in the lowest bytes. That saves time
        // and memory for subjects with few messages.
        uint64_t inside{};
        std::unique_ptr<char[]> data{};
        // Those before `start` were removed.
        uint8_t start{};
        uint8_t count{};
        uint8_t width{};
        // How many fit.
        uint8_t room{};

        uint64_t at (size_t index) const {
            index += start;
            return base +
            (width == 0 ? index :
            data        ? readPacked (data.get () + index * width, width) :
                          lowBytes (inside >> index * width * 8, width));
        }
        uint64_t front () const {
            return at (0);
        }
        uint64_t back () const {
            return at (count - 1u);
        }
        // How many are before `sequence`.
        size_t countBefore (uint64_t sequence) const;
        // False when it is full.
        bool append (uint64_t sequence);
        void assign (std::span<const uint64_t> sequences);
        // Returns how many there are. `out` must have room for SIZE.
        size_t copy (uint64_t* out) const;
        void remove (uint64_t sequence);
    };

    size_t _size{};
    // Before this one, they are empty.
    size_t _first{};
    std::vector<Chunk> _full;
    // The last one. Only empty when nothing was added since it became empty.
    Chunk _open;

    // Which one has the first number from `sequence` on. _full.size () means
    // the last one, also when there is no such number.
    size_t find (uint64_t sequence) const;
    void removeChunk (size_t index);
};

} // namespace stanxx
