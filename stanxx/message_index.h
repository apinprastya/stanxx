#pragma once

#include "timestamp.h"
#include <array>
#include <bit>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <utility>

namespace stanxx {

// What is known about each message of a stream without its content, in the order
// of the sequence numbers. Takes about 10 bytes per message: 64 neighbours share
// a block, which has every field in as few bytes as these need.
class MessageIndex {
    public:
    struct Message {
        uint64_t sequence{};
        Timestamp time{};
        // Where the content is.
        uint64_t place{};
        // Below 2^31.
        uint32_t size{};
        // A number for it.
        uint32_t subject{};
        bool hasHeaders{};
    };

    MessageIndex ()                               = default;
    MessageIndex (const MessageIndex&)            = delete;
    MessageIndex& operator= (const MessageIndex&) = delete;

    uint64_t size () const {
        return _size;
    }
    void clear ();

    // Must come after all others.
    void append (const Message& message);
    // Anywhere, but slower. Must not be there yet.
    void insert (const Message& message);
    // Must be there.
    void remove (uint64_t sequence);
    // Changes where messages are: pairs of a sequence number and a place, in
    // order. All must be there.
    void move (std::span<const std::pair<uint64_t, uint64_t>> places);

    // The lowest sequence number, or null when there are none.
    std::optional<uint64_t> first () const {
        return _blocks.empty () ? std::nullopt :
                                  std::optional (_blocks.begin ()->first * BLOCK_SIZE +
                                  std::countr_zero (_blocks.begin ()->second.used));
    }
    std::optional<Message> at (uint64_t sequence) const;
    // The first one from this sequence number on.
    std::optional<Message> from (uint64_t sequence) const;
    // The first one of this time or later.
    std::optional<Message> since (Timestamp time) const;
    // How many are before this sequence number.
    uint64_t countBefore (uint64_t sequence) const;

    private:
    static constexpr uint64_t BLOCK_SIZE = 64;
    using Rows                           = std::array<Message, BLOCK_SIZE>;
    struct Block {
        // A bit for each message.
        uint64_t used{};
        // A Header and the packed fields. Null for the last block while it
        // grows: that one is in _tail.
        std::unique_ptr<char[]> packed{};
    };
    struct Header;
    // Long gaps cost nothing. There are no empty blocks.
    using Blocks = std::map<uint64_t, Block>;

    uint64_t _size{};
    Blocks _blocks;
    std::unique_ptr<Rows> _tail;
    // Where the last search ended, because the next one is often close.
    mutable Blocks::const_iterator _last{ _blocks.end () };

    // The first block from `key` on.
    Blocks::const_iterator find (uint64_t key) const;
    Message read (Blocks::const_iterator block, uint64_t position) const;
    void unpack (Blocks::const_iterator block, Rows& rows) const;
    static void pack (Block& block, const Rows& rows);
};

} // namespace stanxx
