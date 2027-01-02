#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory>
#include <string_view>
#include <utility>

namespace stanxx {

// Growing byte buffer. Unlike std::vector it does not clear new bytes first.
class Buffer {
    public:
    Buffer () = default;
    explicit Buffer (std::string_view data) {
        append (data);
    }
    Buffer (Buffer&& other) noexcept
    : _data (std::move (other._data)), _size (std::exchange (other._size, 0)),
      _capacity (std::exchange (other._capacity, 0)) {
    }
    Buffer& operator= (Buffer&& other) noexcept {
        _data     = std::move (other._data);
        _size     = std::exchange (other._size, 0);
        _capacity = std::exchange (other._capacity, 0);
        return *this;
    }

    // Makes room for `count` more bytes.
    void reserve (size_t count) {
        if (_capacity - _size < count) {
            const size_t capacity = std::max (_size + count, _capacity * 2);
            auto data = std::make_unique_for_overwrite<char[]> (capacity);
            if (_size > 0) {
                std::memcpy (data.get (), _data.get (), _size);
            }
            _data     = std::move (data);
            _capacity = capacity;
        }
    }
    // Adds `count` bytes, which the caller must fill in.
    char* extend (size_t count) {
        reserve (count);
        char* result = _data.get () + _size;
        _size += count;
        return result;
    }
    // Keeps the memory for the next bytes.
    void clear () {
        _size = 0;
    }
    void append (std::string_view data) {
        std::ranges::copy (data, extend (data.size ()));
    }

    char* data () {
        return _data.get ();
    }
    const char* data () const {
        return _data.get ();
    }
    size_t size () const {
        return _size;
    }
    bool empty () const {
        return _size == 0;
    }
    std::string_view view () const {
        return { _data.get (), _size };
    }

    private:
    std::unique_ptr<char[]> _data;
    size_t _size{};
    size_t _capacity{};
};

} // namespace stanxx
