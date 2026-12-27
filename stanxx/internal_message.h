#pragma once

#include "buffer.h"
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace stanxx {

// A message for a part of the server itself, such as a stream. Many of them
// follow each other in one buffer.
struct InternalMessage {
    std::string_view subject;
    std::string_view reply;
    std::string_view headers;
    std::string_view data;
    // Who sent it, as JSON. Only when the receiver wants to know, and it is not
    // in the headers of a request from another account.
    std::string_view sender{};
    // There was no room for anything but the subject and reply.
    bool isDropped{};
    // Not to be stored: a request about the stream, in line with its messages.
    bool isRequest{};

    size_t size () const {
        size_t result = sizeof (Sizes);
        for (const auto part : parts ()) {
            result += part.size ();
        }
        return result;
    }

    // `out` needs room for size () bytes.
    void write (char* out) const {
        Sizes sizes{ {}, isDropped, isRequest };
        size_t i = 0;
        for (const auto part : parts ()) {
            sizes.parts[i++] = static_cast<uint32_t> (part.size ());
        }
        std::memcpy (out, &sizes, sizeof (sizes));
        out += sizeof (sizes);
        for (const auto part : parts ()) {
            if (!part.empty ()) {
                std::memcpy (out, part.data (), part.size ());
                out += part.size ();
            }
        }
    }

    // Takes the first message out of `data`, which must not be empty.
    static InternalMessage read (std::string_view& data) {
        Sizes sizes;
        std::memcpy (&sizes, data.data (), sizeof (sizes));
        data.remove_prefix (sizeof (sizes));
        auto next = [&data, &sizes, i = 0] () mutable {
            const auto part = data.substr (0, sizes.parts[i++]);
            data.remove_prefix (part.size ());
            return part;
        };
        InternalMessage result;
        result.subject   = next ();
        result.reply     = next ();
        result.headers   = next ();
        result.data      = next ();
        result.sender    = next ();
        result.isDropped = sizes.isDropped;
        result.isRequest = sizes.isRequest;
        return result;
    }

    private:
    struct Sizes {
        uint32_t parts[5];
        bool isDropped;
        bool isRequest;
    };
    std::array<std::string_view, 5> parts () const {
        return { subject, reply, headers, data, sender };
    }
};

} // namespace stanxx
