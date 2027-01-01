#pragma once

#include "message_store.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

namespace stanxx {

inline constexpr std::string_view DIRECT_GET = "$JS.API.DIRECT.GET.";

// The name of the stream in such a subject.
inline std::string_view directGetStream (std::string_view subject) {
    const auto rest = subject.substr (DIRECT_GET.size ());
    return rest.substr (0, rest.find ('.'));
}

// A request to a stream with "allow_direct". The answer is the message itself,
// or several of them, and errors are only a status in the headers.
struct DirectGet {
    std::string_view subject;
    std::string_view headers;
    std::string_view data;
};

// `stream` can be a mirror of the one in the request. Calls answer (headers,
// data) for every part of the answer. Without a limit in the request, that has
// not much more than `maxBytes`.
void answerDirectGet (const DirectGet& request,
std::string_view stream,
const MessageStore& messages,
int64_t maxBytes,
const std::function<void (std::string_view, std::string_view)>& answer);

} // namespace stanxx
