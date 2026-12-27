#pragma once

#include <string>
#include <string_view>

namespace stanxx {

// The value of a header in "NATS/1.0\r\nName: value\r\n\r\n", or an empty one
// without it. Like nats-server, this compares the name exactly.
std::string_view findHeader (std::string_view headers, std::string_view name);

// Leaves nothing when there are no other headers.
std::string removeHeader (std::string_view headers, std::string_view name);

} // namespace stanxx
