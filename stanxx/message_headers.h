#pragma once

#include "timestamp.h"
#include <cstdint>
#include <string>
#include <string_view>

namespace stanxx {

// The value of a header in "NATS/1.0\r\nName: value\r\n\r\n", or an empty one
// without it. Like nats-server, this compares the name exactly.
std::string_view findHeader (std::string_view headers, std::string_view name);

// Leaves nothing when there are no other headers.
std::string removeHeader (std::string_view headers, std::string_view name);

// For messages that a stream sends: adds where they come from. The empty line
// at the end is missing, so that there can be more.
std::string addOrigin (std::string_view headers,
std::string_view stream,
std::string_view subject,
uint64_t sequence,
Timestamp time);
void addHeader (std::string& headers, std::string_view name, std::string_view value);
void addHeader (std::string& headers, std::string_view name, uint64_t value);

} // namespace stanxx
