#pragma once

#include "timestamp.h"
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// The value of a header in "NATS/1.0\r\nName: value\r\n\r\n", or an empty one
// without it. Like nats-server, this compares the name exactly.
std::string_view findHeader (std::string_view headers, std::string_view name);

// How long to keep a message, in seconds. 0 when the headers do not say it, and
// KEEP_FOREVER also in spite of the maximum age. Null when it is not valid.
inline constexpr int32_t KEEP_FOREVER = -1;
std::optional<int32_t> readTimeToLive (std::string_view headers);
// The same for only the value.
std::optional<int32_t> parseTimeToLive (std::string_view text);

// Leaves nothing when there are no other headers.
std::string removeHeader (std::string_view headers, std::string_view name);
// The same for all whose names start with this.
std::string removeHeadersWith (std::string_view headers, std::string_view prefix);

// For messages that a stream sends: adds where they come from. The empty line
// at the end is missing, so that there can be more.
std::string addOrigin (std::string_view headers,
std::string_view stream,
std::string_view subject,
uint64_t sequence,
Timestamp time);
void addHeader (std::string& headers, std::string_view name, std::string_view value);
// Returns whole headers with this one, in the place of an old one or at the end.
std::string setHeader (std::string_view headers, std::string_view name, std::string_view value);
void addHeader (std::string& headers, std::string_view name, uint64_t value);

} // namespace stanxx
