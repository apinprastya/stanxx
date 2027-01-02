#pragma once

#include "buffer.h"
#include "timestamp.h"
#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// How the messages of a stream look in files. A log file is a LogHeader and
// then records, one after the other:
//
//   checksum 8 | size and kind 4 | sequence 8 | time 8 | subject size 2 |
//   [header size 4] | subject | headers | data
//
// Numbers are little endian. The size is the one of the whole record, which is
// also what nats-server counts for a message.
//
// Records of a batch count only together, so that also a power failure leaves
// all or none of them. They have a mark, and a first record without content
// says how long the batch is. Without that, or when one of them is damaged,
// nobody uses the others.
namespace stanxx {

struct LogHeader {
    // Another one for every file, so that an index can not belong to another.
    uint64_t id{};
    // The state of the stream when the file was started.
    uint64_t firstSequence{};
    uint64_t nextSequence{};
    std::optional<Timestamp> lastTime{};
    // The first record has all notes until then, see writeNotes ().
    bool hasNotes{};

    static constexpr size_t SIZE = 56;
    // The seed is different for every stream. So nobody can hide a record that
    // looks valid in the data of a message.
    std::string encode (uint64_t seed) const;
    static std::optional<LogHeader> decode (std::string_view data, uint64_t seed);
};

struct LogMessage {
    uint64_t sequence;
    Timestamp time;
    std::string_view subject;
    std::string_view headers;
    std::string_view data;
    bool isInBatch{};
};

// The largest message that fits, as its whole record.
inline constexpr uint64_t MAX_RECORD = (uint64_t{ 1 } << 30) - 1;

constexpr uint64_t recordSize (size_t subject, size_t headers, size_t data) {
    return 30 + subject + (headers > 0 ? 4 + headers : 0) + data;
}

void writeMessage (Buffer& out, uint64_t seed, const LogMessage& message);
// These were removed, although older ones are still there.
void writeRemoved (Buffer& out, uint64_t seed, std::span<const uint64_t> sequences, bool isInBatch = false);
// Everything before this one was removed.
void writeFirst (Buffer& out, uint64_t seed, uint64_t sequence, bool isInBatch = false);
// All that follows until finishBatch () belongs together, and must be written
// at once. Returns where it starts.
size_t startBatch (Buffer& out);
void finishBatch (Buffer& out, uint64_t seed, size_t start);
// All batches before this offset in the file are safe on the disk. So a damaged
// message there says nothing about the others.
void writeSettled (Buffer& out, uint64_t seed, uint64_t offset);

// What the stream wants to remember, as names and values. The newest value
// counts. Older versions ignore it: to them it is the same as writeFirst ().
using Notes = std::map<std::string, std::string>;
void writeNotes (Buffer& out, uint64_t seed, uint64_t firstSequence, const Notes& notes, bool isInBatch = false);

// Null when `record` is not exactly one intact message.
std::optional<LogMessage> readMessage (std::string_view record, uint64_t seed);

// What a log file says, without the content of messages.
struct LogEntry {
    enum class Kind : uint16_t { Message, Removed, First };

    uint64_t sequence;
    Timestamp time;
    Kind kind;
    // The rest is only for messages. This is 1 for one that has a schedule.
    uint16_t hasSchedule{};
    uint32_t offset{};
    uint32_t size{};
    uint32_t headerSize{};
    // An index into LogContent::subjects.
    uint32_t subject{};
    // See readTimeToLive ().
    int32_t timeToLive{};
};

struct LogContent {
    // Null when it is damaged.
    std::optional<LogHeader> header{};
    std::vector<std::string> subjects{};
    std::vector<LogEntry> entries{};
    // The size of the file.
    uint64_t size{};
    // Where the last intact record ends.
    uint64_t end{};
    // Bytes before `end` that can not be read.
    uint64_t damaged{};
    // These are not in an index. Null when some of them are missing here.
    std::optional<Notes> notes{};
    // The last message that they know about.
    uint64_t notesUntil{};
};

// Continues after damaged parts, as far as something intact follows.
LogContent readLog (std::string_view file, uint64_t seed);

// The content of a finished log file, to start faster. Only a shortcut: it can
// always be made again from the log.
std::string encodeIndex (const LogContent& content, uint64_t seed);
// Null when it is damaged.
std::optional<LogContent> decodeIndex (std::string_view index, uint64_t seed);

} // namespace stanxx
