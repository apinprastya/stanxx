#include "log_format.h"
#include "checksum.h"
#include "message_headers.h"
#include "subject.h"
#include "varint.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <type_traits>
#include <unordered_map>

namespace stanxx {

namespace {

static_assert (std::endian::native == std::endian::little);

constexpr std::string_view LOG_MAGIC   = "STANXXL1";
constexpr std::string_view INDEX_MAGIC = "STANXXI2";

constexpr size_t FIXED_SIZE = 30;
// In the upper bits of the size.
constexpr uint32_t PLAIN = 0, WITH_HEADERS = 1, REMOVED = 2, FIRST = 3;
constexpr int KIND_SHIFT = 30;

class Writer {
    public:
    explicit Writer (char* out) : _out (out) {
    }
    template <typename T>
        requires std::is_trivially_copyable_v<T>
    void number (T value) {
        std::memcpy (_out, &value, sizeof (value));
        _out += sizeof (value);
    }
    void text (std::string_view value) {
        if (!value.empty ()) {
            std::memcpy (_out, value.data (), value.size ());
            _out += value.size ();
        }
    }

    private:
    char* _out;
};

// Must not read more than there is.
class Reader {
    public:
    explicit Reader (std::string_view data) : _data (data) {
    }
    template <typename T> T number () {
        T result;
        std::memcpy (&result, _data.data (), sizeof (result));
        _data.remove_prefix (sizeof (result));
        return result;
    }
    std::string_view text (size_t size) {
        const auto result = _data.substr (0, size);
        _data.remove_prefix (size);
        return result;
    }
    std::string_view rest () const {
        return _data;
    }

    private:
    std::string_view _data;
};

void sign (char* record, size_t size, uint64_t seed) {
    const uint64_t sum = checksum (seed, { record + sizeof (sum), size - sizeof (sum) });
    std::memcpy (record, &sum, sizeof (sum));
}

bool isIntact (std::string_view record, uint64_t seed) {
    return Reader (record).number<uint64_t> () ==
    checksum (seed, record.substr (sizeof (uint64_t)));
}

struct Record {
    uint32_t kind{};
    std::string_view all{};
    uint64_t sequence{};
    Timestamp time{};
    std::string_view subject{};
    std::string_view headers{};
    std::string_view data{};
};

// The one at the start of `data`, or null.
std::optional<Record> readRecord (std::string_view data, uint64_t seed) {
    if (data.size () < FIXED_SIZE) {
        return std::nullopt;
    }
    Reader fixed (data.substr (sizeof (uint64_t)));
    const auto sizeAndKind = fixed.number<uint32_t> ();
    const uint32_t size    = sizeAndKind & MAX_RECORD;
    Record result{ .kind = sizeAndKind >> KIND_SHIFT };
    if (size < FIXED_SIZE || size > data.size ()) {
        return std::nullopt;
    }
    result.all             = data.substr (0, size);
    result.sequence        = fixed.number<uint64_t> ();
    result.time            = fixed.number<Timestamp> ();
    const auto subjectSize = fixed.number<uint16_t> ();
    Reader rest (result.all.substr (FIXED_SIZE));
    // Before the checksum, which takes longer.
    const size_t headerField = result.kind == WITH_HEADERS ? 4 : 0;
    if (size < FIXED_SIZE + headerField + subjectSize) {
        return std::nullopt;
    }
    const uint32_t headerSize = headerField > 0 ? rest.number<uint32_t> () : 0;
    if (size - FIXED_SIZE - headerField - subjectSize < headerSize ||
    !isIntact (result.all, seed)) {
        return std::nullopt;
    }
    result.subject = rest.text (subjectSize);
    result.headers = rest.text (headerSize);
    result.data    = rest.rest ();
    return result;
}

void writeRecord (Buffer& out, uint64_t seed, uint32_t kind, const LogMessage& message) {
    const size_t size = recordSize (
    message.subject.size (), message.headers.size (), message.data.size ());
    char* record = out.extend (size);
    Writer writer (record + sizeof (uint64_t));
    writer.number (static_cast<uint32_t> (size) | kind << KIND_SHIFT);
    writer.number (message.sequence);
    writer.number (message.time);
    writer.number (static_cast<uint16_t> (message.subject.size ()));
    if (!message.headers.empty ()) {
        writer.number (static_cast<uint32_t> (message.headers.size ()));
    }
    writer.text (message.subject);
    writer.text (message.headers);
    writer.text (message.data);
    sign (record, size, seed);
}

} // namespace

std::string LogHeader::encode (uint64_t seed) const {
    std::string result (SIZE, '\0');
    Writer writer (result.data () + sizeof (uint64_t));
    writer.text (LOG_MAGIC);
    writer.number (id);
    writer.number (firstSequence);
    writer.number (nextSequence);
    writer.number (lastTime.value_or (0));
    writer.number (uint64_t{ lastTime.has_value () } | uint64_t{ hasNotes } << 1);
    sign (result.data (), SIZE, seed);
    return result;
}

std::optional<LogHeader> LogHeader::decode (std::string_view data, uint64_t seed) {
    if (data.size () < SIZE || !isIntact (data.substr (0, SIZE), seed)) {
        return std::nullopt;
    }
    Reader reader (data.substr (sizeof (uint64_t)));
    if (reader.text (LOG_MAGIC.size ()) != LOG_MAGIC) {
        return std::nullopt;
    }
    LogHeader result;
    result.id            = reader.number<uint64_t> ();
    result.firstSequence = reader.number<uint64_t> ();
    result.nextSequence  = reader.number<uint64_t> ();
    const auto time      = reader.number<Timestamp> ();
    const auto flags     = reader.number<uint64_t> ();
    if ((flags & 1) != 0) {
        result.lastTime = time;
    }
    result.hasNotes = (flags & 2) != 0;
    return result;
}

void writeMessage (Buffer& out, uint64_t seed, const LogMessage& message) {
    writeRecord (out, seed, message.headers.empty () ? PLAIN : WITH_HEADERS, message);
}

void writeRemoved (Buffer& out, uint64_t seed, std::span<const uint64_t> sequences) {
    // Far below the maximum size of a record.
    constexpr size_t MAX_COUNT = 65536;
    while (!sequences.empty ()) {
        const auto part = sequences.first (std::min (sequences.size (), MAX_COUNT));
        writeRecord (out, seed, REMOVED,
        { part[0], 0, "", "",
        { reinterpret_cast<const char*> (part.data ()), part.size_bytes () } });
        sequences = sequences.subspan (part.size ());
    }
}

void writeFirst (Buffer& out, uint64_t seed, uint64_t sequence) {
    writeRecord (out, seed, FIRST, { sequence, 0, "", "", "" });
}

void writeNotes (Buffer& out, uint64_t seed, uint64_t firstSequence, const Notes& notes) {
    std::string data;
    for (const auto& [name, value] : notes) {
        appendNumber (data, name.size ());
        data += name;
        appendNumber (data, value.size ());
        data += value;
    }
    writeRecord (out, seed, FIRST, { firstSequence, 0, "", "", data });
}

namespace {

// The record is intact, so this only fails for something from a later version.
void readNotes (Notes& notes, std::string_view data) {
    const auto take = [&data] () -> std::optional<std::string> {
        const auto size = takeNumber (data);
        if (!size || *size > data.size ()) {
            return std::nullopt;
        }
        std::string result (data.substr (0, *size));
        data.remove_prefix (*size);
        return result;
    };
    try {
        while (!data.empty ()) {
            auto name  = take ();
            auto value = name ? take () : std::nullopt;
            if (!value) {
                return;
            }
            notes.insert_or_assign (std::move (*name), std::move (*value));
        }
    } catch (const std::runtime_error&) {
        // Not a number. What came before it is fine.
    }
}

} // namespace

std::optional<LogMessage> readMessage (std::string_view record, uint64_t seed) {
    const auto found = readRecord (record, seed);
    if (!found || found->all.size () != record.size () ||
    (found->kind != PLAIN && found->kind != WITH_HEADERS)) {
        return std::nullopt;
    }
    return LogMessage{ found->sequence, found->time, found->subject,
        found->headers, found->data };
}

LogContent readLog (std::string_view file, uint64_t seed) {
    LogContent result;
    result.header = LogHeader::decode (file, seed);
    result.size   = file.size ();
    result.end    = std::min (file.size (), LogHeader::SIZE);
    std::unordered_map<std::string_view, uint32_t> subjects;
    size_t offset     = result.end;
    uint64_t last     = result.header ? result.header->nextSequence - 1 : 0;
    const auto header = result.header.value_or (LogHeader{});
    if (result.header && !header.hasNotes) {
        result.notes.emplace ();
    }
    while (offset < file.size ()) {
        const auto record = readRecord (file.substr (offset), seed);
        if (!record) {
            // Maybe something intact follows.
            offset++;
            continue;
        }
        using enum LogEntry::Kind;
        if (record->kind == FIRST && header.hasNotes && offset == LogHeader::SIZE) {
            result.notes.emplace ();
        }
        if (record->kind == FIRST && !record->data.empty () && result.notes) {
            readNotes (*result.notes, record->data);
            result.notesUntil = last;
        }
        if (record->kind == REMOVED) {
            for (Reader rest (record->data); rest.rest ().size () >= sizeof (uint64_t);) {
                result.entries.push_back (
                { .sequence = rest.number<uint64_t> (), .time = 0, .kind = Removed });
            }
        } else if (record->kind == FIRST) {
            result.entries.push_back (
            { .sequence = record->sequence, .time = 0, .kind = First });
        } else {
            const auto [it, isNew] = subjects.try_emplace (
            record->subject, static_cast<uint32_t> (result.subjects.size ()));
            if (isNew) {
                result.subjects.emplace_back (record->subject);
            }
            last = record->sequence;
            result.entries.push_back ({ record->sequence, record->time, Message,
            static_cast<uint32_t> (offset), static_cast<uint32_t> (record->all.size ()),
            static_cast<uint32_t> (record->headers.size ()), it->second,
            readTimeToLive (record->headers).value_or (0) });
        }
        result.damaged += offset - result.end;
        offset += record->all.size ();
        result.end = offset;
    }
    return result;
}

std::string encodeIndex (const LogContent& content, uint64_t seed) {
    static_assert (std::has_unique_object_representations_v<LogEntry>);
    size_t subjectBytes = 0;
    for (const auto& subject : content.subjects) {
        subjectBytes += sizeof (uint16_t) + subject.size ();
    }
    const std::string header = content.header.value_or (LogHeader{}).encode (seed);
    const size_t entryBytes = content.entries.size () * sizeof (LogEntry);
    std::string result (sizeof (uint64_t) + INDEX_MAGIC.size () +
    header.size () + 3 * sizeof (uint64_t) + subjectBytes + entryBytes,
    '\0');
    Writer writer (result.data () + sizeof (uint64_t));
    writer.text (INDEX_MAGIC);
    writer.text (header);
    writer.number (content.size);
    writer.number (uint64_t{ content.subjects.size () });
    writer.number (uint64_t{ content.entries.size () });
    for (const auto& subject : content.subjects) {
        writer.number (static_cast<uint16_t> (subject.size ()));
        writer.text (subject);
    }
    writer.text ({ reinterpret_cast<const char*> (content.entries.data ()), entryBytes });
    sign (result.data (), result.size (), seed);
    return result;
}

std::optional<LogContent> decodeIndex (std::string_view index, uint64_t seed) {
    constexpr size_t FIXED = sizeof (uint64_t) + INDEX_MAGIC.size () +
    LogHeader::SIZE + 3 * sizeof (uint64_t);
    // Everything after this check can be trusted.
    if (index.size () < FIXED || !isIntact (index, seed)) {
        return std::nullopt;
    }
    Reader reader (index.substr (sizeof (uint64_t)));
    if (reader.text (INDEX_MAGIC.size ()) != INDEX_MAGIC) {
        return std::nullopt;
    }
    LogContent result;
    result.header = LogHeader::decode (reader.text (LogHeader::SIZE), seed);
    result.size = result.end = reader.number<uint64_t> ();
    result.subjects.resize (reader.number<uint64_t> ());
    result.entries.resize (reader.number<uint64_t> ());
    for (auto& subject : result.subjects) {
        subject = reader.text (reader.number<uint16_t> ());
    }
    if (!result.entries.empty ()) {
        std::memcpy (result.entries.data (), reader.rest ().data (),
        result.entries.size () * sizeof (LogEntry));
    }
    return result;
}

} // namespace stanxx
