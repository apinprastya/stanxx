#pragma once

#include "json_object.h"
#include "subject_transform.h"
#include "timestamp.h"
#include <cstdint>
#include <functional>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

struct StreamConfig;

// Other subjects for messages.
struct Renaming {
    // Empty means all.
    std::string source;
    // Empty means that nothing happens.
    std::string destination;
    // Leaves out the data.
    bool headersOnly{};

    bool operator== (const Renaming&) const = default;
};

// Nothing when it has no effect. Throws std::invalid_argument when it is not
// valid.
std::optional<SubjectTransform> makeTransform (const Renaming& renaming);

// Another stream whose messages a stream wants to have, as a mirror of it or
// as one of several sources.
struct SourceConfig {
    // The stream is in another account, which has other subjects here.
    struct External {
        // Instead of "$JS.API".
        std::string api;
        // For the messages.
        std::string deliver;

        bool operator== (const External&) const = default;
    };
    // A consumer that somebody has made for this.
    struct Consumer {
        std::string name;
        std::string deliverSubject;

        bool operator== (const Consumer&) const = default;
    };

    std::string name;
    // Where to begin, when nothing is there yet.
    uint64_t startSequence{};
    std::optional<Timestamp> startTime{};
    std::string filter{};
    std::vector<Renaming> transforms{};
    std::optional<External> external{};
    std::optional<Consumer> consumer{};

    bool operator== (const SourceConfig&) const = default;

    // Which of the sources of a stream this is. Also in the headers of messages
    // and in files, so it must stay the same.
    std::string indexName () const;
    // What the consumer has to send. Empty means everything.
    std::vector<std::string> filters () const;
};

// Throws JetStreamError.
SourceConfig readSource (const nlohmann::json& json, bool strict);
nlohmann::json toJson (const SourceConfig& source);

// How reading from another stream goes.
struct SourceStatus {
    // How many messages are still missing.
    uint64_t lag{};
    // In nanoseconds, since the last time something came.
    std::optional<int64_t> active{};
    // The last one, or null.
    nlohmann::json error{};
    // What was read came from an older stream with the same name.
    bool isRecreated{};
};
// As clients see it. `sequence` is the last message from there, or 0.
nlohmann::json
describeSource (const SourceConfig& source, const SourceStatus& status, uint64_t sequence);

// A short text for a long one, the same as that of nats-server.
std::string hashText (std::string_view text);

// Another stream with the same name is not the same one.
inline constexpr std::string_view IDENTITY = "Nats-Stream-Identity";

// The other streams of the account. Null when there is none of this name.
using StreamLookup = std::function<const StreamConfig*(std::string_view)>;

// Checks the mirror and the sources of a stream, and whether a mirror can
// answer for its origin. Throws JetStreamError.
void checkSources (StreamConfig& config, const StreamLookup& find);

// What is known about the origin of a message, from this header.
inline constexpr std::string_view SOURCE_MARK = "Nats-Stream-Source";
struct SourceMark {
    std::string stream;
    // Empty in very old messages.
    std::string indexName;
    uint64_t sequence{};
    std::string identity;
};
std::optional<SourceMark> readSourceMark (std::string_view header);
std::string makeSourceMark (std::string_view indexName,
uint64_t sequence,
std::string_view subject,
std::string_view identity);

} // namespace stanxx
