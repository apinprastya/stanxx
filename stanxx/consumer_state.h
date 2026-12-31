#pragma once

#include "consumer_config.h"
#include "timestamp.h"
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

struct ConsumerPosition {
    // Counts what the consumer has sent.
    uint64_t consumer{};
    // The number of the message.
    uint64_t stream{};

    bool operator== (const ConsumerPosition&) const = default;
};

// What must not be forgotten about a consumer, next to its settings. The rest
// can be found in the stream again.
struct ConsumerState {
    // A message that waits for its confirmation.
    struct Pending {
        // When it was sent for the first time.
        uint64_t delivery{};
        // Counts from here until it is sent again.
        Timestamp time{};
        // Its place among those that are sent again as soon as somebody asks,
        // or 0.
        uint64_t queuedAt{};

        bool operator== (const Pending&) const = default;
    };

    Timestamp created{};
    ConsumerPosition delivered;
    // Everything up to here is confirmed.
    ConsumerPosition floor;
    // The next message has at least this number.
    uint64_t next{};
    // These are left, and then it goes on at `searched`. Only while it sends
    // the last message of each subject.
    std::vector<uint64_t> matches;
    uint64_t searched{};
    // Where a client has reset it to, if it did. Can be after the last message
    // of the stream.
    uint64_t start{};
    bool isLastPerSubject{};
    // Sends messages as fast as they came, up to this one.
    uint64_t replayEnd{};
    // It has the current filter since it was here. What matches and comes
    // before was maybe never sent.
    uint64_t filterStart{};
    std::map<uint64_t, Pending> pending;
    // How often messages were sent again.
    std::map<uint64_t, uint64_t> repetitions;

    bool operator== (const ConsumerState&) const = default;
};

// A consumer outside of its stream: from a file, or from a backup.
struct SavedConsumer {
    // Its number in the file.
    uint64_t id{};
    std::string name;
    ConsumerConfig config;
    ConsumerState state;
};

// For files.
void appendState (std::string& out, const ConsumerState& state);
// Removes it from `data`. Throws std::runtime_error.
ConsumerState takeState (std::string_view& data);

// What has changed about one message.
struct MessageChange {
    uint64_t sequence{};
    // Null when it does not wait any more.
    std::optional<ConsumerState::Pending> pending{};
    uint64_t repetitions{};
};
// Only the positions, and what has changed.
void appendChanges (std::string& out,
const ConsumerState& positions,
std::span<const MessageChange> changes);
// Adds those that the consumer does not need any more to `released`. Throws
// std::runtime_error.
void applyChanges (std::string_view data, ConsumerState& state, std::vector<uint64_t>& released);

// Makes a state fit to a stream that knows less: after a power failure, the
// last messages can be missing. The numbers of those are used again. Returns
// whether something was wrong.
bool fitToStream (ConsumerState& state, const ConsumerConfig& config, uint64_t lastSequence);

// For a state from a client that has not even reached the start of its consumer:
// then the consumer has no state, like with nats-server, and begins there.
void requireStart (ConsumerState& state, const ConsumerConfig& config);

// As in the backups of nats-server.
nlohmann::json toJson (const ConsumerState& state);
// Reads that from a client. Without any delivery, it goes on at the first message,
// whatever the settings say: these were for the stream as it was back then.
// Throws JetStreamError when that is not JSON for a state, and
// std::runtime_error when it makes no sense.
ConsumerState readConsumerState (const nlohmann::json& json, Timestamp now);

} // namespace stanxx
