#pragma once

#include "consumer_config.h"
#include "consumers.h"
#include "timestamp.h"
#include <cstdint>
#include <nlohmann/json.hpp>
#include <span>
#include <string>
#include <string_view>

namespace stanxx {

class Stream;

// A request to create or change a consumer.
struct ConsumerRequest {
    enum class Action { CreateOrUpdate, Create, Update };

    std::string stream;
    ConsumerConfig config;
    Action action{};
    bool isPedantic{};
    // For another stream: which one of this name it expects, or empty.
    std::string identity{};
};

// Like the names that nats-server makes up.
std::string randomConsumerName ();

// The requests about consumers, without how they come and go. All of these
// throw JetStreamError.

ConsumerRequest readConsumerRequest (std::string_view body, bool strict);

// Checks it against its subject, whose tokens after "$JS.API.CONSUMER" are
// given, and takes the name from there.
void checkSubject (ConsumerRequest& request, std::span<const std::string_view> tokens);

// Whether the stream can have one more consumer, with these settings that are
// already validated. `others` are the settings of those that it has.
void checkNewConsumer (const ConsumerConfig& config,
const StreamConfig& stream,
const JetStreamLimits& limits,
std::span<const ConsumerConfig* const> others);

// Another stream that asks for a consumer calls it the same each time. Gives it
// the name and settings that suit this stream, whose identity must be the one
// that the other expects. Returns whether the response should tell it.
bool prepareSourcing (ConsumerRequest& request,
const StreamConfig& stream,
const std::string& identity);

// These return the response. `limits` are those of the account.
nlohmann::json createConsumer (Consumers& consumers,
const StreamConfig& stream,
const JetStreamLimits& limits,
ConsumerRequest request,
Timestamp now);
nlohmann::json deleteConsumer (Consumers& consumers, std::string_view name);
nlohmann::json consumerInfo (Consumers& consumers, std::string_view name, Timestamp now);
// Until this time, or not any more.
nlohmann::json pauseConsumer (Consumers& consumers,
std::string_view name,
std::optional<Timestamp> until,
Timestamp now);
nlohmann::json
unpinConsumer (Consumers& consumers, std::string_view name, const std::string& group);
// There must be one with this name.
nlohmann::json
resetConsumer (Consumers& consumers, std::string_view name, std::string_view body, Timestamp now);
// A part of all, from `offset` on.
nlohmann::json
listConsumers (Consumers& consumers, bool onlyNames, int64_t offset, Timestamp now);

// Consumers that would not be allowed with new limits of their stream are an
// error.
void checkConsumerLimits (const Consumers& consumers, const StreamConfig& stream);

} // namespace stanxx
