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
};

// The requests about consumers, without how they come and go. All of these
// throw JetStreamError.

ConsumerRequest readConsumerRequest (std::string_view body, bool strict);

// Checks it against its subject, whose tokens after "$JS.API.CONSUMER" are
// given, and takes the name from there.
void checkSubject (ConsumerRequest& request, std::span<const std::string_view> tokens);

// These return the response. `limits` are those of the account.
nlohmann::json createConsumer (Consumers& consumers,
const StreamConfig& stream,
const JetStreamLimits& limits,
ConsumerRequest request,
Timestamp now);
nlohmann::json deleteConsumer (Consumers& consumers, std::string_view name);
nlohmann::json consumerInfo (Consumers& consumers, std::string_view name, Timestamp now);
// A part of all, from `offset` on.
nlohmann::json
listConsumers (Consumers& consumers, bool onlyNames, int64_t offset, Timestamp now);

// Consumers that would not be allowed with new limits of their stream are an
// error.
void checkConsumerLimits (const Consumers& consumers, const StreamConfig& stream);

} // namespace stanxx
