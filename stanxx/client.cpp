#include "client.h"
#include "server.h"
#include "subscriber.h"
#include <fmt/format.h>
#include <iterator>
#include <nlohmann/json.hpp>
#include <random>
#include <spdlog/spdlog.h>

namespace stanxx {

Client::Client (const std::string& id, int cpuId, MessageSink* connection, SubscriberManagerHandler* subscriberManagerHandler)
: _id (id), _cpuId (cpuId), _connection (connection), _parser (this),
  _subscriberManagerHandler (subscriberManagerHandler) {
}

Client::~Client () {
    subscribers ().removeClient (this);
}

bool Client::read (std::span<const char> data) {
    if (const auto error = _parser.parseMessage (data)) {
        spdlog::error ("error parsing message: {}", error->message ());
        sendError (error->message ());
        return false;
    }
    return !_failed;
}

void Client::sendPing () {
    send ("PING\r\n");
    _roundTrip.setStartToNow ();
}

void Client::sendError (std::string_view err) {
    send (fmt::format ("-ERR '{}'\r\n", err));
}

void Client::sendOK () {
    send ("+OK\r\n");
}

void Client::processError (std::string_view message) {
    spdlog::error ("client id: {}, error message: {}", _id, message);
}

void Client::processConnect (std::span<const char> data) {
    try {
        _options = nlohmann::json::parse (data.begin (), data.end ()).get<ClientOpts> ();
    } catch (const nlohmann::json::exception& e) {
        spdlog::error ("invalid CONNECT options: {}", e.what ());
        sendError ("Parser Error");
        _failed = true;
    }
}

void Client::processPing () {
    send ("PONG\r\n");
}

void Client::processPong () {
    _roundTrip.calculateRrt ();
}

void Client::processSubscribe (const SubscribeArg& arg) {
    if (!subscribers ().subscribe (this, arg)) {
        sendError ("Invalid Subject");
    }
}

void Client::processUnsubscribe (const UnsubscribeArg& arg) {
    subscribers ().unsubscribe (this, arg);
}

void Client::processPublish (const PublishArg& publishArg, std::span<const char> data) {
    const auto match = subscribers ().match (publishArg.subject);
    for (const auto& subscriber : match->subscribers) {
        deliver (subscriber, publishArg, data);
    }
    static thread_local std::minstd_rand random{ std::random_device{}() };
    for (const auto& group : match->queueGroups) {
        std::uniform_int_distribution<size_t> pick (0, group.members.size () - 1);
        deliver (group.members[pick (random)], publishArg, data);
    }
}

void Client::deliver (const std::shared_ptr<Subscriber>& subscriber,
const PublishArg& publishArg,
std::span<const char> data) {
    const Client& target      = *subscriber->client;
    const size_t headerLength = publishArg.headerLength.value_or (0);
    const bool withHeaders =
    publishArg.headerLength && target._options.headers.value_or (false);
    if (!withHeaders) {
        // Clients without header support get the bare message.
        data = data.subspan (headerLength);
    }

    std::vector<char> buffer;
    buffer.reserve (publishArg.subject.size () + subscriber->id.size () +
    publishArg.reply.size () + data.size () + 64);
    auto out = std::back_inserter (buffer);
    fmt::format_to (out, "{} {} {} ", withHeaders ? "HMSG" : "MSG",
    publishArg.subject, subscriber->id);
    if (!publishArg.reply.empty ()) {
        fmt::format_to (out, "{} ", publishArg.reply);
    }
    if (withHeaders) {
        fmt::format_to (out, "{} ", headerLength);
    }
    fmt::format_to (out, "{}\r\n", data.size ());
    buffer.insert (buffer.end (), data.begin (), data.end ());
    buffer.push_back ('\r');
    buffer.push_back ('\n');

    subscriber->client->_connection->queue (std::move (buffer));
    subscribers ().delivered (subscriber);
}

SubscriberManager& Client::subscribers () {
    return *_subscriberManagerHandler->getSubscriberManager ();
}

void Client::send (std::string_view data) {
    _connection->queue (std::vector<char> (data.begin (), data.end ()));
}

} // namespace stanxx
