#include "client.h"
#include "server.h"
#include "subscriber.h"
#include <algorithm>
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
    _unanswered = 0;
    if (const auto error = _parser.parseMessage (data)) {
        spdlog::error ("error parsing message: {}", error->message ());
        sendError (error->message ());
        return false;
    }
    return !_failed;
}

bool Client::keepAlive (int maxUnanswered) {
    if (_unanswered >= maxUnanswered) {
        spdlog::error ("client id: {}, stale connection", _id);
        sendError ("Stale Connection");
        return false;
    }
    _unanswered++;
    sendPing ();
    return true;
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
        // A later CONNECT only changes the options it contains.
        ClientOpts options = _options;
        nlohmann::json::parse (data.begin (), data.end ()).get_to (options);
        _options = std::move (options);
    } catch (const nlohmann::json::exception& e) {
        spdlog::error ("invalid CONNECT options: {}", e.what ());
        fail ("Parser Error");
        return;
    }
    if (_options.noResponders.value_or (false) && !_options.headers.value_or (false)) {
        fail ("no responders requires headers support");
        return;
    }
    confirm ();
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
        return;
    }
    confirm ();
}

void Client::processUnsubscribe (const UnsubscribeArg& arg) {
    subscribers ().unsubscribe (this, arg);
    confirm ();
}

void Client::processPublish (const PublishArg& publishArg, std::span<const char> data) {
    confirm ();
    const auto match = subscribers ().match (publishArg.subject);
    bool delivered   = false;
    for (const auto& subscriber : match->subscribers) {
        delivered |= deliver (subscriber, publishArg, data);
    }
    static thread_local std::minstd_rand random{ std::random_device{}() };
    for (const auto& group : match->queueGroups) {
        // Starts at a random member, and moves on when one does not want it.
        const size_t size = group.members.size ();
        const size_t start = std::uniform_int_distribution<size_t> (0, size - 1) (random);
        for (size_t i = 0; i < size; i++) {
            if (deliver (group.members[(start + i) % size], publishArg, data)) {
                delivered = true;
                break;
            }
        }
    }
    if (!delivered && !publishArg.reply.empty () && _options.noResponders.value_or (false)) {
        sendNoResponders (publishArg);
    }
}

// Tells a requester at once that nobody will answer, through its own
// subscription on the reply subject.
void Client::sendNoResponders (const PublishArg& publishArg) {
    const auto match = subscribers ().match (publishArg.reply);
    const auto own = std::ranges::find (match->subscribers, this, &Subscriber::client);
    if (own == match->subscribers.end ()) {
        return;
    }
    const std::string headers =
    fmt::format ("NATS/1.0 503\r\nNats-Subject: {}\r\n\r\n", publishArg.subject);
    send (fmt::format ("HMSG {} {} {} {}\r\n{}\r\n", publishArg.reply,
    (*own)->id, headers.size (), headers.size (), headers));
}

bool Client::deliver (const std::shared_ptr<Subscriber>& subscriber,
const PublishArg& publishArg,
std::span<const char> data) {
    const Client& target = *subscriber->client;
    if (&target == this && !_options.echo) {
        return false;
    }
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
    return true;
}

SubscriberManager& Client::subscribers () {
    return *_subscriberManagerHandler->getSubscriberManager ();
}

// Reports an error after which the connection must be closed.
void Client::fail (std::string_view err) {
    sendError (err);
    _failed = true;
    _parser.stop ();
}

void Client::confirm () {
    if (_options.verbose) {
        sendOK ();
    }
}

void Client::send (std::string_view data) {
    _connection->queue (std::vector<char> (data.begin (), data.end ()));
}

} // namespace stanxx
