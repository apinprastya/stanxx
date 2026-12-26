#include "client.h"
#include <algorithm>
#include <charconv>
#include <cstring>
#include <fmt/format.h>
#include <nlohmann/json.hpp>
#include <random>
#include <spdlog/spdlog.h>

namespace stanxx {

Client::Client (Info info, Shard& shard, std::shared_ptr<Output> output, const ClientSettings& settings)
: _id (std::to_string (info.clientId)), _info (std::move (info)),
  _shard (shard), _output (std::move (output)), _settings (settings),
  _loggedIn (!settings.credentials.required ()), _parser (this, settings.parserLimits) {
    _info.authRequired = settings.credentials.required ();
    _info.maxPayload   = settings.parserLimits.maxPayload;
    _parser.allowOnlyConnect (!_loggedIn);
}

Client::~Client () {
    _shard.manager ().removeClient (*_output);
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

void Client::sendInfo () {
    // The name can be anything, but the JSON must be valid.
    send ("INFO " +
    nlohmann::json (_info).dump (-1, ' ', false, nlohmann::json::error_handler_t::replace) +
    "\r\n");
}

void Client::sendInfoAfterTls () {
    const bool required = std::exchange (_info.tlsRequired, true);
    sendInfo ();
    _info.tlsRequired = required;
}

void Client::announceLameDuck () {
    // Otherwise the client learns it from the INFO after its first PING.
    _info.lameDuck = true;
    if (_acceptsInfo) {
        _info.connectInfo = false;
        sendInfo ();
    }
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
        auto json          = nlohmann::json::parse (data.begin (), data.end ());
        // Null means that the client leaves an option out.
        if (json.is_null ()) {
            json = nlohmann::json::object ();
        }
        if (json.is_object ()) {
            std::erase_if (json.get_ref<nlohmann::json::object_t&> (),
            [] (const auto& option) { return option.second.is_null (); });
        }
        json.get_to (options);
        _options         = std::move (options);
        _output->headers = _options.headers.value_or (false);
    } catch (const nlohmann::json::exception& e) {
        spdlog::error ("invalid CONNECT options: {}", e.what ());
        fail ("Parser Error");
        return;
    }
    // Every CONNECT is checked, also after a successful one.
    if (_settings.credentials.required () &&
    !_settings.credentials.accept (_options.user, _options.password, _options.authToken)) {
        spdlog::error ("client id: {}, authorization violation", _id);
        fail ("Authorization Violation");
        return;
    }
    _loggedIn  = true;
    _connected = true;
    _parser.allowOnlyConnect (false);
    if (_options.noResponders.value_or (false) && !_options.headers.value_or (false)) {
        fail ("no responders requires headers support");
        return;
    }
    confirm ();
}

void Client::processPing () {
    send ("PONG\r\n");
    if (_connected && !_acceptsInfo && _options.protocol >= 1) {
        _acceptsInfo      = true;
        _info.connectInfo = true;
        sendInfo ();
    }
}

void Client::processPong () {
    _roundTrip.calculateRrt ();
}

void Client::processSubscribe (const SubscribeArg& arg) {
    if (_settings.maxSubscriptions > 0 &&
    _shard.manager ().count (*_output) >= _settings.maxSubscriptions) {
        sendError ("maximum subscriptions exceeded");
        return;
    }
    if (!_shard.manager ().subscribe (_output, arg)) {
        sendError ("Invalid Subject");
        return;
    }
    confirm ();
}

void Client::processUnsubscribe (const UnsubscribeArg& arg) {
    // The limit includes messages this client just sent to itself.
    _shard.reportCounts ();
    _shard.manager ().unsubscribe (*_output, arg);
    confirm ();
}

void Client::processPublish (const PublishArg& publishArg, std::span<const char> data) {
    Routes& routes = _shard.route (publishArg.subject);
    if (!routes.valid && _options.pedantic) {
        // Only a complaint: nats-server handles the message all the same.
        sendError ("Invalid Publish Subject");
    }
    confirm ();
    bool delivered = false;
    for (auto& route : routes.subscribers) {
        delivered |= deliver (routes, route, publishArg, data);
    }
    static thread_local std::minstd_rand random{ std::random_device{}() };
    for (auto& group : routes.queueGroups) {
        // Starts at a random member, and moves on when one does not want it.
        const size_t size = group.size ();
        const size_t start = std::uniform_int_distribution<size_t> (0, size - 1) (random);
        for (size_t i = 0; i < size; i++) {
            if (deliver (routes, group[(start + i) % size], publishArg, data)) {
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
    const auto& own = _shard.route (publishArg.reply).subscribers;
    const auto it   = std::ranges::find_if (own,
      [this] (const Route& route) { return route.subscriber->output == _output; });
    if (it == own.end ()) {
        return;
    }
    const std::string headers =
    fmt::format ("NATS/1.0 503\r\nNats-Subject: {}\r\n\r\n", publishArg.subject);
    send (fmt::format ("HMSG {} {} {} {}\r\n{}\r\n", publishArg.reply,
    it->subscriber->id, headers.size (), headers.size (), headers));
}

namespace {

// A number as text.
class Digits {
    public:
    explicit Digits (size_t value)
    : _size (std::to_chars (_text, _text + sizeof (_text), value).ptr - _text) {
    }
    std::string_view view () const {
        return { _text, _size };
    }

    private:
    char _text[20];
    size_t _size;
};

} // namespace

bool Client::deliver (Routes& routes,
Route& route,
const PublishArg& publishArg,
std::span<const char> data) {
    // Not only once per message: a single one can have any number of receivers.
    _shard.flushIfLarge ();
    const Subscriber& subscriber          = *route.subscriber;
    const std::shared_ptr<Output>& target = subscriber.output;
    if ((target == _output && !_options.echo) ||
    target->closed.load (std::memory_order_relaxed) ||
    !_shard.countMessage (routes, route)) {
        return false;
    }

    std::string_view payload (data.data (), data.size ());
    const bool withHeaders =
    publishArg.headerLength && target->headers.load (std::memory_order_relaxed);
    if (publishArg.headerLength && !withHeaders) {
        // Clients without header support get the bare message.
        payload.remove_prefix (*publishArg.headerLength);
    }

    // <MSG|HMSG> <subject> <id> [reply] [header size] <size>\r\n<payload>\r\n
    // Written by hand, because this runs for every message.
    const Digits headerSize (publishArg.headerLength.value_or (0));
    const Digits size (payload.size ());
    const std::string_view verb = withHeaders ? "HMSG " : "MSG ";
    size_t total = verb.size () + publishArg.subject.size () + 1 +
    subscriber.id.size () + 1 + size.view ().size () + 2 + payload.size () + 2;
    if (!publishArg.reply.empty ()) {
        total += publishArg.reply.size () + 1;
    }
    if (withHeaders) {
        total += headerSize.view ().size () + 1;
    }

    char* out       = _shard.write (target, total);
    const auto text = [&out] (std::string_view value) {
        std::memcpy (out, value.data (), value.size ());
        out += value.size ();
    };
    text (verb);
    text (publishArg.subject);
    *out++ = ' ';
    text (subscriber.id);
    *out++ = ' ';
    if (!publishArg.reply.empty ()) {
        text (publishArg.reply);
        *out++ = ' ';
    }
    if (withHeaders) {
        text (headerSize.view ());
        *out++ = ' ';
    }
    text (size.view ());
    text ("\r\n");
    if (!payload.empty ()) {
        text (payload);
    }
    text ("\r\n");
    return true;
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
    _shard.write (_output, data);
}

} // namespace stanxx
