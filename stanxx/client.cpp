#include "client.h"
#include <algorithm>
#include <charconv>
#include <cstring>
#include <fmt/format.h>
#include <nlohmann/json.hpp>
#include <optional>
#include <random>
#include <spdlog/spdlog.h>
#include <utility>

namespace stanxx {

namespace {

struct Character {
    char32_t code;
    size_t size;
};

// The first character. Returns nothing when it is not valid UTF-8, which
// includes longer forms than needed, surrogates and anything above U+10FFFF.
std::optional<Character> firstCharacter (std::string_view text) {
    const auto first  = static_cast<unsigned char> (text[0]);
    const size_t size = first < 0x80 ? 1 :
    first < 0xc0                     ? 0 :
    first < 0xe0                     ? 2 :
    first < 0xf0                     ? 3 :
    first < 0xf8                     ? 4 :
                                       0;
    if (size == 0 || size > text.size ()) {
        return std::nullopt;
    }
    char32_t code = size == 1 ? first : first & (0x7f >> size);
    for (size_t i = 1; i < size; i++) {
        const auto next = static_cast<unsigned char> (text[i]);
        if ((next & 0xc0) != 0x80) {
            return std::nullopt;
        }
        code = code << 6 | (next & 0x3f);
    }
    constexpr char32_t SMALLEST[]{ 0, 0, 0x80, 0x800, 0x10000 };
    if (code < SMALLEST[size] || (code >= 0xd800 && code < 0xe000) || code > 0x10ffff) {
        return std::nullopt;
    }
    return Character{ code, size };
}

// Not for characters that Unicode has not assigned yet: the list for those is
// long and changes.
bool isPrintable (char32_t code) {
    // Control and format characters, blanks, and those for private use.
    static constexpr std::pair<char32_t, char32_t> OTHERS[]{ { 0, 0x20 },
        { 0x7f, 0xa0 }, { 0xad, 0xad }, { 0x600, 0x605 }, { 0x61c, 0x61c },
        { 0x6dd, 0x6dd }, { 0x70f, 0x70f }, { 0x890, 0x891 }, { 0x8e2, 0x8e2 },
        { 0x1680, 0x1680 }, { 0x180e, 0x180e }, { 0x2000, 0x200f },
        { 0x2028, 0x202f }, { 0x205f, 0x206f }, { 0x3000, 0x3000 }, { 0xe000, 0xf8ff },
        { 0xfeff, 0xfeff }, { 0xfff9, 0xfffb }, { 0x110bd, 0x110bd },
        { 0x110cd, 0x110cd }, { 0x13430, 0x1343f }, { 0x1bca0, 0x1bca3 },
        { 0x1d173, 0x1d17a }, { 0xe0001, 0xe007f }, { 0xf0000, 0x10ffff } };
    return std::ranges::none_of (OTHERS, [code] (const auto& range) {
        return code >= range.first && code <= range.second;
    });
}

// In quotes, with everything escaped that is not printable, like nats-server
// writes subjects in errors.
std::string quoteSubject (std::string_view text) {
    std::string result = "\"";
    while (!text.empty ()) {
        const auto byte      = static_cast<unsigned char> (text[0]);
        const auto character = firstCharacter (text);
        const size_t size    = character ? character->size : 1;
        if (byte == '"' || byte == '\\') {
            result += '\\';
            result += text[0];
        } else if (character && isPrintable (character->code)) {
            result += text.substr (0, size);
        } else if (size > 1) {
            result += character->code < 0x10000 ?
            fmt::format ("\\u{:04x}", static_cast<uint32_t> (character->code)) :
            fmt::format ("\\U{:08x}", static_cast<uint32_t> (character->code));
        } else {
            result += byte == '\a' ? "\\a" :
            byte == '\b'           ? "\\b" :
            byte == '\f'           ? "\\f" :
            byte == '\v'           ? "\\v" :
            byte == '\r'           ? "\\r" :
            byte == '\n'           ? "\\n" :
            byte == '\t'           ? "\\t" :
                                     fmt::format ("\\x{:02x}", byte);
        }
        text.remove_prefix (size);
    }
    return result + '"';
}

// nats-server uses this one internally.
constexpr std::string_view RESERVED_QUEUE = "_sys_";

bool isLongerThan (std::string_view subject, std::string_view prefix) {
    return subject.size () > prefix.size () && subject.starts_with (prefix);
}

// nats-server uses these between the servers of several clusters.
bool isGatewaySubject (std::string_view subject) {
    return isLongerThan (subject, "_GR_.") || isLongerThan (subject, "$GR.");
}

// All reserved subjects do. Checked first, because this runs for every message.
bool canBeReserved (std::string_view subject) {
    return !subject.empty () && (subject[0] == '$' || subject[0] == '_');
}

// Messages to these would reach parts of a server that clients must not use.
bool isReservedSubject (std::string_view subject) {
    return canBeReserved (subject) &&
    (subject.starts_with ("$NRG.") || isGatewaySubject (subject));
}

// The same for the answers to these.
bool isReservedReply (std::string_view reply) {
    return canBeReserved (reply) &&
    (isLongerThan (reply, "$JS.") || reply.starts_with ("_R_.") || isGatewaySubject (reply));
}

} // namespace

Client::Client (Info info, Shard& shard, std::shared_ptr<Output> output, const ClientSettings& settings)
: _id (std::to_string (info.clientId)), _info (std::move (info)),
  _shard (shard), _output (std::move (output)), _settings (settings),
  _loggedIn (!settings.credentials.required ()), _parser (this, settings.parserLimits) {
    // Those who do not log in are the default user, if there is one. Only the
    // first INFO says so.
    _info.authRequired =
    settings.credentials.required () && settings.credentials.defaultUser.empty ();
    _info.maxPayload = settings.parserLimits.maxPayload;
    _parser.allowOnlyConnect (!_loggedIn);
    if (_loggedIn) {
        enter (_shard.accounts ().global ());
    }
}

Client::~Client () {
    leaveAccount ();
}

bool Client::enter (Account& account) {
    if (_account == &account) {
        return true;
    }
    leaveAccount ();
    if (!account.addConnection ()) {
        return false;
    }
    _account = &account;
    _routes  = _shard.routes (account);

    // The lower one counts.
    const auto& limits = account.limits ();
    _maxSubscriptions =
    std::min (_settings.maxSubscriptions > 0 ? _settings.maxSubscriptions : SIZE_MAX,
    limits.maxSubscriptions.value_or (SIZE_MAX));
    _info.account    = account.name ();
    _info.maxPayload = std::min (
    _settings.parserLimits.maxPayload, limits.maxPayload.value_or (SIZE_MAX));
    _parser.setMaxPayload (_info.maxPayload);
    return true;
}

void Client::leaveAccount () {
    if (_account) {
        _account->subscribers ().removeClient (*_output);
        _account->removeConnection ();
        _account = nullptr;
    }
}

bool Client::read (std::span<const char> data) {
    _unanswered = 0;
    return handleParserResult (_parser.parseMessage (data));
}

bool Client::handleParserResult (const std::optional<ParserError>& error) {
    if (error) {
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

bool Client::processMissingConnect () {
    if (_settings.credentials.defaultUser.empty ()) {
        return false;
    }
    const LoginCheck check = _settings.credentials.check (login ());
    // Without CONNECT there was no password, so an encrypted one can not match.
    // Checking it here would hold up other clients.
    if (check.isSlow () || !check.passes ()) {
        return false;
    }
    completeLogin (check, true);
    return true;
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
    startLogin ();
    if (_failed || _slowCheck) {
        return;
    }
    finishConnect ();
}

Login Client::login () const {
    return { _options.user, _options.password, _options.authToken,
        _certificate ? &*_certificate : nullptr };
}

// Every CONNECT is checked, also after a successful one.
void Client::startLogin () {
    if (_connected) {
        // The user can be another one now, with other permissions.
        _shard.reportCounts ();
        _account->subscribers ().removeClient (*_output);
    }
    LoginCheck check = _settings.credentials.check (login ());
    if (check.isSlow ()) {
        _slowCheck = std::move (check);
        _parser.pause ();
        return;
    }
    completeLogin (check, check.passes ());
}

bool Client::finishLogin (bool passed) {
    const auto check = std::exchange (_slowCheck, std::nullopt);
    completeLogin (*check, passed);
    if (!_failed) {
        finishConnect ();
    }
    return handleParserResult (_parser.resume ());
}

void Client::completeLogin (const LoginCheck& check, bool passed) {
    // Clients can not choose an account, also not in nats-server.
    const bool wantsAccount = !_options.account.value_or ("").empty () ||
    _options.newAccount.value_or (false);
    if (!passed || wantsAccount) {
        spdlog::error ("client id: {}, authorization violation", _id);
        fail ("Authorization Violation");
        return;
    }
    // Only now, so that a refused login never takes a place in the account.
    if (!enter (check.user ? _shard.accounts ().at (check.user->account) :
                             _shard.accounts ().global ())) {
        spdlog::error ("client id: {}, the account has too many connections", _id);
        fail ("maximum account active connections exceeded");
        return;
    }
    _access = {};
    _publishCache.clear ();
    if (check.user && check.user->permissions) {
        _access.permissions = check.user->permissions;
        if (const auto& limits = _access.permissions->responses ()) {
            _access.requests = std::make_shared<OpenRequests> (*limits);
        }
    }
    _info.authRequired = _settings.credentials.required ();
    _loggedIn          = true;
    _connected         = true;
    _parser.allowOnlyConnect (false);
}

void Client::finishConnect () {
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

void Client::refuse (const std::string& error) {
    spdlog::error ("client id: {}, {}", _id, error);
    sendError (error);
}

bool Client::mayPublish (std::string_view subject) {
    const auto* permissions = _access.permissions.get ();
    return !permissions || !permissions->restrictsPublishing () ||
    _publishCache.allows (*permissions, subject) ||
    (_access.requests && _access.requests->answer (subject));
}

void Client::processSubscribe (const SubscribeArg& arg) {
    if (arg.queue == RESERVED_QUEUE ||
    (_access.permissions && !_access.permissions->maySubscribe (arg.subject, arg.queue))) {
        std::string error =
        "Permissions Violation for Subscription to " + quoteSubject (arg.subject);
        if (!arg.queue.empty ()) {
            error += " using queue " + quoteSubject (arg.queue);
        }
        refuse (error);
        return;
    }
    auto& subscribers = _account->subscribers ();
    if (_maxSubscriptions != SIZE_MAX && subscribers.count (*_output) >= _maxSubscriptions) {
        sendError ("maximum subscriptions exceeded");
        return;
    }
    if (!subscribers.subscribe (_output, arg, _access)) {
        sendError ("Invalid Subject");
        return;
    }
    confirm ();
}

void Client::processUnsubscribe (const UnsubscribeArg& arg) {
    // The limit includes messages this client just sent to itself.
    _shard.reportCounts ();
    _account->subscribers ().unsubscribe (*_output, arg);
    confirm ();
}

void Client::processPublish (const PublishArg& publishArg, std::span<const char> data) {
    const bool allowed =
    mayPublish (publishArg.subject) && !isReservedSubject (publishArg.subject);
    // Before looking for routes: these must not push others out of the cache.
    if (!allowed || isReservedReply (publishArg.reply)) {
        if (_options.pedantic && !isPublishSubject (publishArg.subject)) {
            sendError ("Invalid Publish Subject");
        }
        refuse (allowed ?
        "Permissions Violation for Publish with Reply of " +
        quoteSubject (publishArg.reply) :
        "Permissions Violation for Publish to " + quoteSubject (publishArg.subject));
        return;
    }
    Routes& routes = _routes->route (publishArg.subject);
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
    const auto& own = _routes->route (publishArg.reply).subscribers;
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
    !_routes->countMessage (routes, route)) {
        return false;
    }

    if (subscriber.access.requests && !publishArg.reply.empty ()) {
        subscriber.access.requests->add (publishArg.reply);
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
