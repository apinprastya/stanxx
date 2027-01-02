#include "system.h"
#include "http_server.h"
#include "internal_message.h"
#include "message_headers.h"
#include "monitor_pages.h"
#include "publisher.h"
#include "random_text.h"
#include "s2.h"
#include "subject.h"
#include <algorithm>
#include <array>
#include <fmt/format.h>
#include <unordered_map>

namespace stanxx {

namespace {

using nlohmann::json;

constexpr std::string_view SERVER     = "$SYS.REQ.SERVER.";
constexpr std::string_view ACCOUNT    = "$SYS.REQ.ACCOUNT.";
constexpr std::string_view USER       = "$SYS.REQ.USER.";
constexpr std::string_view USER_INFO  = "$SYS.REQ.USER.INFO";
constexpr std::string_view COUNT      = "$SYS.DEBUG.SUBSCRIBERS";
constexpr std::string_view EVERYBODY  = "PING";
constexpr const char* CONNECTED       = "client_connect";
constexpr const char* DISCONNECTED    = "client_disconnect";
constexpr const char* ACCOUNT_CHANGED = "account_connections";
constexpr std::chrono::milliseconds FIRST_STATS{ 250 };
// Of requests that wait, for each account.
constexpr size_t MAX_QUEUED = 8 * 1024 * 1024;

// What all accounts can ask about themselves.
constexpr std::array FOR_ALL{ USER_INFO, std::string_view ("$SYS.REQ.SERVER.PING.CONNZ"),
    std::string_view ("$SYS.REQ.ACCOUNT.PING.CONNZ"),
    std::string_view ("$SYS.REQ.ACCOUNT.PING.STATZ") };

std::string toText (const json& j) {
    return j.dump (-1, ' ', false, json::error_handler_t::replace);
}

// A request to the system account, from its subject.
struct Target {
    enum class Kind { Server, Account, User, Count };
    Kind kind{};
    // The name of the account, or "PING" for all.
    std::string name{};
    // Such as "VARZ".
    std::string action{};

    // Nothing when nobody answers that.
    static std::optional<Target> parse (std::string_view subject, const std::string& serverId) {
        if (subject == COUNT) {
            return Target{ Kind::Count };
        }
        if (subject == USER_INFO) {
            return Target{ Kind::User, "", "INFO" };
        }
        const auto split = [subject] (std::string_view prefix, Kind kind) {
            const auto rest  = subject.substr (prefix.size ());
            const size_t dot = rest.rfind ('.');
            return dot == std::string_view::npos ?
            Target{ kind, std::string (rest), "" } :
            Target{ kind, std::string (rest.substr (0, dot)),
                std::string (rest.substr (dot + 1)) };
        };
        std::optional<Target> result;
        bool isKnown = false;
        if (subject.starts_with (SERVER)) {
            result              = split (SERVER, Kind::Server);
            auto& action        = result->action;
            const bool isForAll = result->name == EVERYBODY;
            if (action.empty () && isForAll) {
                action = "STATSZ";
            }
            const bool isPage = action == "IDZ" || action == "STATSZ" ||
            (action != "STATZ" && MonitorPages::has (action));
            const bool isCommand = action == "KICK" || action == "LDM" || action == "RELOAD";
            isKnown = (isForAll && isPage) ||
            (result->name == serverId && (isPage || isCommand));
        } else if (subject.starts_with (ACCOUNT)) {
            static constexpr std::array ACTIONS{ "SUBSZ", "CONNZ", "LEAFZ",
                "JSZ", "INFO", "STATZ", "CONNS" };
            result = split (ACCOUNT, Kind::Account);
            isKnown = std::ranges::find (ACTIONS, result->action) != ACTIONS.end ();
        } else if (subject.starts_with (USER)) {
            result  = split (USER, Kind::User);
            isKnown = result->action == "INFO";
        }
        return isKnown ? result : std::nullopt;
    }
};

// Whether this server should answer, or nobody here.
bool isMeant (const json& body, const Info& info) {
    JsonObject fields (body, "filter");
    std::string name, host, cluster, domain;
    bool exact = false;
    std::vector<std::string> tags;
    fields.read ("server_name", name);
    fields.read ("host", host);
    fields.read ("cluster", cluster);
    fields.read ("domain", domain);
    fields.read ("exact_match", exact);
    fields.read ("tags", tags);
    const auto fits = [exact] (const std::string& wanted, const std::string& value) {
        return wanted.empty () || (exact ? value == wanted : value.contains (wanted));
    };
    return fits (name, info.name) && fits (host, info.host) &&
    cluster.empty () && domain.empty () && tags.empty ();
}

json describePermissions (const PermissionRules& rules) {
    json result{ { "publish", json::object () }, { "subscribe", json::object () } };
    if (rules.publishAllow) {
        result["publish"]["allow"] = *rules.publishAllow;
    }
    if (!rules.publishDeny.empty ()) {
        result["publish"]["deny"] = rules.publishDeny;
    }
    if (rules.subscribeAllow) {
        result["subscribe"]["allow"] = *rules.subscribeAllow;
    }
    if (!rules.subscribeDeny.empty ()) {
        result["subscribe"]["deny"] = rules.subscribeDeny;
    }
    if (rules.responses) {
        result["responses"] = { { "max", rules.responses->maxMessages },
            { "ttl", std::chrono::nanoseconds (rules.responses->expires).count () } };
    }
    return result;
}

json describeClient (const ConnectionInfo& info) {
    json result{ { "start", formatTime (info.start) }, { "host", info.ip },
        { "id", info.id }, { "acc", info.account }, { "name_tag", info.account },
        { "kind", "Client" }, { "client_type", info.isWebSocket ? "websocket" : "nats" } };
    for (const auto& [name, value] :
    { std::pair{ "user", &info.user }, std::pair{ "name", &info.name },
    std::pair{ "lang", &info.language }, std::pair{ "ver", &info.version } }) {
        if (!value->empty ()) {
            result[name] = *value;
        }
    }
    if (info.stop) {
        result["stop"] = formatTime (*info.stop);
        if (info.roundTrip) {
            result["rtt"] = *info.roundTrip;
        }
    }
    return result;
}

} // namespace

class System::Impl : private Publisher, public ConnectionObserver {
    public:
    Impl (TransportTcp& transport, Accounts& accounts, JetStream* jetStream, MonitoringSettings settings)
    : Publisher (transport.systemWorker ().shard), _transport (transport),
      _accounts (accounts), _settings (std::move (settings)),
      _hasJetStream (jetStream != nullptr),
      _serverId (transport.plainEntrance ().info.id),
      _context (transport.systemWorker ().ioContext),
      _pages (transport, accounts, jetStream, _settings),
      _statsTimer (_context), _accountTimer (_context) {
        transport.setObserver (*this);
        accounts.visit ([this] (Account& account) {
            auto& receiver =
            *_receivers.emplace_back (std::make_unique<Receiver> (*this, account));
            if (receiver.isSystem) {
                receiver.subscribe ("$SYS.REQ.>");
                receiver.subscribe (std::string (COUNT));
            } else {
                for (const auto subject : FOR_ALL) {
                    receiver.subscribe (std::string (subject));
                }
            }
        });
        sendLoadLater (std::min (FIRST_STATS, _settings.statsInterval));
        sendAccountsLater ();
    }

    void listen () {
        if (_settings.http) {
            try {
                _http.emplace (_context, *_settings.http,
                [this] (const std::string& path, const HttpQuery& query,
                HttpServer::Respond respond) {
                    answerHttp (path, query, std::move (respond));
                });
            } catch (const std::exception& e) {
                throw std::runtime_error (
                fmt::format ("monitoring on {} port {}: {}",
                _settings.http->address, _settings.http->port, e.what ()));
            }
            _pages.setHttpPort (_http->port ());
        }
    }
    uint16_t httpPort () const {
        return _http ? _http->port () : 0;
    }

    void announceLameDuck () {
        asio::post (_context, [this] {
            if (!_isStopping && !std::exchange (_isLameDuck, true)) {
                announce ("LAMEDUCK");
            }
        });
    }
    void announceShutdown (std::function<void ()> done) {
        asio::post (_context, [this, done = std::move (done)] {
            if (!_isStopping) {
                announce ("SHUTDOWN");
            }
            _isStopping = true;
            _statsTimer.cancel ();
            _accountTimer.cancel ();
            if (_http) {
                _http->close ();
            }
            done ();
        });
    }

    // From the threads of the connections.
    void loggedIn (ConnectionInfo info) override {
        asio::post (_context, [this, info = std::move (info)] {
            sendEvent (fmt::format ("$SYS.ACCOUNT.{}.CONNECT", info.account), CONNECTED,
            [&info] (json& event) { event["client"] = describeClient (info); });
            _shard.flush ();
        });
    }
    void accountChanged (const std::string& account, size_t connections) override {
        if (account != Accounts::GLOBAL) {
            asio::post (_context, [this, account, connections] {
                sendAccount (_accounts.at (account), connections);
                _shard.flush ();
            });
        }
    }
    void disconnected (ConnectionInfo info) override {
        asio::post (_context, [this, info = std::move (info)] () mutable {
            const auto fill = [&info] (json& event) {
                const auto toJson = [] (const Counts& counts) -> json {
                    return { { "msgs", counts.messages }, { "bytes", counts.bytes } };
                };
                event["client"] = describeClient (info);
                // As the client sees it.
                event["sent"]     = toJson (info.received);
                event["received"] = toJson (info.sent);
                event["reason"]   = info.reason;
            };
            if (info.reason == close_cause::LOGIN_FAILED) {
                sendEvent (subjectFor ("CLIENT.AUTH.ERR"), DISCONNECTED, fill);
            }
            sendEvent (fmt::format ("$SYS.ACCOUNT.{}.DISCONNECT", info.account),
            DISCONNECTED, fill);
            _shard.flush ();
            _pages.addClosed (std::move (info));
        });
    }

    private:
    // Gets the requests from one account.
    struct Receiver : MessageSink, RequestRouter {
        Receiver (Impl& system, Account& account)
        : system (system), account (account),
          isSystem (&account == &system._accounts.system ()),
          output (std::make_shared<Output> (system._shard.index (),
          system._shard.count (),
          this,
          InternalQueue{ MAX_QUEUED, this })) {
        }
        void subscribe (const std::string& subject) {
            account.subscribers ().subscribe (output, { subject, "", subject });
        }
        // The shard can be in the middle of publishing.
        void queue (Buffer&& data) override {
            asio::post (system._context, [this, data = std::move (data)] {
                system.process (*this, data.view ());
            });
        }
        // On any thread.
        std::optional<RequestRouter::Target> findTarget (std::string_view subject) const override {
            return !isSystem || stanxx::Target::parse (subject, system._serverId) ?
            std::optional (RequestRouter::Target{}) :
            std::nullopt;
        }

        Impl& system;
        Account& account;
        const bool isSystem;
        const std::shared_ptr<Output> output;
    };

    // Where an answer goes.
    struct Reply {
        Account* account;
        std::string subject;
        // What the client can decompress.
        std::string encoding;
    };

    TransportTcp& _transport;
    Accounts& _accounts;
    const MonitoringSettings _settings;
    const bool _hasJetStream;
    const std::string _serverId;
    asio::io_context& _context;
    MonitorPages _pages;
    std::vector<std::unique_ptr<Receiver>> _receivers;
    std::optional<HttpServer> _http;
    asio::steady_timer _statsTimer;
    asio::steady_timer _accountTimer;
    std::unordered_map<const Account*, std::shared_ptr<RouteCache>> _routes;
    uint64_t _sequence{};
    bool _isLameDuck{};
    bool _isStopping{};

    RouteCache& routes (Account& account) {
        auto& cache = _routes[&account];
        if (!cache) {
            cache = _shard.routes (account);
        }
        return *cache;
    }
    std::string describe (bool, bool, std::string_view) const override {
        return toText ({ { "server", _transport.name () } });
    }
    void send (Account& account, std::string_view subject, std::string_view data, size_t headers = 0) {
        publish (routes (account),
        { subject, "", headers > 0 ? std::optional (headers) : std::nullopt, data }, nullptr);
    }

    json describeServer () {
        const Info& info = _transport.plainEntrance ().info;
        return { { "name", info.name }, { "host", info.host }, { "id", info.id },
            { "ver", info.version }, { "jetstream", _hasJetStream },
            // For features that come with JetStream: it is there, with files,
            // and knows about the versions of streams.
            { "flags", _hasJetStream ? 7 : 0 }, { "seq", ++_sequence },
            { "time", formatTime (currentTime ()) } };
    }
    std::string subjectFor (std::string_view event) const {
        return fmt::format ("$SYS.SERVER.{}.{}", _serverId, event);
    }

    // Making one takes time, so this happens only when somebody listens.
    template <typename Fill>
    void sendEvent (const std::string& subject, const char* type, Fill&& fill) {
        Account& account = _accounts.system ();
        if (_isStopping || !hasReceivers (routes (account), subject)) {
            return;
        }
        json event = makeEvent (type);
        fill (event);
        send (account, subject, toText (event));
    }
    json makeEvent (const char* type) {
        return { { "type", fmt::format ("io.nats.server.advisory.v1.{}", type) },
            { "id", randomText (22) }, { "timestamp", formatTime (currentTime ()) },
            { "server", describeServer () } };
    }
    void announce (std::string_view event) {
        send (_accounts.system (), subjectFor (event), toText (describeServer ()));
        _shard.flush ();
    }
    // The count is the one at the time of the event.
    void sendAccount (Account& account, size_t connections) {
        for (const auto& subject :
        { fmt::format ("$SYS.SERVER.ACCOUNT.{}.CONNS", account.name ()),
        fmt::format ("$SYS.ACCOUNT.{}.SERVER.CONNS", account.name ()) }) {
            sendEvent (subject, ACCOUNT_CHANGED, [&] (json& event) {
                event.update (_pages.describeTraffic (account));
                event["conns"] = event["total_conns"] = connections;
            });
        }
    }

    void sendLoadLater (std::chrono::milliseconds wait) {
        _statsTimer.expires_after (wait);
        _statsTimer.async_wait ([this, wait] (const asio::error_code& error) {
            if (error || _isStopping || _isLameDuck) {
                return;
            }
            const std::string subject = subjectFor ("STATSZ");
            if (hasReceivers (routes (_accounts.system ()), subject)) {
                _pages.describeLoad ([this, subject] (json load) {
                    if (!_isStopping) {
                        send (_accounts.system (), subject,
                        toText ({ { "server", describeServer () },
                        { "statsz", std::move (load) } }));
                        _shard.flush ();
                    }
                });
            }
            sendLoadLater (std::min (2 * wait, _settings.statsInterval));
        });
    }
    void sendAccountsLater () {
        _accountTimer.expires_after (_settings.accountInterval);
        _accountTimer.async_wait ([this] (const asio::error_code& error) {
            if (error || _isStopping) {
                return;
            }
            _accounts.visit ([this] (Account& account) {
                const size_t count = account.connectionCount ();
                if (count > 0 && account.name () != Accounts::GLOBAL) {
                    sendAccount (account, count);
                }
            });
            _shard.flush ();
            sendAccountsLater ();
        });
    }

    void process (Receiver& receiver, std::string_view messages) {
        const size_t size = messages.size ();
        while (!messages.empty ()) {
            handle (receiver, InternalMessage::read (messages));
        }
        _shard.flush ();
        receiver.output->pending -= size;
    }

    void answer (const Reply& reply, json content) {
        json all = { { "server", describeServer () } };
        all.update (content);
        std::string text = toText (all);
        std::string headers;
        if (!reply.encoding.empty ()) {
            // Everybody has to accept that as well.
            std::string used = "identity";
            if (reply.encoding.contains ("s2") || reply.encoding.contains ("snappy")) {
                S2Writer writer;
                writer.write (text);
                writer.finish ();
                text = std::move (writer.output);
                used = "snappy";
            }
            headers = fmt::format ("NATS/1.0\r\nContent-Encoding: {}\r\n\r\n", used);
        }
        send (*reply.account, reply.subject, headers + text, headers.size ());
        _shard.flush ();
    }
    void refuse (const Reply& reply, int code, const std::string& text) {
        answer (reply, { { "error", { { "code", code }, { "description", text } } } });
    }

    void handle (Receiver& receiver, const InternalMessage& message) {
        // Another account answers instead.
        bool isImported = false;
        receiver.account.matchServices (message.subject,
        [&isImported] (const ServiceImport*) { isImported = true; });
        const auto target = Target::parse (message.subject, _serverId);
        if (isImported || !target) {
            return;
        }
        const bool isCommand = target->action == "KICK" || target->action == "LDM";
        if (message.reply.empty () && !isCommand) {
            return;
        }
        const Reply reply{ &receiver.account, std::string (message.reply),
            lowerCaseHttp (findHeader (message.headers, "Accept-Encoding")) };
        if (message.isDropped) {
            refuse (reply, 429, "too many requests");
            return;
        }
        if (target->action == "IDZ") {
            const Info& info = _transport.plainEntrance ().info;
            send (*reply.account, reply.subject,
            toText ({ { "name", info.name }, { "host", info.host }, { "id", info.id } }));
            return;
        }
        try {
            if (target->kind == Target::Kind::Count) {
                countSubscribers (reply, message);
                return;
            }
            const json body = message.data.empty () ?
            json::object () :
            json::parse (message.data, nullptr, !isCommand);
            if (body.is_discarded ()) {
                return;
            }
            if (!isMeant (body, _transport.plainEntrance ().info)) {
                return;
            }
            if (isCommand) {
                control (reply, target->action == "KICK", body);
            } else if (target->kind == Target::Kind::User) {
                answer (reply, { { "data", describeUser (target->name, message) } });
            } else {
                RequestOptions options (body);
                answerPage (receiver, reply, *target, options);
            }
        } catch (const json::exception& error) {
            refuse (reply, 400, error.what ());
        } catch (const JetStreamError& error) {
            refuse (reply, 400, error.what ());
        } catch (const PageError& error) {
            refusePage (reply, error.what ());
        }
    }
    // Only for pages, this says that there is no data.
    void refusePage (const Reply& reply, const std::string& text) {
        answer (reply,
        { { "data", nullptr }, { "error", { { "code", 500 }, { "description", text } } } });
    }

    void answerPage (Receiver& receiver, const Reply& reply, const Target& target, PageOptions& options) {
        const auto send = [this, reply] (MonitorPages::Page page) {
            if (page.content.is_null ()) {
                refuse (reply, page.status, "not available");
                return;
            }
            if (page.content.contains ("status")) {
                page.content["status_code"] = page.status;
            }
            answer (reply, { { "data", std::move (page.content) } });
        };
        const auto& action = target.action;
        if (!receiver.isSystem) {
            // Whatever it asks for, it only hears about itself.
            const std::string& own = receiver.account.name ();
            if (action == "CONNZ") {
                _pages.answerConnections (options, own, send);
            } else {
                send ({ 200, _pages.describeTraffic ({ own }, true) });
            }
        } else if (action == "STATSZ") {
            _pages.describeLoad ([this, reply] (json load) {
                answer (reply, { { "statsz", std::move (load) } });
            });
        } else if (action == "RELOAD") {
            refuse (reply, 500, "reloading is not supported yet");
        } else if (target.kind == Target::Kind::Server ||
        (target.name == EVERYBODY && action == "STATZ")) {
            _pages.answer (action, options, send);
        } else if (action == "CONNZ") {
            _pages.answerConnections (options, target.name, send);
        } else if (action == "SUBSZ") {
            _pages.answerSubscriptions (options, target.name, send);
        } else if (action == "JSZ") {
            _pages.answerJetStream (options, target.name,
            [this, reply, name = target.name, send] (MonitorPages::Page page) {
                if (page.content.is_null ()) {
                    refusePage (reply,
                    fmt::format ("account \"{}\" not jetstream enabled", name));
                } else {
                    send (std::move (page));
                }
            });
        } else if (action == "INFO") {
            send ({ 200, _pages.describeAccount (target.name) });
        } else if (action == "LEAFZ") {
            _pages.answer (action, options, send);
        } else if (Account* account = _accounts.find (target.name)) {
            if (action == "STATZ") {
                send ({ 200, _pages.describeTraffic ({ target.name }, true) });
            } else if (target.name != Accounts::GLOBAL) {
                json event = makeEvent (ACCOUNT_CHANGED);
                event.update (_pages.describeTraffic (*account));
                this->send (*reply.account, reply.subject, toText (event));
            }
        }
    }

    // Ends a connection, or asks the client to move to another server.
    void control (const Reply& reply, bool kicks, const json& body) {
        uint64_t id = 0;
        JsonObject (body, "options").read ("cid", id);
        _transport.withConnection (
        id,
        [kicks] (Connection& connection) {
            if (kicks) {
                connection.kick ();
            }
            return kicks || connection.askToLeave ();
        },
        [this, reply] (std::optional<bool> worked) {
            if (reply.subject.empty ()) {
                return;
            }
            if (worked == true) {
                answer (reply, json::object ());
            } else {
                refuse (reply, 500,
                worked ? "client does not support Lame Duck Mode or is not "
                         "ready to receive "
                         "the notification" :
                         "no such client or leafnode id");
            }
        });
    }

    // Who has sent a request, as far as the other account may know.
    static json senderOf (const InternalMessage& message) {
        json sender = json::parse (message.sender.empty () ?
        findHeader (message.headers, "Nats-Request-Info") :
        message.sender,
        nullptr, false);
        return sender.is_object () ? sender : json::object ();
    }

    json describeUser (const std::string& account, const InternalMessage& message) const {
        const json sender      = senderOf (message);
        const std::string name = sender.value ("user", "");
        const std::string own  = sender.value ("acc", "");
        if (!account.empty () && account != own) {
            return { { "user", "" }, { "account", "" } };
        }
        json result{ { "user", name }, { "account", own }, { "account_name", own } };
        const auto& credentials = _transport.plainEntrance ().settings.credentials;
        for (const auto* users : { &credentials.users, &credentials.keyUsers }) {
            const auto it = users->find (name);
            if (it != users->end () && it->second.permissions) {
                result["permissions"] =
                describePermissions (it->second.permissions->rules ());
            }
        }
        return result;
    }

    // With wildcards, those that could get nothing but these subjects.
    void countSubscribers (const Reply& reply, const InternalMessage& message) {
        const size_t blank             = message.data.find (' ');
        const std::string_view subject = message.data.substr (0, blank);
        const std::string_view queue =
        blank == std::string_view::npos ? "" : trimHttp (message.data.substr (blank));
        Account* account = _accounts.find (senderOf (message).value ("acc", ""));
        size_t count = 0;
        if (account && isSubscriptionSubject (subject)) {
            account->subscribers ().visit ([&] (const Subscriber& subscriber) {
                const bool matches = hasWildcards (subject) ?
                isCoveredBy (subscriber.subject, subject) :
                matchesPattern (subject, subscriber.subject);
                count += matches && (queue.empty () || subscriber.queue == queue) ? 1 : 0;
            });
        }
        send (*reply.account, reply.subject, std::to_string (count));
    }

    void answerHttp (const std::string& path, const HttpQuery& query, HttpServer::Respond respond) {
        static const std::unordered_map<std::string, std::string_view> NAMES{
            { "/varz", "VARZ" }, { "/connz", "CONNZ" }, { "/subsz", "SUBSZ" },
            { "/subscriptionsz", "SUBSZ" }, { "/accountz", "ACCOUNTZ" },
            { "/accstatz", "STATZ" }, { "/jsz", "JSZ" }, { "/healthz", "HEALTHZ" },
            { "/routez", "ROUTEZ" }, { "/gatewayz", "GATEWAYZ" }, { "/leafz", "LEAFZ" }
        };
        if (path.empty () || path == "/") {
            _pages.countRequest ("/");
            respond ({ 200, "text/html; charset=utf-8", makeIndex () });
            return;
        }
        const auto name = NAMES.find (path);
        if (name == NAMES.end ()) {
            respond (HttpResponse::error (404, "404 page not found"));
            return;
        }
        _pages.countRequest (path);
        HttpOptions options (query);
        try {
            _pages.answer (name->second, options, [respond] (const MonitorPages::Page& page) {
                // Checked often, so it stays short.
                const int indent = page.content.contains ("status") ? -1 : 2;
                respond ({ page.status, "application/json",
                page.content.dump (indent, ' ', false, json::error_handler_t::replace),
                "Access-Control-Allow-Origin: *\r\n" });
            });
        } catch (const PageError& error) {
            respond ({ 400, "text/plain; charset=utf-8", error.what () });
        }
    }

    std::string makeIndex () const {
        std::string links;
        for (const auto& [name, text] : { std::pair{ "varz", "Server" },
             std::pair{ "connz", "Connections" }, std::pair{ "accountz", "Accounts" },
             std::pair{ "accstatz", "Messages of each account" },
             std::pair{ "subsz", "Subscriptions" },
             std::pair{ "jsz", "JetStream" }, std::pair{ "healthz", "Health" } }) {
            links += fmt::format ("<li><a href=\"{}/{}\">{}</a></li>\n",
            _settings.http->basePath, name, text);
        }
        return "<!DOCTYPE html>\n<html lang=\"en\"><head><meta "
               "charset=\"utf-8\"><title>stanxx</title>"
               "</head><body>\n<h1>stanxx</h1>\n<ul>\n" +
        links + "</ul>\n</body></html>\n";
    }
};

System::System (TransportTcp& transport, Accounts& accounts, JetStream* jetStream, MonitoringSettings settings)
: _impl (std::make_unique<Impl> (transport, accounts, jetStream, std::move (settings))) {
}

System::~System () = default;

void System::listen () {
    _impl->listen ();
}

uint16_t System::httpPort () const {
    return _impl->httpPort ();
}

void System::announceLameDuck () {
    _impl->announceLameDuck ();
}

void System::announceShutdown (std::function<void ()> done) {
    _impl->announceShutdown (std::move (done));
}

} // namespace stanxx
