#pragma once

#include "credentials.h"
#include "info.h"
#include "output.h"
#include "parser.h"
#include "permissions.h"
#include "shard.h"
#include <chrono>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace stanxx {

// How long a client takes to answer a PING.
class RoundTrip {
    public:
    void start () {
        _start = Clock::now ();
    }
    // Ignores answers that nobody asked for.
    void finish () {
        if (_start) {
            _time = Clock::now () - *std::exchange (_start, std::nullopt);
        }
    }
    // Better than nothing before the first answer: how long the client took to
    // send its CONNECT.
    void estimate () {
        if (!_time) {
            _time = Clock::now () - _created;
        }
    }
    std::optional<std::chrono::nanoseconds> time () const {
        return _time;
    }

    private:
    using Clock                      = std::chrono::steady_clock;
    const Clock::time_point _created = Clock::now ();
    std::optional<Clock::time_point> _start;
    std::optional<std::chrono::nanoseconds> _time;
};

struct SubjectPermissions {
    std::optional<std::vector<std::string>> allow;
    std::optional<std::vector<std::string>> deny;

    friend void from_json (const nlohmann::json& j, SubjectPermissions& p) {
        p.allow = j.at ("allow").get<std::vector<std::string>> ();
        p.deny  = j.at ("deny").get<std::vector<std::string>> ();
    }
};

struct ClientOpts {
    bool echo{ true };
    // Both are on until the client turns them off, like in nats-server.
    bool verbose{ true };
    bool pedantic{ true };
    bool tlsRequired{};
    std::optional<std::string> nkey;
    std::optional<std::string> jwt;
    std::optional<std::string> sig;
    std::optional<std::string> authToken;
    std::optional<std::string> user;
    std::optional<std::string> password;
    std::string name;
    std::string lang;
    std::string version;
    int protocol{};
    std::optional<std::string> account;
    std::optional<bool> newAccount;
    std::optional<bool> headers;
    std::optional<bool> noResponders;

    // routes and leaf nodes
    std::optional<SubjectPermissions> importPerm;
    std::optional<SubjectPermissions> exportPerm;

    // leaf nodes
    std::optional<std::string> remoteAccount;

    friend void from_json (const nlohmann::json& j, ClientOpts& p) {
        p.echo        = j.value ("echo", p.echo);
        p.verbose     = j.value ("verbose", p.verbose);
        p.pedantic    = j.value ("pedantic", p.pedantic);
        p.tlsRequired = j.value ("tls_required", p.tlsRequired);
        if (j.contains ("nkey"))
            p.nkey = j.at ("nkey").get<std::string> ();
        if (j.contains ("jwt"))
            p.jwt = j.at ("jwt").get<std::string> ();
        if (j.contains ("sig"))
            p.sig = j.at ("sig").get<std::string> ();
        if (j.contains ("auth_token"))
            p.authToken = j.at ("auth_token").get<std::string> ();
        if (j.contains ("user"))
            p.user = j.at ("user").get<std::string> ();
        if (j.contains ("pass"))
            p.password = j.at ("pass").get<std::string> ();
        p.name     = j.value ("name", p.name);
        p.lang     = j.value ("lang", p.lang);
        p.version  = j.value ("version", p.version);
        p.protocol = j.value ("protocol", p.protocol);
        if (j.contains ("account"))
            p.account = j.at ("account").get<std::string> ();
        if (j.contains ("new_account"))
            p.newAccount = j.at ("new_account").get<bool> ();
        if (j.contains ("headers"))
            p.headers = j.at ("headers").get<bool> ();
        if (j.contains ("no_responders"))
            p.noResponders = j.at ("no_responders").get<bool> ();
        if (j.contains ("import"))
            p.importPerm = j.at ("import").get<SubjectPermissions> ();
        if (j.contains ("export"))
            p.exportPerm = j.at ("export").get<SubjectPermissions> ();
        if (j.contains ("remote_account"))
            p.remoteAccount = j.at ("remote_account").get<std::string> ();
    }
};

// What is the same for all clients of a server.
struct ClientSettings {
    // Without credentials nobody needs to log in.
    Credentials credentials{};
    ParserLimits parserLimits{};
    // 0 means no limit.
    size_t maxSubscriptions{};
};

class Client : public ParserHandler {
    public:
    // What the client sends out is only handed over by shard.flush (). The
    // settings must outlive the client.
    Client (Info info, Shard& shard, std::shared_ptr<Output> output, const ClientSettings& settings);
    ~Client () override;

    // Returns false when the connection should be closed.
    bool read (std::span<const char> data);

    // Call this at a regular interval. Sends a PING, or returns false when the
    // client has been silent for maxUnanswered of them and should be closed.
    bool keepAlive (int maxUnanswered);

    // Must be the first thing a client gets.
    void sendInfo ();
    // The same for a client that started with TLS: tells it that this was
    // right, even when others may do without.
    void sendInfoAfterTls ();
    // Tells the client that the server is about to shut down.
    void announceLameDuck ();

    bool isLoggedIn () const {
        return _loggedIn;
    }
    // The client has not even tried to log in.
    bool isLoginMissing () const {
        return !_loggedIn && !_slowCheck;
    }
    // For users whose name is in their certificate. Must come before read ().
    void setCertificate (std::optional<CertificateNames> names) {
        _certificate = std::move (names);
    }
    // A password that takes long to check, when the client just sent one. Until
    // finishLogin () with the result, read () only keeps what it gets.
    const LoginCheck* slowCheck () const {
        return _slowCheck ? &*_slowCheck : nullptr;
    }
    // Returns false when the connection should be closed.
    bool finishLogin (bool passed);

    inline const std::string& getId () const {
        return _id;
    }

    void sendPing ();
    void sendError (std::string_view err);
    void sendOK ();

    bool processMissingConnect () override;
    void processError (std::string_view message) override;
    void processConnect (std::span<const char> data) override;
    void processPing () override;
    void processPong () override;
    void processSubscribe (const SubscribeArg& arg) override;
    void processUnsubscribe (const UnsubscribeArg& arg) override;
    void processPublish (const PublishArg& publishArg, std::span<const char> data) override;

    private:
    std::string _id;
    Info _info;
    Shard& _shard;
    std::shared_ptr<Output> _output;
    const ClientSettings& _settings;
    bool _loggedIn;
    std::optional<CertificateNames> _certificate;
    std::optional<LoginCheck> _slowCheck;
    // Of the user that the client logged in as.
    Access _access;
    PublishCache _publishCache;
    MessageParser _parser;
    RoundTrip _roundTrip{};
    const std::chrono::system_clock::time_point _start =
    std::chrono::system_clock::now ();
    // Null without a list of users.
    const User* _user{};
    // Null as long as the client must log in first.
    Account* _account{};
    std::shared_ptr<RouteCache> _routes;
    size_t _maxSubscriptions{};
    ClientOpts _options;
    // Newer clients understand an INFO at any time, but only after they have
    // finished connecting, which they show with a PING.
    bool _acceptsInfo{};
    bool _connected{};
    bool _failed{};
    // PINGs sent since the client was last heard of.
    int _unanswered{};

    void send (std::string_view data);
    void fail (std::string_view err);
    void confirm ();
    Login login () const;
    void startLogin ();
    void finishConnect ();
    void completeLogin (const LoginCheck& check, bool passed);
    // Returns false when the account is full.
    bool enter (Account& account);
    // Ends all subscriptions.
    void leaveAccount ();
    bool mayPublish (std::string_view subject);
    // The client may not do this, but can stay.
    void refuse (const std::string& error);
    bool handleParserResult (const std::optional<ParserError>& error);

    // A message on its way through the accounts.
    struct Message {
        std::string_view subject;
        std::string_view reply;
        // Of the headers, which are a part of the data.
        std::optional<size_t> headerLength;
        std::string_view data;
        // It came here as a request or an answer.
        bool isFromService{};
    };
    // The services that a message went through so far, the last one first.
    struct Hop;

    // These return whether somebody got the message.
    bool publish (RouteCache& cache, const Message& message, const Hop* last);
    // To the subscribers in one account.
    bool deliverAll (RouteCache& cache, Routes& routes, const Message& message);
    // To other accounts. The routes of all accounts can change.
    bool passOn (RouteCache& cache, const Routes& routes, const Message& message, const Hop* last);
    bool request (RouteCache& cache,
    const ServiceRoute& service,
    const Message& message,
    const Hop* last);
    void answer (RouteCache& cache, const Message& message, const Hop* last);
    bool deliver (RouteCache& cache, Routes& routes, Route& route, const Message& message);
    // Describes this client for those that answer, as JSON. `via` is the last
    // account that passed the request on, if any.
    std::string describe (bool details, bool server, std::string_view via) const;
    void sendNoResponders (std::string_view subject, std::string_view reply);
};
} // namespace stanxx
