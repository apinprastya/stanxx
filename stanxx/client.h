#pragma once

#include "connection_info.h"
#include "credentials.h"
#include "info.h"
#include "output.h"
#include "parser.h"
#include "permissions.h"
#include "publisher.h"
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
    // How these clients connect. The protocol is the same.
    bool isWebSocket{};
    // Can be null.
    ConnectionObserver* observer{};
};

class Client : public ParserHandler, private Publisher {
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
    // Tells only this one to move. Returns false when it can not understand that.
    bool askToLeave ();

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
    // What to log in with when CONNECT leaves it out. Must come before read ().
    void setCookies (Login cookies) {
        _cookies = std::move (cookies);
    }
    // The error that ended the connection. Empty when there was none.
    const std::string& closeReason () const {
        return _closeReason;
    }
    // Ends everything here, and tells the observer.
    void leave ();
    // Why it is or will be closed, for others than the client.
    const char* closeCause () const {
        return _closeCause;
    }
    void setCloseCause (const char* cause) {
        _closeCause = cause;
    }
    // Everything that is known here. The list of subscriptions ends at `maxListed`.
    ConnectionInfo describe (size_t maxListed) const;
    // Those that count messages.
    Account* account () const {
        return _account;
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
    // Only when users can log in with a key.
    const std::string _nonce;
    std::shared_ptr<Output> _output;
    const ClientSettings& _settings;
    bool _loggedIn;
    std::optional<CertificateNames> _certificate;
    Login _cookies;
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
    std::string _closeReason;
    const char* _closeCause = close_cause::BY_CLIENT;
    // Of a full one that the client wanted to use.
    std::string _refusedAccount;
    // Messages from the client, and those that its account does not know of yet.
    Counts _received;
    Counts _unreported;
    // PINGs sent since the client was last heard of.
    int _unanswered{};

    void send (std::string_view data);
    void fail (std::string_view err, const char* cause);
    // Makes the messages of this read visible to others.
    void reportTraffic ();
    void reportAccount (const Account& account) const;
    std::string userName () const;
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

    std::string describe (bool details, bool server, std::string_view via) const override;
    void sendNoResponders (std::string_view subject, std::string_view reply);
};
} // namespace stanxx
