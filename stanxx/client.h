#pragma once

#include "credentials.h"
#include "output.h"
#include "parser.h"
#include "shard.h"
#include <chrono>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

class RoundTrip {
    public:
    RoundTrip () = default;

    inline void setStartToNow () {
        mLastCheck = std::chrono::steady_clock::now ();
    }

    inline void calculateRrt () {
        rrt = std::chrono::duration_cast<std::chrono::microseconds> (
        std::chrono::steady_clock::now () - mLastCheck);
    }

    inline uint64_t rrtMilis () {
        return static_cast<uint64_t> (rrt.count ());
    }

    private:
    std::chrono::steady_clock::time_point mLastCheck;
    std::chrono::microseconds rrt;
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
    // On until the client turns it off, like in nats-server.
    bool verbose{ true };
    bool pedantic{};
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

class Client : public ParserHandler {
    public:
    // What the client sends out is only handed over by shard.flush ().
    // Without credentials nobody needs to log in. Otherwise they must outlive
    // the client.
    Client (const std::string& id,
    Shard& shard,
    std::shared_ptr<Output> output,
    const Credentials* credentials = nullptr);
    ~Client () override;

    // Returns false when the connection should be closed.
    bool read (std::span<const char> data);

    // Call this at a regular interval. Sends a PING, or returns false when the
    // client has been silent for maxUnanswered of them and should be closed.
    bool keepAlive (int maxUnanswered);

    bool isLoggedIn () const {
        return _loggedIn;
    }

    inline const std::string& getId () const {
        return _id;
    }

    void sendPing ();
    void sendError (std::string_view err);
    void sendOK ();

    void processError (std::string_view message) override;
    void processConnect (std::span<const char> data) override;
    void processPing () override;
    void processPong () override;
    void processSubscribe (const SubscribeArg& arg) override;
    void processUnsubscribe (const UnsubscribeArg& arg) override;
    void processPublish (const PublishArg& publishArg, std::span<const char> data) override;

    private:
    std::string _id;
    Shard& _shard;
    std::shared_ptr<Output> _output;
    const Credentials* _credentials;
    bool _loggedIn;
    MessageParser _parser;
    RoundTrip _roundTrip{};
    ClientOpts _options;
    bool _failed{};
    // PINGs sent since the client was last heard of.
    int _unanswered{};

    void send (std::string_view data);
    void fail (std::string_view err);
    void confirm ();
    // Returns false when the subscriber does not want the message.
    bool deliver (Routes& routes,
    Route& route,
    const PublishArg& publishArg,
    std::span<const char> data);
    void sendNoResponders (const PublishArg& publishArg);
};
} // namespace stanxx
