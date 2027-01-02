#pragma once

#include "account.h"
#include "connection_info.h"
#include "http.h"
#include "jetstream.h"
#include "json_object.h"
#include "monitoring.h"
#include "transport_tcp.h"
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>

namespace stanxx {

// What somebody has asked for is not valid. The texts are those of nats-server.
class PageError : public std::runtime_error {
    public:
    using std::runtime_error::runtime_error;
};

// The options of a page. HTTP and requests in the system account have other
// names for the same ones. These leave `target` alone when one is missing.
class PageOptions {
    public:
    virtual ~PageOptions () = default;

    struct Name {
        const char* http;
        const char* json;
    };
    virtual void read (Name name, bool& target)        = 0;
    virtual void read (Name name, int64_t& target)     = 0;
    virtual void read (Name name, uint64_t& target)    = 0;
    virtual void read (Name name, std::string& target) = 0;
    // Only the names, or all about them.
    virtual void readSubscriptions (bool& wanted, bool& details) = 0;
    enum class State { Open, Closed, All };
    virtual void readState (State& target) = 0;
    // Nothing means all.
    virtual void readAccounts (std::vector<std::string>& target) = 0;
};

// These throw PageError.
class HttpOptions : public PageOptions {
    public:
    explicit HttpOptions (const HttpQuery& query) : _query (query) {
    }
    void read (Name name, bool& target) override;
    void read (Name name, int64_t& target) override;
    void read (Name name, uint64_t& target) override;
    void read (Name name, std::string& target) override;
    void readSubscriptions (bool& wanted, bool& details) override;
    void readState (State& target) override;
    void readAccounts (std::vector<std::string>&) override {
    }

    private:
    const HttpQuery& _query;
};

// These throw JetStreamError when a field has the wrong type.
class RequestOptions : public PageOptions {
    public:
    // The JSON must outlive this.
    explicit RequestOptions (const nlohmann::json& body)
    : _fields (body, "options") {
    }
    void read (Name name, bool& target) override {
        _fields.read (name.json, target);
    }
    void read (Name name, int64_t& target) override {
        _fields.read (name.json, target);
    }
    void read (Name name, uint64_t& target) override {
        _fields.read (name.json, target);
    }
    void read (Name name, std::string& target) override {
        _fields.read (name.json, target);
    }
    void readSubscriptions (bool& wanted, bool& details) override {
        _fields.read ("subscriptions", wanted);
        _fields.read ("subscriptions_detail", details);
    }
    void readState (State& target) override;
    void readAccounts (std::vector<std::string>& target) override {
        _fields.read ("accounts", target);
    }

    private:
    JsonObject _fields;
};

// All numbers about the server, for HTTP and for the system account. Belongs to
// the thread of the system worker.
class MonitorPages {
    public:
    // All must outlive this. JetStream can be null.
    MonitorPages (TransportTcp& transport,
    Accounts& accounts,
    JetStream* jetStream,
    const MonitoringSettings& settings);

    struct Page {
        // Not 200 only for a server that is not healthy.
        int status = 200;
        nlohmann::json content;
    };
    // `name` is like "VARZ". Calls `done` now or later on the same thread, or
    // never when the server stops. Returns false when there is no such page.
    // Throws what the options throw, and PageError.
    bool answer (std::string_view name, PageOptions& options, std::function<void (Page)> done);
    static bool has (std::string_view name);
    // The connections of one account, with the same options.
    void answerConnections (PageOptions& options,
    const std::string& account,
    std::function<void (Page)> done);
    void answerSubscriptions (PageOptions& options,
    const std::string& account,
    std::function<void (Page)> done) const;
    // Only what is about this account. Throws PageError without such an account
    // or without JetStream.
    void answerJetStream (PageOptions& options,
    const std::string& account,
    std::function<void (Page)> done);

    // What is sent again and again.
    void describeLoad (std::function<void (nlohmann::json)> done);
    // Connections and messages of an account.
    nlohmann::json describeTraffic (Account& account) const;
    nlohmann::json describeTraffic (const std::vector<std::string>& names, bool withUnused) const;
    // Throws PageError when there is no such account.
    nlohmann::json describeAccount (const std::string& name) const;

    void addClosed (ConnectionInfo info);
    // Somebody has looked at this path.
    void countRequest (const std::string& path) {
        _requests[path]++;
    }
    void setHttpPort (uint16_t port) {
        _httpPort = port;
    }

    private:
    TransportTcp& _transport;
    Accounts& _accounts;
    JetStream* const _jetStream;
    const MonitoringSettings& _settings;
    const Timestamp _start = currentTime ();
    uint16_t _httpPort{};
    std::map<std::string, uint64_t> _requests;
    // The oldest first.
    std::deque<ConnectionInfo> _closed;
    // Of their subscriptions.
    size_t _closedBytes{};

    // Of the processor, in percent of one core, since the last time.
    struct {
        std::chrono::steady_clock::time_point time = std::chrono::steady_clock::now ();
        double used{};
        double percent{};
    } _cpu;
    double cpuPercent ();

    struct Totals {
        Traffic traffic;
        uint64_t subscriptions{};
        uint64_t slow{};
        uint64_t stale{};
        uint64_t stalls{};
    };
    Totals totals () const;
    nlohmann::json start () const;
    void describeJetStream (JetStream::Query query,
    std::function<void (nlohmann::json)> done);

    void answerServer (std::function<void (Page)> done);
    void answerAccounts (PageOptions& options, std::function<void (Page)> done) const;
    void answerHealth (PageOptions& options, std::function<void (Page)> done);
};

} // namespace stanxx
