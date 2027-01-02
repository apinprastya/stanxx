#include "monitor_pages.h"
#include "duration.h"
#include "subject.h"
#include <algorithm>
#include <charconv>
#include <cmath>
#include <fmt/format.h>
#include <fstream>
#include <sys/resource.h>
#include <thread>
#include <tuple>
#include <unistd.h>

namespace stanxx {

namespace {

using nlohmann::json;
using Done = std::function<void (MonitorPages::Page)>;

constexpr int64_t DEFAULT_LIMIT = 1024;
// What the subscriptions of closed connections may use.
constexpr size_t MAX_CLOSED_BYTES = 64 * 1024 * 1024;

// A time as nats-server shows it, such as "1d2h3m4s".
std::string formatUptime (int64_t duration) {
    const int64_t seconds = std::max<int64_t> (0, duration / 1'000'000'000);
    const int64_t minutes = seconds / 60;
    const int64_t hours   = minutes / 60;
    const int64_t days    = hours / 24;
    const int64_t years   = days / 365;
    std::string result;
    if (years > 0) {
        result += fmt::format ("{}y", years);
    }
    if (days > 0) {
        result += fmt::format ("{}d", days % 365);
    }
    if (hours > 0) {
        result += fmt::format ("{}h", hours % 24);
    }
    if (minutes > 0) {
        result += fmt::format ("{}m", minutes % 60);
    }
    return result + fmt::format ("{}s", seconds % 60);
}

// The part of a list that somebody wants to see.
struct Section {
    int64_t offset{};
    int64_t limit{};

    void read (PageOptions& options) {
        options.read ({ "offset", "offset" }, offset);
        options.read ({ "limit", "limit" }, limit);
        offset = std::max<int64_t> (0, offset);
        limit  = limit <= 0 ? DEFAULT_LIMIT : limit;
    }
    template <typename T> void apply (std::vector<T>& list) const {
        const auto size  = static_cast<int64_t> (list.size ());
        const auto start = std::min (offset, size);
        list.resize (static_cast<size_t> (start + std::min (limit, size - start)));
        list.erase (list.begin (), list.begin () + start);
    }
};

json toJson (const Counts& counts) {
    return { { "msgs", counts.messages }, { "bytes", counts.bytes } };
}

// With those of other servers, which are not there.
json toFullJson (const Counts& counts) {
    json result = toJson (counts);
    for (const char* other : { "gateways", "routes", "leafs" }) {
        result[other] = toJson (Counts{});
    }
    return result;
}

json onlyClients (uint64_t count) {
    return { { "clients", count }, { "routes", 0 }, { "gateways", 0 }, { "leafs", 0 } };
}

json toJson (const SubscriptionInfo& subscription, uint64_t client) {
    json result{ { "subject", subscription.subject }, { "sid", subscription.id },
        { "msgs", subscription.messages }, { "cid", client } };
    if (!subscription.queue.empty ()) {
        result["qgroup"] = subscription.queue;
    }
    if (subscription.maxMessages > 0) {
        result["max"] = subscription.maxMessages;
    }
    return result;
}

uint64_t countSubscriptions (Account& account) {
    const auto changes = account.subscribers ().changes ();
    return changes.added - changes.removed;
}

json describeRouting (const Traffic& traffic, uint64_t added, uint64_t removed) {
    // Every message from a client needs the routes once.
    const uint64_t matches = std::max (traffic.received.messages, traffic.lookups);
    const auto ratio = [] (uint64_t part, uint64_t all) {
        return all == 0 ? 0.0 : static_cast<double> (part) / static_cast<double> (all);
    };
    return { { "num_subscriptions", added - removed }, { "num_cache", traffic.cached },
        { "num_inserts", added }, { "num_removes", removed }, { "num_matches", matches },
        { "cache_hit_rate", ratio (matches - traffic.lookups, matches) },
        { "max_fanout", traffic.mostReceivers },
        { "avg_fanout", ratio (traffic.cachedReceivers, traffic.cached) } };
}

struct ConnectionQuery {
    std::string sort = "cid";
    bool withUser{};
    bool subscriptions{};
    bool details{};
    Section section{};
    uint64_t id{};
    PageOptions::State state{};
    std::string user{};
    std::string account{};
    std::string filter{};
};

// Larger numbers come first, except for some.
struct Order {
    const char* name;
    int64_t (*value) (const ConnectionInfo& connection, Timestamp now);
    bool isAscending{};
};
constexpr Order ORDERS[]{
    { "cid", nullptr, true },
    { "start", nullptr, true },
    { "subs",
    [] (const auto& c, Timestamp) { return int64_t (c.subscriptionCount); } },
    { "pending", [] (const auto& c, Timestamp) { return int64_t (c.pending); } },
    { "msgs_to",
    [] (const auto& c, Timestamp) { return int64_t (c.sent.messages); } },
    { "msgs_from",
    [] (const auto& c, Timestamp) { return int64_t (c.received.messages); } },
    { "bytes_to",
    [] (const auto& c, Timestamp) { return int64_t (c.sent.bytes); } },
    { "bytes_from",
    [] (const auto& c, Timestamp) { return int64_t (c.received.bytes); } },
    { "last", [] (const auto& c, Timestamp) { return c.lastActivity; } },
    { "idle", [] (const auto& c, Timestamp now) { return now - c.lastActivity; } },
    { "uptime",
    [] (const auto& c, Timestamp now) { return c.stop.value_or (now) - c.start; }, true },
    { "stop", [] (const auto& c, Timestamp) { return c.stop.value_or (0); } },
    { "reason", nullptr, true },
    { "rtt", [] (const auto& c, Timestamp) { return c.roundTrip.value_or (0); } },
};

const Order* findOrder (std::string_view name) {
    const auto* order = std::ranges::find (ORDERS, name, &Order::name);
    return order == std::end (ORDERS) ? nullptr : order;
}

void sortConnections (std::vector<const ConnectionInfo*>& list,
const std::string& name,
Timestamp now) {
    const Order& order = *findOrder (name);
    std::ranges::sort (list, [&] (const ConnectionInfo* a, const ConnectionInfo* b) {
        if (!order.isAscending) {
            std::swap (a, b);
        }
        if (name == "reason" && a->reason != b->reason) {
            return a->reason < b->reason;
        }
        if (order.value) {
            const int64_t first  = order.value (*a, now);
            const int64_t second = order.value (*b, now);
            if (first != second) {
                return first < second;
            }
        }
        return a->id < b->id;
    });
}

json describeConnection (const ConnectionInfo& info, const ConnectionQuery& query, Timestamp now) {
    json result{
        { "cid", info.id },
        { "kind", "Client" },
        { "type", info.isWebSocket ? "websocket" : "nats" },
        { "ip", info.ip },
        { "port", info.port },
        { "start", formatTime (info.start) },
        { "last_activity", formatTime (info.lastActivity) },
        { "uptime", formatUptime (info.stop.value_or (now) - info.start) },
        { "idle", formatUptime (info.stop.value_or (now) - info.lastActivity) },
        { "pending_bytes", info.pending },
        { "in_msgs", info.received.messages },
        { "out_msgs", info.sent.messages },
        { "in_bytes", info.received.bytes },
        { "out_bytes", info.sent.bytes },
        { "subscriptions", info.subscriptionCount },
    };
    // Like nats-server, leaves out what is empty.
    const auto text = [&result] (const char* name, const std::string& value) {
        if (!value.empty ()) {
            result[name] = value;
        }
    };
    if (info.stop) {
        result["stop"]   = formatTime (*info.stop);
        result["reason"] = info.reason;
    }
    if (info.roundTrip) {
        result["rtt"] = formatDuration (*info.roundTrip);
    }
    if (info.stalls > 0) {
        result["stalls"] = info.stalls;
    }
    text ("name", info.name);
    text ("lang", info.language);
    text ("version", info.version);
    text ("tls_version", info.tlsVersion);
    text ("tls_cipher_suite", info.tlsCipherSuite);
    if (info.tlsFirst) {
        result["tls_first"] = true;
    }
    if (query.withUser) {
        text ("authorized_user", info.user);
        if (info.account != Accounts::GLOBAL) {
            text ("account", info.account);
        }
        text ("name_tag", info.account);
        for (const auto& certificate : info.certificates) {
            result["tls_peer_certs"].push_back ({ { "subject", certificate.subject },
            { "spki_sha256", certificate.keyHash }, { "cert_sha256", certificate.hash } });
        }
    }
    for (const auto& subscription : info.subscriptions) {
        if (query.details) {
            result["subscriptions_list_detail"].push_back (
            toJson (subscription, info.id));
        } else if (query.subscriptions) {
            result["subscriptions_list"].push_back (subscription.subject);
        }
    }
    return result;
}

template <typename T> std::optional<T> parseWhole (std::string_view text) {
    T result{};
    // Go takes a plus as well.
    const char* start        = text.data () + (text.starts_with ('+') ? 1 : 0);
    const char* end          = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (start, end, result);
    return error == std::errc () && stop == end ? std::optional (result) : std::nullopt;
}

} // namespace

void HttpOptions::read (Name name, bool& target) {
    const std::string text = _query.get (name.http);
    const auto isOneOf = [&text] (std::initializer_list<const char*> values) {
        return std::ranges::any_of (
        values, [&text] (const char* value) { return text == value; });
    };
    if (isOneOf ({ "1", "t", "T", "TRUE", "true", "True" })) {
        target = true;
    } else if (isOneOf ({ "0", "f", "F", "FALSE", "false", "False" })) {
        target = false;
    } else if (!text.empty ()) {
        throw PageError (
        fmt::format ("Error decoding boolean for '{}': strconv.ParseBool: "
                     "parsing \"{}\": invalid syntax",
        name.http, text));
    }
}

void HttpOptions::read (Name name, int64_t& target) {
    const std::string text = _query.get (name.http);
    if (text.empty ()) {
        return;
    }
    const auto value = parseWhole<int64_t> (text);
    if (!value) {
        throw PageError (
        fmt::format ("Error decoding int for '{}': strconv.Atoi: parsing "
                     "\"{}\": invalid syntax",
        name.http, text));
    }
    target = *value;
}

void HttpOptions::read (Name name, uint64_t& target) {
    const std::string text = _query.get (name.http);
    if (text.empty ()) {
        return;
    }
    const auto value = parseWhole<uint64_t> (text);
    if (!value) {
        throw PageError (
        fmt::format ("Error decoding uint64 for '{}': strconv.ParseUint: "
                     "parsing \"{}\": invalid syntax",
        name.http, text));
    }
    target = *value;
}

void HttpOptions::read (Name name, std::string& target) {
    if (const std::string text = _query.get (name.http); !text.empty ()) {
        target = text;
    }
}

void HttpOptions::readSubscriptions (bool& wanted, bool& details) {
    if (_query.get ("subs") == "detail") {
        wanted = details = true;
    } else {
        read ({ "subs", nullptr }, wanted);
    }
}

void HttpOptions::readState (State& target) {
    const std::string text = lowerCaseHttp (_query.get ("state"));
    if (text == "closed") {
        target = State::Closed;
    } else if (text == "any" || text == "all") {
        target = State::All;
    } else if (!text.empty () && text != "open") {
        throw PageError ("Error decoding state for " + _query.get ("state"));
    }
}

void RequestOptions::readState (State& target) {
    int64_t number = 0;
    _fields.read ("state", number);
    // Others show nothing in nats-server, which looks as if there was nobody.
    if (number < 0 || number > 2) {
        throw PageError ("Error decoding state for " + std::to_string (number));
    }
    target = static_cast<State> (number);
}

MonitorPages::MonitorPages (TransportTcp& transport,
Accounts& accounts,
JetStream* jetStream,
const MonitoringSettings& settings)
: _transport (transport), _accounts (accounts), _jetStream (jetStream),
  _settings (settings) {
}

json MonitorPages::start () const {
    return { { "server_id", _transport.plainEntrance ().info.id },
        { "now", formatTime (currentTime ()) } };
}

bool MonitorPages::has (std::string_view name) {
    static constexpr std::string_view NAMES[]{ "VARZ", "SUBSZ", "CONNZ",
        "ROUTEZ", "GATEWAYZ", "LEAFZ", "ACCOUNTZ", "STATZ", "JSZ", "HEALTHZ" };
    return std::ranges::find (NAMES, name) != std::end (NAMES);
}

bool MonitorPages::answer (std::string_view name, PageOptions& options, Done done) {
    if (name == "VARZ") {
        answerServer (std::move (done));
    } else if (name == "CONNZ") {
        answerConnections (options, "", std::move (done));
    } else if (name == "SUBSZ") {
        answerSubscriptions (options, "", std::move (done));
    } else if (name == "ACCOUNTZ") {
        answerAccounts (options, std::move (done));
    } else if (name == "STATZ") {
        std::vector<std::string> names;
        bool withUnused = false;
        options.readAccounts (names);
        options.read ({ "unused", "include_unused" }, withUnused);
        done ({ 200, describeTraffic (names, withUnused) });
    } else if (name == "JSZ") {
        answerJetStream (options, "", std::move (done));
    } else if (name == "HEALTHZ") {
        answerHealth (options, std::move (done));
    } else if (name == "ROUTEZ") {
        json page           = start ();
        page["server_name"] = _transport.name ();
        page["num_routes"]  = 0;
        page["routes"]      = json::array ();
        done ({ 200, std::move (page) });
    } else if (name == "GATEWAYZ") {
        json page                 = start ();
        page["outbound_gateways"] = json::object ();
        page["inbound_gateways"]  = json::object ();
        done ({ 200, std::move (page) });
    } else if (name == "LEAFZ") {
        json page         = start ();
        page["leafnodes"] = 0;
        page["leafs"]     = json::array ();
        done ({ 200, std::move (page) });
    } else {
        return false;
    }
    return true;
}

void MonitorPages::addClosed (ConnectionInfo info) {
    const auto sizeOf = [] (const ConnectionInfo& connection) {
        size_t size = 0;
        for (const auto& subscription : connection.subscriptions) {
            size += sizeof (subscription) + subscription.subject.size () +
            subscription.queue.size () + subscription.id.size ();
        }
        return size;
    };
    _closedBytes += sizeOf (info);
    _closed.push_back (std::move (info));
    while (_closed.size () > _settings.maxClosed || _closedBytes > MAX_CLOSED_BYTES) {
        _closedBytes -= sizeOf (_closed.front ());
        _closed.pop_front ();
    }
}

double MonitorPages::cpuPercent () {
    rusage usage{};
    getrusage (RUSAGE_SELF, &usage);
    const auto toSeconds = [] (const timeval& time) {
        return static_cast<double> (time.tv_sec) + static_cast<double> (time.tv_usec) / 1e6;
    };
    const double used = toSeconds (usage.ru_utime) + toSeconds (usage.ru_stime);
    const auto now    = std::chrono::steady_clock::now ();
    const double passed = std::chrono::duration<double> (now - _cpu.time).count ();
    // A shorter time says nothing.
    if (passed >= 1) {
        _cpu = { now, used, std::round ((used - _cpu.used) / passed * 1000) / 10 };
    }
    return _cpu.percent;
}

namespace {

int64_t usedMemory () {
    std::ifstream file ("/proc/self/statm");
    int64_t size     = 0;
    int64_t resident = 0;
    file >> size >> resident;
    return resident * sysconf (_SC_PAGE_SIZE);
}

} // namespace

MonitorPages::Totals MonitorPages::totals () const {
    Totals result;
    _accounts.visit ([&result] (Account& account) {
        result.traffic += account.traffic ();
        result.subscriptions += countSubscriptions (account);
    });
    for (const auto& worker : _transport.connectionWorkers ()) {
        result.slow += worker->slowConsumers;
        result.stale += worker->staleConnections;
        result.stalls += worker->stalls;
    }
    return result;
}

void MonitorPages::describeJetStream (JetStream::Query query,
std::function<void (json)> done) {
    _jetStream->describe (std::move (query), [this, done = std::move (done)] (json result) {
        asio::post (_transport.systemWorker ().ioContext,
        [done, result = std::move (result)] () mutable {
            done (std::move (result));
        });
    });
}

void MonitorPages::answerServer (Done done) {
    const auto& [limits, settings, tls, unused, info] = _transport.plainEntrance ();
    const Timestamp now  = currentTime ();
    const Totals all     = totals ();
    const auto& traffic  = all.traffic;
    const auto toSeconds = [] (std::chrono::milliseconds time) {
        return static_cast<double> (time.count ()) / 1000;
    };
    const auto toNanoseconds = [] (std::chrono::milliseconds time) {
        return std::chrono::nanoseconds (time).count ();
    };
    const size_t cores = std::thread::hardware_concurrency ();
    json page{
        { "server_id", info.id },
        { "server_name", info.name },
        { "version", info.version },
        { "proto", info.proto },
        { "go", "none, built with C++" },
        { "host", info.host },
        { "port", info.port },
        { "max_connections", limits.maxConnections },
        { "ping_interval", toNanoseconds (limits.pingInterval) },
        { "ping_max", limits.maxUnansweredPings },
        { "http_host", _settings.http ? _settings.http->address : info.host },
        { "http_port", _settings.http && !_settings.http->tls ? _httpPort : 0 },
        { "https_port", _settings.http && _settings.http->tls ? _httpPort : 0 },
        { "http_base_path", _settings.http ? _settings.http->basePath : "" },
        { "auth_timeout", toSeconds (limits.loginTimeout) },
        { "max_control_line", limits.parser.maxControlLine },
        { "max_payload", limits.parser.maxPayload },
        { "max_pending", limits.maxPending },
        { "cluster", json::object () },
        { "gateway", json::object () },
        { "leaf", json::object () },
        { "mqtt", json::object () },
        { "websocket", json::object () },
        { "jetstream", json::object () },
        { "start", formatTime (_start) },
        { "now", formatTime (now) },
        { "uptime", formatUptime (now - _start) },
        { "mem", usedMemory () },
        { "cores", cores },
        { "gomaxprocs", _transport.connectionWorkers ().size () },
        { "cpu", cpuPercent () },
        { "connections", _transport.connectionCount () },
        { "total_connections", _transport.totalConnections () },
        { "routes", 0 },
        { "remotes", 0 },
        { "leafnodes", 0 },
        { "in_msgs", traffic.received.messages },
        { "in_bytes", traffic.received.bytes },
        { "in_client_msgs", traffic.received.messages },
        { "in_client_bytes", traffic.received.bytes },
        { "out_msgs", traffic.sent.messages },
        { "out_bytes", traffic.sent.bytes },
        { "out_client_msgs", traffic.sent.messages },
        { "out_client_bytes", traffic.sent.bytes },
        { "slow_consumers", all.slow },
        { "stale_connections", all.stale },
        { "stalled_clients", all.stalls },
        { "slow_consumer_stats", onlyClients (all.slow) },
        { "stale_connection_stats", onlyClients (all.stale) },
        { "subscriptions", all.subscriptions },
        { "http_req_stats", _requests },
        { "config_load_time", formatTime (_start) },
        { "system_account", _accounts.system ().name () },
    };
    if (info.authRequired || settings.credentials.required ()) {
        page["auth_required"] = true;
    }
    if (limits.maxSubscriptions > 0) {
        page["max_subscriptions"] = limits.maxSubscriptions;
    }
    if (tls) {
        page["tls_required"] = info.tlsRequired;
        page["tls_verify"]   = info.tlsVerify;
        page["tls_timeout"]  = toSeconds (tls->settings ().timeout);
    }
    if (const auto* entrance = _transport.webSocketEntrance ()) {
        const auto& webSocket = *entrance->webSocket;
        json& part            = page["websocket"];
        part = { { "host", webSocket.address }, { "port", entrance->info.port },
            { "handshake_timeout", toNanoseconds (webSocket.handshakeTimeout) },
            { "no_tls", !webSocket.tls }, { "same_origin", webSocket.sameOrigin } };
        if (!entrance->settings.credentials.defaultUser.empty ()) {
            part["no_auth_user"] = entrance->settings.credentials.defaultUser;
        }
        for (const auto& origin : webSocket.allowedOrigins) {
            part["allowed_origins"].push_back (
            fmt::format ("{}://{}:{}", origin.scheme, origin.host, origin.port));
        }
    }
    if (!_jetStream) {
        done ({ 200, std::move (page) });
        return;
    }
    describeJetStream (
    {}, [done = std::move (done), page = std::move (page)] (json found) mutable {
        json& part     = page["jetstream"];
        part["config"] = found["config"];
        part["limits"] = found["limits"];
        for (const char* name : { "memory", "storage", "reserved_memory",
             "reserved_storage", "accounts", "ha_assets", "api" }) {
            part["stats"][name] = found[name];
        }
        done ({ 200, std::move (page) });
    });
}

void MonitorPages::describeLoad (std::function<void (json)> done) {
    const Totals all      = totals ();
    size_t activeAccounts = 0;
    _accounts.visit ([&activeAccounts] (const Account& account) {
        activeAccounts += account.connectionCount () > 0 ? 1 : 0;
    });
    json result{
        { "start", formatTime (_start) },
        { "mem", usedMemory () },
        { "cores", std::thread::hardware_concurrency () },
        { "cpu", cpuPercent () },
        { "connections", _transport.connectionCount () },
        { "total_connections", _transport.totalConnections () },
        { "active_accounts", activeAccounts },
        { "subscriptions", all.subscriptions },
        { "sent", toJson (all.traffic.sent) },
        { "sent_to_clients", toJson (all.traffic.sent) },
        { "received", toJson (all.traffic.received) },
        { "received_from_clients", toJson (all.traffic.received) },
        { "slow_consumers", all.slow },
        { "active_servers", 1 },
        { "gomaxprocs", _transport.connectionWorkers ().size () },
    };
    if (all.slow > 0) {
        result["slow_consumer_stats"] = onlyClients (all.slow);
    }
    if (all.stale > 0) {
        result["stale_connections"]      = all.stale;
        result["stale_connection_stats"] = onlyClients (all.stale);
    }
    if (all.stalls > 0) {
        result["stalled_clients"] = all.stalls;
    }
    if (!_jetStream) {
        done (std::move (result));
        return;
    }
    describeJetStream ({},
    [done = std::move (done), result = std::move (result)] (json found) mutable {
        json& part     = result["jetstream"];
        part["config"] = found["config"];
        part["limits"] = found["limits"];
        for (const char* name : { "memory", "storage", "reserved_memory",
             "reserved_storage", "accounts", "ha_assets", "api" }) {
            part["stats"][name] = found[name];
        }
        done (std::move (result));
    });
}

void MonitorPages::answerConnections (PageOptions& options, const std::string& account, Done done) {
    ConnectionQuery query;
    options.read ({ "sort", "sort" }, query.sort);
    options.read ({ "auth", "auth" }, query.withUser);
    options.readSubscriptions (query.subscriptions, query.details);
    query.section.read (options);
    options.read ({ "cid", "cid" }, query.id);
    options.readState (query.state);
    options.read ({ "user", "user" }, query.user);
    options.read ({ "acc", "acc" }, query.account);
    options.read ({ "filter_subject", "filter_subject" }, query.filter);
    if (!account.empty ()) {
        query.account = account;
    }

    using State = PageOptions::State;
    // The command line tool of NATS sends it empty.
    if (query.sort.empty ()) {
        query.sort = ConnectionQuery{}.sort;
    }
    if (!findOrder (query.sort)) {
        throw PageError ("invalid sorting option: " + query.sort);
    }
    if ((query.sort == "stop" || query.sort == "reason") && query.state != State::Closed) {
        throw PageError (
        fmt::format ("sort by {} only valid on closed connections", query.sort));
    }
    if (query.filter == ">") {
        query.filter.clear ();
    }
    if (!query.filter.empty () && query.account.empty ()) {
        throw PageError ("filter by subject only valid with account filtering");
    }
    if (query.id > 0) {
        query.section.limit = 1;
    }

    json page               = start ();
    page["offset"]          = query.section.offset;
    page["limit"]           = query.section.limit;
    page["total"]           = 0;
    page["num_connections"] = 0;
    if (!query.account.empty () && !_accounts.find (query.account)) {
        page["server_id"]   = "";
        page["connections"] = nullptr;
        done ({ 200, std::move (page) });
        return;
    }

    auto finish = [this, query, page = std::move (page), done = std::move (done)] (
                  const std::vector<ConnectionInfo>& open) mutable {
        const Timestamp now = currentTime ();
        const auto isWanted = [&query] (const ConnectionInfo& info) {
            return (query.account.empty () || info.account == query.account) &&
            (query.user.empty () || info.user == query.user) &&
            (query.id == 0 || info.id == query.id);
        };
        std::vector<const ConnectionInfo*> found;
        for (const auto& info : open) {
            if (isWanted (info) &&
            (query.filter.empty () ||
            std::ranges::any_of (info.subscriptions, [&query] (const auto& subscription) {
                return intersect (subscription.subject, query.filter).has_value ();
            }))) {
                found.push_back (&info);
            }
        }
        if (query.state != State::Open) {
            for (const auto& info : _closed) {
                if (isWanted (info)) {
                    found.push_back (&info);
                }
            }
        }
        page["total"] = found.size ();
        sortConnections (found, query.sort, now);
        query.section.apply (found);
        page["num_connections"] = found.size ();
        page["connections"]     = json::array ();
        for (const auto* info : found) {
            page["connections"].push_back (describeConnection (*info, query, now));
        }
        done ({ 200, std::move (page) });
    };
    if (query.state == State::Closed) {
        finish ({});
        return;
    }
    const bool needsAll = query.subscriptions || query.details || !query.filter.empty ();
    _transport.describeConnections (needsAll ? SIZE_MAX : 0,
    [finish] (const std::vector<ConnectionInfo>& open) mutable { finish (open); });
}

void MonitorPages::answerSubscriptions (PageOptions& options,
const std::string& account,
Done done) const {
    Section section;
    bool isListed = false;
    std::string name;
    std::string test;
    section.read (options);
    options.read ({ "subs", "subscriptions" }, isListed);
    options.read ({ "acc", "account" }, name);
    options.read ({ "test", "test" }, test);
    if (!account.empty ()) {
        name     = account;
        isListed = true;
    }
    if (!test.empty () && !isPublishSubject (test)) {
        throw PageError (
        "invalid test subject, must be valid publish subject: " + test);
    }

    struct Entry {
        std::string account;
        uint64_t client;
        SubscriptionInfo subscription;
    };
    std::vector<Entry> found;
    size_t total = 0;
    Traffic traffic;
    SubscriberManager::Changes changes;
    _accounts.visit ([&] (Account& entry) {
        if (!name.empty () && entry.name () != name) {
            return;
        }
        traffic += entry.traffic ();
        const auto [added, removed] = entry.subscribers ().changes ();
        changes.added += added;
        changes.removed += removed;
        if (!isListed && test.empty ()) {
            return;
        }
        entry.subscribers ().visit ([&] (const Subscriber& subscriber) {
            if (!test.empty () && !matchesPattern (test, subscriber.subject)) {
                return;
            }
            total++;
            if (isListed) {
                found.push_back ({ entry.name (), subscriber.output->clientId,
                { subscriber.subject, subscriber.queue, subscriber.id,
                subscriber.delivered, subscriber.maxMessages } });
            }
        });
    });
    json page = start ();
    page.update (describeRouting (traffic, changes.added, changes.removed));
    page["total"] = isListed || !test.empty () ? total : changes.added - changes.removed;
    page["offset"] = section.offset;
    page["limit"]  = section.limit;
    if (isListed) {
        std::ranges::sort (found, {}, [] (const Entry& entry) {
            return std::tie (entry.client, entry.subscription.id,
            entry.subscription.subject, entry.account);
        });
        section.apply (found);
        page["subscriptions_list"] = json::array ();
        for (const auto& entry : found) {
            json item           = toJson (entry.subscription, entry.client);
            item["account"]     = entry.account;
            item["account_tag"] = entry.account;
            page["subscriptions_list"].push_back (std::move (item));
        }
    }
    done ({ 200, std::move (page) });
}

json MonitorPages::describeTraffic (Account& account) const {
    const Traffic traffic = account.traffic ();
    const size_t count    = account.connectionCount ();
    return { { "acc", account.name () }, { "name", account.name () },
        { "conns", count }, { "leafnodes", 0 }, { "total_conns", count },
        { "num_subscriptions", countSubscriptions (account) },
        { "sent", toFullJson (traffic.sent) },
        { "received", toFullJson (traffic.received) },
        { "slow_consumers", account.slowConsumers.load () } };
}

json MonitorPages::describeTraffic (const std::vector<std::string>& names,
bool withUnused) const {
    json page             = start ();
    page["account_statz"] = json::array ();
    _accounts.visit ([&] (Account& account) {
        if ((names.empty () || std::ranges::contains (names, account.name ())) &&
        (withUnused || account.connectionCount () > 0)) {
            page["account_statz"].push_back (describeTraffic (account));
        }
    });
    return page;
}

json MonitorPages::describeAccount (const std::string& name) const {
    Account* account = _accounts.find (name);
    if (!account) {
        throw PageError ("Account " + name + " does not exist");
    }
    const auto changes = account->subscribers ().changes ();
    json result{
        { "account_name", name },
        { "update_time", formatTime (_start) },
        { "expired", false },
        { "complete", true },
        { "jetstream_enabled",
        _jetStream &&
        (account->jetStream () || (_accounts.hasOnlyGlobal () && name == Accounts::GLOBAL)) },
        { "leafnode_connections", 0 },
        { "client_connections", account->connectionCount () },
        { "subscriptions", changes.added - changes.removed },
        { "name_tag", name },
        { "sublist_stats",
        describeRouting (account->traffic (), changes.added, changes.removed) },
    };
    if (account == &_accounts.system ()) {
        result["is_system"] = true;
    }
    for (const auto& mapping : account->mappings ()) {
        json& destinations = result["mappings"][mapping.source ()];
        for (const auto& [subject, weight] : mapping.destinations ()) {
            destinations.push_back ({ { "subject", subject }, { "weight", weight } });
        }
    }
    for (const auto& entry : account->exports ()) {
        json item{ { "subject", entry.subject },
            { "type", entry.isService ? "service" : "stream" } };
        if (entry.isService) {
            item["response_type"] = entry.service.manyAnswers ? "Streamed" : "Singleton";
        }
        if (entry.accounts) {
            item["approved_accounts"] = *entry.accounts;
        }
        result["exports"].push_back (std::move (item));
    }
    for (const auto& entry : account->imports ()) {
        const std::string& local =
        entry.localSubject.empty () ? entry.subject : entry.localSubject;
        json item{ { "subject", entry.subject }, { "account", entry.account },
            { "local_subject", local }, { "type", entry.isService ? "service" : "stream" },
            { "invalid", false }, { "share", entry.share }, { "tracking", false } };
        if (entry.isService) {
            item["to"] = local;
        }
        result["imports"].push_back (std::move (item));
    }
    return result;
}

void MonitorPages::answerAccounts (PageOptions& options, Done done) const {
    std::string name;
    options.read ({ "acc", "account" }, name);
    json page              = start ();
    page["system_account"] = _accounts.system ().name ();
    if (name.empty ()) {
        page["accounts"] = json::array ();
        _accounts.visit ([&page] (const Account& account) {
            page["accounts"].push_back (account.name ());
        });
    } else {
        page["account_detail"] = describeAccount (name);
    }
    done ({ 200, std::move (page) });
}

void MonitorPages::answerJetStream (PageOptions& options, const std::string& account, Done done) {
    JetStream::Query query;
    int64_t offset = 0;
    int64_t limit  = 0;
    options.read ({ "acc", "account" }, query.account);
    options.read ({ "accounts", "accounts" }, query.accounts);
    options.read ({ "streams", "streams" }, query.streams);
    options.read ({ "consumers", "consumer" }, query.consumers);
    options.read ({ "direct-consumers", "direct_consumer" }, query.directConsumers);
    options.read ({ "config", "config" }, query.config);
    options.read ({ "offset", "offset" }, offset);
    options.read ({ "limit", "limit" }, limit);
    query.offset  = static_cast<size_t> (std::max<int64_t> (0, offset));
    query.limit   = limit == 0 ? DEFAULT_LIMIT :
      limit < 0                ? SIZE_MAX :
                                 static_cast<size_t> (limit);
    query.streams = query.streams || query.consumers;
    if (!account.empty ()) {
        query.account = account;
        if (!_jetStream) {
            throw PageError ("jetstream not enabled");
        }
        if (!_accounts.find (account)) {
            throw PageError (fmt::format ("account \"{}\" not found", account));
        }
    }
    query.accounts = query.accounts || (query.streams && query.account.empty ());

    if (!_jetStream) {
        json page = start ();
        for (const char* name :
        { "memory", "storage", "reserved_memory", "reserved_storage", "accounts",
        "ha_assets", "streams", "consumers", "messages", "bytes", "total" }) {
            page[name] = 0;
        }
        page["api"]      = { { "level", 0 }, { "total", 0 }, { "errors", 0 } };
        page["config"]   = { { "max_memory", 0 }, { "max_storage", 0 } };
        page["disabled"] = true;
        done ({ 200, std::move (page) });
        return;
    }
    describeJetStream (std::move (query),
    [this, onlyDetails = !account.empty (), done = std::move (done)] (json found) {
        if (!onlyDetails) {
            found.update (start ());
            done ({ 200, std::move (found) });
        } else if (found.contains ("account_details")) {
            done ({ 200, std::move (found["account_details"][0]) });
        } else {
            done ({ 500, nullptr });
        }
    });
}

void MonitorPages::answerHealth (PageOptions& options, Done done) {
    JetStream::HealthQuery query;
    bool onlyEnabled = false;
    bool onlyServer  = false;
    bool withDetails = false;
    options.read ({ "account", "account" }, query.account);
    options.read ({ "stream", "stream" }, query.stream);
    options.read ({ "consumer", "consumer" }, query.consumer);
    options.read ({ "details", "details" }, withDetails);
    for (const char* name : { "js-enabled", "js-enabled-only" }) {
        bool isSet = false;
        options.read ({ name, name }, isSet);
        onlyEnabled |= isSet;
    }
    options.read ({ "js-server-only", "js-server-only" }, onlyServer);

    const auto finish = [withDetails, done = std::move (done)] (
                        const std::vector<JetStream::Problem>& problems) {
        Page page;
        page.content["status"] = "ok";
        if (!problems.empty ()) {
            page.status = problems.front ().status;
        }
        for (const auto& problem : problems) {
            if (!withDetails) {
                page.content["status"] = problem.status == 400 ? "error" : "unavailable";
                page.content["error"] = problem.text;
                break;
            }
            page.content["status"] = "error";
            json item{ { "type", problem.type }, { "error", problem.text } };
            for (const auto& [name, value] : { std::pair{ "account", &problem.account },
                 std::pair{ "stream", &problem.stream },
                 std::pair{ "consumer", &problem.consumer } }) {
                if (!value->empty ()) {
                    item[name] = *value;
                }
            }
            page.content["errors"].push_back (std::move (item));
        }
        done (std::move (page));
    };
    const auto refuse = [&finish] (const char* missing, const char* what) {
        finish ({ { 400, "BAD_REQUEST", "", "", "",
        fmt::format ("\"{}\" must not be empty when checking {} health", missing, what) } });
    };
    if (query.account.empty () && !query.stream.empty ()) {
        refuse ("account", "stream");
    } else if (query.stream.empty () && !query.consumer.empty ()) {
        refuse ("stream", "consumer");
    } else if (!_jetStream || onlyServer || onlyEnabled) {
        finish ({});
    } else {
        _jetStream->findProblems (std::move (query),
        [this, finish] (std::vector<JetStream::Problem> problems) {
            asio::post (_transport.systemWorker ().ioContext,
            [finish, problems = std::move (problems)] { finish (problems); });
        });
    }
}

} // namespace stanxx
