// The system account and the pages with numbers, with a whole server.

#include "http_client.h"
#include "jetstream_client.h"
#include "options.h"
#include "s2.h"
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <thread>

using namespace stanxx;
using namespace std::chrono_literals;

namespace {

Options readConfig (const std::string& text) {
    const TemporaryDirectory directory;
    std::filesystem::create_directories (directory.path);
    const std::string name =
    (std::filesystem::path (directory.path) / "test.conf").string ();
    std::ofstream (name) << text;
    const std::vector<const char*> arguments{ "-c", name.c_str () };
    return parseOptions (
    arguments, [] (const char*) -> const char* { return nullptr; });
}

const std::string ACCOUNTS = R"(
http: 1
max_payload: 1000
accounts {
  A {
    jetstream: enabled
    users: [
      { user: a, password: p, permissions: { publish: { allow: ">", deny: x }, subscribe: [">"], allow_responses: true } }
      { user: a2, password: p }
    ]
    exports: [ { service: "svc.*" }, { stream: "st.>", accounts: [B] } ]
    mappings: { m1: m2 }
  }
  B {
    limits: { max_conn: 2 }
    users: [ { user: b, password: p } ]
    imports: [
      { service: { account: A, subject: "svc.x" }, to: "q" }
      { stream: { account: A, subject: "st.a" }, prefix: "p" }
    ]
  }
  $SYS { users: [ { user: sys, password: p } ] }
}
jetstream: {}
)";

class MonitoredServer : public RunningServer {
    public:
    explicit MonitoredServer (const std::string& config = ACCOUNTS,
    const std::function<void (Options&)>& change        = {})
    : MonitoredServer (prepare (config, change)) {
    }

    std::string id () {
        return TestSocket (port).info.substr (5).empty () ?
        "" :
        json::parse (TestSocket (port).info.substr (5))["server_id"].get<std::string> ();
    }
    HttpAnswer get (const std::string& path) {
        return HttpClient (server.httpPort ()).get (path);
    }

    private:
    explicit MonitoredServer (Options options)
    : RunningServer (options.limits,
      2,
      std::move (options.credentials),
      "me",
      options.tls,
      std::move (options.accounts),
      std::move (options.jetStream),
      std::move (options.webSocket),
      std::move (options.monitoring)) {
    }
    static Options prepare (const std::string& config,
    const std::function<void (Options&)>& change) {
        Options options = readConfig (config);
        if (options.jetStream) {
            options.jetStream->directory.clear ();
        }
        if (options.monitoring.http) {
            options.monitoring.http->address = "127.0.0.1";
            options.monitoring.http->port    = 0;
        }
        if (change) {
            change (options);
        }
        return options;
    }
};

std::string optionsOf (const std::string& user, const std::string& more = "") {
    return R"({"verbose":false,"headers":true,"no_responders":true,"lang":"test","version":"1","user":")" +
    user + R"(","pass":"p")" + more + "}";
}

class Member : public JetStreamClient {
    public:
    Member (const RunningServer& server, const std::string& user, const std::string& more = "")
    : JetStreamClient (server.port, optionsOf (user, more)) {
    }
    // The next message whose subject contains this.
    Reply waitFor (const std::string& subject) {
        for (int i = 0; i < 100; i++) {
            Reply reply = read ();
            if (reply.subject.empty () || reply.subject.contains (subject)) {
                return reply;
            }
        }
        ADD_FAILURE () << "too many messages";
        return {};
    }
    bool nobodyAnswers (const std::string& subject) {
        return request (subject).headers.starts_with ("NATS/1.0 503");
    }
    // Sends something that gets no answer, and then a request with one.
    bool isIgnored (const std::string& subject, const std::string& data) {
        publish (subject, data);
        return request ("$SYS.REQ.SERVER.PING.IDZ").body ().contains ("name");
    }
};

// The numbers of closed connections arrive a moment later.
json waitForClosed (MonitoredServer& server, size_t count, const std::string& more = "") {
    json page;
    for (int i = 0; i < 500; i++) {
        page = server.get ("/connz?state=closed" + more).json ();
        if (page["total"] == count) {
            break;
        }
        std::this_thread::sleep_for (10ms);
    }
    EXPECT_EQ (page["total"], count);
    return page["connections"];
}

} // namespace

TEST (System, TellsAboutConnections) {
    MonitoredServer server;
    Member sys (server, "sys");
    sys.socket.send ("SUB $SYS.ACCOUNT.> 5\r\nSUB $SYS.SERVER.> 6\r\n");
    sys.socket.sync ();
    {
        Member a (server, "a", R"(,"name":"nm")");
        const Reply first = sys.waitFor ("ACCOUNT.A.CONNS");
        EXPECT_EQ (first.subject, "$SYS.SERVER.ACCOUNT.A.CONNS");
        EXPECT_EQ (first.body ()["type"], "io.nats.server.advisory.v1.account_connections");
        EXPECT_EQ (first.body ()["acc"], "A");
        EXPECT_EQ (first.body ()["conns"], 1);
        EXPECT_EQ (sys.read ().subject, "$SYS.ACCOUNT.A.SERVER.CONNS");
        const Reply connect = sys.read ();
        EXPECT_EQ (connect.subject, "$SYS.ACCOUNT.A.CONNECT");
        const json event = connect.body ();
        EXPECT_EQ (event["type"], "io.nats.server.advisory.v1.client_connect");
        EXPECT_EQ (event["server"]["name"], "me");
        EXPECT_EQ (event["client"]["user"], "a");
        EXPECT_EQ (event["client"]["name"], "nm");
        EXPECT_EQ (event["client"]["lang"], "test");
        EXPECT_FALSE (event["client"].contains ("stop"));
        a.socket.send ("PUB a 3\r\nabc\r\n");
        a.socket.sync ();
    }
    EXPECT_EQ (sys.waitFor ("ACCOUNT.A.CONNS").body ()["conns"], 0);
    const json event = sys.waitFor ("DISCONNECT").body ();
    EXPECT_EQ (event["reason"], "Client Closed");
    EXPECT_EQ (event["sent"], (json{ { "msgs", 1 }, { "bytes", 3 } }));
    EXPECT_TRUE (event["client"].contains ("stop"));
}

TEST (System, TellsAboutASecondLoginLikeTwoConnections) {
    MonitoredServer server;
    Member sys (server, "sys");
    Member a (server, "a");
    sys.socket.send ("SUB $SYS.ACCOUNT.> 5\r\n");
    sys.socket.sync ();
    a.socket.send ("CONNECT " + optionsOf ("a2") + "\r\nPING\r\n");
    std::vector<json> counts{ sys.waitFor ("A.SERVER.CONNS").body ()["conns"],
        sys.waitFor ("A.SERVER.CONNS").body ()["conns"] };
    EXPECT_EQ (counts, (std::vector<json>{ 0, 1 }));
    EXPECT_EQ (sys.waitFor ("A.CONNECT").body ()["client"]["user"], "a2");
}

TEST (System, TellsAboutRefusedClients) {
    MonitoredServer server;
    Member sys (server, "sys");
    sys.socket.send ("SUB $SYS.ACCOUNT.*.DISCONNECT 5\r\nSUB "
                     "$SYS.SERVER.*.CLIENT.AUTH.ERR 6\r\n");
    sys.socket.sync ();
    TestSocket (server.port, R"({"user":"eve","pass":"x"})").readToEnd ();
    const json error = sys.waitFor ("CLIENT.AUTH.ERR").body ();
    EXPECT_EQ (error["reason"], "Authentication Failure");
    EXPECT_EQ (error["client"]["user"], "eve");
    EXPECT_EQ (sys.read ().subject, "$SYS.ACCOUNT.$G.DISCONNECT");

    Member b (server, "b");
    Member b2 (server, "b");
    TestSocket third (server.port, optionsOf ("b"));
    EXPECT_TRUE (third.readToEnd ().contains (
    "maximum account active connections exceeded"));
    const Reply full = sys.waitFor ("DISCONNECT");
    EXPECT_EQ (full.subject, "$SYS.ACCOUNT.B.DISCONNECT");
    EXPECT_EQ (full.body ()["reason"], "Maximum Account Connections Exceeded");
}

TEST (System, SendsItsNumbersWithoutBeingAsked) {
    MonitoredServer server (ACCOUNTS, [] (Options& options) {
        options.monitoring.statsInterval   = 20ms;
        options.monitoring.accountInterval = 20ms;
    });
    Member sys (server, "sys");
    Member a (server, "a");
    sys.socket.send (
    "SUB $SYS.SERVER.*.STATSZ 5\r\nSUB $SYS.ACCOUNT.A.SERVER.CONNS 6\r\n");
    for (int i = 0; i < 2; i++) {
        const json load = sys.waitFor ("STATSZ").body ();
        EXPECT_EQ (load["statsz"]["connections"], 2);
        EXPECT_EQ (sys.waitFor ("A.SERVER.CONNS").body ()["conns"], 1);
    }
}

TEST (System, TellsThatTheServerStops) {
    MonitoredServer server (ACCOUNTS + "lame_duck_grace_period: 50ms\n");
    Member sys (server, "sys");
    Member a (server, "a");
    sys.socket.send (
    "SUB $SYS.SERVER.*.LAMEDUCK 5\r\nSUB $SYS.SERVER.*.SHUTDOWN 6\r\n");
    sys.socket.sync ();
    server.server.startLameDuckMode ();
    std::string all = sys.socket.readLine ();
    EXPECT_TRUE (all.contains (".LAMEDUCK ") || sys.socket.readLine ().contains (".LAMEDUCK "))
    << all;

    MonitoredServer other;
    Member watcher (other, "sys");
    watcher.socket.send ("SUB $SYS.SERVER.*.SHUTDOWN 6\r\n");
    watcher.socket.sync ();
    other.stop ();
    const Reply shutdown = watcher.read ();
    EXPECT_TRUE (shutdown.subject.ends_with (".SHUTDOWN"));
    EXPECT_EQ (shutdown.body ()["name"], "me");
}

TEST (System, AnswersEveryUserAboutItself) {
    MonitoredServer server;
    Member a (server, "a");
    Member a2 (server, "a2");
    Member b (server, "b");
    json data = a.request ("$SYS.REQ.USER.INFO").body ()["data"];
    EXPECT_EQ (data["user"], "a");
    EXPECT_EQ (data["account"], "A");
    EXPECT_EQ (data["permissions"]["publish"],
    (json{ { "allow", { ">" } }, { "deny", { "x" } } }));
    EXPECT_EQ (data["permissions"]["subscribe"], (json{ { "allow", { ">" } } }));
    EXPECT_EQ (data["permissions"]["responses"],
    (json{ { "max", 1 }, { "ttl", 120'000'000'000 } }));
    EXPECT_FALSE (a2.request ("$SYS.REQ.USER.INFO").body ()["data"].contains ("permissions"));

    data =
    b.request ("$SYS.REQ.SERVER.PING.CONNZ", R"({"auth":true,"acc":"A"})").body ()["data"];
    EXPECT_EQ (data["total"], 1);
    EXPECT_EQ (data["connections"][0]["account"], "B");
    EXPECT_EQ (a.request ("$SYS.REQ.ACCOUNT.PING.CONNZ").body ()["data"]["total"], 2);
    data =
    b.request ("$SYS.REQ.ACCOUNT.PING.STATZ", R"({"accounts":["A"]})").body ()["data"];
    ASSERT_EQ (data["account_statz"].size (), 1u);
    EXPECT_EQ (data["account_statz"][0]["acc"], "B");
    for (const char* subject : { "$SYS.REQ.SERVER.PING", "$SYS.REQ.SERVER.PING.VARZ",
         "$SYS.REQ.ACCOUNT.A.INFO", "$SYS.DEBUG.SUBSCRIBERS" }) {
        EXPECT_TRUE (b.nobodyAnswers (subject)) << subject;
    }
}

TEST (System, AnswersRequestsAboutTheServer) {
    MonitoredServer server;
    Member sys (server, "sys");
    Member a (server, "a");
    const std::string id = server.id ();
    for (const std::string& prefix :
    { std::string ("$SYS.REQ.SERVER.PING."), "$SYS.REQ.SERVER." + id + "." }) {
        EXPECT_EQ (sys.request (prefix + "IDZ").body (),
        (json{ { "name", "me" }, { "host", "127.0.0.1" }, { "id", id } }));
        const json load = sys.request (prefix + "STATSZ").body ();
        EXPECT_TRUE (load["statsz"]["jetstream"].contains ("stats"));
        EXPECT_EQ (load["server"]["flags"], 7);
        EXPECT_EQ (sys.request (prefix + "VARZ").body ()["data"]["server_id"], id);
        EXPECT_EQ (sys.request (prefix + "HEALTHZ").body ()["data"],
        (json{ { "status", "ok" }, { "status_code", 200 } }));
        for (const char* page :
        { "SUBSZ", "CONNZ", "ROUTEZ", "GATEWAYZ", "LEAFZ", "ACCOUNTZ", "JSZ" }) {
            EXPECT_TRUE (sys.request (prefix + page).body ()["data"].contains ("now"))
            << page;
        }
    }
    EXPECT_TRUE (sys.request ("$SYS.REQ.SERVER.PING").body ().contains ("statsz"));
    for (const char* subject :
    { "PING.NOPE", "PING.RAFTZ", "PING.KICK", "OTHER.VARZ", "PING.VARZ.X" }) {
        EXPECT_TRUE (sys.nobodyAnswers (std::string ("$SYS.REQ.SERVER.") + subject))
        << subject;
    }
    EXPECT_EQ (
    sys.request ("$SYS.REQ.SERVER." + id + ".RELOAD").body ()["error"]["code"], 500);
}

TEST (System, ChecksTheOptionsOfRequests) {
    MonitoredServer server;
    Member sys (server, "sys");
    const std::string subject = "$SYS.REQ.SERVER.PING.CONNZ";
    EXPECT_EQ (sys.request (subject, "{").body ()["error"]["code"], 400);
    EXPECT_EQ (sys.request (subject, R"({"limit":"x"})").body ()["error"]["code"], 400);
    EXPECT_EQ (sys.request (subject, "[1]").body ()["error"]["code"], 400);
    const json bad = sys.request (subject, R"({"sort":"x"})").body ();
    EXPECT_EQ (bad["error"]["description"], "invalid sorting option: x");
    EXPECT_EQ (sys.request (subject, R"({"sort":""})").body ()["data"]["total"], 1);
    EXPECT_TRUE (bad.contains ("data") && bad["data"].is_null ());
    EXPECT_EQ (sys.request (subject, R"({"state":9})").body ()["error"]["code"], 500);

    EXPECT_TRUE (
    sys.request (subject, R"({"server_name":"m","host":"127"})").body ().contains ("data"));
    for (const char* filter : { R"({"server_name":"zz"})",
         R"({"server_name":"m","exact_match":true})", R"({"host":"x"})",
         R"({"cluster":"c"})", R"({"tags":["t"]})", R"({"domain":"d"})" }) {
        EXPECT_TRUE (sys.isIgnored (subject, filter)) << filter;
    }
    // Nobody would get the answer.
    sys.socket.send ("PUB " + subject + " 0\r\n\r\n");
    EXPECT_TRUE (sys.isIgnored ("$SYS.REQ.ACCOUNT.NOPE.STATZ", ""));
}

TEST (System, AnswersRequestsAboutAccounts) {
    MonitoredServer server;
    Member sys (server, "sys");
    Member a (server, "a");
    Member b (server, "b");
    a.socket.send ("SUB svc.x q 7\r\n");
    a.socket.sync ();
    const auto ask = [&sys] (const std::string& subject, const std::string& data = "") {
        return sys.request ("$SYS.REQ.ACCOUNT." + subject, data).body ();
    };
    const json info = ask ("A.INFO")["data"];
    EXPECT_EQ (info["account_name"], "A");
    EXPECT_EQ (info["jetstream_enabled"], true);
    EXPECT_EQ (info["mappings"]["m1"][0], (json{ { "subject", "m2" }, { "weight", 100 } }));
    EXPECT_EQ (info["exports"].size (), 2u);
    EXPECT_EQ (info["exports"][1]["approved_accounts"], json::array ({ "B" }));
    const json imports = ask ("B.INFO")["data"]["imports"];
    ASSERT_EQ (imports.size (), 2u);
    EXPECT_EQ (imports[0]["account"], "A");
    EXPECT_EQ (ask ("$SYS.INFO")["data"]["is_system"], true);
    EXPECT_EQ (ask ("Q.INFO")["error"]["description"], "Account Q does not exist");

    EXPECT_EQ (ask ("A.CONNZ")["data"]["total"], 1);
    EXPECT_TRUE (ask ("Q.CONNZ")["data"]["connections"].is_null ());
    const json list =
    ask ("A.SUBSZ", R"({"limit":1000})")["data"]["subscriptions_list"];
    EXPECT_TRUE (std::ranges::any_of (list,
    [] (const json& entry) {
        return entry["subject"] == "svc.x" && entry["qgroup"] == "q";
    }))
    << list;
    EXPECT_EQ (ask ("A.STATZ")["data"]["account_statz"][0]["conns"], 1);
    EXPECT_EQ (ask ("PING.STATZ")["data"]["account_statz"].size (), 3u);
    EXPECT_EQ (
    ask ("PING.STATZ", R"({"accounts":["$G"]})")["data"]["account_statz"].size (), 0u);
    EXPECT_EQ (ask ("PING.STATZ", R"({"accounts":["$G"],"include_unused":true})")["data"]["account_statz"]
               .size (),
    1u);
    EXPECT_TRUE (ask ("A.LEAFZ")["data"].contains ("leafs"));
    EXPECT_EQ (ask ("A.CONNS")["conns"], 1);
    EXPECT_TRUE (sys.isIgnored ("$SYS.REQ.ACCOUNT.$G.CONNS", ""));
    EXPECT_EQ (ask ("A.JSZ")["data"]["name"], "A");
    EXPECT_EQ (ask ("Q.JSZ")["error"]["description"], "account \"Q\" not found");
    EXPECT_EQ (ask ("B.JSZ")["error"]["description"], "account \"B\" not jetstream enabled");
    EXPECT_EQ (sys.request ("$SYS.REQ.USER.A.INFO").body ()["data"],
    (json{ { "user", "" }, { "account", "" } }));
}

TEST (System, CountsSubscribers) {
    MonitoredServer server;
    Member sys (server, "sys");
    sys.socket.send ("SUB x.a 5\r\nSUB x.* q 6\r\nSUB x.> r 7\r\n");
    const auto count = [&sys] (const std::string& text) {
        return sys.request ("$SYS.DEBUG.SUBSCRIBERS", text).data;
    };
    EXPECT_EQ (count ("x.a"), "3");
    EXPECT_EQ (count ("x.b"), "2");
    EXPECT_EQ (count ("x.a q"), "1");
    EXPECT_EQ (count ("x.*"), "2");
    EXPECT_EQ (count ("x.>"), "3");
    EXPECT_EQ (count ("y"), "0");
    EXPECT_EQ (count (""), "0");
    EXPECT_EQ (count ("a..b"), "0");
}

TEST (System, EndsConnections) {
    MonitoredServer server;
    Member sys (server, "sys");
    Member a (server, "a", R"(,"protocol":1)");
    const std::string prefix = "$SYS.REQ.SERVER." + server.id () + ".";
    const json page =
    sys.request ("$SYS.REQ.ACCOUNT.A.CONNZ").body ()["data"]["connections"];
    const std::string body = json{ { "cid", page[0]["cid"] } }.dump ();

    EXPECT_FALSE (sys.request (prefix + "LDM", body).body ().contains ("error"));
    // The first one is for the PING.
    EXPECT_TRUE (a.socket.readLine ().starts_with ("INFO "));
    EXPECT_TRUE (a.socket.readLine ().contains (R"("ldm":true)"));
    EXPECT_FALSE (sys.request (prefix + "KICK", body).body ().contains ("error"));
    a.socket.readToEnd ();
    EXPECT_TRUE (a.socket.closedByServer ());
    EXPECT_EQ (waitForClosed (server, 1, "&acc=A")[0]["reason"], "Kicked");

    EXPECT_EQ (sys.request (prefix + "KICK", R"({"cid":999})").body ()["error"]["description"],
    "no such client or leafnode id");
    EXPECT_TRUE (sys.isIgnored (prefix + "KICK", "x"));

    // Also when nobody waits for an answer. This one is too old for an INFO.
    Member old (server, "a");
    const json next =
    sys.request ("$SYS.REQ.ACCOUNT.A.CONNZ").body ()["data"]["connections"][0]["cid"];
    const std::string other = json{ { "cid", next } }.dump ();
    EXPECT_TRUE (sys.request (prefix + "LDM", other).body ().contains ("error"));
    sys.socket.send ("PUB " + prefix + "KICK " +
    std::to_string (other.size ()) + "\r\n" + other + "\r\n");
    old.socket.readToEnd ();
    EXPECT_TRUE (old.socket.closedByServer ());
}

TEST (System, CompressesAnswers) {
    MonitoredServer server;
    Member sys (server, "sys");
    const Reply packed =
    sys.request ("$SYS.REQ.SERVER.PING.VARZ", "Accept-Encoding: snappy", "");
    EXPECT_EQ (packed.headers, "NATS/1.0\r\nContent-Encoding: snappy\r\n\r\n");
    EXPECT_EQ (packed.data.substr (4, 6), "sNaPpY");
    const Reply plain =
    sys.request ("$SYS.REQ.SERVER.PING.VARZ", "Accept-Encoding: gzip", "");
    EXPECT_EQ (plain.headers, "NATS/1.0\r\nContent-Encoding: identity\r\n\r\n");
    EXPECT_EQ (plain.body ()["data"]["server_name"], "me");
}

TEST (System, AnotherAccountCanBeIt) {
    MonitoredServer server (R"(
        accounts {
          S { users: [ { user: sys, password: p } ] }
          A { users: [ { user: a, password: p } ] }
        }
        system_account: S
    )");
    EXPECT_EQ (server.server.httpPort (), 0);
    Member sys (server, "sys");
    EXPECT_EQ (
    sys.request ("$SYS.REQ.SERVER.PING.ACCOUNTZ").body ()["data"]["system_account"], "S");
    EXPECT_EQ (sys.request ("$SYS.REQ.SERVER.PING.VARZ").body ()["data"]["http_port"], 0);
    EXPECT_EQ (sys.request ("$SYS.REQ.SERVER.PING.JSZ").body ()["data"]["disabled"], true);
    EXPECT_EQ (sys.request ("$SYS.REQ.ACCOUNT.A.JSZ").body ()["error"]["description"],
    "jetstream not enabled");
}

TEST (System, LeavesRequestsToAnotherAccountThatOffersThem) {
    MonitoredServer server (R"(
        accounts {
          A {
            users: [ { user: a, password: p } ]
            exports: [ { service: "info" } ]
          }
          B {
            users: [ { user: b, password: p } ]
            imports: [ { service: { account: A, subject: "info" }, to: "$SYS.REQ.USER.INFO" } ]
          }
          C {
            users: [ { user: c, password: p } ]
            imports: [ { service: { account: "$SYS", subject: "$SYS.REQ.USER.INFO" }, to: "who" } ]
          }
          $SYS { exports: [ { service: "$SYS.REQ.USER.INFO" } ] }
        }
    )");
    Member a (server, "a");
    Member b (server, "b");
    a.socket.send ("SUB info 9\r\n");
    a.socket.sync ();
    b.publish ("$SYS.REQ.USER.INFO", "");
    const Reply request = a.read ();
    EXPECT_EQ (request.subject, "info");
    a.socket.send ("PUB " + request.reply + " 4\r\nmine\r\n");
    EXPECT_EQ (b.read ().data, "mine");

    // And this one is asked through an import.
    Member c (server, "c");
    EXPECT_EQ (c.request ("who").body ()["data"]["account"], "C");
}

TEST (Pages, HaveTheRightForm) {
    MonitoredServer server;
    const auto page = server.get ("/varz");
    EXPECT_EQ (page.status, 200);
    EXPECT_TRUE (page.headers.contains ("Content-Type: application/json\r\n"));
    EXPECT_TRUE (page.headers.contains ("Access-Control-Allow-Origin: *\r\n"));
    EXPECT_TRUE (page.body.starts_with ("{\n  \""));
    EXPECT_EQ (server.get ("/healthz").body, R"({"status":"ok"})");
    EXPECT_EQ (server.get ("/nope").status, 404);
    EXPECT_TRUE (server.get ("/").body.contains (R"(href="/varz")"));
    for (const char* path : { "/subscriptionsz", "/routez", "/gatewayz",
         "/leafz", "/accountz", "/accstatz" }) {
        EXPECT_TRUE (server.get (path).json ().contains ("now")) << path;
    }
    EXPECT_EQ (server.get ("/varz").json ()["http_req_stats"]["/varz"], 2);
}

TEST (Pages, DescribeTheServer) {
    MonitoredServer server (ACCOUNTS +
    "max_subscriptions: 50\n"
    "websocket { port: 1, no_tls: true, allowed_origins: [\"http://a.com\"] }",
    [] (Options& options) {
        options.webSocket->address = "127.0.0.1";
        options.webSocket->port    = 0;
    });
    Member a (server, "a");
    Member a2 (server, "a2");
    a2.socket.send ("SUB x 2\r\nSUB x 3\r\n");
    a2.socket.sync ();
    a2.socket.send ("PUB x 5\r\nhello\r\n");
    a2.read ();
    a2.read ();
    a2.socket.sync ();
    const json page = server.get ("/varz").json ();
    EXPECT_EQ (page["connections"], 2);
    EXPECT_EQ (page["in_msgs"], 1);
    EXPECT_EQ (page["in_bytes"], 5);
    EXPECT_EQ (page["out_msgs"], 2);
    EXPECT_EQ (page["out_bytes"], 10);
    EXPECT_EQ (page["max_payload"], 1000);
    EXPECT_EQ (page["max_subscriptions"], 50);
    EXPECT_EQ (page["http_port"], server.server.httpPort ());
    EXPECT_EQ (page["auth_required"], true);
    EXPECT_EQ (page["websocket"]["port"], server.server.webSocketPort ());
    EXPECT_EQ (page["websocket"]["allowed_origins"][0], "http://a.com:80");
    EXPECT_TRUE (page["jetstream"]["stats"].contains ("memory"));
    EXPECT_GT (page["mem"], 0);
}

TEST (Pages, DescribeConnections) {
    MonitoredServer server;
    Member a (server, "a", R"(,"name":"first")");
    Member b (server, "b");
    a.socket.send ("SUB some.* q 4\r\nUNSUB 4 9\r\n");
    a.socket.sync ();
    json page = server.get ("/connz").json ();
    EXPECT_EQ (page["total"], 2);
    EXPECT_EQ (page["limit"], 1024);
    EXPECT_FALSE (page["connections"][0].contains ("authorized_user"));
    page = server.get ("/connz?subs=detail&auth=1&acc=A").json ();
    ASSERT_EQ (page["connections"].size (), 1u);
    const json& entry = page["connections"][0];
    EXPECT_EQ (entry["authorized_user"], "a");
    EXPECT_EQ (entry["name"], "first");
    ASSERT_EQ (entry["subscriptions_list_detail"].size (), 2u);
    EXPECT_TRUE (std::ranges::any_of (entry["subscriptions_list_detail"],
    [] (const json& item) {
        return item["subject"] == "some.*" && item["qgroup"] == "q" && item["max"] == 9;
    }))
    << entry;
    EXPECT_EQ (
    server.get ("/connz?subs=1").json ()["connections"][0]["subscriptions_list"].size (), 2u);

    EXPECT_EQ (server.get ("/connz?acc=A&filter_subject=some.x").json ()["total"], 1);
    EXPECT_EQ (server.get ("/connz?acc=A&filter_subject=none").json ()["total"], 0);
    EXPECT_EQ (server.get ("/connz?user=b&auth=1").json ()["total"], 1);
    const std::string id = entry["cid"].dump ();
    EXPECT_EQ (server.get ("/connz?cid=" + id).json ()["connections"][0]["cid"],
    entry["cid"]);
    EXPECT_EQ (server.get ("/connz?limit=1&offset=1").json ()["num_connections"], 1);
    EXPECT_EQ (server.get ("/connz?offset=5").json ()["num_connections"], 0);
    EXPECT_TRUE (server.get ("/connz?acc=Q").json ()["connections"].is_null ());
    for (const char* order : { "cid", "start", "subs", "pending", "msgs_to",
         "msgs_from", "bytes_to", "bytes_from", "last", "idle", "uptime", "rtt" }) {
        EXPECT_EQ (server.get (std::string ("/connz?sort=") + order).json ()["total"], 2)
        << order;
    }
}

TEST (Pages, RememberClosedConnections) {
    MonitoredServer server (
    ACCOUNTS, [] (Options& options) { options.monitoring.maxClosed = 2; });
    for (const char* user : { "a", "a2", "b" }) {
        Member client (server, user);
        client.socket.send ("SUB x 2\r\n");
        client.socket.sync ();
    }
    waitForClosed (server, 1, "&acc=B");
    const json closed = waitForClosed (server, 2, "&auth=1&subs=1");
    EXPECT_EQ (closed[0]["authorized_user"], "a2");
    EXPECT_EQ (closed[0]["reason"], "Client Closed");
    EXPECT_TRUE (closed[0].contains ("stop"));
    EXPECT_EQ (closed[0]["subscriptions_list"].size (), 2u);
    for (const char* order : { "stop", "reason" }) {
        EXPECT_EQ (
        server.get (std::string ("/connz?state=closed&sort=") + order).status, 200);
        EXPECT_EQ (server.get (std::string ("/connz?sort=") + order).status, 400);
    }
    Member a (server, "a");
    EXPECT_EQ (server.get ("/connz?state=any").json ()["total"], 3);
}

TEST (Pages, DescribeSubscriptions) {
    MonitoredServer server;
    Member a (server, "a");
    a.socket.send ("SUB a.* 4\r\nSUB b q 5\r\nSUB gone 6\r\nUNSUB 6\r\n");
    a.socket.sync ();
    json page = server.get ("/subsz").json ();
    EXPECT_GT (page["num_subscriptions"], 2);
    EXPECT_GE (page["num_removes"], 1);
    EXPECT_FALSE (page.contains ("subscriptions_list"));
    page = server.get ("/subsz?subs=1&test=a.b&acc=A").json ();
    ASSERT_EQ (page["subscriptions_list"].size (), 1u);
    EXPECT_EQ (page["subscriptions_list"][0]["subject"], "a.*");
    EXPECT_EQ (
    server.get ("/subsz?subs=1&limit=2").json ()["subscriptions_list"].size (), 2u);
    EXPECT_EQ (server.get ("/subsz?test=a.*").status, 400);
}

TEST (Pages, DescribeStreams) {
    MonitoredServer server;
    Member a (server, "a2");
    a.create ("ONE", { "one.>" });
    a.create ("TWO", { "two" });
    a.api ("CONSUMER.CREATE.ONE.co",
    { { "stream_name", "ONE" },
    { "config", { { "name", "co" }, { "durable_name", "co" } } } });
    a.request ("one.a", "hello");
    json page = server.get ("/jsz").json ();
    EXPECT_EQ (page["streams"], 2);
    EXPECT_EQ (page["consumers"], 1);
    EXPECT_EQ (page["messages"], 1);
    EXPECT_FALSE (page.contains ("account_details"));
    // These have no streams in them.
    EXPECT_EQ (server.get ("/jsz?acc=A").json ()["account_details"][0]["name"], "A");
    EXPECT_FALSE (server.get ("/jsz?acc=Q").json ().contains ("account_details"));
    page = server.get ("/jsz?accounts=1&limit=-1").json ();
    EXPECT_EQ (page["account_details"].size (), 1u);
    page                = server.get ("/jsz?consumers=1&config=1").json ();
    const json& streams = page["account_details"][0]["stream_detail"];
    ASSERT_EQ (streams.size (), 2u);
    const json& one = streams[streams[0]["name"] == "ONE" ? 0 : 1];
    EXPECT_EQ (one["config"]["subjects"], json::array ({ "one.>" }));
    EXPECT_EQ (one["consumer_detail"][0]["name"], "co");
    EXPECT_FALSE (server.get ("/jsz?consumers=1")
                  .json ()["account_details"][0]["stream_detail"][0]
                  .dump ()
                  .contains ("\"config\""));
    EXPECT_EQ (one["state"]["messages"], 1);
    EXPECT_FALSE (server.get ("/jsz?streams=1")
                  .json ()["account_details"][0]["stream_detail"][0]
                  .contains ("config"));
}

TEST (Pages, CheckTheHealth) {
    MonitoredServer server;
    Member a (server, "a2");
    a.create ("ONE", { "one" });
    EXPECT_EQ (server.get ("/healthz?account=A&stream=ONE").status, 200);
    auto answer = server.get ("/healthz?account=A&stream=NO");
    EXPECT_EQ (answer.status, 404);
    EXPECT_EQ (answer.json ()["status"], "unavailable");
    EXPECT_EQ (server.get ("/healthz?account=A&stream=ONE&consumer=NO").status, 404);
    EXPECT_EQ (server.get ("/healthz?account=Q").status, 404);
    answer = server.get ("/healthz?account=A&stream=NO&details=1");
    EXPECT_EQ (answer.json ()["status"], "error");
    EXPECT_EQ (answer.json ()["errors"][0]["stream"], "NO");
    EXPECT_EQ (server.get ("/healthz?stream=ONE").status, 400);
    EXPECT_EQ (server.get ("/healthz?account=A&consumer=c").status, 400);
    EXPECT_EQ (server.get ("/healthz?js-server-only=1").status, 200);
    EXPECT_EQ (server.get ("/healthz?js-enabled-only=true").status, 200);
}

TEST (Pages, ShowStreamsThatCanNotBeLoaded) {
    const TemporaryDirectory directory;
    const auto change = [&directory] (Options& options) {
        options.jetStream->directory  = directory.path;
        options.jetStream->syncAlways = true;
    };
    {
        MonitoredServer server (ACCOUNTS, change);
        Member a (server, "a2");
        const json created = a.create ("\u00fcber", { "one" }, { { "storage", "file" } });
        ASSERT_FALSE (created.contains ("error")) << created;
        EXPECT_EQ (server.get ("/jsz").json ()["config"]["sync_always"], true);
    }
    for (const auto& entry :
    std::filesystem::recursive_directory_iterator (directory.path)) {
        if (entry.path ().filename () == "stream.json") {
            std::ofstream (entry.path ()) << "x";
        }
    }
    MonitoredServer server (ACCOUNTS, change);
    const auto answer = server.get ("/healthz");
    EXPECT_EQ (answer.status, 503);
    EXPECT_EQ (answer.json ()["status"], "unavailable");
    const json error = server.get ("/healthz?details=1&account=A").json ()["errors"][0];
    EXPECT_EQ (error["type"], "STREAM");
    EXPECT_EQ (error["account"], "A");
    EXPECT_EQ (error["stream"], "\u00fcber");
    // This one is fine.
    EXPECT_EQ (server.get ("/healthz?js-server-only=1").status, 200);
}

TEST (Pages, RefuseOptionsThatAreNotValid) {
    MonitoredServer server;
    const auto answer = server.get ("/connz?limit=5x");
    EXPECT_EQ (answer.status, 400);
    EXPECT_EQ (answer.body, "Error decoding int for 'limit': strconv.Atoi: parsing \"5x\": invalid syntax");
    for (const char* path : { "/connz?state=7", "/connz?auth=maybe", "/connz?cid=-1", "/connz?sort=x",
         "/connz?filter_subject=a", "/accountz?acc=Q", "/accstatz?unused=x" }) {
        EXPECT_EQ (server.get (path).status, 400) << path;
    }
}

// Mainly for the thread sanitizer.
TEST (Pages, CanBeReadWhileClientsComeAndGo) {
    MonitoredServer server;
    std::atomic<bool> ends{};
    std::vector<std::thread> threads;
    for (const char* user : { "a", "a2" }) {
        threads.emplace_back ([&server, &ends, user] {
            while (!ends) {
                Member client (server, user);
                client.socket.send ("SUB y 3\r\nPUB y 2\r\nhi\r\nUNSUB 3\r\n");
                client.socket.send ("PING\r\n");
                client.socket.readLine ();
            }
        });
    }
    Member sys (server, "sys");
    for (int i = 0; i < 20; i++) {
        for (const char* path : { "/varz", "/connz?subs=detail&state=any",
             "/subsz?subs=1", "/accstatz", "/jsz?consumers=1", "/healthz" }) {
            EXPECT_EQ (server.get (path).status, 200);
        }
        EXPECT_FALSE (sys.request ("$SYS.REQ.SERVER.PING").data.empty ());
    }
    ends = true;
    for (auto& thread : threads) {
        thread.join ();
    }
}
