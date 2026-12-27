// Messages between accounts, with everything but the sockets.

#include "clients_without_sockets.h"
#include "options.h"
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <optional>
#include <regex>
#include <thread>
#include <unistd.h>

using namespace stanxx;

namespace {

Options readConfig (const std::string& text) {
    const auto path = std::filesystem::temp_directory_path () /
    ("stanxx-sharing-" + std::to_string (getpid ()) + ".conf");
    std::ofstream (path) << text;
    const std::string name = path.string ();
    const std::vector<const char*> arguments{ "-c", name.c_str () };
    auto options =
    parseOptions (arguments, [] (const char*) -> const char* { return nullptr; });
    std::filesystem::remove (path);
    return options;
}

// Accounts A to C with the users "a", "a2", "b" and so on.
struct Sharing {
    Options options;
    ClientSettings settings;
    Hub hub;

    explicit Sharing (const std::string& a, const std::string& b, const std::string& c = "")
    : options (readConfig (
      "accounts {\n" + block ("a", a) + block ("b", b) + block ("c", c) + "}")),
      settings{ options.credentials }, hub{ Accounts{ options.accounts } } {
    }
    std::unique_ptr<TestClient>
    connect (const std::string& user, const std::string& more = "") {
        return std::make_unique<TestClient> (hub,
        "{\"verbose\":false,\"headers\":true,\"no_responders\":true,\"user\":"
        "\"" +
        user + "\",\"pass\":\"p\"" + more + "}",
        settings);
    }

    private:
    static std::string block (std::string name, const std::string& more) {
        std::string users;
        for (const char* suffix : { "", "2" }) {
            users += "{ user: " + name + suffix + ", password: p }, ";
        }
        name[0] = static_cast<char> (name[0] - 'a' + 'A');
        return name + " { users: [ " + users + "]\n" + more + " }\n";
    }
};

std::string
publish (const std::string& subject, const std::string& reply, const std::string& data) {
    return "PUB " + subject + " " + reply + " " +
    std::to_string (data.size ()) + "\r\n" + data + "\r\n";
}
std::string
message (const std::string& subject, const std::string& id, const std::string& data) {
    return "MSG " + subject + " " + id + " " + std::to_string (data.size ()) +
    "\r\n" + data + "\r\n";
}

// The only message with a header, as "subject reply headers|data".
struct Request {
    std::string subject, reply, headers, data;

    explicit Request (const std::string& received) {
        const std::regex format (R"(HMSG (\S+) \S+ (?:(\S+) )?(\d+) (\d+)\r\n)");
        std::smatch match;
        if (!std::regex_search (received, match, format) || match.position () != 0) {
            ADD_FAILURE () << "no request: " << received;
            return;
        }
        subject                = match[1];
        reply                  = match[2];
        const size_t length    = std::stoul (match[3]);
        const size_t total     = std::stoul (match[4]);
        const std::string rest = match.suffix ();
        EXPECT_EQ (rest.size (), total + 2) << received;
        headers = rest.substr (0, length);
        data    = rest.substr (length, total - length);
    }
};

const std::string NOBODY = "NATS/1.0 503\r\nNats-Subject: ";

} // namespace

TEST (Streams, AreRenamedForTheOtherAccount) {
    Sharing sharing ("exports: [ { stream: \"s.>\" } ]",
    "imports: [ { stream: { account: A, subject: \"s.>\" }, prefix: x } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b"),
               c = sharing.connect ("c");
    b->send ("SUB x.s.* 1\r\nSUB s.> 2\r\n");
    c->send ("SUB > 1\r\n");
    a->send (publish ("s.a", "", "one") + "PUB s.b in.1 3\r\ntwo\r\n" +
    publish ("t", "", ""));
    EXPECT_EQ (b->take (), "MSG x.s.a 1 3\r\none\r\nMSG x.s.b 1 in.1 3\r\ntwo\r\n");
    EXPECT_EQ (a->take () + c->take (), "");
    // Not in the other direction.
    a->send ("SUB > 1\r\n");
    b->send (publish ("x.s.a", "", "") + publish ("s.a", "", "x"));
    EXPECT_EQ (a->take (), "");
    b->take ();
    b->send ("UNSUB 1\r\n");
    a->send (publish ("s.a", "", "one"));
    EXPECT_EQ (b->take (), "");
}

TEST (Streams, ReceiversCountAsResponders) {
    Sharing sharing ("exports: [ { stream: s } ]",
    "imports: [ { stream: { account: A, subject: s } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB in 1\r\n" + publish ("s", "in", ""));
    EXPECT_TRUE (a->take ().contains (NOBODY + "s\r\n"));
    b->send ("SUB s 1\r\n");
    a->send (publish ("s", "in", ""));
    EXPECT_EQ (a->take (), "");
}

TEST (Services, AnswersComeBack) {
    Sharing sharing ("exports: [ { service: \"q.*\" } ]",
    "imports: [ { service: { account: A, subject: \"q.*\" }, to: \"ask.*\" } "
    "]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b"),
               b2 = sharing.connect ("b2");
    a->send ("SUB q.> 1\r\n");
    b->send ("SUB in.* 7\r\n");
    b2->send ("SUB in.1 8\r\n");
    b->send (publish ("ask.x", "in.1", "hello"));
    const Request request (a->take ());
    EXPECT_EQ (request.subject, "q.x");
    EXPECT_TRUE (request.reply.starts_with ("_R_.")) << request.reply;
    EXPECT_TRUE (std::regex_match (request.headers,
    std::regex (R"(NATS/1\.0\r\nNats-Request-Info: \{"acc":"B","rtt":\d+\}\r\n\r\n)")))
    << request.headers;
    EXPECT_EQ (request.data, "hello");
    EXPECT_EQ (b->take (), "");
    // Only the first one counts, but nobody is told.
    a->send ("SUB none 2\r\n" + publish (request.reply, "none", "one") +
    publish (request.reply, "none", "two"));
    EXPECT_EQ (a->take (), "");
    const std::string answer = b->take ();
    EXPECT_TRUE (std::regex_match (
    answer, std::regex (R"(MSG in\.1 7 _R_\.\w{6}\.\w{6} 3\r\none\r\n)")))
    << answer;
    EXPECT_TRUE (b2->take ().starts_with ("MSG in.1 8 _R_."));
    // The requester can answer in turn.
    std::smatch reply;
    ASSERT_TRUE (std::regex_search (answer, reply, std::regex (R"(_R_\S+)")));
    b->send (publish (reply[0], "", "three"));
    EXPECT_EQ (a->take (), message ("none", "2", "three"));
    // Each account has its own subjects for answers.
    b->send (publish (request.reply, "in.5", ""));
    EXPECT_TRUE (b->take ().contains (NOBODY + "_R_."));
}

TEST (Services, NobodyAnswers) {
    Sharing sharing ("exports: [ { service: q } ]",
    "imports: [ { service: { account: A, subject: q }, to: ask } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    b->send ("SUB in 7\r\n" + publish ("ask", "in", ""));
    EXPECT_TRUE (b->take ().contains (NOBODY + "ask\r\n"));
    EXPECT_EQ (sharing.hub.accounts.at ("A").replies ().size (), 0u);
    // Without a reply, nobody needs to know where the answer goes.
    a->send ("SUB q 1\r\n");
    b->send (publish ("ask", "", ""));
    EXPECT_EQ (Request (a->take ()).reply, "");
    EXPECT_EQ (sharing.hub.accounts.at ("A").replies ().size (), 0u);
    // An answer that nobody waits for does not leave anything either.
    b->send ("UNSUB 7\r\n" + publish ("ask", "in", ""));
    a->send (publish (Request (a->take ()).reply, "again", "x"));
    EXPECT_EQ (sharing.hub.accounts.at ("A").replies ().size (), 0u);
    EXPECT_EQ (sharing.hub.accounts.at ("B").replies ().size (), 0u);
}

TEST (Services, ManyAnswersEndWithAnEmptyOne) {
    Sharing sharing ("exports: [ { service: q, response: stream } ]",
    "imports: [ { service: { account: A, subject: q } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB q 1\r\n");
    b->send ("SUB in 7\r\n" + publish ("q", "in", ""));
    const std::string reply = Request (a->take ()).reply;
    a->send (publish (reply, "", "one") + publish (reply, "", "two") +
    publish (reply, "", "") + publish (reply, "", "late"));
    EXPECT_EQ (b->take (),
    message ("in", "7", "one") + message ("in", "7", "two") + message ("in", "7", ""));
}

// Like in nats-server: nobody is there to wait for the rest.
TEST (Services, AnAnswerForNobodyIsTheLast) {
    Sharing sharing ("exports: [ { service: q, response: stream } ]",
    "imports: [ { service: { account: A, subject: q } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB q 1\r\n");
    b->send (publish ("q", "in", ""));
    const std::string reply = Request (a->take ()).reply;
    a->send (publish (reply, "", "one"));
    b->send ("SUB in 7\r\n");
    a->send (publish (reply, "", "two"));
    EXPECT_EQ (b->take (), "");
    // Before that, it does not matter who listens.
    b->send (publish ("q", "in", ""));
    const std::string next = Request (a->take ()).reply;
    b->send ("UNSUB 7\r\nSUB in 8\r\n");
    a->send (publish (next, "", "one") + publish (next, "", "two"));
    EXPECT_EQ (b->take (), message ("in", "8", "one") + message ("in", "8", "two"));
}

TEST (Services, AnswersCanComeTooLate) {
    Sharing sharing ("exports: [ { service: q, threshold: 20ms } ]",
    "imports: [ { service: { account: A, subject: q } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB q 1\r\n");
    b->send ("SUB in 7\r\n" + publish ("q", "in", ""));
    const std::string reply = Request (a->take ()).reply;
    std::this_thread::sleep_for (std::chrono::milliseconds (40));
    a->send (publish (reply, "", "late"));
    EXPECT_EQ (b->take (), "");
}

TEST (Services, KeepTheOtherHeaders) {
    Sharing sharing ("exports: [ { service: q } ]",
    "imports: [ { service: { account: A, subject: q } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB q 1\r\n");
    const auto send = [&] (const std::string& headers) {
        b->send ("HPUB q " + std::to_string (headers.size ()) + " " +
        std::to_string (headers.size () + 1) + "\r\n" + headers + "x\r\n");
        const Request request (a->take ());
        EXPECT_EQ (request.data, "x");
        // Without the time, because that changes.
        return std::regex_replace (request.headers, std::regex (",\"rtt\":\\d+"), "");
    };
    const std::string info = "Nats-Request-Info: {\"acc\":\"B\"}\r\n\r\n";
    EXPECT_EQ (send ("NATS/1.0\r\nA: b\r\n\r\n"), "NATS/1.0\r\nA: b\r\n" + info);
    EXPECT_EQ (send ("NATS/1.0 404 Not\r\n\r\n"), "NATS/1.0 404 Not\r\n" + info);
    // Clients can not pretend to be somebody else.
    EXPECT_EQ (send ("NATS/1.0\r\nNats-Request-Info: 1\r\nA: "
                     "b\r\nNats-Request-Info:2\r\n\r\n"),
    "NATS/1.0\r\nA: b\r\n" + info);
    for (const std::string fake : { "nats-request-info: 1", "NATS-REQUEST-INFO:1",
         "Nats-Request-Info : 1", " Nats-Request-Info\t: 1" }) {
        EXPECT_EQ (send ("NATS/1.0\r\n" + fake + "\r\nA: b\r\n\r\n"),
        "NATS/1.0\r\nA: b\r\n" + info);
        EXPECT_EQ (send ("NATS/1.0\r\nA: b\n" + fake + "\r\n\r\n"),
        "NATS/1.0\r\nA: b\r\n" + info);
        EXPECT_EQ (send ("NATS/1.0\r\nA: b\r" + fake + "\nC: d\r\n\r\n"),
        "NATS/1.0\r\nA: b\nC: d\r\n" + info);
        EXPECT_EQ (send (fake + "\r\nA: b\r\n\r\n"), "NATS/1.0\r\nA: b\r\n" + info);
    }
    // These are others.
    for (const std::string other : { "Nats-Request-Info-2: 1",
         "X-Nats-Request-Info: 1", "A: Nats-Request-Info: 1", "A: b\nC: d" }) {
        EXPECT_EQ (send ("NATS/1.0\r\n" + other + "\r\n\r\n"),
        "NATS/1.0\r\n" + other + "\r\n" + info);
    }
    // Those that know no headers get the data only.
    a->send ("CONNECT "
             "{\"verbose\":false,\"headers\":false,\"no_responders\":false,"
             "\"user\":\"a\",\"pass\":\"p\"}\r\nSUB q 1\r\n");
    b->send (publish ("q", "", "x"));
    EXPECT_EQ (a->take (), message ("q", "1", "x"));
}

TEST (Services, CanTellMoreAboutTheClient) {
    Sharing sharing ("exports: [ { service: q } ]",
    "imports: [ { service: { account: A, subject: q }, share: true } ]");
    const auto a = sharing.connect ("a");
    const auto b =
    sharing.connect ("b", ",\"name\":\"<\\\"é\",\"lang\":\"c\",\"version\":\"1\"");
    a->send ("SUB q 1\r\n");
    b->client.sendPing ();
    b->send ("PONG\r\n" + publish ("q", "", ""));
    const std::string headers = Request (a->take ()).headers;
    EXPECT_TRUE (std::regex_search (headers,
    std::regex (R"re(Info: \{"start":"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z",.*"acc":"B","user":"b","name":"\\u003c\\"é","lang":"c","ver":"1","rtt":\d+,.*"kind":"Client","client_type":"nats"\}\r)re")))
    << headers;
}

TEST (Services, GoThroughSeveralAccounts) {
    Sharing sharing ("exports: [ { service: q } ]",
    "exports: [ { service: r } ], imports: [ { service: { account: A, subject: "
    "q }, to: r, share: true } ]",
    "imports: [ { service: { account: B, subject: r }, to: s } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b"),
               c = sharing.connect ("c");
    a->send ("SUB q 1\r\n");
    b->send ("SUB r 1\r\n");
    c->send ("SUB in 1\r\n" + publish ("s", "in", "x"));
    const Request last (a->take ()), middle (b->take ());
    EXPECT_NE (last.reply, middle.reply);
    EXPECT_TRUE (middle.headers.contains ("{\"acc\":\"C\",\"rtt\":"));
    // Only what the account of the client allows.
    EXPECT_TRUE (last.headers.contains ("{\"acc\":\"C\",\"svc\":\"B\"")) << last.headers;
    EXPECT_FALSE (last.headers.contains ("\"user\""));
    a->send (publish (last.reply, "", "one"));
    b->send (publish (middle.reply, "", "two"));
    EXPECT_EQ (c->take (), message ("in", "1", "one"));
}

// Only mappings can do this, so it is not found at the start.
TEST (Services, CirclesEnd) {
    Sharing sharing ("exports: [ { service: q } ], imports: [ { service: { "
                     "account: B, subject: r } } ], mappings { q: r }",
    "exports: [ { service: r } ], imports: [ { service: { account: A, subject: "
    "q } } ], mappings { r: q }");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB r 1\r\n");
    b->send (publish ("q", "", ""));
    EXPECT_FALSE (a->take ().empty ());
}

TEST (Services, AnswersDoNotBecomeTheSameRequest) {
    Sharing sharing ("exports: [ { service: q }, { service: r } ]",
    "imports: [ { service: { account: A, subject: q } }, { service: { account: "
    "A, subject: r } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b");
    a->send ("SUB q 1\r\nSUB r 2\r\n");
    b->send (publish ("q", "q", ""));
    a->send (publish (Request (a->take ()).reply, "", "x"));
    EXPECT_EQ (a->take (), "");
    // Another one is possible.
    b->send (publish ("q", "r", ""));
    a->send (publish (Request (a->take ()).reply, "", "x"));
    const Request next (a->take ());
    EXPECT_EQ (next.subject, "r");
    EXPECT_TRUE (next.headers.contains ("{\"acc\":\"A\",\"rtt\":")) << next.headers;
}

TEST (Services, DoNotFeedStreams) {
    Sharing sharing ("exports: [ { service: q }, { stream: q } ]",
    "imports: [ { service: { account: A, subject: q } } ]",
    "imports: [ { stream: { account: A, subject: q } } ]");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b"),
               c = sharing.connect ("c");
    c->send ("SUB q 1\r\n");
    b->send ("SUB in 1\r\n" + publish ("q", "in", ""));
    EXPECT_EQ (c->take (), "");
    EXPECT_TRUE (b->take ().contains (NOBODY));
    a->send (publish ("q", "", "x"));
    EXPECT_EQ (c->take (), message ("q", "1", "x"));
}

TEST (Mappings, ChangeWhereMessagesGo) {
    Sharing sharing ("mappings { a: b, \"x.*\": \"y.$1\", b: c, lost: [ { "
                     "dest: lost, weight: 0 } ] }",
    "");
    const auto a = sharing.connect ("a"), a2 = sharing.connect ("a2");
    a->send ("SUB > 1\r\n");
    a2->send (publish ("a", "", "1") + publish ("x.1", "", "2") +
    publish ("z", "", "3") + publish ("lost", "", "4"));
    EXPECT_EQ (a->take (),
    message ("b", "1", "1") + message ("y.1", "1", "2") + message ("z", "1", "3"));
    a->send ("UNSUB 1\r\n");
    a2->send ("SUB in 1\r\n" + publish ("a", "in", ""));
    EXPECT_TRUE (a2->take ().contains (NOBODY + "b\r\n"));
}

// The complaint is about what the client sent, and that was fine.
TEST (Mappings, LostMessagesAreNotInvalid) {
    Sharing sharing ("mappings { lost: [ { dest: lost, weight: 0 } ], a: b }", "");
    const auto a = sharing.connect ("a", ",\"pedantic\":true");
    a->send (publish ("lost", "", "") + publish ("a", "", ""));
    EXPECT_EQ (a->take (), "");
    a->send ("SUB in 1\r\n" + publish ("lost", "in", ""));
    EXPECT_EQ (a->take (), "HMSG in 1 32 32\r\n" + NOBODY + "\r\n\r\n\r\n");
    a->send (publish ("a.*", "", ""));
    EXPECT_EQ (a->take (), "-ERR 'Invalid Publish Subject'\r\n");
}

TEST (Mappings, ComeBeforePermissionsAndServices) {
    Sharing sharing ("exports: [ { service: q } ], mappings { q: work }",
    "users: [ { user: b3, password: p, permissions: { publish: ask } } ]\n"
    "imports: [ { service: { account: A, subject: q }, to: ask } ], mappings { "
    "please: ask, ask: nope }");
    const auto a = sharing.connect ("a"), b = sharing.connect ("b3");
    a->send ("SUB work 1\r\n");
    b->send (publish ("please", "", "x"));
    EXPECT_EQ (Request (a->take ()).subject, "work");
    b->send (publish ("ask", "", "x"));
    EXPECT_EQ (b->take (), "-ERR 'Permissions Violation for Publish to \"nope\"'\r\n");
}
