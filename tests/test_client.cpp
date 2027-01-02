#include "clients_without_sockets.h"
#include "signing_key.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

class ClientTest : public ::testing::Test {
    protected:
    Hub hub;
    TestClient alice{ hub };
    TestClient bob{ hub };
};

} // namespace

TEST_F (ClientTest, AnswersPing) {
    EXPECT_TRUE (alice.send ("PING\r\n"));
    EXPECT_EQ (alice.take (), "PONG\r\n");
}

TEST_F (ClientTest, DeliversPayloadAndReply) {
    alice.send ("SUB a.> 7\r\n");
    bob.send ("PUB a.b 5\r\nhello\r\nPUB a.b inbox.1 0\r\n\r\n");
    EXPECT_EQ (alice.take (), "MSG a.b 7 5\r\nhello\r\nMSG a.b 7 inbox.1 0\r\n\r\n");
    EXPECT_EQ (bob.take (), "");
}

TEST_F (ClientTest, UnsubscribeStopsDelivery) {
    alice.send ("SUB a 1\r\nUNSUB 1\r\nPING\r\n");
    EXPECT_EQ (alice.take (), "PONG\r\n");
    bob.send ("PUB a 2\r\nhi\r\n");
    EXPECT_EQ (alice.take (), "");
}

TEST_F (ClientTest, UnsubscribeWithMaxStopsAfterThatManyMessages) {
    alice.send ("SUB a 1\r\nUNSUB 1 2\r\n");
    bob.send ("PUB a 1\r\n1\r\nPUB a 1\r\n2\r\nPUB a 1\r\n3\r\n");
    EXPECT_EQ (alice.take (), "MSG a 1 1\r\n1\r\nMSG a 1 1\r\n2\r\n");
}

TEST_F (ClientTest, QueueGroupDeliversEachMessageOnce) {
    alice.send ("SUB jobs workers 1\r\n");
    bob.send ("SUB jobs workers 2\r\n");
    const std::string toAlice = "MSG jobs 1 2\r\nhi\r\n";
    const std::string toBob   = "MSG jobs 2 2\r\nhi\r\n";
    int aliceCount = 0, bobCount = 0;
    for (int i = 0; i < 200; i++) {
        bob.send ("PUB jobs 2\r\nhi\r\n");
        const auto a = alice.take (), b = bob.take ();
        ASSERT_TRUE ((a == toAlice && b.empty ()) || (a.empty () && b == toBob));
        (b.empty () ? aliceCount : bobCount)++;
    }
    EXPECT_GT (aliceCount, 0);
    EXPECT_GT (bobCount, 0);
}

TEST_F (ClientTest, SendsHeadersOnlyToClientsThatSupportThem) {
    alice.send ("CONNECT {\"headers\":true}\r\nSUB a 1\r\n");
    bob.send ("CONNECT {}\r\nSUB a 1\r\n");
    const std::string headers = "NATS/1.0\r\nA: b\r\n\r\n";
    alice.send ("HPUB a 18 20\r\n" + headers + "hi\r\nHPUB a r 18 20\r\n" + headers + "hi\r\n");
    EXPECT_EQ (alice.take (),
    "HMSG a 1 18 20\r\n" + headers + "hi\r\nHMSG a 1 r 18 20\r\n" + headers + "hi\r\n");
    EXPECT_EQ (bob.take (), "MSG a 1 2\r\nhi\r\nMSG a 1 r 2\r\nhi\r\n");
}

TEST_F (ClientTest, LeavingClientDoesNotAffectOthers) {
    alice.send ("SUB a 1\r\n");
    {
        TestClient carol{ hub };
        carol.send ("SUB a 1\r\n");
    }
    bob.send ("PUB a 2\r\nhi\r\n");
    EXPECT_EQ (alice.take (), "MSG a 1 2\r\nhi\r\n");
}

TEST_F (ClientTest, InvalidSubjectIsReportedAndKeepsTheConnection) {
    EXPECT_TRUE (alice.send ("SUB a..b 1\r\nPING\r\n"));
    EXPECT_EQ (alice.take (), "-ERR 'Invalid Subject'\r\nPONG\r\n");
}

TEST_F (ClientTest, ProtocolErrorIsReportedAndClosesTheConnection) {
    EXPECT_FALSE (alice.send ("BOGUS\r\n"));
    EXPECT_EQ (alice.take (), "-ERR 'Unknown Protocol Operation'\r\n");
}

TEST_F (ClientTest, ConnectOptions) {
    EXPECT_TRUE (
    alice.send ("CONNECT "
                "{\"echo\":true,\"verbose\":false,\"pedantic\":false,\"tls_"
                "required\":false,"
                "\"nkey\":\"n\",\"jwt\":\"j\",\"sig\":\"s\",\"auth_token\":"
                "\"t\",\"user\":\"u\",\"pass\":\"p\","
                "\"name\":\"x\",\"lang\":\"c\",\"version\":\"1\",\"protocol\":"
                "1,\"account\":\"\","
                "\"new_account\":false,\"headers\":true,\"no_responders\":true,"
                "\"remote_account\":\"r\","
                "\"import\":{\"allow\":[\"a\"],\"deny\":[]},\"export\":{"
                "\"allow\":[],\"deny\":[\"b\"]}}\r\n"));
    EXPECT_TRUE (bob.send ("CONNECT {}\r\n"));
    for (const auto* invalid : { "CONNECT\r\n", "CONNECT {bad\r\n",
         "CONNECT []\r\n", "CONNECT {\"verbose\":\"x\"}\r\n" }) {
        TestClient client{ hub, "" };
        EXPECT_FALSE (client.send (std::string (invalid) + "PING\r\n")) << invalid;
        EXPECT_EQ (client.take (), "-ERR 'Parser Error'\r\n") << invalid;
    }
}

TEST_F (ClientTest, OtherMessages) {
    alice.client.sendPing ();
    alice.client.sendOK ();
    EXPECT_EQ (alice.take (), "PING\r\n+OK\r\n");
    EXPECT_TRUE (alice.send ("PONG\r\n+OK\r\n-ERR 'x'\r\n"));
    EXPECT_EQ (alice.take (), "");
    EXPECT_EQ (alice.client.getId (), "0");
}

// The expected output below was recorded from nats-server v2.15.4.

namespace {
const std::string NO_ECHO = "{\"verbose\":false,\"echo\":false}";
const std::string REQUESTER =
"{\"verbose\":false,\"headers\":true,\"no_responders\":true}";
const std::string NO_RESPONDERS =
"HMSG in.1 5 36 36\r\nNATS/1.0 503\r\nNats-Subject: none\r\n\r\n\r\n";
} // namespace

TEST_F (ClientTest, VerboseConfirmsEveryCommand) {
    TestClient client{ hub, "{}" };
    EXPECT_EQ (client.take (), "+OK\r\n");
    client.send (
    "SUB a 1\r\nPUB a 1\r\nx\r\nPING\r\nPONG\r\nUNSUB 1\r\nPUB b 0\r\n\r\n");
    EXPECT_EQ (client.take (), "+OK\r\n+OK\r\nMSG a 1 1\r\nx\r\nPONG\r\n+OK\r\n+OK\r\n");
    client.send ("SUB a..b 1\r\nUNSUB 99\r\n");
    EXPECT_EQ (client.take (), "-ERR 'Invalid Subject'\r\n+OK\r\n");
}

TEST_F (ClientTest, VerboseIsOnBeforeConnect) {
    TestClient client{ hub, "" };
    client.send ("SUB a 1\r\n");
    EXPECT_EQ (client.take (), "+OK\r\n");
}

TEST_F (ClientTest, EchoOffSkipsOwnMessages) {
    TestClient client{ hub, NO_ECHO };
    alice.send ("SUB a 1\r\n");
    client.send ("SUB a 1\r\nPUB a 1\r\nx\r\n");
    EXPECT_EQ (client.take (), "");
    EXPECT_EQ (alice.take (), "MSG a 1 1\r\nx\r\n");
    alice.send ("PUB a 1\r\ny\r\n");
    EXPECT_EQ (client.take (), "MSG a 1 1\r\ny\r\n");
}

TEST_F (ClientTest, EchoOffLeavesQueueMessagesToOtherMembers) {
    TestClient client{ hub, NO_ECHO };
    client.send ("SUB q g 1\r\nPUB q 1\r\nx\r\n");
    EXPECT_EQ (client.take (), "");
    alice.send ("SUB q g 2\r\n");
    for (int i = 0; i < 50; i++) {
        client.send ("PUB q 1\r\nx\r\n");
        ASSERT_EQ (alice.take (), "MSG q 2 1\r\nx\r\n");
    }
    EXPECT_EQ (client.take (), "");
}

TEST_F (ClientTest, LaterConnectKeepsOtherOptions) {
    TestClient client{ hub, NO_ECHO };
    client.send ("CONNECT {}\r\nSUB a 1\r\nPUB a 1\r\nx\r\n");
    EXPECT_EQ (client.take (), "");
}

TEST_F (ClientTest, NoRespondersIsReportedToTheRequester) {
    for (const std::string inbox : { "in.1", "in.*", "in.>" }) {
        TestClient client{ hub, REQUESTER };
        client.send ("SUB " + inbox + " 5\r\nPUB none in.1 0\r\n\r\n");
        EXPECT_EQ (client.take (), NO_RESPONDERS) << inbox;
        client.send ("HPUB none in.1 12 12\r\nNATS/1.0\r\n\r\n\r\n");
        EXPECT_EQ (client.take (), NO_RESPONDERS) << inbox;
    }
}

TEST_F (ClientTest, NoRespondersDoesNotCountForUnsubscribeMax) {
    TestClient client{ hub, REQUESTER };
    client.send ("SUB in.1 5\r\nUNSUB 5 1\r\n");
    client.send ("PUB none in.1 0\r\n\r\nPUB none in.1 0\r\n\r\n");
    EXPECT_EQ (client.take (), NO_RESPONDERS + NO_RESPONDERS);
}

TEST_F (ClientTest, NoRespondersIsNotSentWhenItDoesNotApply) {
    alice.send ("SUB svc 1\r\nSUB in.> 2\r\n");
    bob.send ("SUB work g 1\r\n");
    TestClient client{ hub, REQUESTER };
    // Nobody listens, but there is no reply subject or no own plain
    // subscription on it.
    client.send ("PUB none 0\r\n\r\nPUB none in.1 0\r\n\r\n");
    client.send ("SUB in.1 g 5\r\nPUB none in.1 0\r\n\r\n");
    // Somebody listens.
    client.send ("SUB in.1 6\r\nPUB svc in.1 0\r\n\r\nPUB work in.1 0\r\n\r\n");
    EXPECT_EQ (client.take (), "");
    EXPECT_EQ (alice.take (), "MSG svc 1 in.1 0\r\n\r\n");
    // The option is off.
    bob.send ("SUB in.1 5\r\nPUB none in.1 0\r\n\r\n");
    EXPECT_EQ (bob.take (), "MSG work 1 in.1 0\r\n\r\n");
}

TEST_F (ClientTest, NoRespondersWhenOnlyTheRequesterListensWithoutEcho) {
    TestClient client{ hub, REQUESTER };
    client.send ("CONNECT {\"echo\":false}\r\nSUB in.1 5\r\nSUB none 6\r\n");
    client.send ("PUB none in.1 0\r\n\r\n");
    EXPECT_EQ (client.take (), NO_RESPONDERS);
}

TEST_F (ClientTest, NoRespondersNeedsHeaders) {
    TestClient client{ hub, "" };
    EXPECT_FALSE (client.send ("CONNECT {\"no_responders\":true}\r\nPING\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'no responders requires headers support'\r\n");
}

TEST_F (ClientTest, KeepAliveGivesUpOnASilentClient) {
    EXPECT_TRUE (alice.client.keepAlive (2));
    EXPECT_TRUE (alice.client.keepAlive (2));
    alice.send ("PONG\r\n");
    EXPECT_TRUE (alice.client.keepAlive (2));
    EXPECT_TRUE (alice.client.keepAlive (2));
    EXPECT_EQ (alice.take (), "PING\r\nPING\r\nPING\r\nPING\r\n");
    EXPECT_FALSE (alice.client.keepAlive (2));
    EXPECT_EQ (alice.take (), "-ERR 'Stale Connection'\r\n");
}

TEST_F (ClientTest, UnsubscribeMaxIncludesMessagesOfTheSameRead) {
    alice.send ("SUB a 1\r\nPUB a 1\r\n1\r\nPUB a 1\r\n2\r\nUNSUB 1 3\r\nPUB a "
                "1\r\n3\r\nPUB a 1\r\n4\r\n");
    EXPECT_EQ (alice.take (), "MSG a 1 1\r\n1\r\nMSG a 1 1\r\n2\r\nMSG a 1 1\r\n3\r\n");
}

TEST_F (ClientTest, ManyReceiversOfOneReadGetEverything) {
    const std::string payload (100000, 'x');
    alice.send ("SUB a 1\r\nSUB a 2\r\nSUB a 3\r\n");
    std::string input, expected;
    for (int i = 0; i < 10; i++) {
        input += "PUB a 100000\r\n" + payload + "\r\n";
    }
    bob.send (input);
    EXPECT_EQ (alice.take ().size (),
    30 * (payload.size () + std::string ("MSG a 1 100000\r\n\r\n").size ()));
}

TEST_F (ClientTest, OneMessageForManySubscriptionsIsNotCollectedAsAWhole) {
    std::string subscribe;
    for (int i = 0; i < 1000; i++) {
        subscribe += "SUB a " + std::to_string (i) + "\r\n";
    }
    alice.send (subscribe);
    bob.send ("PUB a 100000\r\n" + std::string (100000, 'x') + "\r\n");
    EXPECT_GT (alice.received.size (), 1000u * 100000u);
    EXPECT_LT (alice.largestPart, 2u * 1024 * 1024);
}

namespace {

// What nats-server v2.15.4 does with the same input.
void expectLogin (const Credentials& credentials, const std::string& options, bool accepted) {
    Hub hub;
    TestClient client{ hub, "", { credentials } };
    EXPECT_FALSE (client.client.isLoggedIn ());
    const std::string connect = "CONNECT {\"verbose\":false" + options + "}\r\n";
    EXPECT_EQ (client.send (connect + "PING\r\n"), accepted) << options;
    EXPECT_EQ (client.client.isLoggedIn (), accepted) << options;
    EXPECT_EQ (client.take (), accepted ? "PONG\r\n" : "-ERR 'Authorization Violation'\r\n")
    << options;
}

} // namespace

TEST (ClientLogin, UserAndPassword) {
    const Credentials credentials{ "bob", "s3cret", {} };
    expectLogin (credentials, R"(,"user":"bob","pass":"s3cret")", true);
    for (const auto* wrong :
    { "", R"(,"user":"bob")", R"(,"pass":"s3cret")", R"(,"user":"bob","pass":"")",
    R"(,"user":"bob","pass":"s3cre")", R"(,"user":"bob","pass":"s3cret1")",
    R"(,"user":"bob","pass":"s3cret\u0000")", R"(,"user":"bob","pass":"S3cret")",
    R"(,"user":"eve","pass":"s3cret")", R"(,"auth_token":"s3cret")" }) {
        expectLogin (credentials, wrong, false);
    }
}

TEST (ClientLogin, Token) {
    const Credentials credentials{ {}, {}, "t0ken" };
    expectLogin (credentials, R"(,"auth_token":"t0ken")", true);
    for (const auto* wrong : { "", R"(,"auth_token":"x")",
         R"(,"auth_token":"")", R"(,"user":"t0ken")", R"(,"pass":"t0ken")" }) {
        expectLogin (credentials, wrong, false);
    }
}

TEST (ClientLogin, NothingWorksBefore) {
    const Credentials credentials{ {}, {}, "t0ken" };
    Hub hub;
    TestClient client{ hub, "", { credentials } };
    EXPECT_FALSE (
    client.send ("SUB > 1\r\nCONNECT {\"auth_token\":\"t0ken\"}\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n");
    EXPECT_TRUE (hub.accounts.global ().subscribers ().match ("a").subscribers.empty ());
}

TEST (ClientLogin, LaterConnectIsCheckedToo) {
    const Credentials credentials{ {}, {}, "t0ken" };
    Hub hub;
    TestClient client{ hub, R"({"verbose":false,"auth_token":"t0ken"})", { credentials } };
    EXPECT_TRUE (client.send ("CONNECT {}\r\nPING\r\n"));
    EXPECT_EQ (client.take (), "PONG\r\n");
    EXPECT_FALSE (client.send ("CONNECT {\"auth_token\":\"x\"}\r\nPING\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n");
}

TEST (ClientLogin, NotNeededWithoutCredentials) {
    const Credentials credentials;
    Hub hub;
    TestClient client{ hub, R"({"verbose":false,"user":"any","pass":"thing"})",
        { credentials } };
    EXPECT_TRUE (client.send ("PING\r\n"));
    EXPECT_EQ (client.take (), "PONG\r\n");
}

TEST_F (ClientTest, ReportsInvalidPublishSubjectsButGoesOn) {
    alice.send ("SUB > 1\r\n");
    for (const std::string subject : { "a..b", ".a", "a." }) {
        EXPECT_TRUE (alice.send ("PUB " + subject + " 1\r\nx\r\nPING\r\n"));
        EXPECT_EQ (alice.take (), "-ERR 'Invalid Publish Subject'\r\nPONG\r\n") << subject;
    }
    for (const std::string subject : { "a.*", "a.>" }) {
        EXPECT_TRUE (alice.send ("PUB " + subject + " 1\r\nx\r\n"));
        EXPECT_EQ (alice.take (),
        "-ERR 'Invalid Publish Subject'\r\nMSG " + subject + " 1 1\r\nx\r\n");
    }
    // Only whole tokens are wildcards.
    alice.send ("PUB a*b 1\r\nx\r\n");
    EXPECT_EQ (alice.take (), "MSG a*b 1 1\r\nx\r\n");
}

TEST_F (ClientTest, InvalidPublishSubjectWhenVerbose) {
    TestClient client{ hub, "{}" };
    client.take ();
    client.send ("PUB a.* 1\r\nx\r\n");
    EXPECT_EQ (client.take (), "-ERR 'Invalid Publish Subject'\r\n+OK\r\n");
}

// All official clients turn it off.
TEST_F (ClientTest, OnlyPedanticClientsHearAboutInvalidPublishSubjects) {
    TestClient client{ hub, R"({"verbose":false,"pedantic":false})" };
    client.send ("SUB > 1\r\nPUB a.* 1\r\nx\r\nPUB a..b 1\r\nx\r\n");
    EXPECT_EQ (client.take (), "MSG a.* 1 1\r\nx\r\n");
    // Subscriptions are always checked.
    client.send ("SUB a..b 2\r\n");
    EXPECT_EQ (client.take (), "-ERR 'Invalid Subject'\r\n");
}

TEST (ClientLimits, Subscriptions) {
    Hub hub;
    ClientSettings settings;
    settings.maxSubscriptions = 2;
    TestClient client{ hub, "{\"verbose\":false}", settings };
    TestClient other{ hub, "{\"verbose\":false}", settings };
    other.send ("SUB a 1\r\nSUB b 2\r\n");
    client.send ("SUB a 1\r\nSUB b 2\r\nSUB b 2\r\nSUB c 3\r\n");
    EXPECT_EQ (client.take (), "-ERR 'maximum subscriptions exceeded'\r\n-ERR 'maximum subscriptions exceeded'\r\n");
    client.send ("UNSUB 1\r\nSUB c 3\r\nPUB c 1\r\nx\r\n");
    EXPECT_EQ (client.take (), "MSG c 3 1\r\nx\r\n");
}

TEST (ClientLimits, Payload) {
    Hub hub;
    ClientSettings settings;
    settings.parserLimits.maxPayload = 3;
    TestClient client{ hub, "{\"verbose\":false}", settings };
    client.client.sendInfo ();
    EXPECT_NE (client.take ().find ("\"max_payload\":3,"), std::string::npos);
    EXPECT_TRUE (client.send ("PUB a 3\r\nabc\r\n"));
    EXPECT_FALSE (client.send ("PUB a 4\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Maximum Payload Violation'\r\n");
}

// Clients that can take it get a second INFO after their first PING, and one
// more when the server is about to shut down.
TEST (ClientInfo, FollowsTheFirstPing) {
    Hub hub;
    TestClient client{ hub, R"({"verbose":false,"protocol":1})" };
    client.client.announceLameDuck ();
    EXPECT_EQ (client.take (), "");
    client.send ("PING\r\n");
    const std::string answer = client.take ();
    ASSERT_TRUE (answer.starts_with ("PONG\r\nINFO {")) << answer;
    const auto info = nlohmann::json::parse (answer.substr (11));
    EXPECT_EQ (info["connect_info"], true);
    EXPECT_EQ (info["remote_account"], "$G");
    client.send ("PING\r\n");
    EXPECT_EQ (client.take (), "PONG\r\n");

    client.client.announceLameDuck ();
    const auto lameDuck = nlohmann::json::parse (client.take ().substr (5));
    EXPECT_EQ (lameDuck["ldm"], true);
    EXPECT_FALSE (lameDuck.contains ("connect_info"));
}

TEST (ClientInfo, DoesNotSurpriseOldClients) {
    Hub hub;
    TestClient silent{ hub, "" };
    TestClient old{ hub };
    for (auto* client : { &silent, &old }) {
        client->send ("PING\r\n");
        EXPECT_EQ (client->take (), "PONG\r\n");
        client->client.announceLameDuck ();
        EXPECT_EQ (client->take (), "");
    }
}

TEST (ClientInfo, HasTheFieldsThatClientsRequire) {
    Hub hub;
    TestClient client{ hub, "" };
    client.client.sendInfo ();
    const auto info = nlohmann::json::parse (client.take ().substr (5));
    for (const auto* field : { "server_id", "server_name", "version", "go", "host",
         "port", "headers", "max_payload", "proto", "client_id", "client_ip" }) {
        EXPECT_TRUE (info.contains (field)) << field;
    }
}

// The client connects while the server is already asking everybody to leave.
TEST (ClientInfo, TellsALateClientAboutTheLameDuckMode) {
    Hub hub;
    TestClient client{ hub, R"({"verbose":false,"protocol":1})" };
    client.client.announceLameDuck ();
    EXPECT_EQ (client.take (), "");
    client.send ("PING\r\n");
    const auto info = nlohmann::json::parse (client.take ().substr (11));
    EXPECT_EQ (info["connect_info"], true);
    EXPECT_EQ (info["ldm"], true);
}

// Some clients send every option, with null for those that are not set.
TEST (ClientLogin, IgnoresOptionsThatAreNull) {
    Hub hub;
    TestClient client{ hub, "" };
    client.send ("CONNECT "
                 "{\"verbose\":false,\"user\":null,\"headers\":null,"
                 "\"protocol\":null}\r\nPING\r\n");
    EXPECT_EQ (client.take (), "PONG\r\n");
    client.send ("CONNECT null\r\nPING\r\n");
    EXPECT_EQ (client.take (), "PONG\r\n");
}

TEST (ClientInfo, SurvivesANameThatIsNotUtf8) {
    Hub hub;
    Info info;
    info.name         = "a\xff";
    const auto output = std::make_shared<Output> (0, 1, nullptr);
    const ClientSettings settings;
    Client client (info, hub.shard, output, settings);
    EXPECT_NO_THROW (client.sendInfo ());
}

namespace {

Credentials twoUsers (PermissionRules rules) {
    Credentials credentials;
    credentials.users["bob"] = { "b",
        std::make_shared<const Permissions> (std::move (rules)) };
    credentials.users["eve"] = { "e" };
    return credentials;
}

constexpr const char* AS_BOB = R"({"verbose":false,"pedantic":false,"user":"bob","pass":"b"})";
constexpr const char* AS_EVE = R"({"verbose":false,"pedantic":false,"user":"eve","pass":"e",)"
                               R"("headers":true,"no_responders":true})";

std::string violation (const std::string& what) {
    return "-ERR 'Permissions Violation for " + what + "'\r\n";
}

} // namespace

TEST (ClientLogin, SeveralUsers) {
    const auto credentials = twoUsers ({});
    expectLogin (credentials, R"(,"user":"bob","pass":"b")", true);
    expectLogin (credentials, R"(,"user":"eve","pass":"e")", true);
    for (const auto* wrong : { "", R"(,"user":"bob","pass":"e")", R"(,"user":"bob")",
         R"(,"user":"zed","pass":"b")", R"(,"auth_token":"b")" }) {
        expectLogin (credentials, wrong, false);
    }
}

TEST (ClientLogin, DefaultUser) {
    PermissionRules rules;
    rules.publishDeny       = { "no" };
    auto credentials        = twoUsers (rules);
    credentials.defaultUser = "bob";
    Hub hub;
    // Works without CONNECT as well.
    for (const auto* options : { "", "{\"verbose\":false,\"pedantic\":false}" }) {
        TestClient client{ hub, options, { credentials } };
        client.take ();
        EXPECT_TRUE (client.send ("PUB no 0\r\n\r\n")) << options;
        EXPECT_EQ (client.take (), violation ("Publish to \"no\"")) << options;
    }
    TestClient eve{ hub, AS_EVE, { credentials } };
    eve.send ("PUB no 0\r\n\r\nPING\r\n");
    EXPECT_EQ (eve.take (), "PONG\r\n");
    expectLogin (credentials, R"(,"user":"eve")", false);

    // Only the first INFO says that no login is needed.
    TestClient other{ hub, "", { credentials } };
    other.client.sendInfo ();
    EXPECT_FALSE (other.take ().contains ("auth_required"));
    other.send ("CONNECT {\"verbose\":false,\"protocol\":1}\r\nPING\r\n");
    EXPECT_TRUE (other.take ().contains ("\"auth_required\":true"));

    credentials.users["bob"].enabled = false;
    TestClient refused{ hub, "", { credentials } };
    EXPECT_FALSE (refused.send ("PING\r\n"));
    EXPECT_EQ (refused.take (), "-ERR 'Authorization Violation'\r\n");
}

TEST (ClientLogin, WithAKey) {
    const SigningKey alice (1);
    PermissionRules rules;
    rules.publishDeny                = { "key" };
    auto credentials                 = twoUsers ({});
    credentials.keyUsers[alice.name] = { {},
        std::make_shared<const Permissions> (std::move (rules)) };
    Hub hub;
    const auto nonceOf = [] (TestClient& client) {
        client.client.sendInfo ();
        return nlohmann::json::parse (client.take ().substr (5)).value ("nonce", "");
    };
    const auto connect = [&alice] (const std::string& nonce) {
        return R"(CONNECT {"verbose":false,"pedantic":false,"protocol":1,"nkey":")" +
        alice.name + R"(","sig":")" + alice.signature (nonce) + "\"}\r\n";
    };
    TestClient client{ hub, "", { credentials } };
    const std::string nonce = nonceOf (client);
    EXPECT_EQ (nonce.size (), 15u);
    EXPECT_TRUE (client.send (connect (nonce) + "PING\r\n"));
    // Only the first INFO has the nonce.
    const std::string answer = client.take ();
    EXPECT_TRUE (answer.starts_with ("PONG\r\nINFO ")) << answer;
    EXPECT_FALSE (answer.contains ("nonce")) << answer;
    client.send ("PUB key 0\r\n\r\n");
    EXPECT_EQ (client.take (), violation ("Publish to \"key\""));
    // It still counts for a later login.
    EXPECT_TRUE (client.send ("CONNECT {}\r\n" + connect (nonce)));
    EXPECT_FALSE (client.send ("CONNECT {\"sig\":\"x\"}\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n");

    // Every connection has its own.
    TestClient other{ hub, "", { credentials } };
    EXPECT_NE (nonceOf (other), nonce);
    EXPECT_FALSE (other.send (connect (nonce)));
    EXPECT_EQ (other.take (), "-ERR 'Authorization Violation'\r\n");

    credentials.defaultUser = alice.name;
    TestClient anonymous{ hub, "{\"verbose\":false,\"pedantic\":false}", { credentials } };
    anonymous.send ("PUB key 0\r\n\r\n");
    EXPECT_EQ (anonymous.take (), violation ("Publish to \"key\""));
    // Like in nats-server, this needs at least a CONNECT.
    TestClient silent{ hub, "", { credentials } };
    EXPECT_FALSE (silent.send ("PING\r\n"));
    EXPECT_EQ (silent.take (), "-ERR 'Authorization Violation'\r\n");

    TestClient password{ hub, "", { twoUsers ({}) } };
    EXPECT_EQ (nonceOf (password), "");
}

TEST (ClientLogin, AnotherConnectStartsAgain) {
    PermissionRules rules;
    rules.publishDeny      = { "no" };
    const auto credentials = twoUsers (rules);
    Hub hub;
    TestClient client{ hub, AS_EVE, { credentials } };
    client.send ("SUB a 1\r\nPUB no 0\r\n\r\nCONNECT " + std::string (AS_BOB) +
    "\r\nPUB a 0\r\n\r\nPUB no 0\r\n\r\n");
    // The subscription is gone, too.
    EXPECT_EQ (client.take (), violation ("Publish to \"no\""));
}

TEST (ClientLogin, SlowPasswordsKeepTheInputInOrder) {
    // "s3cret"
    const Credentials credentials{ "bob",
        "$2b$04$abcdefghijklmnopqrstuuLZYjhNQAOdpbzt4WxWlUHjv1wsyH5DG", {} };
    Hub hub;
    for (const bool right : { true, false }) {
        TestClient client{ hub, "", { credentials } };
        EXPECT_FALSE (client.client.slowCheck ());
        EXPECT_TRUE (client.client.isLoginMissing ());
        const std::string password = right ? "s3cret" : "wrong";
        EXPECT_TRUE (
        client.send ("CONNECT {\"verbose\":false,\"user\":\"bob\",\"pass\":\"" +
        password + "\"}\r\nSUB a 1\r\nPUB a"));
        ASSERT_TRUE (client.client.slowCheck ());
        EXPECT_FALSE (client.client.isLoginMissing ());
        EXPECT_FALSE (client.client.isLoggedIn ());
        EXPECT_TRUE (client.send (" 0\r\n\r\nPING\r\n"));
        EXPECT_EQ (client.take (), "");
        EXPECT_EQ (client.client.slowCheck ()->passes (), right);
        EXPECT_EQ (client.client.finishLogin (right), right);
        EXPECT_FALSE (client.client.slowCheck ());
        EXPECT_EQ (client.take (),
        right ? "MSG a 1 0\r\n\r\nPONG\r\n" : "-ERR 'Authorization Violation'\r\n");
    }
}

// All expected texts are from nats-server v2.15.4.
TEST (ClientPermissions, Publish) {
    PermissionRules rules;
    rules.publishAllow = { "ok.*" };
    rules.publishDeny  = { "ok.no" };
    Hub hub;
    TestClient eve{ hub, AS_EVE, { twoUsers (rules) } };
    TestClient bob{ hub, AS_BOB, { twoUsers (rules) } };
    eve.send ("SUB > 1\r\n");
    bob.send ("PUB ok.a 0\r\n\r\nPUB no 1\r\nx\r\nPUB ok.no 0\r\n\r\nPING\r\n");
    EXPECT_EQ (bob.take (),
    violation ("Publish to \"no\"") + violation ("Publish to \"ok.no\"") + "PONG\r\n");
    EXPECT_EQ (eve.take (), "MSG ok.a 1 0\r\n\r\n");

    bob.send (
    "CONNECT {\"verbose\":true,\"pedantic\":true}\r\n"
    "PUB ok.a 0\r\n\r\nPUB no 0\r\n\r\nPUB n.* 0\r\n\r\nPUB ok.* 0\r\n\r\n");
    EXPECT_EQ (bob.take (),
    "+OK\r\n+OK\r\n" + violation ("Publish to \"no\"") + "-ERR 'Invalid Publish Subject'\r\n" +
    violation ("Publish to \"n.*\"") + "-ERR 'Invalid Publish Subject'\r\n+OK\r\n");
}

TEST (ClientPermissions, QuotesSubjectsInErrors) {
    PermissionRules rules;
    rules.publishAllow = { "ok" };
    Hub hub;
    TestClient bob{ hub, AS_BOB, { twoUsers (rules) } };
    bob.send ("PUB "
              "a\"b\\c\x01\x07\x08\x0b\x0c\x7f\xff\xc3\xa9\xe2\x82\xac\xf0\x9f"
              "\x98\x80\xc3 0\r\n\r\n");
    EXPECT_EQ (bob.take (), violation ("Publish to \"a\\\"b\\\\c\\x01\\a\\b\\v\\f\\x7f\\xff\xc3\xa9\xe2\x82\xac\xf0\x9f\x98\x80\\xc3\""));
    bob.send ("PUB \xc3"
              "a\xf5 0\r\n\r\n");
    EXPECT_EQ (bob.take (), violation ("Publish to \"\\xc3a\\xf5\""));

    const std::vector<std::pair<std::string, std::string>> special{
        // Longer than needed, surrogates, too large, incomplete.
        { "\xc0\x80", "\\xc0\\x80" },
        { "\xe0\x80\x80", "\\xe0\\x80\\x80" },
        { "\xf0\x8f\xbf\xbf", "\\xf0\\x8f\\xbf\\xbf" },
        { "\xed\xa0\x80", "\\xed\\xa0\\x80" },
        { "\xf4\x90\x80\x80", "\\xf4\\x90\\x80\\x80" },
        { "\xf8\x88\x80\x80\x80", "\\xf8\\x88\\x80\\x80\\x80" },
        { "\xe2\x82", "\\xe2\\x82" },
        // The limits of what is valid.
        { "\xc2\xa1", "\xc2\xa1" },
        { "\xed\x9f\xbb", "\xed\x9f\xbb" },
        { "\xef\xbf\xbd", "\xef\xbf\xbd" },
        // Valid, but not printable.
        { "a\rb", "a\\rb" },
        { "\xc2\x85", "\\u0085" },
        { "\xe2\x80\x8b", "\\u200b" },
        { "\xf4\x8f\xbf\xbd", "\\U0010fffd" },
    };
    for (const auto& [subject, expected] : special) {
        bob.send ("PUB " + subject + " 0\r\n\r\n");
        EXPECT_EQ (bob.take (), violation ("Publish to \"" + expected + "\""));
    }
}

TEST (ClientPermissions, Subscribe) {
    PermissionRules rules;
    rules.subscribeAllow = { "a.*", "b q1" };
    Hub hub;
    ClientSettings settings{ twoUsers (rules) };
    settings.maxSubscriptions = 2;
    TestClient bob{ hub, AS_BOB, settings };
    bob.send (
    "SUB a.* 1\r\nSUB b q1 2\r\nSUB a.> 3\r\nSUB b q2 4\r\nSUB a.x 5\r\n");
    EXPECT_EQ (bob.take (),
    violation ("Subscription to \"a.>\"") +
    violation ("Subscription to \"b\" using queue \"q2\"") +
    "-ERR 'maximum subscriptions exceeded'\r\n");
    EXPECT_EQ (hub.accounts.global ().subscribers ().count (*bob.output), 2u);
}

TEST (ClientPermissions, DeniedSubjectsAreFiltered) {
    PermissionRules rules;
    rules.subscribeDeny = { "a.no" };
    Hub hub;
    TestClient bob{ hub, AS_BOB, { twoUsers (rules) } };
    TestClient eve{ hub, AS_EVE, { twoUsers (rules) } };
    TestClient other{ hub, AS_EVE, { twoUsers (rules) } };
    bob.send ("SUB a.* 1\r\nSUB a.* q 2\r\n");
    eve.send ("SUB r 1\r\nPUB a.no r 0\r\n\r\nPUB a.yes 0\r\n\r\n");
    EXPECT_EQ (bob.take (), "MSG a.yes 1 0\r\n\r\nMSG a.yes 2 0\r\n\r\n");
    // As if there were no subscription.
    EXPECT_TRUE (eve.take ().starts_with ("HMSG r 1 "));
    // Queue groups always pick a member that may have the message.
    other.send ("SUB a.* q 2\r\n");
    std::string expected;
    for (int i = 0; i < 20; i++) {
        eve.send ("PUB a.no 0\r\n\r\n");
        expected += "MSG a.no 2 0\r\n\r\n";
    }
    EXPECT_EQ (other.take (), expected);
    EXPECT_EQ (bob.take (), "");
}

TEST (ClientPermissions, Responses) {
    PermissionRules rules;
    rules.responses = { 2, std::chrono::minutes (1) };
    Hub hub;
    TestClient bob{ hub, AS_BOB, { twoUsers (rules) } };
    TestClient eve{ hub, AS_EVE, { twoUsers (rules) } };
    bob.send ("SUB q 1\r\nPUB r 0\r\n\r\n");
    eve.send ("SUB r 1\r\n");
    EXPECT_EQ (bob.take (), violation ("Publish to \"r\""));
    eve.send ("PUB q r 0\r\n\r\n");
    bob.take ();
    bob.send ("PUB r 0\r\n\r\nPUB r 0\r\n\r\nPUB r 0\r\n\r\n");
    EXPECT_EQ (eve.take (), "MSG r 1 0\r\n\r\nMSG r 1 0\r\n\r\n");
    EXPECT_EQ (bob.take (), violation ("Publish to \"r\""));
}

TEST_F (ClientTest, SomeSubjectsAreReserved) {
    alice.send ("SUB > 1\r\n");
    for (const auto* reply : { "$JS.API.X", "$JS.x", "_R_.", "_R_.a", "_GR_.a", "$GR.a" }) {
        bob.send ("PUB a " + std::string (reply) + " 0\r\n\r\n");
        EXPECT_EQ (bob.take (),
        violation ("Publish with Reply of \"" + std::string (reply) + "\""));
    }
    for (const auto* subject : { "$NRG.a", "_GR_.a", "_GR_.a.b", "$GR.a" }) {
        bob.send ("PUB " + std::string (subject) + " 0\r\n\r\n");
        EXPECT_EQ (bob.take (), violation ("Publish to \"" + std::string (subject) + "\""));
    }
    bob.send ("SUB a _sys_ 1\r\n");
    EXPECT_EQ (bob.take (), violation ("Subscription to \"a\" using queue \"_sys_\""));
    EXPECT_EQ (alice.take (), "");
    // These are not.
    bob.send ("PUB a $JS. 0\r\n\r\n");
    EXPECT_EQ (bob.take (), "");
    EXPECT_EQ (alice.take (), "MSG a 1 $JS. 0\r\n\r\n");
    for (const auto* subject : { "$NRG", "$GR", "$JS.API.X", "_R_.a", "$SYS.a" }) {
        bob.send ("PUB " + std::string (subject) + " 0\r\n\r\n");
        EXPECT_EQ (bob.take (), "");
        EXPECT_EQ (alice.take (), "MSG " + std::string (subject) + " 1 0\r\n\r\n");
    }
}

TEST (ClientLogin, EncryptedPasswordsAreNotCheckedWithoutConnect) {
    Credentials credentials;
    // An empty password, so this fails if it is checked after all.
    credentials.users["CN=bob"] = {
        "$2b$04$abcdefghijklmnopqrstuubyCG3zY1GIXMyxfivm.ClDiInHzxjiq"
    };
    credentials.users["guest"]  = {};
    credentials.defaultUser     = "guest";
    credentials.fromCertificate = true;
    Hub hub;
    TestClient client{ hub, "", { credentials } };
    client.client.setCertificate (CertificateNames{ { "CN=bob" }, {}, {} });
    EXPECT_FALSE (client.send ("PING\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n");
}

TEST (ClientPermissions, RefusedMessagesDoNotFillTheCacheOfRoutes) {
    PermissionRules rules;
    rules.publishAllow = { "ok" };
    Hub hub;
    TestClient bob{ hub, AS_BOB, { twoUsers (rules) } };
    bob.send ("PUB ok 0\r\n\r\n");
    EXPECT_EQ (hub.shard.routes (hub.accounts.global ())->size (), 1u);
    bob.send ("PUB no 0\r\n\r\nPUB $NRG.a 0\r\n\r\nPUB ok _R_.a 0\r\n\r\nPUB "
              "n.* 0\r\n\r\n");
    EXPECT_EQ (hub.shard.routes (hub.accounts.global ())->size (), 1u);
}

// nats-server refuses these as well. The client would share its subjects with
// others, although it asked for its own.
TEST (ClientLogin, RefusesToChooseAnAccount) {
    for (const auto* options : { "{\"account\":\"x\"}", "{\"new_account\":true}" }) {
        Hub hub;
        TestClient client{ hub, options };
        EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n") << options;
        EXPECT_FALSE (client.send ("PING\r\n"));
    }
    for (const auto* options : { "{\"verbose\":false,\"account\":\"\"}",
         "{\"verbose\":false,\"new_account\":false}" }) {
        Hub hub;
        TestClient client{ hub, options };
        client.send ("PING\r\n");
        EXPECT_EQ (client.take (), "PONG\r\n") << options;
    }
}

namespace {

// Two users in A, one in B, and one without an account.
Credentials usersInAccounts () {
    Credentials credentials;
    credentials.users["a1"]     = { "p", {}, true, "A" };
    credentials.users["a2"]     = { "p", {}, true, "A" };
    credentials.users["b"]      = { "p", {}, true, "B" };
    credentials.users["nobody"] = { "p" };
    return credentials;
}

std::string as (const std::string& user) {
    return "{\"verbose\":false,\"pedantic\":false,\"protocol\":1,\"user\":\"" +
    user + "\",\"pass\":\"p\"}";
}

} // namespace

TEST (ClientAccounts, DoNotSeeEachOther) {
    Hub hub{ Accounts{ { { "A" }, { "B" } } } };
    const ClientSettings settings{ usersInAccounts () };
    TestClient a1{ hub, as ("a1"), settings }, a2{ hub, as ("a2"), settings },
    b{ hub, as ("b"), settings }, nobody{ hub, as ("nobody"), settings };
    for (auto* client : { &a1, &a2, &b, &nobody }) {
        client->send ("SUB x 1\r\nSUB > 2\r\nSUB x group 3\r\n");
    }
    a1.send ("PUB x 1\r\nA\r\n");
    EXPECT_TRUE (a2.take ().contains ("MSG x 1 1\r\nA\r\n"));
    EXPECT_EQ (b.take (), "");
    EXPECT_EQ (nobody.take (), "");
    nobody.send ("PUB x 1\r\nG\r\n");
    EXPECT_TRUE (nobody.take ().contains ("MSG x 1 1\r\nG\r\n"));
    a1.take ();
    EXPECT_EQ (a2.take () + b.take (), "");
}

TEST (ClientAccounts, NoRespondersOnlyCountsTheOwnAccount) {
    Hub hub{ Accounts{ { { "A" }, { "B" } } } };
    const ClientSettings settings{ usersInAccounts () };
    TestClient a{ hub, as ("a1"), settings }, b{ hub, as ("b"), settings };
    a.send ("SUB help 1\r\n");
    b.send ("CONNECT {\"headers\":true,\"no_responders\":true}\r\nSUB r "
            "1\r\nPUB help r 0\r\n\r\n");
    EXPECT_TRUE (b.take ().starts_with ("HMSG r 1 "));
    EXPECT_EQ (a.take (), "");
}

TEST (ClientAccounts, ASecondLoginMovesTheClient) {
    Hub hub{ Accounts{ { { "A", { .maxConnections = 1 } },
    { "B", { .maxConnections = 1, .maxSubscriptions = 1, .maxPayload = 5 } } } } };
    Account &accountA = hub.accounts.at ("A"), &accountB = hub.accounts.at ("B");
    const ClientSettings settings{ usersInAccounts () };
    TestClient client{ hub, as ("a1"), settings };
    client.send ("SUB x 1\r\nPUB x 6\r\n123456\r\n");
    EXPECT_EQ (client.take (), "MSG x 1 6\r\n123456\r\n");
    // The account has room for itself.
    client.send ("CONNECT " + as ("a2") + "\r\nPING\r\n");
    EXPECT_TRUE (client.take ().contains ("\"remote_account\":\"A\""));
    EXPECT_EQ (accountA.connectionCount (), 1u);
    client.send ("SUB x 1\r\nCONNECT " + as ("b") + "\r\nSUB y 1\r\nSUB z 2\r\n");
    EXPECT_EQ (client.take (), "-ERR 'maximum subscriptions exceeded'\r\n");
    EXPECT_EQ (accountA.connectionCount (), 0u);
    EXPECT_EQ (accountA.subscribers ().count (*client.output), 0u);
    EXPECT_EQ (accountB.connectionCount (), 1u);
    EXPECT_EQ (accountB.subscribers ().count (*client.output), 1u);

    // Moving to a full account ends the connection, and frees the old place.
    {
        TestClient other{ hub, as ("a1"), settings };
        EXPECT_FALSE (other.send ("CONNECT " + as ("b") + "\r\nPUB y 0\r\n\r\n"));
        EXPECT_EQ (other.take (), "-ERR 'maximum account active connections exceeded'\r\n");
        EXPECT_EQ (accountA.connectionCount (), 0u);
    }
    EXPECT_EQ (accountB.connectionCount (), 1u);
    EXPECT_EQ (client.take (), "");
    EXPECT_FALSE (client.send ("PUB y 6\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Maximum Payload Violation'\r\n");
}

TEST (ClientAccounts, TheLowerLimitCounts) {
    Hub hub{ Accounts{ { { "A", { .maxSubscriptions = 5, .maxPayload = 20 } },
    { "B", { .maxSubscriptions = 1, .maxPayload = 0 } } } } };
    const ClientSettings settings{ usersInAccounts (), { .maxPayload = 10 }, 2 };
    TestClient a{ hub, as ("a1"), settings }, b{ hub, as ("b"), settings };
    a.send ("SUB x 1\r\nSUB y 2\r\nSUB z 3\r\nPING\r\n");
    const std::string answer = a.take ();
    EXPECT_TRUE (
    answer.starts_with ("-ERR 'maximum subscriptions exceeded'\r\nPONG\r\n"));
    EXPECT_TRUE (answer.contains ("\"max_payload\":10,"));
    EXPECT_TRUE (b.send ("PUB x 0\r\n\r\nPING\r\n"));
    EXPECT_TRUE (b.take ().contains ("\"max_payload\":0,"));
    EXPECT_FALSE (b.send ("PUB x 1\r\n"));
}

// Whatever a client starts with, it gets the reason and nothing else.
TEST (ClientAccounts, DefaultUserOfAFullAccount) {
    Hub hub{ Accounts{ { { "A", { .maxConnections = 1 } }, { "B" } } } };
    ClientSettings settings{ usersInAccounts () };
    settings.credentials.defaultUser = "a1";
    TestClient first{ hub, "", settings };
    EXPECT_EQ (hub.accounts.at ("A").connectionCount (), 0u);
    first.send ("SUB x 1\r\n");
    EXPECT_EQ (hub.accounts.at ("A").connectionCount (), 1u);
    for (const auto* input : { "PING\r\n", "SUB x 1\r\n", "UNSUB 1\r\n",
         "PUB x 0\r\n\r\n", "CONNECT {}\r\n" }) {
        TestClient client{ hub, "", settings };
        EXPECT_FALSE (client.send (input)) << input;
        EXPECT_EQ (client.take (), "-ERR 'maximum account active connections exceeded'\r\n")
        << input;
    }
    EXPECT_EQ (first.take (), "+OK\r\n");
}

TEST (ClientAccounts, ARefusedLoginTakesNoPlace) {
    Hub hub{ Accounts{
    { { "A", { .maxConnections = 1 } }, { "B", { .maxConnections = 1 } } } } };
    Account &accountA = hub.accounts.at ("A"), &accountB = hub.accounts.at ("B");
    const ClientSettings settings{ usersInAccounts () };
    const std::string refused = "-ERR 'Authorization Violation'\r\n";
    for (const std::string change :
    { "\"account\":\"x\"", "\"new_account\":true", "\"pass\":\"x\"" }) {
        const auto wrong = [&change] (const std::string& user) {
            std::string options = as (user);
            options.pop_back ();
            return options + "," + change + "}";
        };
        // Both clients are still there when the next one comes.
        TestClient first{ hub, wrong ("a1"), settings };
        EXPECT_EQ (first.take (), refused) << change;
        EXPECT_EQ (accountA.connectionCount (), 0u) << change;

        TestClient client{ hub, as ("a1"), settings };
        EXPECT_FALSE (client.send ("CONNECT " + wrong ("b") + "\r\n"));
        EXPECT_EQ (client.take (), refused) << change;
        EXPECT_EQ (accountB.connectionCount (), 0u) << change;

        TestClient valid{ hub, as ("b"), settings };
        EXPECT_TRUE (valid.send ("PING\r\n")) << change;
        EXPECT_TRUE (valid.take ().starts_with ("PONG\r\n")) << change;
        // It does not matter that the account is full.
        TestClient last{ hub, wrong ("b"), settings };
        EXPECT_EQ (last.take (), refused) << change;
    }
    EXPECT_EQ (accountA.connectionCount () + accountB.connectionCount (), 0u);
}
