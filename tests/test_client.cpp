#include "client.h"
#include "shard.h"
#include "subscriber.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

struct Hub {
    SubscriberManager manager;
    Shard shard{ 0, 1, manager, SIZE_MAX, {} };
};

struct TestClient : public MessageSink {
    std::string received;
    size_t largestPart{};
    Hub& hub;
    std::shared_ptr<Output> output = std::make_shared<Output> (0, 1, this);
    Client client;

    explicit TestClient (Hub& hub,
    const std::string& options     = "{\"verbose\":false}",
    const Credentials* credentials = nullptr)
    : hub (hub), client ("test", hub.shard, output, credentials) {
        if (!options.empty ()) {
            send ("CONNECT " + options + "\r\n");
        }
    }
    void queue (Buffer&& data) override {
        largestPart = std::max (largestPart, data.size ());
        received += data.view ();
    }
    bool send (std::string_view input) {
        const bool result = client.read (std::span (input.data (), input.size ()));
        hub.shard.flush ();
        return result;
    }
    std::string take () {
        hub.shard.flush ();
        return std::exchange (received, {});
    }
};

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
                "1,\"account\":\"a\","
                "\"new_account\":true,\"headers\":true,\"no_responders\":true,"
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
    EXPECT_EQ (alice.client.getId (), "test");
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
    TestClient client{ hub, "", &credentials };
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
    TestClient client{ hub, "", &credentials };
    EXPECT_FALSE (
    client.send ("SUB > 1\r\nCONNECT {\"auth_token\":\"t0ken\"}\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n");
    EXPECT_TRUE (hub.manager.match ("a").subscribers.empty ());
}

TEST (ClientLogin, LaterConnectIsCheckedToo) {
    const Credentials credentials{ {}, {}, "t0ken" };
    Hub hub;
    TestClient client{ hub, R"({"verbose":false,"auth_token":"t0ken"})", &credentials };
    EXPECT_TRUE (client.send ("CONNECT {}\r\nPING\r\n"));
    EXPECT_EQ (client.take (), "PONG\r\n");
    EXPECT_FALSE (client.send ("CONNECT {\"auth_token\":\"x\"}\r\nPING\r\n"));
    EXPECT_EQ (client.take (), "-ERR 'Authorization Violation'\r\n");
}

TEST (ClientLogin, NotNeededWithoutCredentials) {
    const Credentials credentials;
    Hub hub;
    TestClient client{ hub, R"({"verbose":false,"user":"any","pass":"thing"})", &credentials };
    EXPECT_TRUE (client.send ("PING\r\n"));
    EXPECT_EQ (client.take (), "PONG\r\n");
}
