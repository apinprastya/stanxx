#include "client.h"
#include "server.h"
#include "subscriber.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

class Handler : public SubscriberManagerHandler {
    public:
    SubscriberManager manager;
    SubscriberManager* getSubscriberManager () override {
        return &manager;
    }
};

struct TestClient : public MessageSink {
    std::string output;
    Client client;

    explicit TestClient (Handler& handler)
    : client ("test", 0, this, &handler) {
    }
    void queue (std::vector<char>&& data) override {
        output.append (data.begin (), data.end ());
    }
    bool send (std::string_view input) {
        return client.read (std::span (input.data (), input.size ()));
    }
    std::string take () {
        return std::exchange (output, {});
    }
};

class ClientTest : public ::testing::Test {
    protected:
    Handler handler;
    TestClient alice{ handler };
    TestClient bob{ handler };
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
        TestClient carol{ handler };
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
        TestClient client{ handler };
        EXPECT_FALSE (client.send (invalid)) << invalid;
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
