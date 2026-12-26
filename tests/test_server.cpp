#include "server.h"
#include "subscriber.h"
#include "transport_tcp.h"
#include <array>
#include <asio.hpp>
#include <atomic>
#include <csignal>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <sys/socket.h>
#include <thread>

using namespace stanxx;
using asio::ip::tcp;

namespace {

// Blocking client. Reads give up after 5 seconds, so a bug fails the test
// instead of hanging it.
class TestSocket {
    public:
    // Sends no CONNECT when `options` is empty.
    explicit TestSocket (uint16_t port, const std::string& options = "{\"verbose\":false}")
    : _socket (_ioContext) {
        _socket.connect ({ asio::ip::address_v4::loopback (), port });
        _socket.set_option (tcp::no_delay (true));
        const timeval timeout{ 5, 0 };
        ::setsockopt (_socket.native_handle (), SOL_SOCKET, SO_RCVTIMEO,
        &timeout, sizeof (timeout));
        info = readLine ();
        if (!options.empty ()) {
            send ("CONNECT " + options + "\r\n");
        }
    }

    void send (std::string_view data) {
        asio::write (_socket, asio::buffer (data));
    }
    // Returns less when the connection ends or the timeout passes.
    std::string read (size_t size) {
        while (_buffer.size () - _used < size && receive ()) {
        }
        const std::string result = _buffer.substr (_used, size);
        _used += result.size ();
        return result;
    }
    std::string readLine () {
        size_t end;
        while ((end = _buffer.find ('\n', _used)) == std::string::npos && receive ()) {
        }
        return end == std::string::npos ? "" : read (end + 1 - _used);
    }
    std::string readToEnd () {
        while (receive ()) {
        }
        return read (_buffer.size () - _used);
    }
    bool closedByServer () const {
        return _closed;
    }
    // Waits until the server has handled everything sent so far.
    void sync () {
        send ("PING\r\n");
        ASSERT_EQ (readLine (), "PONG\r\n");
    }
    void finishSending () {
        _socket.shutdown (tcp::socket::shutdown_send);
    }
    void reset () {
        _socket.set_option (asio::socket_base::linger (true, 0));
        _socket.close ();
    }

    std::string info;

    private:
    asio::io_context _ioContext;
    tcp::socket _socket;
    std::string _buffer;
    // Bytes of _buffer already returned.
    size_t _used{};
    bool _closed{};

    bool receive () {
        char data[65536];
        const ssize_t size = ::recv (_socket.native_handle (), data, sizeof (data), 0);
        if (size <= 0) {
            _closed = size == 0 || errno == ECONNRESET;
            return false;
        }
        _buffer.erase (0, std::exchange (_used, 0));
        _buffer.append (data, size);
        return true;
    }
};

class RunningServer {
    public:
    explicit RunningServer (ConnectionLimits limits = {},
    size_t threads                                  = 4,
    Credentials credentials                         = {},
    std::string name                                = {})
    : server (limits, threads, std::move (credentials), std::move (name)) {
        server.listen ("127.0.0.1", 0);
        port    = server.port ();
        _thread = std::thread ([this] { server.run (); });
    }
    ~RunningServer () {
        stop ();
    }
    void stop () {
        if (_thread.joinable ()) {
            server.stop ();
            _thread.join ();
        }
    }

    Server server;
    uint16_t port{};

    private:
    std::thread _thread;
};

std::string publish (const std::string& subject, const std::string& payload) {
    return "PUB " + subject + " " + std::to_string (payload.size ()) + "\r\n" +
    payload + "\r\n";
}

} // namespace

TEST (Server, InfoDescribesTheConnection) {
    RunningServer running;
    TestSocket first (running.port), second (running.port);
    ASSERT_TRUE (first.info.starts_with ("INFO "));
    const auto a = nlohmann::json::parse (first.info.substr (5));
    const auto b = nlohmann::json::parse (second.info.substr (5));
    EXPECT_NE (a["client_id"], b["client_id"]);
    EXPECT_EQ (a["client_ip"], "127.0.0.1");
    EXPECT_EQ (a["port"], running.port);
    EXPECT_EQ (a["max_payload"], 1048576);
    EXPECT_FALSE (a["server_id"].get<std::string> ().empty ());
}

TEST (Server, DeliversBetweenConnections) {
    RunningServer running;
    TestSocket subscriber (running.port), publisher (running.port);
    subscriber.send ("SUB a.> 1\r\n");
    subscriber.sync ();
    publisher.send (publish ("a.b", "hello"));
    const std::string expected = "MSG a.b 1 5\r\nhello\r\n";
    EXPECT_EQ (subscriber.read (expected.size ()), expected);
}

TEST (Server, SendsTheErrorBeforeClosing) {
    RunningServer running;
    TestSocket socket (running.port);
    socket.send ("BOGUS\r\n");
    EXPECT_EQ (socket.readToEnd (), "-ERR 'Unknown Protocol Operation'\r\n");
    EXPECT_TRUE (socket.closedByServer ());
}

TEST (Server, SendsEverythingQueuedWhenTheClientStopsSending) {
    RunningServer running;
    TestSocket socket (running.port);
    const std::string payload (100000, 'x');
    std::string input = "SUB a 1\r\n";
    for (int i = 0; i < 50; i++) {
        input += publish ("a", payload);
    }
    socket.send (input);
    socket.finishSending ();
    std::string expected;
    for (int i = 0; i < 50; i++) {
        expected += "MSG a 1 100000\r\n" + payload + "\r\n";
    }
    EXPECT_TRUE (socket.readToEnd () == expected);
    EXPECT_TRUE (socket.closedByServer ());
}

TEST (Server, KeepsOrderAndContentForAClientThatReadsLate) {
    RunningServer running;
    TestSocket subscriber (running.port), publisher (running.port);
    subscriber.send ("SUB a 1\r\n");
    subscriber.sync ();
    std::string input, expected;
    for (int i = 0; i < 2000; i++) {
        const std::string payload = std::to_string (i) + std::string (8000, '.');
        input += publish ("a", payload);
        expected += "MSG a 1 " + std::to_string (payload.size ()) + "\r\n" + payload + "\r\n";
    }
    publisher.send (input);
    publisher.sync ();
    EXPECT_TRUE (subscriber.read (expected.size ()) == expected);
}

TEST (Server, SurvivesClientsLeavingInAnyWay) {
    RunningServer running;
    TestSocket stays (running.port);
    stays.send ("SUB a 1\r\n");
    stays.sync ();
    const std::string message (1000, 'x');
    for (int i = 0; i < 100; i++) {
        TestSocket leaves (running.port);
        leaves.send ("SUB a 1\r\nSUB > 2\r\n" + publish ("other", message));
        if (i % 2 == 0) {
            // Unread data, and a reset while the server may be writing.
            leaves.send (publish ("other", message));
            leaves.reset ();
        }
    }
    TestSocket publisher (running.port);
    publisher.send (publish ("a", "hi"));
    const std::string expected = "MSG a 1 2\r\nhi\r\n";
    EXPECT_EQ (stays.read (expected.size ()), expected);
    stays.sync ();
}

TEST (Server, DisconnectsOnlyTheSlowConsumer) {
    RunningServer running ({ .maxPending = 1024 * 1024 });
    TestSocket slow (running.port), publisher (running.port);
    slow.send ("SUB a 1\r\n");
    slow.sync ();
    // Much more than the limit and the socket buffers can hold.
    const std::string message = publish ("a", std::string (100000, 'x'));
    for (int i = 0; i < 400; i++) {
        publisher.send (message);
    }
    publisher.sync ();
    EXPECT_LT (slow.readToEnd ().size (), 400u * 100000u);
    EXPECT_TRUE (slow.closedByServer ());
}

TEST (Server, StopDoesNotWaitForeverForAClientThatDoesNotRead) {
    RunningServer running ({ .flushTimeout = std::chrono::milliseconds (200) });
    TestSocket stuck (running.port), publisher (running.port);
    stuck.send ("SUB a 1\r\n");
    stuck.sync ();
    for (int i = 0; i < 300; i++) {
        publisher.send (publish ("a", std::string (100000, 'x')));
    }
    publisher.sync ();
    const auto start = std::chrono::steady_clock::now ();
    running.stop ();
    const auto elapsed = std::chrono::steady_clock::now () - start;
    EXPECT_GE (elapsed, std::chrono::milliseconds (150));
    EXPECT_LT (elapsed, std::chrono::seconds (3));
}

TEST (Server, StopClosesConnectionsAndThePort) {
    RunningServer running;
    TestSocket socket (running.port);
    socket.send ("SUB a 1\r\n");
    socket.sync ();
    running.stop ();
    EXPECT_EQ (socket.readToEnd (), "");
    EXPECT_TRUE (socket.closedByServer ());
    EXPECT_THROW (TestSocket{ running.port }, std::system_error);
}

TEST (Server, SignalStopsTheServer) {
    Server server;
    server.listen ("127.0.0.1", 0);
    std::thread thread ([&server] { server.run (); });
    // The greeting proves that run () has installed the signal handler.
    TestSocket socket (server.port ());
    ::kill (::getpid (), SIGTERM);
    thread.join ();
    EXPECT_EQ (socket.readToEnd (), "");
}

TEST (Server, CanBeDestroyedWithOpenConnections) {
    asio::io_context ioContext;
    tcp::socket socket (ioContext);
    {
        SubscriberManager manager;
        TransportTcp transport (manager, {}, 1);
        transport.listen ("127.0.0.1", 0);
        socket.connect ({ asio::ip::address_v4::loopback (), transport.port () });
        asio::write (socket, asio::buffer (std::string_view ("SUB a 1\r\n")));
        transport.context ().run_for (std::chrono::milliseconds (100));
        EXPECT_EQ (manager.match ("a").subscribers.size (), 1u);
    }
    char data[1024];
    asio::error_code error;
    EXPECT_GT (asio::read (socket, asio::buffer (data), error), 0u);
    EXPECT_TRUE (error);
}

TEST (Server, ReportsAnAddressInUse) {
    RunningServer running;
    Server second;
    EXPECT_THROW (second.listen ("127.0.0.1", running.port), std::system_error);
}

TEST (Server, DisconnectsASilentClient) {
    RunningServer running ({ .pingInterval = std::chrono::milliseconds (100) });
    TestSocket silent (running.port);
    EXPECT_EQ (silent.readToEnd (), "PING\r\nPING\r\n-ERR 'Stale Connection'\r\n");
    EXPECT_TRUE (silent.closedByServer ());
}

TEST (Server, KeepsAClientThatAnswersPings) {
    RunningServer running ({ .pingInterval = std::chrono::milliseconds (100) });
    TestSocket socket (running.port);
    for (int i = 0; i < 8; i++) {
        ASSERT_EQ (socket.readLine (), "PING\r\n") << i;
        socket.send ("PONG\r\n");
    }
}

TEST (Server, StopDoesNotWaitForThePingTimer) {
    RunningServer running;
    TestSocket socket (running.port);
    const auto start = std::chrono::steady_clock::now ();
    running.stop ();
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::seconds (1));
}

TEST (Server, KeepsTheOrderOfEveryPublisherAcrossThreads) {
    RunningServer running;
    constexpr int PUBLISHERS = 6, MESSAGES = 20000;
    TestSocket first (running.port), second (running.port);
    for (auto* subscriber : { &first, &second }) {
        subscriber->send ("SUB a.> 1\r\n");
        subscriber->sync ();
    }
    std::vector<std::jthread> threads;
    for (int p = 0; p < PUBLISHERS; p++) {
        threads.emplace_back ([p, port = running.port] {
            TestSocket publisher (port);
            std::string input;
            for (int i = 0; i < MESSAGES; i++) {
                input += publish ("a." + std::to_string (p), std::to_string (i));
            }
            publisher.send (input);
            publisher.sync ();
        });
    }
    for (auto* subscriber : { &first, &second }) {
        std::array<int, PUBLISHERS> next{};
        for (int i = 0; i < PUBLISHERS * MESSAGES; i++) {
            const std::string header  = subscriber->readLine ();
            const std::string payload = subscriber->readLine ();
            ASSERT_TRUE (header.starts_with ("MSG a.")) << header;
            const int publisher = header[6] - '0';
            ASSERT_EQ (payload, std::to_string (next[publisher]++) + "\r\n");
        }
    }
}

TEST (Server, SlowsAPublisherDownInsteadOfDroppingItsSubscriber) {
    RunningServer running (
    { .maxPending = 4 * 1024 * 1024, .maxStall = std::chrono::seconds (5) });
    TestSocket subscriber (running.port);
    subscriber.send ("SUB a 1\r\n");
    subscriber.sync ();
    // Many times the limit, to a subscriber that takes a break at times.
    constexpr size_t MESSAGES = 1000;
    const std::string message = publish ("a", std::string (100000, 'x'));
    std::jthread thread ([&, port = running.port] {
        TestSocket publisher (port);
        for (size_t i = 0; i < MESSAGES; i++) {
            publisher.send (message);
        }
        publisher.finishSending ();
        publisher.readToEnd ();
    });
    const size_t size = std::string ("MSG a 1 100000\r\n\r\n").size () + 100000;
    for (size_t i = 0; i < MESSAGES; i++) {
        ASSERT_EQ (subscriber.read (size).size (), size) << i;
        if (i % 100 == 0) {
            std::this_thread::sleep_for (std::chrono::milliseconds (20));
        }
    }
}

TEST (Server, QueueGroupAcrossThreadsDeliversEachMessageOnce) {
    RunningServer running;
    constexpr size_t MESSAGES = 5000;
    std::vector<std::unique_ptr<TestSocket>> workers;
    for (int i = 0; i < 5; i++) {
        workers.push_back (std::make_unique<TestSocket> (running.port));
        workers.back ()->send ("SUB jobs g 1\r\n");
        workers.back ()->sync ();
    }
    TestSocket publisher (running.port);
    std::string input;
    for (size_t i = 0; i < MESSAGES; i++) {
        input += publish ("jobs", "x");
    }
    publisher.send (input);
    publisher.sync ();
    running.stop ();
    const size_t size = std::string ("MSG jobs 1 1\r\nx\r\n").size ();
    size_t total      = 0;
    for (auto& worker : workers) {
        const size_t received = worker->readToEnd ().size ();
        EXPECT_GT (received, 0u);
        total += received;
    }
    EXPECT_EQ (total, MESSAGES * size);
}

TEST (Server, SubscriptionsChangeWhileOthersPublish) {
    RunningServer running;
    std::atomic<bool> done{};
    std::vector<std::jthread> publishers;
    for (int p = 0; p < 3; p++) {
        publishers.emplace_back ([&, port = running.port] {
            TestSocket publisher (port);
            while (!done) {
                std::string input;
                for (int i = 0; i < 200; i++) {
                    input += publish ("a.b", "x");
                }
                publisher.send (input);
                publisher.sync ();
            }
        });
    }
    for (int i = 0; i < 100; i++) {
        TestSocket subscriber (running.port);
        // More than 5 can arrive, when they are published before the UNSUB.
        subscriber.send ("SUB a.* 1\r\nUNSUB 1 5\r\n");
        for (int n = 0; n < 5; n++) {
            ASSERT_EQ (subscriber.readLine (), "MSG a.b 1 1\r\n");
            ASSERT_EQ (subscriber.readLine (), "x\r\n");
        }
        // But the messages end.
        subscriber.send ("PING\r\n");
        std::string line;
        while ((line = subscriber.readLine ()) == "MSG a.b 1 1\r\n") {
            ASSERT_EQ (subscriber.readLine (), "x\r\n");
        }
        ASSERT_EQ (line, "PONG\r\n");
        // Leaves in the middle of the next ones.
        subscriber.send ("SUB > 2\r\n");
        subscriber.readLine ();
    }
    done = true;
}

TEST (Server, OneMessageForTooManySubscriptionsOnlyCostsTheirOwner) {
    for (const size_t threads : { 1, 4 }) {
        RunningServer running ({ .maxPending = 4 * 1024 * 1024 }, threads);
        TestSocket greedy (running.port), normal (running.port),
        publisher (running.port);
        std::string subscribe;
        for (int i = 0; i < 1000; i++) {
            subscribe += "SUB a " + std::to_string (i) + "\r\n";
        }
        greedy.send (subscribe);
        greedy.sync ();
        normal.send ("SUB a 1\r\n");
        normal.sync ();
        // 1 GB in total for the greedy one.
        publisher.send (publish ("a", std::string (1000000, 'x')));
        publisher.sync ();
        const size_t size = std::string ("MSG a 1 1000000\r\n\r\n").size () + 1000000;
        EXPECT_EQ (normal.read (size).size (), size);
        EXPECT_LT (greedy.readToEnd ().size (), 100u * 1000000u);
        EXPECT_TRUE (greedy.closedByServer ());
        normal.sync ();
    }
}

TEST (Server, RequiresALoginWhenConfigured) {
    RunningServer running ({ .loginTimeout = std::chrono::milliseconds (300) },
    2, { "bob", "s3cret", {} });
    TestSocket good (running.port, R"({"verbose":false,"user":"bob","pass":"s3cret"})");
    EXPECT_EQ (nlohmann::json::parse (good.info.substr (5))["auth_required"], true);
    good.sync ();

    TestSocket bad (running.port, R"({"verbose":false,"user":"bob","pass":"x"})");
    EXPECT_EQ (bad.readToEnd (), "-ERR 'Authorization Violation'\r\n");
    EXPECT_TRUE (bad.closedByServer ());

    TestSocket silent (running.port, "");
    EXPECT_EQ (silent.readToEnd (), "-ERR 'Authentication Timeout'\r\n");
    EXPECT_TRUE (silent.closedByServer ());

    // The time is over for this one too, but it has logged in.
    good.sync ();
}

// Closing at once would reset the connection when the client sends something,
// and that can destroy the error before the client has read it.
TEST (Server, WaitsForTheClientAfterATimeoutError) {
    RunningServer silence ({ .flushTimeout = std::chrono::seconds (30),
    .pingInterval                          = std::chrono::milliseconds (50) });
    RunningServer login ({ .flushTimeout = std::chrono::seconds (30),
                         .loginTimeout   = std::chrono::milliseconds (100) },
    2, { "bob", "s3cret", {} });
    for (const auto& [port, error] :
    { std::pair{ silence.port, "PING\r\nPING\r\n-ERR 'Stale Connection'\r\n" },
    std::pair{ login.port, "-ERR 'Authentication Timeout'\r\n" } }) {
        TestSocket client (port, "");
        // The server is done, but still accepts input.
        EXPECT_EQ (client.readToEnd (), error);
        EXPECT_TRUE (client.closedByServer ());
        EXPECT_NO_THROW ({
            for (int i = 0; i < 5; i++) {
                client.send ("PING\r\n");
                std::this_thread::sleep_for (std::chrono::milliseconds (20));
            }
        })
        << error;
    }
}

TEST (Server, NeedsNoLoginWithoutCredentials) {
    RunningServer running ({ .loginTimeout = std::chrono::milliseconds (20) });
    TestSocket socket (running.port, "");
    EXPECT_FALSE (nlohmann::json::parse (socket.info.substr (5)).contains ("auth_required"));
    std::this_thread::sleep_for (std::chrono::milliseconds (100));
    socket.send ("CONNECT {\"verbose\":false}\r\n");
    socket.sync ();
}

TEST (Server, StopDoesNotWaitForTheLoginTimer) {
    RunningServer running (
    { .loginTimeout = std::chrono::minutes (1) }, 2, { {}, {}, "t0ken" });
    TestSocket silent (running.port, "");
    const auto start = std::chrono::steady_clock::now ();
    running.stop ();
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::seconds (10));
}

TEST (Server, ListensOnHostNamesAndReportsForeignAddresses) {
    Server named;
    named.listen ("localhost", 0);
    EXPECT_NE (named.port (), 0);
    // Reserved for documentation, so no machine has it.
    Server foreign;
    EXPECT_THROW (foreign.listen ("192.0.2.1", 0), std::system_error);
}

TEST (Server, EveryServerHasItsOwnNameAndId) {
    RunningServer first, second;
    RunningServer named ({}, 1, {}, "one");
    const auto info = [] (const RunningServer& running) {
        return nlohmann::json::parse (TestSocket (running.port).info.substr (5));
    };
    EXPECT_NE (info (first)["server_id"], info (second)["server_id"]);
    EXPECT_EQ (info (first)["server_id"], info (first)["server_name"]);
    EXPECT_EQ (info (named)["server_name"], "one");
}

TEST (Server, TurnsAwayConnectionsOverTheLimit) {
    RunningServer running ({ .maxConnections = 2 });
    std::optional<TestSocket> first (std::in_place, running.port);
    TestSocket second (running.port);
    first->sync ();
    second.sync ();

    TestSocket third (running.port, "");
    EXPECT_TRUE (third.info.starts_with ("INFO "));
    EXPECT_EQ (third.readToEnd (), "-ERR 'maximum connections exceeded'\r\n");
    EXPECT_TRUE (third.closedByServer ());
    second.sync ();

    // There is room again soon after one has left.
    first.reset ();
    std::string answer;
    for (int i = 0; i < 100 && answer != "PONG\r\n"; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
        TestSocket next (running.port, "");
        try {
            next.send ("CONNECT {\"verbose\":false}\r\nPING\r\n");
        } catch (const std::system_error&) {
            continue; // Already turned away.
        }
        answer = next.readLine ();
    }
    EXPECT_EQ (answer, "PONG\r\n");
}

namespace {
const std::string NEW_CLIENT = R"({"verbose":false,"protocol":1})";
} // namespace

TEST (Server, LameDuckModeMovesTheClientsBeforeItStops) {
    Server server ({ .lameDuckGracePeriod = std::chrono::milliseconds (300),
                   .lameDuckDuration      = std::chrono::milliseconds (900) },
    3);
    server.listen ("127.0.0.1", 0);
    std::thread thread ([&server] { server.run (); });
    std::vector<std::unique_ptr<TestSocket>> clients;
    for (int i = 0; i < 6; i++) {
        clients.push_back (std::make_unique<TestSocket> (server.port (), NEW_CLIENT));
        clients.back ()->send ("PING\r\n");
        EXPECT_EQ (clients.back ()->readLine (), "PONG\r\n");
        EXPECT_TRUE (clients.back ()->readLine ().starts_with ("INFO "));
    }
    const auto start = std::chrono::steady_clock::now ();
    ::kill (::getpid (), SIGUSR2);
    for (auto& client : clients) {
        const auto info = nlohmann::json::parse (client->readLine ().substr (5));
        EXPECT_EQ (info["ldm"], true);
    }
    // New clients can not get in, but the others still work.
    EXPECT_THROW (TestSocket (server.port ()), std::system_error);
    clients[0]->send ("SUB a 1\r\nPUB a 1\r\nx\r\n");
    EXPECT_EQ (clients[0]->readLine (), "MSG a 1 1\r\n");
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::milliseconds (300));
    // Asking twice changes nothing.
    server.startLameDuckMode ();
    thread.join ();
    const auto time = std::chrono::steady_clock::now () - start;
    // The grace period, and then 100 ms between the clients.
    EXPECT_GE (time, std::chrono::milliseconds (750));
    EXPECT_LT (time, std::chrono::seconds (5));
    for (auto& client : clients) {
        client->readToEnd ();
        EXPECT_TRUE (client->closedByServer ());
    }
}

TEST (Server, LameDuckModeEndsAtOnceWithoutClientsOrWithStop) {
    const auto start = std::chrono::steady_clock::now ();
    {
        Server empty;
        empty.listen ("127.0.0.1", 0);
        empty.startLameDuckMode ();
        empty.run ();
    }
    RunningServer running;
    TestSocket client (running.port);
    client.sync ();
    running.server.startLameDuckMode ();
    client.sync ();
    running.stop ();
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::seconds (5));
}

TEST (Server, SurvivesTheOtherSignalsOfNatsServer) {
    RunningServer running;
    TestSocket client (running.port);
    client.sync ();
    ::kill (::getpid (), SIGHUP);
    ::kill (::getpid (), SIGUSR1);
    std::this_thread::sleep_for (std::chrono::milliseconds (50));
    client.sync ();
}

// Closing at once would reset the connection, which can destroy the error
// before the client reads it.
TEST (Server, ErrorsReachAClientThatIsStillSending) {
    RunningServer running ({ .maxConnections = 1 });
    TestSocket first (running.port);
    first.sync ();
    for (int i = 0; i < 20; i++) {
        TestSocket refused (running.port, "");
        std::this_thread::sleep_for (std::chrono::milliseconds (2));
        refused.send ("CONNECT {\"verbose\":false}\r\n");
        std::this_thread::sleep_for (std::chrono::milliseconds (2));
        refused.send ("PING\r\n");
        ASSERT_EQ (refused.readToEnd (), "-ERR 'maximum connections exceeded'\r\n");
        ASSERT_TRUE (refused.closedByServer ());
    }
    first.send ("PUB a 5000000\r\n");
    first.send (std::string (5000000, 'x'));
    EXPECT_EQ (first.readToEnd (), "-ERR 'Maximum Payload Violation'\r\n");
}

TEST (Server, DoesNotWaitForeverForAClientThatIgnoresAnError) {
    RunningServer running ({ .flushTimeout = std::chrono::milliseconds (200) });
    TestSocket socket (running.port);
    socket.send ("BOGUS\r\n");
    EXPECT_EQ (socket.readToEnd (), "-ERR 'Unknown Protocol Operation'\r\n");
    // The server gives up, which sending shows sooner or later.
    EXPECT_THROW (
    {
        for (int i = 0; i < 100; i++) {
            std::this_thread::sleep_for (std::chrono::milliseconds (20));
            socket.send ("x");
        }
    },
    std::system_error);
}

TEST (Server, AConnectionCountsUntilItIsReallyClosed) {
    RunningServer running (
    { .maxConnections = 1, .flushTimeout = std::chrono::seconds (30) });
    std::optional<TestSocket> failed (std::in_place, running.port);
    failed->send ("BOGUS\r\n");
    EXPECT_EQ (failed->readToEnd (), "-ERR 'Unknown Protocol Operation'\r\n");
    // The server waits for this client to close its side.
    TestSocket refused (running.port, "");
    EXPECT_EQ (refused.readToEnd (), "-ERR 'maximum connections exceeded'\r\n");
    failed.reset ();
    std::this_thread::sleep_for (std::chrono::milliseconds (100));
    TestSocket next (running.port);
    next.sync ();
}

TEST (Server, StopDoesNotWaitForClientsThatIgnoreAnError) {
    RunningServer running (
    { .maxConnections = 1, .flushTimeout = std::chrono::seconds (30) });
    TestSocket failed (running.port);
    failed.send ("BOGUS\r\n");
    failed.readToEnd ();
    TestSocket refused (running.port, "");
    refused.readToEnd ();
    const auto start = std::chrono::steady_clock::now ();
    running.stop ();
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::seconds (10));
}

// Refused clients do not count, so waiting for them needs a limit of its own.
TEST (Server, OnlyWaitsForALimitedNumberOfRefusedClients) {
    RunningServer running (
    { .maxConnections = 1, .flushTimeout = std::chrono::seconds (30) }, 1);
    TestSocket first (running.port);
    first.sync ();
    std::vector<std::unique_ptr<TestSocket>> refused;
    for (int i = 0; i < 100; i++) {
        refused.push_back (std::make_unique<TestSocket> (running.port, ""));
        EXPECT_EQ (refused.back ()->readToEnd (), "-ERR 'maximum connections exceeded'\r\n");
    }
    // The server has closed the last one completely, which sending shows.
    EXPECT_THROW (
    {
        for (int i = 0; i < 20; i++) {
            refused.back ()->send ("x");
            std::this_thread::sleep_for (std::chrono::milliseconds (20));
        }
    },
    std::system_error);
    EXPECT_NO_THROW ({
        for (int i = 0; i < 5; i++) {
            refused.front ()->send ("x");
            std::this_thread::sleep_for (std::chrono::milliseconds (20));
        }
    });
}

namespace {

// Runs the server on this thread until the client got its INFO.
void waitForInfo (TransportTcp& transport, tcp::socket& client) {
    for (int i = 0; i < 1000 && client.available () == 0; i++) {
        transport.context ().poll ();
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    ASSERT_GT (client.available (), 0);
}

} // namespace

// Starts lame duck mode after every possible number of steps of accepting
// several clients at once: those that are served must always hear that they
// have to move. Without the other client, the server would stop at once.
// The second thread only starts with run (), so the announcement can be ahead
// of its new clients.
TEST (TransportTcp, LameDuckModeReachesClientsThatAreJustConnecting) {
    int served = 0;
    for (int steps = 0; steps < 15; steps++) {
        SubscriberManager manager;
        TransportTcp transport (manager,
        { .lameDuckGracePeriod = std::chrono::milliseconds (100),
        .lameDuckDuration      = std::chrono::milliseconds (200) },
        2);
        transport.listen ("127.0.0.1", 0);
        asio::io_context ioContext;
        const tcp::endpoint server (asio::ip::address_v4::loopback (), transport.port ());
        tcp::socket other (ioContext);
        other.connect (server);
        waitForInfo (transport, other);
        std::vector<tcp::socket> clients;
        for (int i = 0; i < 3; i++) {
            clients.emplace_back (ioContext).connect (server);
        }
        for (int i = 0; i < steps; i++) {
            transport.context ().poll_one ();
        }
        transport.startLameDuckMode ([&transport] { transport.stop (); });
        std::jthread thread ([&transport] { transport.run (); });

        // Both fail when the server did not accept the connection any more.
        asio::error_code error;
        const std::string input =
        "CONNECT {\"verbose\":false,\"protocol\":1}\r\nPING\r\n";
        for (auto& client : clients) {
            asio::write (client, asio::buffer (input), error);
        }
        for (auto& client : clients) {
            std::string output;
            asio::read (client, asio::dynamic_buffer (output), error);
            if (output.contains ("PONG")) {
                served++;
                EXPECT_TRUE (output.contains ("\"ldm\":true"))
                << steps << " steps: " << output;
            }
        }
    }
    EXPECT_GT (served, 0);
}

TEST (TransportTcp, StopRightAfterLameDuckModeDoesNotWait) {
    SubscriberManager manager;
    TransportTcp transport (manager,
    { .lameDuckGracePeriod = std::chrono::seconds (20),
    .lameDuckDuration      = std::chrono::seconds (40) },
    1);
    transport.listen ("127.0.0.1", 0);
    asio::io_context ioContext;
    tcp::socket client (ioContext);
    client.connect ({ asio::ip::address_v4::loopback (), transport.port () });
    waitForInfo (transport, client);
    bool finished = false;
    transport.startLameDuckMode ([&finished] { finished = true; });
    transport.stop ();
    const auto start = std::chrono::steady_clock::now ();
    transport.run ();
    EXPECT_LT (std::chrono::steady_clock::now () - start, std::chrono::seconds (10));
    EXPECT_FALSE (finished);
}

// The client goes stale while the server holds it back for a slow receiver.
TEST (Server, DisconnectsASilentClientThatWasHeldBack) {
    RunningServer running ({ .maxPending = 64 * 1024 * 1024,
    .maxStall                            = std::chrono::seconds (1),
    .pingInterval                        = std::chrono::milliseconds (100) });
    TestSocket receiver (running.port);
    for (int i = 0; i < 30; i++) {
        receiver.send ("SUB a " + std::to_string (i) + "\r\n");
    }
    receiver.sync ();
    TestSocket publisher (running.port);
    publisher.send (publish ("a", std::string (1024 * 1024, 'x')));
    // Does not read, but is not silent.
    std::jthread alive ([&receiver] (const std::stop_token& stop) {
        // Fails once the server gives up on this one too.
        try {
            while (!stop.stop_requested ()) {
                receiver.send ("PONG\r\n");
                std::this_thread::sleep_for (std::chrono::milliseconds (20));
            }
        } catch (const std::system_error&) {
        }
    });
    EXPECT_TRUE (
    publisher.readToEnd ().ends_with ("-ERR 'Stale Connection'\r\n"));
    EXPECT_TRUE (publisher.closedByServer ());
}

// Otherwise a signal just before run () would end the program at once.
TEST (Server, HandlesSignalsFromTheStart) {
    Server server ({}, 1);
    server.listen ("127.0.0.1", 0);
    std::raise (SIGTERM);
    server.run ();
}
