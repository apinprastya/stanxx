#include "server.h"
#include "subscriber.h"
#include <asio.hpp>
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
    explicit TestSocket (uint16_t port) : _socket (_ioContext) {
        _socket.connect ({ asio::ip::address_v4::loopback (), port });
        const timeval timeout{ 5, 0 };
        ::setsockopt (_socket.native_handle (), SOL_SOCKET, SO_RCVTIMEO,
        &timeout, sizeof (timeout));
        info = readLine ();
        send ("CONNECT {\"verbose\":false}\r\n");
    }

    void send (std::string_view data) {
        asio::write (_socket, asio::buffer (data));
    }
    // Returns less when the connection ends or the timeout passes.
    std::string read (size_t size) {
        while (_buffer.size () < size && receive ()) {
        }
        const std::string result = _buffer.substr (0, size);
        _buffer.erase (0, size);
        return result;
    }
    std::string readLine () {
        while (!_buffer.contains ('\n') && receive ()) {
        }
        return read (_buffer.find ('\n') + 1);
    }
    std::string readToEnd () {
        while (receive ()) {
        }
        return std::exchange (_buffer, {});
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
    bool _closed{};

    bool receive () {
        char data[65536];
        const ssize_t size = ::recv (_socket.native_handle (), data, sizeof (data), 0);
        if (size <= 0) {
            _closed = size == 0 || errno == ECONNRESET;
            return false;
        }
        _buffer.append (data, size);
        return true;
    }
};

class RunningServer {
    public:
    explicit RunningServer (ConnectionLimits limits = {}) : server (limits) {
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
        class Handler : public SubscriberManagerHandler {
            public:
            SubscriberManager manager;
            SubscriberManager* getSubscriberManager () override {
                return &manager;
            }
        } handler;
        asio::io_context serverContext;
        TransportTcp transport (serverContext, &handler, {});
        transport.listen ("127.0.0.1", 0);
        socket.connect ({ asio::ip::address_v4::loopback (), transport.port () });
        asio::write (socket, asio::buffer (std::string_view ("SUB a 1\r\n")));
        serverContext.run_for (std::chrono::milliseconds (100));
        EXPECT_FALSE (handler.manager.match ("a")->empty ());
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
