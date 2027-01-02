#pragma once

#include "server.h"
#include "temporary_directory.h"
#include <asio.hpp>
#include <gtest/gtest.h>
#include <string>
#include <sys/socket.h>
#include <thread>

using namespace stanxx;
using asio::ip::tcp;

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

// Streams are in a directory of its own, unless the settings have another one.
class RunningServer {
    private:
    TemporaryDirectory _directory;

    std::optional<JetStreamSettings> withDirectory (std::optional<JetStreamSettings> settings) {
        if (settings && settings->directory.empty ()) {
            settings->directory = _directory.path;
        }
        return settings;
    }

    public:
    explicit RunningServer (ConnectionLimits limits = {},
    size_t threads                                  = 4,
    Credentials credentials                         = {},
    std::string name                                = {},
    std::shared_ptr<const TlsContext> tls           = {},
    std::vector<AccountSettings> accounts           = {},
    std::optional<JetStreamSettings> jetStream      = {},
    std::optional<WebSocketSettings> webSocket      = {},
    MonitoringSettings monitoring                   = {})
    : server (limits,
      threads,
      std::move (credentials),
      std::move (name),
      std::move (tls),
      std::move (accounts),
      withDirectory (std::move (jetStream)),
      std::move (webSocket),
      std::move (monitoring)) {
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
