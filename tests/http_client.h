#pragma once

#include "running_server.h"
#include <nlohmann/json.hpp>
#include <string>

struct HttpAnswer {
    int status{};
    std::string headers;
    std::string body;

    nlohmann::json json () const {
        return nlohmann::json::parse (body);
    }
};

// A client for plain HTTP.
class HttpClient {
    public:
    explicit HttpClient (uint16_t port) : _socket (_context) {
        _socket.connect ({ asio::ip::address_v4::loopback (), port });
        const timeval timeout{ 5, 0 };
        ::setsockopt (_socket.native_handle (), SOL_SOCKET, SO_RCVTIMEO,
        &timeout, sizeof (timeout));
    }

    void send (std::string_view data) {
        asio::write (_socket, asio::buffer (data));
    }
    // A status of 0 means that there was no answer.
    HttpAnswer read (bool hasBody = true) {
        size_t end;
        while ((end = _input.find ("\r\n\r\n")) == std::string::npos) {
            if (!receive ()) {
                return {};
            }
        }
        HttpAnswer answer{ std::stoi (_input.substr (9, 3)),
            _input.substr (0, end + 2), "" };
        _input.erase (0, end + 4);
        const std::string name = "Content-Length: ";
        const size_t size      = std::stoul (
        answer.headers.substr (answer.headers.find (name) + name.size ()));
        while (hasBody && _input.size () < size) {
            if (!receive ()) {
                return {};
            }
        }
        if (hasBody) {
            answer.body = _input.substr (0, size);
            _input.erase (0, size);
        }
        return answer;
    }
    HttpAnswer get (const std::string& path) {
        send ("GET " + path + " HTTP/1.1\r\nHost: me\r\n\r\n");
        return read ();
    }
    // Waits for it, at most for the timeout.
    bool isClosed () {
        return !receive () && _isClosed;
    }

    private:
    asio::io_context _context;
    asio::ip::tcp::socket _socket;
    std::string _input;
    bool _isClosed{};

    bool receive () {
        char data[65536];
        const ssize_t size = ::recv (_socket.native_handle (), data, sizeof (data), 0);
        if (size <= 0) {
            _isClosed = size == 0 || errno == ECONNRESET;
            return false;
        }
        _input.append (data, size);
        return true;
    }
};
