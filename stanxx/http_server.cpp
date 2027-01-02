#include "http_server.h"
#include "timestamp.h"
#include <array>
#include <charconv>
#include <ctime>
#include <fmt/format.h>
#include <optional>
#include <spdlog/spdlog.h>
#include <unordered_set>

namespace stanxx {

namespace {

constexpr size_t MAX_REQUEST = 64 * 1024;
// So that slow clients get more time for large answers.
constexpr size_t MAX_WRITE = 64 * 1024;

const char* nameOf (int status) {
    switch (status) {
    case 200: return "OK";
    case 400: return "Bad Request";
    case 404: return "Not Found";
    case 431: return "Request Header Fields Too Large";
    case 503: return "Service Unavailable";
    default: return "Internal Server Error";
    }
}

std::string httpDate () {
    const std::time_t now = std::time (nullptr);
    std::tm time{};
    gmtime_r (&now, &time);
    std::array<char, 64> text{};
    const size_t size =
    std::strftime (text.data (), text.size (), "%a, %d %b %Y %H:%M:%S GMT", &time);
    return { text.data (), size };
}

} // namespace

HttpResponse HttpResponse::error (int status, const std::string& text) {
    return { status, "text/plain; charset=utf-8", text + "\n",
        "X-Content-Type-Options: nosniff\r\n" };
}

struct HttpServer::State {
    State (asio::io_context& context, HttpSettings settings, Handler handler)
    : context (context), settings (std::move (settings)),
      handler (std::move (handler)), acceptor (context),
      hasRoom (context, asio::steady_timer::time_point::max ()) {
    }

    asio::io_context& context;
    const HttpSettings settings;
    const Handler handler;
    asio::ip::tcp::acceptor acceptor;
    // Cancelled when a connection ends.
    asio::steady_timer hasRoom;
    std::unordered_set<Session*> sessions;
};

// One connection. Exists as long as its run ().
class HttpServer::Session : public std::enable_shared_from_this<Session> {
    public:
    Session (std::shared_ptr<State> state, asio::ip::tcp::socket socket)
    : _state (std::move (state)), _socket (std::move (socket)),
      _deadline (_state->context), _answered (_state->context) {
        _state->sessions.insert (this);
        if (_state->settings.tls) {
            _tls.emplace (*_state->settings.tls);
        }
    }
    ~Session () {
        _state->sessions.erase (this);
        _state->hasRoom.cancel ();
    }

    // Keeps it alive.
    static asio::awaitable<void> run (std::shared_ptr<Session> session) {
        co_await session->run ();
    }

    void close () {
        asio::error_code ignored;
        _socket.close (ignored);
        _deadline.cancel ();
        _answered.cancel ();
    }

    private:
    asio::awaitable<void> run () {
        bool goesOn = true;
        while (goesOn) {
            limitTime ();
            goesOn = co_await serve ();
        }
        // Closing at once could destroy the answer on its way.
        asio::error_code ignored;
        if (_tls && _tls->close ()) {
            co_await sendEncrypted ();
        }
        _socket.shutdown (asio::socket_base::shutdown_send, ignored);
        _input.clear ();
        while (co_await receive (false)) {
            _input.clear ();
        }
        close ();
    }

    const std::shared_ptr<State> _state;
    asio::ip::tcp::socket _socket;
    asio::steady_timer _deadline;
    // Cancelled when there is a response.
    asio::steady_timer _answered;
    std::optional<TlsSession> _tls;
    std::array<char, 16 * 1024> _buffer{};
    std::string _input;

    void limitTime () {
        _deadline.expires_after (_state->settings.timeout);
        _deadline.async_wait ([weak = weak_from_this ()] (const asio::error_code& error) {
            const auto self = weak.lock ();
            if (!error && self) {
                self->close ();
            }
        });
    }

    // Adds to the input. Returns false at the end.
    asio::awaitable<bool> receive (bool decrypts) {
        auto [error, size] = co_await _socket.async_read_some (
        asio::buffer (_buffer), asio::as_tuple (asio::use_awaitable));
        if (error) {
            co_return false;
        }
        const std::string_view data (_buffer.data (), size);
        if (!_tls || !decrypts) {
            _input += data;
            co_return true;
        }
        _tls->receive (data);
        bool isValid = _tls->handshake ();
        if (isValid && _tls->isReady ()) {
            std::array<char, 16 * 1024> plain;
            std::optional<size_t> count;
            while ((count = _tls->read (plain)) && *count > 0) {
                _input.append (plain.data (), *count);
            }
            isValid = count.has_value ();
        }
        co_return co_await sendEncrypted () && isValid;
    }

    asio::awaitable<bool> sendEncrypted () {
        const Buffer data = _tls->takeOutput ();
        co_return data.empty () || co_await sendRaw (data.view ());
    }
    asio::awaitable<bool> sendRaw (std::string_view data) {
        auto [error, size] = co_await asio::async_write (
        _socket, asio::buffer (data), asio::as_tuple (asio::use_awaitable));
        co_return !error;
    }
    asio::awaitable<bool> send (std::string_view data) {
        while (!data.empty ()) {
            limitTime ();
            const auto part = data.substr (0, MAX_WRITE);
            data.remove_prefix (part.size ());
            bool isSent = false;
            if (_tls) {
                if (!_tls->isOpen ()) {
                    co_return false;
                }
                _tls->write (part);
                isSent = co_await sendEncrypted ();
            } else {
                isSent = co_await sendRaw (part);
            }
            if (!isSent) {
                co_return false;
            }
        }
        co_return true;
    }

    // One request. Returns whether the client can send another one.
    asio::awaitable<bool> serve () {
        size_t known = 0;
        size_t size  = std::string::npos;
        while ((size = findHttpEnd (_input, known)) == std::string::npos) {
            if (_input.size () > MAX_REQUEST) {
                co_await answer (HttpResponse::error (431, "431 Request Header Fields Too Large"),
                false, false);
                co_return false;
            }
            known = _input.size ();
            if (!co_await receive (true)) {
                co_return false;
            }
        }
        const std::string text = _input.substr (0, size);
        _input.erase (0, size);
        const auto request = HttpRequest::parse (text);
        const auto path    = request ? decodeUrl (request->path) : std::nullopt;
        if (!path || (!request->isHttp10 && request->headers.count ("Host") != 1)) {
            co_await answer (HttpResponse::error (400, "400 Bad Request"), false, false);
            co_return false;
        }
        const auto& headers = request->headers;
        // What follows the headers is not read, so there can not be a next one.
        const std::string_view length = headers.get ("Content-Length");
        const bool goesOn             = !request->isHttp10 &&
        !headers.contains ("Connection", "close") &&
        headers.count ("Transfer-Encoding") == 0 && (length.empty () || length == "0");

        // The server decides how long this takes.
        _deadline.cancel ();
        const auto response = std::make_shared<std::optional<HttpResponse>> ();
        _answered.expires_at (asio::steady_timer::time_point::max ());
        const std::string& base = _state->settings.basePath;
        if (!path->starts_with (base)) {
            *response = HttpResponse::error (404, "404 page not found");
        } else {
            _state->handler (path->substr (base.size ()), HttpQuery (request->query),
            [weak = weak_from_this (), response] (HttpResponse result) {
                *response = std::move (result);
                if (const auto self = weak.lock ()) {
                    self->_answered.cancel ();
                }
            });
        }
        if (!*response) {
            co_await _answered.async_wait (asio::as_tuple (asio::use_awaitable));
        }
        if (!*response) {
            co_return false;
        }
        // On its own: GCC 15 destroys temporaries of "a && co_await b" also when there are none.
        const bool isSent =
        co_await answer (**response, request->method == "HEAD", goesOn);
        co_return isSent&& goesOn;
    }

    asio::awaitable<bool> answer (const HttpResponse& response, bool isHead, bool goesOn) {
        std::string text =
        fmt::format ("HTTP/1.1 {} {}\r\nContent-Type: {}\r\n{}Date: "
                     "{}\r\nContent-Length: {}\r\n{}\r\n",
        response.status, nameOf (response.status), response.type, response.headers,
        httpDate (), response.body.size (), goesOn ? "" : "Connection: close\r\n");
        if (!isHead) {
            text += response.body;
        }
        co_return co_await send (text);
    }
};

HttpServer::HttpServer (asio::io_context& context, HttpSettings settings, Handler handler)
: _state (std::make_shared<State> (context, std::move (settings), std::move (handler))) {
    asio::ip::tcp::resolver resolver (context);
    const auto found = resolver.resolve (_state->settings.address,
    std::to_string (_state->settings.port), asio::ip::tcp::resolver::passive);
    _state->acceptor = asio::ip::tcp::acceptor (context, found.begin ()->endpoint ());
    asio::co_spawn (context, accept (_state), asio::detached);
}

HttpServer::~HttpServer () = default;

uint16_t HttpServer::port () const {
    return _state->acceptor.local_endpoint ().port ();
}

void HttpServer::close () {
    asio::error_code ignored;
    _state->acceptor.close (ignored);
    _state->hasRoom.cancel ();
    for (Session* session : _state->sessions) {
        session->close ();
    }
}

asio::awaitable<void> HttpServer::accept (std::shared_ptr<State> state) {
    auto& acceptor = state->acceptor;
    while (acceptor.is_open ()) {
        if (state->sessions.size () >= state->settings.maxConnections) {
            co_await state->hasRoom.async_wait (asio::as_tuple (asio::use_awaitable));
            continue;
        }
        auto [error, socket] =
        co_await acceptor.async_accept (asio::as_tuple (asio::use_awaitable));
        if (!error) {
            asio::co_spawn (state->context,
            Session::run (std::make_shared<Session> (state, std::move (socket))),
            asio::detached);
        } else if (acceptor.is_open ()) {
            // For example out of file descriptors: wait instead of spinning.
            spdlog::error ("accept error for monitoring: {}", error.message ());
            asio::steady_timer timer (state->context, std::chrono::milliseconds (100));
            co_await timer.async_wait (asio::use_awaitable);
        }
    }
}

} // namespace stanxx
