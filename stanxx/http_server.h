#pragma once

#include "http.h"
#include "monitoring.h"
#include <asio.hpp>
#include <functional>
#include <memory>
#include <string>

namespace stanxx {

struct HttpResponse {
    int status = 200;
    std::string type{};
    std::string body{};
    // More lines, each with its end.
    std::string headers{};

    // Like the errors of Go.
    static HttpResponse error (int status, const std::string& text);
};

// Answers requests of a few programs that watch the server. Belongs to one
// thread, which runs the context. What clients send besides the first line and
// the headers is ignored.
class HttpServer {
    public:
    // Path without what is in front of all, and decoded.
    using Respond = std::function<void (HttpResponse)>;
    // Must call the other function once, now or later on the same thread.
    using Handler =
    std::function<void (const std::string& path, const HttpQuery& query, Respond respond)>;

    // Throws when the address can not be used.
    HttpServer (asio::io_context& context, HttpSettings settings, Handler handler);
    ~HttpServer ();

    uint16_t port () const;
    // Ends all connections. Only on its thread.
    void close ();

    private:
    struct State;
    class Session;
    // Outlives this as long as there are connections.
    std::shared_ptr<State> _state;

    static asio::awaitable<void> accept (std::shared_ptr<State> state);
};

} // namespace stanxx
