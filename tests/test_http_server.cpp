#include "certificates.h"
#include "http_client.h"
#include "http_server.h"
#include <asio/ssl.hpp>
#include <gtest/gtest.h>
#include <thread>

using namespace stanxx;
using namespace std::chrono_literals;

namespace {

// Answers with what it got.
class RunningHttpServer {
    public:
    explicit RunningHttpServer (HttpSettings settings = {}) {
        settings.address = "127.0.0.1";
        _server.emplace (_context, settings,
        [this] (const std::string& path, const HttpQuery& query, HttpServer::Respond respond) {
            if (path == "/never") {
                return;
            }
            if (path == "/large") {
                respond ({ 200, "text/plain", std::string (5'000'000, 'x') });
                return;
            }
            if (path == "/later") {
                asio::post (_context,
                [respond] { respond (HttpResponse::error (503, "later")); });
                return;
            }
            respond ({ 200, "text/plain", path + "|" + query.get ("a"), "X-One: 1\r\n" });
        });
        port    = _server->port ();
        _thread = std::thread ([this] { _context.run (); });
    }
    ~RunningHttpServer () {
        close ();
    }
    void close () {
        if (_thread.joinable ()) {
            asio::post (_context, [this] { _server->close (); });
            _thread.join ();
        }
    }

    uint16_t port{};

    private:
    asio::io_context _context;
    std::optional<HttpServer> _server;
    std::thread _thread;
};

} // namespace

TEST (HttpServer, AnswersSeveralRequestsOnOneConnection) {
    RunningHttpServer server;
    HttpClient client (server.port);
    const auto answer = client.get ("/a%20b?a=1");
    EXPECT_EQ (answer.status, 200);
    EXPECT_EQ (answer.body, "/a b|1");
    EXPECT_TRUE (answer.headers.starts_with ("HTTP/1.1 200 OK\r\n"));
    EXPECT_TRUE (answer.headers.contains ("X-One: 1\r\n"));
    EXPECT_TRUE (answer.headers.contains (" GMT\r\n"));
    const auto later = client.get ("/later");
    EXPECT_EQ (later.status, 503);
    EXPECT_EQ (later.body, "later\n");
    // Also when they come at once.
    client.send (
    "GET /1 HTTP/1.1\r\nHost: a\r\n\r\nGET /2 HTTP/1.1\r\nHost: a\r\n\r\n");
    EXPECT_EQ (client.read ().body, "/1|");
    EXPECT_EQ (client.read ().body, "/2|");
}

TEST (HttpServer, ReadsARequestInPieces) {
    RunningHttpServer server;
    HttpClient client (server.port);
    for (const char byte : std::string ("GET /x HTTP/1.1\r\nHost: a\r\n\r\n")) {
        client.send (std::string (1, byte));
    }
    EXPECT_EQ (client.read ().body, "/x|");
}

TEST (HttpServer, EndsWhenTheClientWantsThatOrSendsContent) {
    RunningHttpServer server;
    for (const std::string line :
    { "Connection: close", "Content-Length: 3", "Transfer-Encoding: chunked" }) {
        HttpClient client (server.port);
        client.send ("POST /x HTTP/1.1\r\nHost: a\r\n" + line + "\r\n\r\n");
        const auto answer = client.read ();
        EXPECT_EQ (answer.status, 200);
        EXPECT_TRUE (answer.headers.contains ("Connection: close\r\n")) << line;
        EXPECT_TRUE (client.isClosed ());
    }
    HttpClient old (server.port);
    old.send ("GET /x HTTP/1.0\r\n\r\n");
    EXPECT_EQ (old.read ().status, 200);
    EXPECT_TRUE (old.isClosed ());
}

TEST (HttpServer, HeadHasNoContent) {
    RunningHttpServer server;
    HttpClient client (server.port);
    client.send ("HEAD /x HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto answer = client.read (false);
    EXPECT_TRUE (answer.headers.contains ("Content-Length: 3\r\n"));
    EXPECT_EQ (client.get ("/y").body, "/y|");
}

TEST (HttpServer, RefusesWhatIsNotValid) {
    RunningHttpServer server;
    for (const char* text : { "BLA\r\n\r\n", "GET / HTTP/1.1\r\n\r\n", "GET /%zz HTTP/1.1\r\nHost: a\r\n\r\n",
         "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n" }) {
        HttpClient client (server.port);
        client.send (text);
        EXPECT_EQ (client.read ().status, 400) << text;
        EXPECT_TRUE (client.isClosed ());
    }
    HttpClient client (server.port);
    client.send ("GET / HTTP/1.1\r\nX: " + std::string (100'000, 'x'));
    EXPECT_EQ (client.read ().status, 431);
}

TEST (HttpServer, HasABasePath) {
    HttpSettings settings;
    settings.basePath = "/mon";
    RunningHttpServer server (settings);
    HttpClient client (server.port);
    EXPECT_EQ (client.get ("/mon/x").body, "/x|");
    EXPECT_EQ (client.get ("/x").status, 404);
}

TEST (HttpServer, SendsLargeAnswers) {
    RunningHttpServer server;
    HttpClient client (server.port);
    EXPECT_EQ (client.get ("/large").body.size (), 5'000'000u);
}

TEST (HttpServer, EndsSlowClients) {
    HttpSettings settings;
    settings.timeout = 50ms;
    RunningHttpServer server (settings);
    HttpClient silent (server.port);
    EXPECT_TRUE (silent.isClosed ());
    HttpClient slow (server.port);
    slow.send ("GET / HT");
    EXPECT_TRUE (slow.isClosed ());
}

TEST (HttpServer, LimitsTheConnections) {
    HttpSettings settings;
    settings.maxConnections = 1;
    RunningHttpServer server (settings);
    std::optional<HttpClient> first (server.port);
    EXPECT_EQ (first->get ("/1").status, 200);
    HttpClient second (server.port);
    second.send ("GET /2 HTTP/1.1\r\nHost: a\r\n\r\n");
    EXPECT_EQ (first->get ("/1").status, 200);
    first.reset ();
    EXPECT_EQ (second.read ().body, "/2|");
}

TEST (HttpServer, ClosesAlsoWhileAClientWaits) {
    RunningHttpServer server;
    HttpClient idle (server.port);
    EXPECT_EQ (idle.get ("/1").status, 200);
    HttpClient client (server.port);
    client.send ("GET /never HTTP/1.1\r\nHost: a\r\n\r\n");
    EXPECT_EQ (idle.get ("/1").status, 200);
    server.close ();
    EXPECT_TRUE (client.isClosed ());
    EXPECT_TRUE (idle.isClosed ());
}

TEST (HttpServer, ReportsAnAddressInUse) {
    RunningHttpServer server;
    asio::io_context context;
    HttpSettings settings;
    settings.address = "127.0.0.1";
    settings.port    = server.port;
    EXPECT_ANY_THROW (HttpServer (context, settings, {}));
}

TEST (HttpServer, Encrypts) {
    const Certificates certificates;
    TlsSettings tls;
    tls.certFile = certificates.certificate ("server");
    tls.keyFile  = certificates.key ("server");
    HttpSettings settings;
    settings.tls = std::make_shared<const TlsContext> (tls);
    RunningHttpServer server (settings);

    asio::io_context context;
    asio::ssl::context clientTls (asio::ssl::context::tls_client);
    asio::ssl::stream<asio::ip::tcp::socket> stream (context, clientTls);
    stream.next_layer ().connect ({ asio::ip::address_v4::loopback (), server.port });
    stream.handshake (asio::ssl::stream_base::client);
    asio::write (stream,
    asio::buffer (std::string (
    "GET /large HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n")));
    std::string answer;
    asio::error_code error;
    asio::read (stream, asio::dynamic_buffer (answer), error);
    // And not just the end of the connection.
    EXPECT_EQ (error, asio::error::eof);
    EXPECT_GT (answer.size (), 5'000'000u);
    EXPECT_TRUE (answer.starts_with ("HTTP/1.1 200 OK"));

    // Without TLS, nobody gets an answer.
    HttpClient plain (server.port);
    plain.send ("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
    EXPECT_EQ (plain.read ().status, 0);
}
