#include "certificates.h"
#include "running_server.h"
#include "websocket.h"
#include <asio/ssl.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

namespace {

using Result = WebSocketUpgrade::Result;

const std::string KEY = "dGhlIHNhbXBsZSBub25jZQ==";

std::string requestWith (const std::string& more = {},
const std::string& first                         = "GET / HTTP/1.1") {
    return first +
    "\r\nHost: example.com:80\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
    "Sec-WebSocket-Key: " +
    KEY + "\r\nSec-WebSocket-Version: 13\r\n" + more + "\r\n";
}

std::string without (const std::string& name) {
    std::string request = requestWith ();
    const size_t start  = request.find (name + ":");
    request.erase (start, request.find ('\n', start) + 1 - start);
    return request;
}

// The status, or 0 when there is no answer.
int statusOf (const std::string& request, const WebSocketSettings& settings = {}) {
    WebSocketUpgrade upgrade (settings);
    const Result result = upgrade.read (request);
    const std::string answer (upgrade.takeResponse ().view ());
    EXPECT_NE (result, Result::Incomplete);
    EXPECT_EQ (result == Result::Accepted, answer.starts_with ("HTTP/1.1 101 "));
    return answer.empty () ? 0 : std::stoi (answer.substr (9, 3));
}

struct FrameOptions {
    bool isFinal = true;
    bool masked  = true;
    int reserved = 0;
    // How many bytes the size has after the first. Negative means as few as possible.
    int sizeBytes = -1;
};

constexpr int CONTINUATION = 0, TEXT = 1, BINARY = 2, CLOSE = 8, PING = 9, PONG = 10;

std::string
frame (std::string_view data, int operation = BINARY, FrameOptions options = {}) {
    const int sizeBytes = options.sizeBytes >= 0 ? options.sizeBytes :
    data.size () <= 125                          ? 0 :
    data.size () <= 0xffff                       ? 2 :
                                                   8;
    std::string result;
    result += static_cast<char> ((options.isFinal ? 0x80 : 0) | options.reserved | operation);
    const int masked = options.masked ? 0x80 : 0;
    result += static_cast<char> (masked |
    (sizeBytes == 0 ? static_cast<int> (data.size ()) :
    sizeBytes == 2  ? 126 :
                      127));
    for (int i = sizeBytes - 1; i >= 0; i--) {
        result += static_cast<char> (data.size () >> 8 * i);
    }
    const std::string mask = options.masked ? "\x12\x34\xd6\x78" : "";
    result += mask;
    for (size_t i = 0; i < data.size (); i++) {
        result += static_cast<char> (data[i] ^ (options.masked ? mask[i % 4] : 0));
    }
    return result;
}

std::string closeFrame (int status, std::string_view reason = "") {
    const char bytes[]{ static_cast<char> (status >> 8), static_cast<char> (status) };
    return frame (std::string (bytes, 2).append (reason), CLOSE);
}

// What the server sent, in a form that is easy to compare. Needs whole messages.
struct Received {
    int operation;
    std::string data;
    bool operator== (const Received&) const = default;
};

std::ostream& operator<< (std::ostream& out, const Received& message) {
    return out << message.operation << " " << message.data;
}

Received closed (int status, const std::string& reason) {
    return { CLOSE, std::to_string (status) + " " + reason };
}

// Takes the first message out of `data`. Returns nothing when it is not complete.
std::optional<Received> takeMessage (std::string& data) {
    const auto byte = [&data] (
                      size_t i) { return static_cast<uint8_t> (data[i]); };
    if (data.size () < 2) {
        return std::nullopt;
    }
    size_t size         = byte (1);
    const size_t length = size == 126 ? 2 : size == 127 ? 8 : 0;
    if (data.size () < 2 + length) {
        return std::nullopt;
    }
    for (size_t i = 0; i < length; i++) {
        size = (i == 0 ? 0 : size << 8) | byte (2 + i);
    }
    if (data.size () < 2 + length + size) {
        return std::nullopt;
    }
    EXPECT_TRUE (byte (0) & 0x80);
    Received result{ byte (0) & 0x7f, data.substr (2 + length, size) };
    data.erase (0, 2 + length + size);
    if (result.operation == CLOSE && !result.data.empty ()) {
        const int status = static_cast<uint8_t> (result.data[0]) << 8 |
        static_cast<uint8_t> (result.data[1]);
        return closed (status, result.data.substr (2));
    }
    return result;
}

std::vector<Received> allMessages (std::string data) {
    std::vector<Received> result;
    while (auto message = takeMessage (data)) {
        result.push_back (std::move (*message));
    }
    EXPECT_TRUE (data.empty ());
    return result;
}

// Feeds a session in pieces of `step` bytes.
struct Fed {
    explicit Fed (std::string input, size_t step = SIZE_MAX, bool masked = true)
    : session (masked, false) {
        for (size_t i = 0; i < input.size () && open; i += std::min (step, input.size ())) {
            std::span<char> part (input.data () + i, std::min (step, input.size () - i));
            while (true) {
                const auto next = session.next (part);
                open            = next.has_value ();
                if (!open || next->empty ()) {
                    break;
                }
                content.append (next->begin (), next->end ());
            }
        }
    }
    std::vector<Received> replies () {
        return allMessages (std::string (session.takeReplies ().view ()));
    }
    Received close () {
        const auto messages = allMessages (std::string (session.takeClose ().view ()));
        return messages.size () == 1 ? messages[0] : Received{ -1, "" };
    }

    WebSocketSession session;
    bool open = true;
    std::string content;
};

// The text of the close message after an error.
std::string errorOf (const std::string& input) {
    Fed fed (input);
    EXPECT_FALSE (fed.open);
    EXPECT_EQ (fed.close (), closed (1002, fed.session.error ()));
    return fed.session.error ();
}

WebSocketSettings local (WebSocketSettings settings = {}) {
    settings.address = "127.0.0.1";
    return settings;
}

const Certificates& certificates () {
    static const Certificates result;
    return result;
}

std::shared_ptr<const TlsContext> makeTls (bool needsCertificate = false) {
    TlsSettings settings;
    settings.certFile = certificates ().certificate ("server");
    settings.keyFile  = certificates ().key ("server");
    settings.caFile   = certificates ().certificate ("ca");
    if (needsCertificate) {
        settings.clientCertificate = TlsSettings::ClientCertificate::Required;
    }
    return std::make_shared<const TlsContext> (settings);
}

class WebSocketServer : public RunningServer {
    public:
    explicit WebSocketServer (WebSocketSettings settings = {},
    ConnectionLimits limits                              = {},
    Credentials credentials                              = {})
    : RunningServer (limits, 2, std::move (credentials), {}, {}, {}, {}, local (std::move (settings))) {
    }
    uint16_t webSocketPort () const {
        return server.webSocketPort ();
    }
};

// Blocking client. Reads give up after 5 seconds.
class WebSocketClient {
    public:
    explicit WebSocketClient (uint16_t port,
    const std::string& request = requestWith (),
    bool tls                   = false)
    : _stream (_ioContext, _context) {
        auto& socket = _stream.next_layer ();
        socket.connect ({ asio::ip::address_v4::loopback (), port });
        socket.set_option (tcp::no_delay (true));
        const timeval timeout{ 5, 0 };
        ::setsockopt (socket.native_handle (), SOL_SOCKET, SO_RCVTIMEO,
        &timeout, sizeof (timeout));
        if (tls) {
            SSL* ssl = _stream.native_handle ();
            SSL_use_certificate_file (ssl,
            certificates ().certificate ("client").c_str (), SSL_FILETYPE_PEM);
            SSL_use_PrivateKey_file (
            ssl, certificates ().key ("client").c_str (), SSL_FILETYPE_PEM);
            _stream.handshake (asio::ssl::stream_base::client);
            _tls = true;
        }
        if (request.empty ()) {
            return;
        }
        sendRaw (request);
        size_t end = 0;
        while ((end = _buffer.find ("\r\n\r\n")) == std::string::npos && receive ()) {
        }
        response = end == std::string::npos ? "" : _buffer.substr (0, end + 4);
        _buffer.erase (0, response.size ());
        if (response.starts_with ("HTTP/1.1 101 ")) {
            const auto first = read ();
            if (first && first->data.starts_with ("INFO ")) {
                const size_t size = first->data.find ('\n') + 1;
                info = nlohmann::json::parse (first->data.substr (5, size - 5));
                rest = first->data.substr (size);
            }
        }
    }
    void sendRaw (std::string_view data) {
        if (_tls) {
            asio::write (_stream, asio::buffer (data));
        } else {
            asio::write (_stream.next_layer (), asio::buffer (data));
        }
    }
    void send (std::string_view data) {
        sendRaw (frame (data));
    }
    void connect (const std::string& more = {}) {
        send ("CONNECT {\"verbose\":false,\"pedantic\":false" + more + "}\r\nPING\r\n");
    }
    // Nothing when the connection ends or the timeout passes.
    std::optional<Received> read () {
        std::optional<Received> result;
        while (!(result = takeMessage (_buffer)) && receive ()) {
        }
        return result;
    }
    // Content of messages, as long as needed.
    std::string readContent (size_t size) {
        std::string result;
        while (result.size () < size) {
            const auto message = read ();
            if (!message || message->operation != BINARY) {
                break;
            }
            largest = std::max (largest, message->data.size ());
            result += message->data;
        }
        return result;
    }
    std::vector<Received> readToEnd () {
        while (receive ()) {
        }
        return allMessages (std::exchange (_buffer, {}));
    }
    std::string rawToEnd () {
        while (receive ()) {
        }
        return std::exchange (_buffer, {});
    }
    void finishSending () {
        _stream.next_layer ().shutdown (tcp::socket::shutdown_send);
    }

    std::string response;
    nlohmann::json info;
    // What came in the same message as the INFO.
    std::string rest;
    size_t largest{};

    private:
    asio::io_context _ioContext;
    asio::ssl::context _context{ asio::ssl::context::tls_client };
    asio::ssl::stream<tcp::socket> _stream;
    bool _tls{};
    std::string _buffer;

    bool receive () {
        char data[65536];
        asio::error_code error;
        size_t size = 0;
        if (_tls) {
            size = _stream.read_some (asio::buffer (data), error);
        } else {
            size = std::max<ssize_t> (0,
            ::recv (_stream.next_layer ().native_handle (), data, sizeof (data), 0));
        }
        _buffer.append (data, size);
        return size > 0;
    }
};

const std::vector<Received> PONG_ONLY{ { BINARY, "PONG\r\n" } };

Credentials oneUser () {
    Credentials credentials;
    credentials.users["bob"]   = { .password = "b" };
    credentials.users["guest"] = { .password = "g" };
    return credentials;
}

} // namespace

TEST (WebSocketUpgradeTest, AnswersLikeInTheStandard) {
    const WebSocketSettings settings{ .headers = "X-A: b\r\n" };
    WebSocketUpgrade upgrade (settings);
    EXPECT_EQ (upgrade.read (requestWith ()), Result::Accepted);
    EXPECT_EQ (upgrade.takeResponse ().view (),
    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nX-A: b\r\n\r\n");
    EXPECT_TRUE (upgrade.isMasked ());
    EXPECT_FALSE (upgrade.isBrowser ());
}

TEST (WebSocketUpgradeTest, TakesTheRequestInPieces) {
    for (std::string request : { requestWith (), std::string (requestWith ()) }) {
        const WebSocketSettings settings;
        WebSocketUpgrade upgrade (settings);
        for (size_t i = 0; i + 1 < request.size (); i++) {
            ASSERT_EQ (upgrade.read (request.substr (i, 1)), Result::Incomplete);
        }
        EXPECT_EQ (upgrade.read ("\n"), Result::Accepted);
    }
    std::string onlyLineFeeds = requestWith ();
    std::erase (onlyLineFeeds, '\r');
    EXPECT_EQ (statusOf (onlyLineFeeds), 101);
    EXPECT_EQ (statusOf ("\r\n" + requestWith ()), 101);
}

TEST (WebSocketUpgradeTest, NoticesWhatTheClientWants) {
    const WebSocketSettings settings;
    WebSocketUpgrade upgrade (settings);
    EXPECT_EQ (upgrade.read (requestWith (
               "nats-no-masking: true\r\nUser-Agent: Mozilla/5.0\r\n")),
    Result::Accepted);
    EXPECT_FALSE (upgrade.isMasked ());
    EXPECT_TRUE (upgrade.isBrowser ());
    EXPECT_NE (
    upgrade.takeResponse ().view ().find ("\r\nNats-No-Masking: true\r\n"),
    std::string_view::npos);
}

TEST (WebSocketUpgradeTest, RefusesWhatIsNoWebSocket) {
    EXPECT_EQ (statusOf (requestWith ("", "GET /any?x=/mqtt HTTP/1.1")), 101);
    EXPECT_EQ (statusOf (requestWith ("", "POST / HTTP/1.1")), 405);
    EXPECT_EQ (statusOf (requestWith ("", "GET /mqtt HTTP/1.1")), 404);
    EXPECT_EQ (statusOf (requestWith ("", "GET /a/leafnode?b HTTP/1.1")), 404);
    EXPECT_EQ (statusOf (requestWith ("", "GET / HTTP/2")), 400);
    EXPECT_EQ (statusOf (requestWith ("", "GET HTTP/1.1")), 400);
    EXPECT_EQ (statusOf ("hello\r\n\r\n"), 400);
    EXPECT_EQ (statusOf ("\r\n\r\n"), 400);
    for (const char* name : { "Host", "Upgrade", "Connection",
         "Sec-WebSocket-Key", "Sec-WebSocket-Version" }) {
        EXPECT_EQ (statusOf (without (name)), 400) << name;
    }
    EXPECT_EQ (statusOf (without ("Sec-WebSocket-Version").insert (16, "Sec-WebSocket-Version: 8, 13\r\n")),
    101);
    EXPECT_EQ (
    statusOf (without ("Sec-WebSocket-Key").insert (16, "Sec-WebSocket-Key: YWJj\r\n")), 400);
    EXPECT_EQ (statusOf (requestWith ("Host: other\r\n")), 400);
    EXPECT_EQ (statusOf (requestWith ("no colon\r\n")), 400);
    EXPECT_EQ (statusOf (requestWith ("a b: c\r\n")), 400);
    EXPECT_EQ (statusOf (requestWith (std::string ("a: \x01\r\n"))), 400);
    EXPECT_EQ (statusOf (requestWith ("Content-Length: 0\r\n")), 101);
    EXPECT_EQ (statusOf (requestWith ("Content-Length: 5\r\n")), 400);
    EXPECT_EQ (statusOf (requestWith ("Transfer-Encoding: chunked\r\n")), 400);
    // Nothing may come before the answer.
    EXPECT_EQ (statusOf (requestWith () + "x"), 0);
}

TEST (WebSocketUpgradeTest, ErrorsHaveAText) {
    const WebSocketSettings settings;
    WebSocketUpgrade get (settings), head (settings);
    EXPECT_EQ (get.read ("GET / HTTP/1.1\r\n\r\n"), Result::Refused);
    EXPECT_TRUE (get.takeResponse ().view ().ends_with (
    "\r\nContent-Length: 12\r\n\r\nBad Request\n"));
    EXPECT_EQ (get.error (), "Bad Request");
    EXPECT_EQ (head.read (requestWith ("", "HEAD / HTTP/1.1")), Result::Refused);
    EXPECT_TRUE (
    head.takeResponse ().view ().ends_with ("\r\nContent-Length: 19\r\n\r\n"));
}

TEST (WebSocketUpgradeTest, LimitsTheSize) {
    const std::string large (WebSocketUpgrade::MAX_SIZE, 'x');
    EXPECT_EQ (statusOf (requestWith ("A: " + large + "\r\n")), 431);
    // Does not wait for the end.
    EXPECT_EQ (statusOf ("GET /" + large), 431);
}

TEST (WebSocketUpgradeTest, ChecksTheSameOrigin) {
    WebSocketSettings settings{ .sameOrigin = true };
    const auto with = [&settings] (const std::string& header) {
        return statusOf (requestWith (header + "\r\n"), settings);
    };
    EXPECT_EQ (with ("Accept: a"), 101);
    EXPECT_EQ (with ("Origin: http://Example.com"), 101);
    EXPECT_EQ (with ("Origin: http://example.com:81"), 403);
    EXPECT_EQ (with ("Origin: https://example.com:80"), 403);
    EXPECT_EQ (with ("Origin: null"), 403);
    EXPECT_EQ (with ("Sec-WebSocket-Origin: http://other.com"), 403);
    settings.tls = makeTls ();
    EXPECT_EQ (with ("Origin: http://example.com"), 403);
    EXPECT_EQ (with ("Origin: https://example.com:80"), 101);
}

TEST (WebSocketUpgradeTest, ChecksTheAllowedOrigins) {
    WebSocketSettings settings;
    settings.allowedOrigins = { *Origin::parse ("https://a.com"),
        *Origin::parse ("http://[::1]:5/path") };
    const auto with         = [&settings] (const std::string& origin) {
        return statusOf (requestWith ("Origin: " + origin + "\r\n"), settings);
    };
    EXPECT_EQ (with ("https://a.com"), 101);
    EXPECT_EQ (with ("HTTPS://user@A.com:443/x?y"), 101);
    EXPECT_EQ (with ("http://[::1]:5"), 101);
    EXPECT_EQ (with ("http://[::1]"), 403);
    EXPECT_EQ (with ("http://a.com"), 403);
    EXPECT_EQ (with ("https://a.com.evil.com"), 403);
    EXPECT_EQ (with ("http://example.com"), 403);
    settings.sameOrigin = true;
    EXPECT_EQ (with ("https://a.com"), 403);
}

TEST (WebSocketUpgradeTest, ReadsOrigins) {
    for (const char* text : { "", "a.com", "://a.com", "http://",
         "http://a.com:", "http://a.com:x", "http://[::1", "ht-tp://a.com", "http://:80" }) {
        EXPECT_FALSE (Origin::parse (text)) << text;
    }
    EXPECT_EQ (Origin::parse ("http://a.com"), (Origin{ "http", "a.com", "80" }));
    EXPECT_EQ (Origin::ofHost ("a.com", true), (Origin{ "https", "a.com", "443" }));
}

TEST (WebSocketUpgradeTest, TakesCookies) {
    const WebSocketSettings settings{ .userCookie = "u", .passwordCookie = "p", .tokenCookie = "t" };
    const auto cookies = [&settings] (const std::string& list) {
        WebSocketUpgrade upgrade (settings);
        EXPECT_EQ (upgrade.read (requestWith (list)), Result::Accepted);
        return upgrade.takeCookies ();
    };
    Login login =
    cookies ("Cookie: u=bob;  p=\"a b\" ; other=1; U=x\r\ncookie: t=abc=\r\n");
    EXPECT_EQ (login.user, "bob");
    EXPECT_EQ (login.password, "a b");
    EXPECT_EQ (login.token, "abc=");
    login = cookies ("Cookie: u=a\"b; p; =x; ;\r\n");
    EXPECT_FALSE (login.user);
    EXPECT_EQ (login.password, "");
    EXPECT_FALSE (login.token);
}

TEST (WebSocketSessionTest, UnmasksPiecesOfEverySize) {
    std::string expected, input;
    for (const size_t size : { 0, 1, 5, 125, 126, 1000, 65535, 65536, 70000 }) {
        std::string data;
        for (size_t i = 0; i < size; i++) {
            data += static_cast<char> (i * 7);
        }
        input += frame (data);
        expected += data;
    }
    for (const size_t step :
    { size_t{ 1 }, size_t{ 3 }, size_t{ 13 }, size_t{ 4096 }, SIZE_MAX }) {
        const Fed fed (input, step);
        EXPECT_TRUE (fed.open);
        EXPECT_TRUE (fed.content == expected) << step;
    }
}

TEST (WebSocketSessionTest, TakesAllFormsOfMessages) {
    const Fed fed (frame ("a", TEXT) + frame ("b", BINARY, { .sizeBytes = 2 }) +
    frame ("c", BINARY, { .sizeBytes = 8 }) + frame ("d", TEXT, { .isFinal = false }) +
    frame ("e", CONTINUATION, { .isFinal = false }) + frame ("f", CONTINUATION));
    EXPECT_TRUE (fed.open);
    EXPECT_EQ (fed.content, "abcdef");
}

TEST (WebSocketSessionTest, UnmaskedOnlyWhenAgreed) {
    const std::string input = frame ("abc", BINARY, { .masked = false }) + frame ("def");
    EXPECT_EQ (Fed (input, 1, false).content, "abcdef");
    EXPECT_EQ (errorOf (input), "mask bit missing");
}

TEST (WebSocketSessionTest, AnswersPings) {
    for (const size_t step : { size_t{ 1 }, SIZE_MAX }) {
        Fed fed (frame ("a", BINARY, { .isFinal = false }) + frame ("hi", PING) +
        frame ("", PING) + frame ("x", PONG) + frame ("b", CONTINUATION),
        step);
        EXPECT_TRUE (fed.open);
        EXPECT_EQ (fed.content, "ab");
        EXPECT_EQ (
        fed.replies (), (std::vector<Received>{ { PONG, "hi" }, { PONG, "" } }));
    }
}

TEST (WebSocketSessionTest, EndsWithTheClient) {
    const auto answerTo = [] (const std::string& input) {
        // Nothing counts after it.
        Fed fed (input + frame ("x"));
        EXPECT_FALSE (fed.open);
        EXPECT_EQ (fed.content, "");
        EXPECT_EQ (fed.session.error (), "");
        fed.session.closeAfter ("");
        return fed.close ();
    };
    EXPECT_EQ (answerTo (closeFrame (1000, "bye")), closed (1000, "bye"));
    EXPECT_EQ (answerTo (closeFrame (4999)), closed (4999, ""));
    EXPECT_EQ (answerTo (frame ("", CLOSE)), (Received{ CLOSE, "" }));
    EXPECT_EQ (answerTo (closeFrame (1000, "\xff")),
    closed (1007, "invalid utf8 body in close frame"));
}

TEST (WebSocketSessionTest, RefusesWhatBreaksTheRules) {
    EXPECT_EQ (errorOf (frame ("a", BINARY, { .reserved = 0x20 })), "RSV2 and RSV3 must be clear");
    EXPECT_EQ (errorOf (frame ("a", BINARY, { .reserved = 0x40 })),
    "compressed frame received without negotiated permessage-deflate");
    EXPECT_EQ (errorOf (frame (std::string (126, 'a'), PING)),
    "control frame length bigger than maximum allowed of 125 bytes");
    EXPECT_EQ (errorOf (frame ("a", PING, { .isFinal = false })),
    "control frame does not have final bit set");
    EXPECT_EQ (errorOf (frame ("a", BINARY, { .isFinal = false }) + frame ("b")),
    "new message started before final frame for previous message was received");
    EXPECT_EQ (errorOf (frame ("a", CONTINUATION)), "invalid continuation frame");
    EXPECT_EQ (errorOf (frame ("a", 3)), "unknown opcode 3");
    EXPECT_EQ (errorOf (std::string ("\x82\xff\x80\0\0\0\0\0\0\0abcd", 14)),
    "invalid 64-bit payload length");
    EXPECT_EQ (errorOf (frame ("a", CLOSE)), "close frame payload cannot be 1 byte");
    for (const int status : { 999, 1004, 1005, 1006, 1015, 2999, 5000 }) {
        EXPECT_EQ (errorOf (closeFrame (status)),
        "invalid close status code " + std::to_string (status));
    }
}

TEST (WebSocketSessionTest, TellsWhyItEnds) {
    const auto after = [] (const std::string& error) {
        WebSocketSession session (true, false);
        session.closeAfter (error);
        // Only the first reason counts.
        session.close (1001, "Server Shutdown");
        const auto messages = allMessages (std::string (session.takeClose ().view ()));
        EXPECT_TRUE (session.takeClose ().empty ());
        return messages.at (0);
    };
    EXPECT_EQ (after (""), closed (1000, "Client Closed"));
    EXPECT_EQ (after ("Maximum Payload Violation"),
    closed (1009, "Maximum Message Payload Exceeded"));
    EXPECT_EQ (after ("no responders requires headers support"),
    closed (1011, "No Responders Requires Headers"));
    EXPECT_EQ (after ("Parser Error"), closed (1002, "Protocol Violation"));
}

TEST (WebSocketSessionTest, WrapsDataOfEverySize) {
    for (const bool browser : { false, true }) {
        const WebSocketSession session (true, browser);
        for (const size_t size : { 1, 125, 126, 4096, 4097, 65535, 65536, 100000 }) {
            const std::string data (size, 'x');
            std::vector<Buffer> output;
            const size_t added = session.wrap (Buffer (data), output);
            std::string all;
            for (const auto& buffer : output) {
                all += buffer.view ();
            }
            EXPECT_EQ (all.size (), size + added);
            const auto messages = allMessages (all);
            EXPECT_EQ (messages.size (), browser ? (size + 4095) / 4096 : 1);
            std::string content;
            for (const auto& message : messages) {
                EXPECT_EQ (message.operation, BINARY);
                content += message.data;
            }
            EXPECT_TRUE (content == data);
        }
    }
}

TEST (WebSocketServerTest, WorksTogetherWithOtherClients) {
    WebSocketServer server;
    WebSocketClient browser (server.webSocketPort ());
    TestSocket other (server.port);
    EXPECT_EQ (browser.info["port"], server.webSocketPort ());
    EXPECT_EQ (browser.info["host"], "127.0.0.1");
    EXPECT_FALSE (browser.info.contains ("auth_required"));
    EXPECT_FALSE (browser.info.contains ("tls_required"));
    EXPECT_EQ (browser.info["server_id"],
    nlohmann::json::parse (other.info.substr (5))["server_id"]);
    browser.connect ();
    EXPECT_EQ (browser.read (), PONG_ONLY[0]);
    other.send ("SUB a 1\r\n");
    other.sync ();
    browser.sendRaw (frame ("SUB b 2\r\nPUB a 5\r\nhe", TEXT, { .isFinal = false }) +
    frame ("ping", PING) + frame ("llo\r\nPING\r\n", CONTINUATION));
    EXPECT_EQ (browser.read (), (Received{ PONG, "ping" }));
    EXPECT_EQ (browser.read (), PONG_ONLY[0]);
    EXPECT_EQ (other.read (18), "MSG a 1 5\r\nhello\r\n");
    other.send ("PUB b 2\r\nhi\r\n");
    EXPECT_EQ (browser.read (), (Received{ BINARY, "MSG b 2 2\r\nhi\r\n" }));
}

TEST (WebSocketServerTest, SendsLargeMessages) {
    WebSocketServer server;
    for (const bool isBrowser : { false, true }) {
        WebSocketClient client (server.webSocketPort (),
        requestWith (isBrowser ? "User-Agent: Mozilla/5.0\r\n" : ""));
        client.connect ();
        EXPECT_EQ (client.read (), PONG_ONLY[0]);
        const std::string data (300000, 'x');
        client.send ("SUB a 1\r\nPUB a 300000\r\n" + data + "\r\n");
        const std::string expected = "MSG a 1 300000\r\n" + data + "\r\n";
        EXPECT_TRUE (client.readContent (expected.size ()) == expected);
        EXPECT_EQ (client.largest <= 4096, isBrowser);
    }
}

TEST (WebSocketServerTest, UsesTls) {
    WebSocketServer server ({ .tls = makeTls () });
    WebSocketClient client (server.webSocketPort (), requestWith (), true);
    EXPECT_EQ (client.info["tls_required"], true);
    EXPECT_EQ (client.info["tls_available"], true);
    client.connect ();
    EXPECT_EQ (client.read (), PONG_ONLY[0]);
    const std::string data (300000, 'x');
    client.send ("SUB a 1\r\nPUB a 300000\r\n" + data + "\r\n");
    const std::string expected = "MSG a 1 300000\r\n" + data + "\r\n";
    EXPECT_TRUE (client.readContent (expected.size ()) == expected);
    client.sendRaw (closeFrame (1000));
    EXPECT_EQ (client.readToEnd (), std::vector{ closed (1000, "") });
    // The others do without.
    TestSocket other (server.port);
    EXPECT_EQ (other.info.find ("tls_"), std::string::npos);
    // Without TLS, there is no answer that the client could read.
    WebSocketClient plain (server.webSocketPort ());
    EXPECT_FALSE (plain.response.starts_with ("HTTP"));
}

TEST (WebSocketServerTest, UsersCanComeFromCertificates) {
    const auto logsIn = [] (const std::string& name) {
        Credentials credentials;
        credentials.users[name]     = {};
        credentials.fromCertificate = true;
        WebSocketServer server ({ .tls = makeTls (true), .credentials = credentials });
        WebSocketClient client (server.webSocketPort (), requestWith (), true);
        EXPECT_EQ (client.info["tls_verify"], true);
        EXPECT_EQ (client.info["auth_required"], true);
        client.connect ();
        return client.read () == PONG_ONLY[0];
    };
    EXPECT_TRUE (logsIn ("CN=client"));
    EXPECT_FALSE (logsIn ("CN=other"));
}

TEST (WebSocketServerTest, HasALoginOfItsOwn) {
    WebSocketSettings settings{ .credentials = oneUser () };
    settings.credentials.defaultUser            = "guest";
    settings.credentials.users["guest"].enabled = true;
    WebSocketServer server (settings, {}, oneUser ());
    WebSocketClient client (server.webSocketPort ());
    // Also with a default user.
    EXPECT_EQ (client.info["auth_required"], true);
    client.connect ();
    EXPECT_EQ (client.read (), PONG_ONLY[0]);
    WebSocketClient wrong (server.webSocketPort ());
    wrong.connect (R"(,"user":"bob","pass":"x")");
    EXPECT_EQ (wrong.readToEnd (),
    (std::vector<Received>{ { BINARY, "-ERR 'Authorization Violation'\r\n" },
    closed (1008, "Authentication Failure") }));
    TestSocket other (server.port);
    EXPECT_EQ (other.readLine (), "-ERR 'Authorization Violation'\r\n");
}

TEST (WebSocketServerTest, LogsInWithCookies) {
    WebSocketServer server (
    { .credentials = oneUser (), .userCookie = "u", .passwordCookie = "p" }, {}, oneUser ());
    const std::string request = requestWith ("Cookie: u=bob; p=b\r\n");
    const auto firstAnswer = [&] (const std::string& login, const std::string& with) {
        WebSocketClient client (server.webSocketPort (), with);
        client.connect (login);
        return client.read ().value_or (Received{}).data;
    };
    EXPECT_EQ (firstAnswer ("", request), "PONG\r\n");
    EXPECT_EQ (firstAnswer (R"(,"user":"","pass":"")", request), "PONG\r\n");
    EXPECT_EQ (firstAnswer (R"(,"user":"guest","pass":"g")", request), "PONG\r\n");
    EXPECT_EQ (firstAnswer (R"(,"user":"guest")", request), "-ERR 'Authorization Violation'\r\n");
    EXPECT_EQ (firstAnswer ("", requestWith ()), "-ERR 'Authorization Violation'\r\n");
}

TEST (WebSocketServerTest, ChecksSlowPasswords) {
    Credentials credentials;
    credentials.user = "bob";
    // "s3cret"
    credentials.password =
    "$2b$04$abcdefghijklmnopqrstuuLZYjhNQAOdpbzt4WxWlUHjv1wsyH5DG";
    WebSocketServer server ({ .credentials = credentials });
    WebSocketClient client (server.webSocketPort ());
    // Also what comes while the password is checked.
    client.connect (R"(,"user":"bob","pass":"s3cret")");
    client.send ("PING\r\n");
    EXPECT_EQ (client.readContent (12), "PONG\r\nPONG\r\n");
    WebSocketClient wrong (server.webSocketPort ());
    wrong.connect (R"(,"user":"bob","pass":"wrong")");
    EXPECT_EQ (wrong.readToEnd ().back (), closed (1008, "Authentication Failure"));
}

TEST (WebSocketServerTest, SaysWhyItCloses) {
    WebSocketServer server;
    const auto endAfter = [&server] (const std::string& input) {
        WebSocketClient client (server.webSocketPort ());
        client.connect ();
        EXPECT_EQ (client.read (), PONG_ONLY[0]);
        client.sendRaw (input);
        return client.readToEnd ();
    };
    EXPECT_EQ (endAfter (frame ("FOO\r\n")),
    (std::vector<Received>{ { BINARY, "-ERR 'Unknown Protocol Operation'\r\n" },
    closed (1002, "Protocol Violation") }));
    EXPECT_EQ (endAfter (frame ("PUB a 2000000\r\n")),
    (std::vector<Received>{ { BINARY, "-ERR 'Maximum Payload Violation'\r\n" },
    closed (1009, "Maximum Message Payload Exceeded") }));
    EXPECT_EQ (endAfter (frame ("PING\r\n", 3)),
    std::vector{ closed (1002, "unknown opcode 3") });
    // What was asked for before still arrives.
    EXPECT_EQ (endAfter (frame ("PING\r\n") + closeFrame (1000, "bye") + frame ("PING\r\n")),
    (std::vector<Received>{ PONG_ONLY[0], closed (1000, "bye") }));

    WebSocketClient client (server.webSocketPort ());
    client.finishSending ();
    EXPECT_EQ (client.readToEnd (), std::vector{ closed (1000, "Client Closed") });
}

TEST (WebSocketServerTest, RefusesBadRequests) {
    WebSocketServer server;
    WebSocketClient client (server.webSocketPort (), "GET / HTTP/1.1\r\nHost: a\r\n\r\n");
    EXPECT_TRUE (client.response.starts_with ("HTTP/1.1 400 Bad Request\r\n"));
    EXPECT_EQ (client.rawToEnd (), "Bad Request\n");
    WebSocketClient tooEarly (server.webSocketPort (), requestWith () + "x");
    EXPECT_EQ (tooEarly.response, "");
}

TEST (WebSocketServerTest, LimitsTheTimeOfTheHandshake) {
    WebSocketServer server ({ .handshakeTimeout = std::chrono::milliseconds (50) });
    WebSocketClient client (server.webSocketPort (), "GET / HTTP/1.1\r\n");
    EXPECT_EQ (client.rawToEnd (), "");
    // Only that: this one has time.
    WebSocketClient patient (server.webSocketPort ());
    std::this_thread::sleep_for (std::chrono::milliseconds (100));
    patient.connect ();
    EXPECT_EQ (patient.read (), PONG_ONLY[0]);
}

TEST (WebSocketServerTest, LimitsTheTimeOfTheLogin) {
    WebSocketServer server (
    { .credentials = oneUser (), .loginTimeout = std::chrono::milliseconds (50) });
    WebSocketClient client (server.webSocketPort ());
    EXPECT_EQ (client.readToEnd (),
    (std::vector<Received>{ { BINARY, "-ERR 'Authentication Timeout'\r\n" },
    closed (1008, "Authentication Timeout") }));
}

TEST (WebSocketServerTest, HasAPingIntervalOfItsOwn) {
    WebSocketServer server ({ .pingInterval = std::chrono::milliseconds (30) });
    WebSocketClient client (server.webSocketPort ());
    const auto all = client.readToEnd ();
    ASSERT_GE (all.size (), 3);
    EXPECT_EQ (all[0], (Received{ BINARY, "PING\r\n" }));
    EXPECT_EQ (all[all.size () - 2], (Received{ BINARY, "-ERR 'Stale Connection'\r\n" }));
    EXPECT_EQ (all.back (), closed (1001, "Stale Connection"));
}

TEST (WebSocketServerTest, SharesTheLimitOfConnections) {
    WebSocketServer server ({}, { .maxConnections = 1 });
    {
        TestSocket other (server.port);
        other.sync ();
        WebSocketClient client (server.webSocketPort ());
        EXPECT_EQ (client.rest, "-ERR 'maximum connections exceeded'\r\n");
        EXPECT_EQ (client.readToEnd (),
        std::vector{ closed (1008, "Maximum Connections Exceeded") });
    }
}

TEST (WebSocketServerTest, SaysGoodbyeWhenTheServerStops) {
    WebSocketServer server;
    WebSocketClient client (server.webSocketPort ()),
    waiting (server.webSocketPort (), "");
    client.connect ();
    EXPECT_EQ (client.read (), PONG_ONLY[0]);
    server.stop ();
    EXPECT_EQ (client.readToEnd (), std::vector{ closed (1001, "Server Shutdown") });
    EXPECT_EQ (waiting.rawToEnd (), "");
}

TEST (WebSocketServerTest, MovesClientsInLameDuckMode) {
    WebSocketServer server ({},
    { .lameDuckGracePeriod = std::chrono::milliseconds (1),
    .lameDuckDuration      = std::chrono::seconds (2) });
    WebSocketClient client (server.webSocketPort ());
    client.connect (R"(,"protocol":1)");
    EXPECT_NE (client.read ().value_or (Received{}).data.find ("connect_info"),
    std::string::npos);
    server.server.startLameDuckMode ();
    const auto all = client.readToEnd ();
    ASSERT_EQ (all.size (), 2);
    EXPECT_NE (all[0].data.find ("\"ldm\":true"), std::string::npos);
    EXPECT_EQ (all[1], closed (1001, "Server Shutdown"));
}

TEST (WebSocketServerTest, EndsClientsThatAskTooMuch) {
    WebSocketServer server ({}, { .maxPending = 200000 });
    WebSocketClient client (server.webSocketPort ());
    const std::string ping = frame (std::string (125, 'x'), PING);
    std::string many;
    for (int i = 0; i < 1000; i++) {
        many += ping;
    }
    // Never reads the answers, so the buffers of the system are full at some point.
    EXPECT_ANY_THROW ({
        for (int i = 0; i < 1000; i++) {
            client.sendRaw (many);
        }
    });
}

TEST (WebSocketServerTest, TellsWhichAddressIsTaken) {
    WebSocketServer server;
    WebSocketSettings settings = local ();
    settings.port              = server.webSocketPort ();
    Server second ({}, 1, {}, {}, {}, {}, {}, settings);
    try {
        second.listen ("127.0.0.1", 0);
        FAIL ();
    } catch (const std::exception& e) {
        EXPECT_TRUE (
        std::string (e.what ()).starts_with ("websocket on 127.0.0.1 port "))
        << e.what ();
    }
}
