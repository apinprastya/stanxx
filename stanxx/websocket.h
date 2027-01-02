#pragma once

#include "buffer.h"
#include "credentials.h"
#include "tls.h"
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// What names of headers and cookies consist of.
bool isHttpToken (std::string_view text);

// The site that a browser has loaded a page from.
struct Origin {
    std::string scheme;
    std::string host;
    std::string port;

    // Takes a URL. Nothing when it has no scheme or host.
    static std::optional<Origin> parse (std::string_view url);
    // The same from the Host header of a request.
    static std::optional<Origin> ofHost (std::string_view host, bool tls);

    bool operator== (const Origin&) const = default;
};

// How clients connect with WebSocket, mostly from browsers.
struct WebSocketSettings {
    std::string address = "0.0.0.0";
    // 0 picks a free one.
    uint16_t port{};
    // Null without TLS.
    std::shared_ptr<const TlsContext> tls{};
    // For these clients, in place of those for others.
    Credentials credentials{};
    std::optional<std::chrono::milliseconds> loginTimeout{};
    std::optional<std::chrono::milliseconds> pingInterval{};
    // For TLS and the request together.
    std::chrono::milliseconds handshakeTimeout{ std::chrono::seconds (10) };

    // Pages from elsewhere are refused. Clients that are no browsers do not say
    // where they come from, so these rules never apply to them.
    bool sameOrigin{};
    // Empty means all.
    std::vector<Origin> allowedOrigins{};

    // Names of cookies that are used when CONNECT does not have a value. Empty
    // means none.
    std::string userCookie{};
    std::string passwordCookie{};
    std::string tokenCookie{};
    // More lines for the response.
    std::string headers{};
};

// The HTTP request that every WebSocket connection starts with, and its answer.
class WebSocketUpgrade {
    public:
    // More than nats-server needs for its own, but cookies can be long.
    static constexpr size_t MAX_SIZE = 64 * 1024;

    // The settings must outlive this.
    explicit WebSocketUpgrade (const WebSocketSettings& settings)
    : _settings (settings) {
    }

    enum class Result { Incomplete, Accepted, Refused };
    // Takes the next part of the request. Not after another result.
    Result read (std::string_view data);

    // What to send to the client. Can be empty when it is refused.
    Buffer takeResponse () {
        return std::move (_response);
    }

    // Why it is refused.
    const std::string& error () const {
        return _error;
    }

    // Once it is accepted:
    Login takeCookies () {
        return std::move (_cookies);
    }
    bool isMasked () const {
        return _masked;
    }
    bool isBrowser () const {
        return _browser;
    }

    private:
    const WebSocketSettings& _settings;
    std::string _request;
    Buffer _response;
    std::string _error;
    Login _cookies;
    bool _masked = true;
    bool _browser{};

    struct Headers;
    // Returns the status of the response.
    int check (std::string_view request);
    bool isOriginAllowed (const Headers& headers, std::string_view host) const;
    void readCookies (std::string_view list);
};

// The messages of an open connection. Only transforms bytes: it knows nothing
// about sockets. NATS commands can begin and end anywhere in a message.
class WebSocketSession {
    public:
    // Clients mask what they send, unless both sides have agreed not to.
    // Browsers get smaller messages, like from nats-server.
    WebSocketSession (bool masked, bool browser)
    : _masked (masked), _browser (browser) {
    }

    // Takes the next piece of content out of `input`, which is changed in
    // place. Returns an empty one when there is no more input, and nothing when
    // the client has closed the session or broke the rules.
    std::optional<std::span<char>> next (std::span<char>& input);

    // Puts data into messages at the end of `output`. Returns how many bytes
    // that has added.
    size_t wrap (Buffer&& data, std::vector<Buffer>& output) const;

    // Answers to the client that next () made.
    Buffer takeReplies () {
        return std::move (_replies);
    }

    // Why the session ends. Only the first reason counts.
    void close (uint16_t status, std::string_view reason);
    // The same for an error that the client was sent, and empty when it has left.
    void closeAfter (std::string_view error);
    // What to send at the very end. Empty the second time.
    Buffer takeClose () {
        return std::move (_close);
    }

    // Why next () returned nothing. Empty when the client has closed the session.
    const std::string& error () const {
        return _error;
    }

    private:
    static constexpr size_t MAX_CONTROL = 125;

    const bool _masked;
    const bool _browser;

    // Two bytes, up to eight for the size, and the mask.
    std::array<uint8_t, 14> _header{};
    size_t _headerSize{};
    uint64_t _left{};
    std::array<char, 4> _mask{};
    // Of the next byte.
    size_t _maskPosition{};
    bool _isControl{};
    std::string _control;
    // A message that has more parts to come.
    bool _unfinished{};

    Buffer _replies;
    Buffer _close;
    bool _closed{};
    std::string _error;

    size_t wantedHeaderSize () const;
    bool checkHeader ();
    bool readHeader ();
    bool finishControl ();
    void unmask (std::span<char> data);
    bool fail (std::string error);
};

} // namespace stanxx
