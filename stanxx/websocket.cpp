#include "websocket.h"
#include "utf8.h"
#include <algorithm>
#include <cctype>
#include <cstring>
#include <fmt/format.h>
#include <iterator>
#include <openssl/evp.h>
#include <utility>

namespace stanxx {

namespace {

enum Operation : uint8_t {
    Continuation = 0,
    Text         = 1,
    Binary       = 2,
    Close        = 8,
    Ping         = 9,
    Pong         = 10,
};

constexpr uint8_t FINAL      = 0x80;
constexpr uint8_t COMPRESSED = 0x40;
constexpr uint8_t RESERVED   = 0x30;
constexpr uint8_t MASKED     = 0x80;

// Browsers work better with limited messages, says nats-server.
constexpr size_t MAX_FOR_BROWSERS = 4096;
// Above this, the header is sent from a buffer of its own.
constexpr size_t MAX_COPIED = 4096;
// Of messages to clients.
constexpr size_t MAX_HEADER = 10;

char lower (char c) {
    return static_cast<char> (std::tolower (static_cast<unsigned char> (c)));
}

std::string lowerCase (std::string_view text) {
    std::string result (text);
    std::ranges::transform (result, result.begin (), lower);
    return result;
}

bool isSame (std::string_view a, std::string_view b) {
    return std::ranges::equal (a, b, {}, lower, lower);
}

std::string_view trim (std::string_view text) {
    const size_t start = text.find_first_not_of (" \t");
    return start == std::string_view::npos ?
    "" :
    text.substr (start, text.find_last_not_of (" \t") - start + 1);
}

// Calls visit (part) for each.
template <typename Visitor>
void split (std::string_view text, char separator, Visitor&& visit) {
    while (true) {
        const size_t end = text.find (separator);
        visit (text.substr (0, end));
        if (end == std::string_view::npos) {
            return;
        }
        text.remove_prefix (end + 1);
    }
}

// 16 bytes in base64
bool isKey (std::string_view key) {
    return key.size () == 24 && key.ends_with ("==") &&
    std::ranges::all_of (key.substr (0, 22),
    [] (unsigned char c) { return std::isalnum (c) || c == '+' || c == '/'; });
}

// Shows the client that this is really a WebSocket server.
std::string answerTo (std::string_view key) {
    const std::string text = std::string (key) + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    std::array<unsigned char, EVP_MAX_MD_SIZE> hash;
    unsigned int size = 0;
    EVP_Digest (text.data (), text.size (), hash.data (), &size, EVP_sha1 (), nullptr);
    std::array<unsigned char, EVP_MAX_MD_SIZE * 2> result;
    const int length =
    EVP_EncodeBlock (result.data (), hash.data (), static_cast<int> (size));
    return { result.begin (), result.begin () + length };
}

std::string_view textOf (int status) {
    switch (status) {
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 431: return "Request Header Fields Too Large";
    default: return "Bad Request";
    }
}

// Puts the port that the scheme stands for when there is none.
std::optional<Origin> makeOrigin (std::string scheme, std::string_view address) {
    std::string port = scheme == "https" ? "443" : "80";
    // Colons belong to an IPv6 address in brackets.
    const size_t bracket = address.starts_with ('[') ? address.find (']') : 0;
    if (bracket == std::string_view::npos) {
        return std::nullopt;
    }
    const size_t colon = address.find (':', bracket);
    if (colon != std::string_view::npos) {
        port = address.substr (colon + 1);
        if (port.empty () ||
        !std::ranges::all_of (port, [] (char c) { return c >= '0' && c <= '9'; })) {
            return std::nullopt;
        }
    }
    const std::string_view host = address.substr (0, colon);
    if (host.empty ()) {
        return std::nullopt;
    }
    return Origin{ std::move (scheme), lowerCase (host), std::move (port) };
}

void appendHeader (Buffer& buffer, Operation operation, size_t size) {
    const auto add = [&buffer] (uint64_t value, size_t bytes) {
        char* out = buffer.extend (bytes);
        for (size_t i = 0; i < bytes; i++) {
            out[i] = static_cast<char> (value >> 8 * (bytes - 1 - i));
        }
    };
    add (FINAL | operation, 1);
    if (size <= 125) {
        add (size, 1);
    } else if (size <= 0xffff) {
        add (126, 1);
        add (size, 2);
    } else {
        add (127, 1);
        add (size, 8);
    }
}

// Those that say that there was none, or an error that can not be sent, may not
// be sent all the same.
bool isCloseStatus (unsigned status) {
    return (status >= 1000 && status <= 1014 && status != 1004 &&
           status != 1005 && status != 1006) ||
    (status >= 3000 && status < 5000);
}

} // namespace

bool isHttpToken (std::string_view text) {
    return !text.empty () && std::ranges::all_of (text, [] (unsigned char c) {
        return std::isalnum (c) ||
        std::string_view ("!#$%&'*+-.^_`|~").find (static_cast<char> (c)) !=
        std::string_view::npos;
    });
}

std::optional<Origin> Origin::parse (std::string_view url) {
    const size_t colon = url.find ("://");
    if (colon == std::string_view::npos || colon == 0 ||
    !std::ranges::all_of (
    url.substr (0, colon), [] (unsigned char c) { return std::isalnum (c); })) {
        return std::nullopt;
    }
    std::string_view address = url.substr (colon + 3);
    address = address.substr (0, address.find_first_of ("/?#"));
    // A user has no meaning here.
    address.remove_prefix (address.rfind ('@') + 1);
    return makeOrigin (lowerCase (url.substr (0, colon)), address);
}

std::optional<Origin> Origin::ofHost (std::string_view host, bool tls) {
    return makeOrigin (tls ? "https" : "http", host);
}

struct WebSocketUpgrade::Headers {
    std::vector<std::pair<std::string_view, std::string_view>> entries;

    // Returns false when something is not valid.
    bool add (std::string_view line) {
        const size_t colon          = line.find (':');
        const std::string_view name = line.substr (0, colon);
        const std::string_view value =
        colon == std::string_view::npos ? "" : trim (line.substr (colon + 1));
        entries.emplace_back (name, value);
        return colon != std::string_view::npos && isHttpToken (name) &&
        std::ranges::none_of (value,
        [] (unsigned char c) { return (c < 0x20 && c != '\t') || c == 0x7f; });
    }
    size_t count (std::string_view name) const {
        return std::ranges::count_if (entries,
        [name] (const auto& entry) { return isSame (entry.first, name); });
    }
    // The first one, or an empty one.
    std::string_view get (std::string_view name) const {
        const auto it = std::ranges::find_if (entries,
        [name] (const auto& entry) { return isSame (entry.first, name); });
        return it == entries.end () ? "" : it->second;
    }
    // Whether the value is in the list, or in one of several.
    bool contains (std::string_view name, std::string_view value) const {
        bool found = false;
        for (const auto& entry : entries) {
            if (isSame (entry.first, name)) {
                split (entry.second, ',', [&] (std::string_view item) {
                    found |= isSame (trim (item), value);
                });
            }
        }
        return found;
    }
};

WebSocketUpgrade::Result WebSocketUpgrade::read (std::string_view data) {
    // The end can be split.
    const size_t start = _request.size () - std::min<size_t> (_request.size (), 3);
    _request += data;
    const size_t end   = _request.find ("\n\r\n", start);
    const size_t other = _request.find ("\n\n", start);
    const size_t size  = end < other ? end + 3 :
     other == std::string::npos      ? other :
                                       other + 2;
    int status         = 431;
    if (size <= MAX_SIZE) {
        // Nobody may send anything before the answer. This could also be the
        // content of a request, so it gets none.
        if (size < _request.size ()) {
            _error = "data after the request";
            return Result::Refused;
        }
        status = check (_request);
    } else if (_request.size () <= MAX_SIZE) {
        return Result::Incomplete;
    }
    const bool isAccepted = status == 101;
    if (!isAccepted) {
        const std::string_view text = textOf (status);
        _error                      = text;
        _response.append (fmt::format (
        "HTTP/1.1 {} {}\r\nContent-Type: text/plain; charset=utf-8\r\n"
        "Sec-Websocket-Version: 13\r\nX-Content-Type-Options: nosniff\r\n"
        "Connection: close\r\nContent-Length: {}\r\n\r\n",
        status, text, text.size () + 1));
        if (!_request.starts_with ("HEAD ")) {
            _response.append (fmt::format ("{}\n", text));
        }
    }
    _request = {};
    return isAccepted ? Result::Accepted : Result::Refused;
}

int WebSocketUpgrade::check (std::string_view request) {
    Headers headers;
    std::string_view first;
    // Empty lines before the request have no meaning.
    bool isValid = true;
    split (request, '\n', [&] (std::string_view line) {
        if (line.ends_with ('\r')) {
            line.remove_suffix (1);
        }
        if (first.empty ()) {
            first = line;
        } else if (!line.empty ()) {
            isValid = isValid && headers.add (line);
        }
    });
    const size_t methodEnd      = first.find (' ');
    const size_t pathEnd        = first.rfind (' ');
    const std::string_view kind = first.substr (pathEnd + 1);
    if (!isValid || methodEnd == pathEnd ||
    (kind != "HTTP/1.1" && kind != "HTTP/1.0") || headers.count ("Host") != 1) {
        return 400;
    }
    std::string_view path = first.substr (methodEnd + 1, pathEnd - methodEnd - 1);
    path = path.substr (0, path.find ('?'));
    // These would be for other kinds of clients.
    if (path.ends_with ("/mqtt") || path.ends_with ("/leafnode")) {
        return 404;
    }
    if (first.substr (0, methodEnd) != "GET") {
        return 405;
    }
    const std::string_view host   = headers.get ("Host");
    const std::string_view key    = headers.get ("Sec-WebSocket-Key");
    const std::string_view length = headers.get ("Content-Length");
    if (host.empty () || !headers.contains ("Upgrade", "websocket") ||
    !headers.contains ("Connection", "upgrade") || !isKey (key) ||
    !headers.contains ("Sec-WebSocket-Version", "13") ||
    (!length.empty () && length != "0") || headers.count ("Transfer-Encoding") > 0) {
        return 400;
    }
    if (!isOriginAllowed (headers, host)) {
        return 403;
    }

    _masked  = headers.get ("Nats-No-Masking") != "true";
    _browser = headers.get ("User-Agent").starts_with ("Mozilla/");
    for (const auto& [name, value] : headers.entries) {
        if (isSame (name, "Cookie")) {
            readCookies (value);
        }
    }
    _response.append (
    fmt::format ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                 "Connection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n{}{}\r\n",
    answerTo (key), _masked ? "" : "Nats-No-Masking: true\r\n", _settings.headers));
    return 101;
}

bool WebSocketUpgrade::isOriginAllowed (const Headers& headers, std::string_view host) const {
    if (!_settings.sameOrigin && _settings.allowedOrigins.empty ()) {
        return true;
    }
    std::string_view text = headers.get ("Origin");
    if (text.empty ()) {
        text = headers.get ("Sec-WebSocket-Origin");
    }
    // Browsers always send it, and others could send anything.
    if (text.empty ()) {
        return true;
    }
    const auto origin = Origin::parse (text);
    return origin &&
    (!_settings.sameOrigin || origin == Origin::ofHost (host, _settings.tls != nullptr)) &&
    (_settings.allowedOrigins.empty () ||
    std::ranges::find (_settings.allowedOrigins, *origin) !=
    _settings.allowedOrigins.end ());
}

void WebSocketUpgrade::readCookies (std::string_view list) {
    split (list, ';', [this] (std::string_view cookie) {
        cookie                      = trim (cookie);
        const size_t end            = cookie.find ('=');
        const std::string_view name = cookie.substr (0, end);
        std::string_view value =
        end == std::string_view::npos ? "" : cookie.substr (end + 1);
        if (value.size () > 1 && value.starts_with ('"') && value.ends_with ('"')) {
            value = value.substr (1, value.size () - 2);
        }
        if (!isHttpToken (name) || std::ranges::any_of (value, [] (unsigned char c) {
                return c < 0x20 || c >= 0x7f || c == '"' || c == '\\';
            })) {
            return;
        }
        for (const auto& [wanted, target] :
        { std::pair{ &_settings.userCookie, &_cookies.user },
        std::pair{ &_settings.passwordCookie, &_cookies.password },
        std::pair{ &_settings.tokenCookie, &_cookies.token } }) {
            if (*wanted == name) {
                *target = value;
            }
        }
    });
}

std::optional<std::span<char>> WebSocketSession::next (std::span<char>& input) {
    while (!_closed && !input.empty ()) {
        if (_left == 0) {
            _header[_headerSize++] = static_cast<uint8_t> (input.front ());
            input                  = input.subspan (1);
            if (_headerSize == 2 && !checkHeader ()) {
                break;
            }
            if (_headerSize >= 2 && _headerSize == wantedHeaderSize ()) {
                if (!readHeader () || (_left == 0 && _isControl && !finishControl ())) {
                    break;
                }
            }
            continue;
        }
        const auto part = input.first (std::min<uint64_t> (_left, input.size ()));
        input = input.subspan (part.size ());
        _left -= part.size ();
        unmask (part);
        if (!_isControl) {
            return part;
        }
        _control.append (part.begin (), part.end ());
        if (_left == 0 && !finishControl ()) {
            break;
        }
    }
    return _closed ? std::nullopt : std::optional (std::span<char>{});
}

size_t WebSocketSession::wantedHeaderSize () const {
    const int size = _header[1] & 0x7f;
    return 2 +
    (size == 126 ? 2 :
    size == 127  ? 8 :
                   0) +
    (_header[1] & MASKED ? 4 : 0);
}

// The texts are those of nats-server.
bool WebSocketSession::checkHeader () {
    const uint8_t operation = _header[0] & 0x0f;
    const bool isFinal      = _header[0] & FINAL;
    if (_header[0] & RESERVED) {
        return fail ("RSV2 and RSV3 must be clear");
    }
    if (_header[0] & COMPRESSED) {
        return fail (
        "compressed frame received without negotiated permessage-deflate");
    }
    if (_masked && !(_header[1] & MASKED)) {
        return fail ("mask bit missing");
    }
    _isControl = false;
    switch (operation) {
    case Close:
    case Ping:
    case Pong:
        _isControl = true;
        if ((_header[1] & 0x7f) > MAX_CONTROL) {
            return fail (fmt::format (
            "control frame length bigger than maximum allowed of {} bytes", MAX_CONTROL));
        }
        if (!isFinal) {
            return fail ("control frame does not have final bit set");
        }
        return true;
    case Text:
    case Binary:
        if (_unfinished) {
            return fail ("new message started before final frame for previous "
                         "message was received");
        }
        break;
    case Continuation:
        if (!_unfinished) {
            return fail ("invalid continuation frame");
        }
        break;
    default: return fail (fmt::format ("unknown opcode {}", operation));
    }
    _unfinished = !isFinal;
    return true;
}

bool WebSocketSession::readHeader () {
    const size_t maskSize  = _header[1] & MASKED ? _mask.size () : 0;
    const size_t maskStart = std::exchange (_headerSize, 0) - maskSize;
    _left                  = _header[1] & 0x7f;
    if (maskStart > 2) {
        _left = 0;
        for (size_t i = 2; i < maskStart; i++) {
            _left = _left << 8 | _header[i];
        }
    }
    if (_left >> 63) {
        _left = 0;
        return fail ("invalid 64-bit payload length");
    }
    _mask = {};
    std::copy_n (_header.begin () + maskStart, maskSize, _mask.begin ());
    _maskPosition = 0;
    return true;
}

void WebSocketSession::unmask (std::span<char> data) {
    // Starts where the last part has ended.
    std::array<char, 8> mask;
    for (size_t i = 0; i < mask.size (); i++) {
        mask[i] = _mask[(_maskPosition + i) % _mask.size ()];
    }
    _maskPosition   = (_maskPosition + data.size ()) % _mask.size ();
    const auto word = std::bit_cast<uint64_t> (mask);
    if (word == 0) {
        return;
    }
    size_t i = 0;
    for (; i + sizeof (word) <= data.size (); i += sizeof (word)) {
        uint64_t part;
        std::memcpy (&part, data.data () + i, sizeof (part));
        part ^= word;
        std::memcpy (data.data () + i, &part, sizeof (part));
    }
    for (; i < data.size (); i++) {
        data[i] = static_cast<char> (data[i] ^ mask[i % mask.size ()]);
    }
}

// Returns false when the session is over.
bool WebSocketSession::finishControl () {
    const std::string content = std::exchange (_control, {});
    switch (_header[0] & 0x0f) {
    case Ping:
        appendHeader (_replies, Pong, content.size ());
        _replies.append (content);
        return true;
    case Pong: return true;
    default: break;
    }
    if (content.empty ()) {
        // The answer has no status either.
        _closed = true;
        appendHeader (_close, Close, 0);
        return false;
    }
    if (content.size () == 1) {
        return fail ("close frame payload cannot be 1 byte");
    }
    const auto status = static_cast<uint16_t> (
    static_cast<uint8_t> (content[0]) << 8 | static_cast<uint8_t> (content[1]));
    const std::string_view reason = std::string_view (content).substr (2);
    if (!isCloseStatus (status)) {
        return fail (fmt::format ("invalid close status code {}", status));
    }
    if (isUtf8 (reason)) {
        close (status, reason);
    } else {
        close (1007, "invalid utf8 body in close frame");
    }
    return false;
}

bool WebSocketSession::fail (std::string error) {
    close (1002, error);
    _error = std::move (error);
    return false;
}

void WebSocketSession::close (uint16_t status, std::string_view reason) {
    if (std::exchange (_closed, true)) {
        return;
    }
    appendHeader (_close, Close, 2 + reason.size ());
    const char bytes[]{ static_cast<char> (status >> 8), static_cast<char> (status & 0xff) };
    _close.append ({ bytes, sizeof (bytes) });
    _close.append (reason);
}

// Texts and numbers are those of nats-server.
void WebSocketSession::closeAfter (std::string_view error) {
    struct Reason {
        std::string_view error;
        uint16_t status;
        std::string_view text;
    };
    static constexpr Reason REASONS[]{
        { "", 1000, "Client Closed" },
        { "Authorization Violation", 1008, "Authentication Failure" },
        { "Authentication Timeout", 1008, "Authentication Timeout" },
        { "maximum connections exceeded", 1008, "Maximum Connections Exceeded" },
        { "maximum account active connections exceeded", 1008, "Maximum Account Connections Exceeded" },
        { "maximum control line exceeded", 1008, "Maximum Control Line Exceeded" },
        { "Maximum Payload Violation", 1009, "Maximum Message Payload Exceeded" },
        { "Stale Connection", 1001, "Stale Connection" },
        { "no responders requires headers support", 1011, "No Responders Requires Headers" },
    };
    const auto* reason = std::ranges::find (REASONS, error, &Reason::error);
    if (reason == std::end (REASONS)) {
        close (1002, "Protocol Violation");
    } else {
        close (reason->status, reason->text);
    }
}

size_t WebSocketSession::wrap (Buffer&& data, std::vector<Buffer>& output) const {
    const size_t size  = data.size ();
    const size_t limit = _browser ? MAX_FOR_BROWSERS : size;
    Buffer result;
    if (size > MAX_COPIED && !_browser) {
        appendHeader (result, Binary, size);
        const size_t added = result.size ();
        output.push_back (std::move (result));
        output.push_back (std::move (data));
        return added;
    }
    result.reserve (size + (size / MAX_FOR_BROWSERS + 1) * MAX_HEADER);
    for (size_t i = 0; i < size; i += limit) {
        const std::string_view part = data.view ().substr (i, limit);
        appendHeader (result, Binary, part.size ());
        result.append (part);
    }
    const size_t added = result.size () - size;
    output.push_back (std::move (result));
    return added;
}

} // namespace stanxx
