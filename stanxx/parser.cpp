#include "parser.h"
#include <algorithm>
#include <charconv>

namespace stanxx {

namespace {

constexpr std::string_view CRLF = "\r\n";

// These helpers run for every message. Plain loops are much faster here than
// the search functions of std::string_view, because words are so short.

bool isBlank (char c) {
    return c == ' ' || c == '\t';
}

// Position of the first blank from `start`, or the size.
size_t findBlank (std::string_view text, size_t start) {
    while (start < text.size () && !isBlank (text[start])) {
        start++;
    }
    return start;
}

size_t skipBlanks (std::string_view text, size_t start) {
    while (start < text.size () && isBlank (text[start])) {
        start++;
    }
    return start;
}

// `upper` must be upper case.
bool equalsIgnoreCase (std::string_view value, std::string_view upper) {
    if (value.size () != upper.size ()) {
        return false;
    }
    for (size_t i = 0; i < value.size (); i++) {
        const char c = value[i];
        if ((c >= 'a' && c <= 'z' ? c - 'a' + 'A' : c) != upper[i]) {
            return false;
        }
    }
    return true;
}

void splitTokens (std::string_view input, std::vector<std::string_view>& tokens) {
    tokens.clear ();
    size_t start = skipBlanks (input, 0);
    while (start < input.size ()) {
        const size_t end = findBlank (input, start);
        tokens.push_back (input.substr (start, end - start));
        start = skipBlanks (input, end);
    }
}

// For SUB and UNSUB, nats-server also splits at a carriage return.
void splitSubscribeTokens (std::string_view input, std::vector<std::string_view>& tokens) {
    constexpr std::string_view BLANKS = " \t\r";
    tokens.clear ();
    size_t start = input.find_first_not_of (BLANKS);
    while (start != std::string_view::npos) {
        const size_t end = std::min (input.find_first_of (BLANKS, start), input.size ());
        tokens.push_back (input.substr (start, end - start));
        start = input.find_first_not_of (BLANKS, end);
    }
}

template <typename T> bool parseNumber (std::string_view text, T& value) {
    const char* end = text.data () + text.size ();
    auto [ptr, ec]  = std::from_chars (text.data (), end, value);
    return ec == std::errc () && ptr == end;
}

} // namespace

std::string_view ParserError::message () const {
    switch (code) {
    case ParseErrorCode::UnknownOperation: return "Unknown Protocol Operation";
    case ParseErrorCode::ControlLineTooLong:
        return "maximum control line exceeded";
    case ParseErrorCode::PayloadTooLarge: return "Maximum Payload Violation";
    case ParseErrorCode::NotLoggedIn: return "Authorization Violation";
    case ParseErrorCode::BadArguments:
    case ParseErrorCode::BadPayloadTerminator: break;
    }
    return "Parser Error";
}

MessageParser::MessageParser (ParserHandler* handler, ParserLimits limits)
: _handler (handler), _limits (limits) {
}

std::optional<ParserError> MessageParser::parseMessage (std::span<const char> data) {
    if (_error || _stopped) {
        return _error;
    }
    if (_pending.empty ()) {
        const size_t used = consume (std::string_view (data.data (), data.size ()));
        if (!_error) {
            _pending.assign (data.begin () + used, data.end ());
        }
    } else {
        _pending.insert (_pending.end (), data.begin (), data.end ());
        const size_t used =
        consume (std::string_view (_pending.data (), _pending.size ()));
        _pending.erase (_pending.begin (), _pending.begin () + used);
    }
    return _error;
}

// Handles every complete command in `input` and returns how many bytes it used.
size_t MessageParser::consume (std::string_view input) {
    size_t pos = 0;
    while (!_error && !_stopped && !_paused && pos < input.size ()) {
        const std::string_view rest = input.substr (pos);

        if (_readingPayload) {
            const size_t length = _publishArg.length;
            if (rest.size () < length + CRLF.size ()) {
                break;
            }
            if (rest.substr (length, CRLF.size ()) != CRLF) {
                fail (ParseErrorCode::BadPayloadTerminator);
                break;
            }
            _handler->processPublish (_publishArg, std::span (rest.data (), length));
            _readingPayload = false;
            pos += length + CRLF.size ();
            continue;
        }

        const size_t end = rest.find ('\n', _scanned);
        if (std::min (end, rest.size ()) > _limits.maxControlLine) {
            fail (ParseErrorCode::ControlLineTooLong);
            break;
        }
        if (end == std::string_view::npos) {
            _scanned = rest.size ();
            break;
        }
        _scanned              = 0;
        std::string_view line = rest.substr (0, end);
        if (line.ends_with ('\r')) {
            line.remove_suffix (1);
        }
        parseLine (line);
        pos += end + 1;
    }
    return pos;
}

void MessageParser::parseLine (std::string_view line) {
    const size_t verbEnd        = findBlank (line, 0);
    const std::string_view verb = line.substr (0, verbEnd);
    const std::string_view args = line.substr (skipBlanks (line, verbEnd));

    if (_onlyConnect && !equalsIgnoreCase (verb, "CONNECT") &&
    !_handler->processMissingConnect ()) {
        return fail (ParseErrorCode::NotLoggedIn);
    }
    // Logging in without CONNECT can fail for other reasons.
    if (_stopped) {
        return;
    }
    if (equalsIgnoreCase (verb, "PUB") || equalsIgnoreCase (verb, "HPUB")) {
        splitTokens (args, _tokens);
        parsePublish (verb.size () == 4);
    } else if (equalsIgnoreCase (verb, "SUB")) {
        splitSubscribeTokens (args, _tokens);
        parseSubscribe ();
    } else if (equalsIgnoreCase (verb, "UNSUB")) {
        splitSubscribeTokens (args, _tokens);
        parseUnsubscribe ();
    } else if (equalsIgnoreCase (verb, "PING")) {
        _handler->processPing ();
    } else if (equalsIgnoreCase (verb, "PONG")) {
        _handler->processPong ();
    } else if (equalsIgnoreCase (verb, "CONNECT")) {
        _handler->processConnect (std::span (args.data (), args.size ()));
    } else if (equalsIgnoreCase (verb, "-ERR")) {
        _handler->processError (args);
    } else if (!equalsIgnoreCase (verb, "+OK")) {
        fail (ParseErrorCode::UnknownOperation);
    }
}

// PUB <subject> [reply] <size>
// HPUB <subject> [reply] <header size> <total size>
void MessageParser::parsePublish (bool hasHeaders) {
    const size_t required = hasHeaders ? 3 : 2;
    if (_tokens.size () != required && _tokens.size () != required + 1) {
        return fail (ParseErrorCode::BadArguments);
    }
    if (!parseNumber (_tokens.back (), _publishArg.length)) {
        return fail (ParseErrorCode::BadArguments);
    }
    _publishArg.headerLength.reset ();
    if (hasHeaders) {
        size_t headerLength{};
        if (!parseNumber (_tokens[_tokens.size () - 2], headerLength) ||
        headerLength > _publishArg.length) {
            return fail (ParseErrorCode::BadArguments);
        }
        _publishArg.headerLength = headerLength;
    }
    if (_publishArg.length > _limits.maxPayload) {
        return fail (ParseErrorCode::PayloadTooLarge);
    }
    _publishArg.subject.assign (_tokens[0]);
    _publishArg.reply.assign (_tokens.size () > required ? _tokens[1] : std::string_view{});
    _readingPayload = true;
}

// SUB <subject> [queue group] <id>
void MessageParser::parseSubscribe () {
    if (_tokens.size () == 2) {
        _handler->processSubscribe ({ _tokens[0], {}, _tokens[1] });
    } else if (_tokens.size () == 3) {
        _handler->processSubscribe ({ _tokens[0], _tokens[1], _tokens[2] });
    } else {
        fail (ParseErrorCode::BadArguments);
    }
}

// UNSUB <id> [max messages]
void MessageParser::parseUnsubscribe () {
    if (_tokens.empty () || _tokens.size () > 2) {
        return fail (ParseErrorCode::BadArguments);
    }
    UnsubscribeArg arg{ _tokens[0] };
    if (_tokens.size () == 2 && !parseNumber (_tokens[1], arg.maxMessages)) {
        return fail (ParseErrorCode::BadArguments);
    }
    _handler->processUnsubscribe (arg);
}

void MessageParser::stop () {
    _stopped = true;
}

void MessageParser::fail (ParseErrorCode code) {
    _error = ParserError{ code };
}

} // namespace stanxx
