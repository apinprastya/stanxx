#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

enum class ParseErrorCode {
    UnknownOperation,
    BadArguments,
    ControlLineTooLong,
    PayloadTooLarge,
    BadPayloadTerminator,
    NotLoggedIn,
};

struct ParserError {
    ParseErrorCode code;

    // Text to put in the -ERR reply.
    std::string_view message () const;
};

struct PublishArg {
    std::string subject;
    std::string reply;
    // Total payload size, including the headers when there are any.
    size_t length{};
    // Only set for HPUB.
    std::optional<size_t> headerLength;
};

// The views are only valid during the handler call.
struct SubscribeArg {
    std::string_view subject;
    std::string_view queue;
    std::string_view id;
};

struct UnsubscribeArg {
    std::string_view id;
    // 0 means unsubscribe now.
    uint64_t maxMessages{};
};

class ParserHandler {
    public:
    virtual ~ParserHandler () = default;

    // The first command is not CONNECT, although a login is needed. Returns
    // whether the client may go on all the same.
    virtual bool processMissingConnect () {
        return false;
    }
    virtual void processError (std::string_view message)        = 0;
    virtual void processConnect (std::span<const char> data)    = 0;
    virtual void processPing ()                                 = 0;
    virtual void processPong ()                                 = 0;
    virtual void processSubscribe (const SubscribeArg& arg)     = 0;
    virtual void processUnsubscribe (const UnsubscribeArg& arg) = 0;
    virtual void processPublish (const PublishArg& arg, std::span<const char> data) = 0;
};

struct ParserLimits {
    size_t maxControlLine = 4096;
    size_t maxPayload     = 1024 * 1024;
};

// Incremental parser for the client side of the NATS protocol. Input may be
// split at any byte; only incomplete commands are copied.
class MessageParser {
    public:
    explicit MessageParser (ParserHandler* handler, ParserLimits limits = {});

    // After an error the stream cannot be resynchronised: the error is
    // returned again by every later call, and the connection should be closed.
    std::optional<ParserError> parseMessage (std::span<const char> data);

    // Ignores all further input. A handler can call this to refuse the rest of
    // the data being parsed.
    void stop ();

    // Keeps further input until resume (), which handles it. A handler can call
    // this when it can not go on yet.
    void pause () {
        _paused = true;
    }
    std::optional<ParserError> resume () {
        _paused = false;
        return parseMessage ({});
    }

    // While this is on, everything but CONNECT is an error.
    void allowOnlyConnect (bool on) {
        _onlyConnect = on;
    }

    // Counts from the next message on.
    void setMaxPayload (size_t size) {
        _limits.maxPayload = size;
    }

    private:
    ParserHandler* _handler;
    ParserLimits _limits;
    std::vector<char> _pending;
    // Leading bytes of _pending already searched for a line end.
    size_t _scanned{};
    bool _readingPayload{};
    bool _stopped{};
    bool _paused{};
    bool _onlyConnect{};
    PublishArg _publishArg;
    std::vector<std::string_view> _tokens;
    std::optional<ParserError> _error;

    size_t consume (std::string_view input);
    void parseLine (std::string_view line);
    void parsePublish (bool hasHeaders);
    void parseSubscribe ();
    void parseUnsubscribe ();
    void fail (ParseErrorCode code);
};

} // namespace stanxx
