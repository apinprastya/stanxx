#include "parser.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

// Writes every parsed command as one line of text.
class RecordingHandler : public ParserHandler {
    public:
    std::vector<std::string> events;

    void processError (std::string_view message) override {
        events.push_back ("ERR " + std::string (message));
    }
    void processConnect (std::span<const char> data) override {
        events.push_back ("CONNECT " + std::string (data.begin (), data.end ()));
    }
    void processPing () override {
        events.push_back ("PING");
    }
    void processPong () override {
        events.push_back ("PONG");
    }
    void processSubscribe (const SubscribeArg& arg) override {
        events.push_back ("SUB subject=" + std::string (arg.subject) +
        " queue=" + std::string (arg.queue) + " id=" + std::string (arg.id));
    }
    void processUnsubscribe (const UnsubscribeArg& arg) override {
        events.push_back ("UNSUB id=" + std::string (arg.id) +
        " max=" + std::to_string (arg.maxMessages));
    }
    void processPublish (const PublishArg& arg, std::span<const char> data) override {
        events.push_back ("PUB subject=" + arg.subject + " reply=" + arg.reply +
        " headers=" + (arg.headerLength ? std::to_string (*arg.headerLength) : "none") +
        " data=" + std::string (data.begin (), data.end ()));
    }
};

using Events = std::vector<std::string>;

struct Result {
    Events events;
    std::optional<ParserError> error;
};

Result parse (const std::vector<std::string>& chunks, ParserLimits limits = {}) {
    RecordingHandler handler;
    MessageParser parser (&handler, limits);
    Result result;
    for (const auto& chunk : chunks) {
        // An exactly sized copy, so that AddressSanitizer sees any overrun.
        const std::vector<char> data (chunk.begin (), chunk.end ());
        result.error = parser.parseMessage (data);
    }
    result.events = handler.events;
    return result;
}

void expectError (const std::string& input, ParseErrorCode code, ParserLimits limits = {}) {
    const auto result = parse ({ input }, limits);
    EXPECT_TRUE (result.events.empty ()) << input;
    ASSERT_TRUE (result.error.has_value ()) << input;
    EXPECT_EQ (result.error->code, code) << input;
}

const std::string STREAM = "CONNECT {\"verbose\":false}\r\n"
                           "PING\r\nPONG\r\n+OK\r\n-ERR 'some error'\r\n"
                           "SUB a.* 1\r\nSUB a.b workers 22\r\n"
                           "PUB a.b 5\r\nhello\r\n"
                           "PUB a.b reply.to 12\r\nwith\r\nbreaks\r\n"
                           "PUB empty 0\r\n\r\n"
                           "HPUB a.b 18 20\r\nNATS/1.0\r\nA: b\r\n\r\nhi\r\n"
                           "HPUB a.b reply.to 12 12\r\nNATS/1.0\r\n\r\n\r\n"
                           "UNSUB 1\r\nUNSUB 22 10\r\n";

const Events STREAM_EVENTS = {
    "CONNECT {\"verbose\":false}",
    "PING",
    "PONG",
    "ERR 'some error'",
    "SUB subject=a.* queue= id=1",
    "SUB subject=a.b queue=workers id=22",
    "PUB subject=a.b reply= headers=none data=hello",
    "PUB subject=a.b reply=reply.to headers=none data=with\r\nbreaks",
    "PUB subject=empty reply= headers=none data=",
    "PUB subject=a.b reply= headers=18 data=NATS/1.0\r\nA: b\r\n\r\nhi",
    "PUB subject=a.b reply=reply.to headers=12 data=NATS/1.0\r\n\r\n",
    "UNSUB id=1 max=0",
    "UNSUB id=22 max=10",
};

} // namespace

TEST (MessageParser, ParsesEveryCommandInOneRead) {
    const auto result = parse ({ STREAM });
    EXPECT_FALSE (result.error.has_value ());
    EXPECT_EQ (result.events, STREAM_EVENTS);
}

TEST (MessageParser, GivesTheSameResultForEverySplitPoint) {
    for (size_t i = 0; i <= STREAM.size (); i++) {
        const auto result = parse ({ STREAM.substr (0, i), STREAM.substr (i) });
        EXPECT_FALSE (result.error.has_value ()) << "split at " << i;
        EXPECT_EQ (result.events, STREAM_EVENTS) << "split at " << i;
    }
}

TEST (MessageParser, GivesTheSameResultForEveryChunkSize) {
    for (size_t size = 1; size < 40; size++) {
        std::vector<std::string> chunks;
        for (size_t i = 0; i < STREAM.size (); i += size) {
            chunks.push_back (STREAM.substr (i, size));
        }
        const auto result = parse (chunks);
        EXPECT_FALSE (result.error.has_value ()) << "chunk size " << size;
        EXPECT_EQ (result.events, STREAM_EVENTS) << "chunk size " << size;
    }
}

TEST (MessageParser, KeepsLargePayloadIntact) {
    std::string payload (1024 * 1024, '\0');
    for (size_t i = 0; i < payload.size (); i++) {
        payload[i] = static_cast<char> (i * 31 + i / 256);
    }
    const std::string input =
    "PUB big " + std::to_string (payload.size ()) + "\r\n" + payload + "\r\nPING\r\n";
    std::vector<std::string> chunks;
    for (size_t i = 0; i < input.size (); i += 65536) {
        chunks.push_back (input.substr (i, 65536));
    }
    const auto result = parse (chunks);
    ASSERT_EQ (result.events.size (), 2u);
    EXPECT_TRUE (result.events[0] == "PUB subject=big reply= headers=none data=" + payload);
    EXPECT_EQ (result.events[1], "PING");
}

TEST (MessageParser, AcceptsAnyCaseExtraBlanksAndBareNewline) {
    const auto result =
    parse ({ "ping\nPing\r\nsub \t a.b \t 1 \r\npub  a.b\t2\r\nhi\r\n" });
    EXPECT_FALSE (result.error.has_value ());
    EXPECT_EQ (result.events,
    (Events{ "PING", "PING", "SUB subject=a.b queue= id=1",
    "PUB subject=a.b reply= headers=none data=hi" }));
}

TEST (MessageParser, RejectsUnknownCommands) {
    for (const auto* input :
    { "BOGUS x\r\n", "\r\n", "PIN\r\n", "PINGS\r\n", "XPUB a 1\r\n" }) {
        expectError (input, ParseErrorCode::UnknownOperation);
    }
}

TEST (MessageParser, RejectsBadArguments) {
    for (const auto* input : { "PUB\r\n", "PUB a\r\n", "PUB a b c 1\r\n", "PUB a abc\r\n",
         "PUB a 1x\r\n", "PUB a -1\r\n", "PUB a 99999999999999999999999\r\n", "HPUB a 1\r\n",
         "HPUB a r 1 2 3\r\n", "HPUB a x 5\r\n", "HPUB a 6 5\r\n", "SUB\r\n", "SUB a\r\n",
         "SUB a b c d\r\n", "UNSUB\r\n", "UNSUB 1 x\r\n", "UNSUB 1 2 3\r\n" }) {
        expectError (input, ParseErrorCode::BadArguments);
    }
}

TEST (MessageParser, RejectsPayloadWithWrongLength) {
    expectError ("PUB a 2\r\nhello\r\n", ParseErrorCode::BadPayloadTerminator);
}

TEST (MessageParser, EnforcesPayloadLimitBeforeReadingThePayload) {
    const ParserLimits limits{ .maxPayload = 5 };
    EXPECT_EQ (parse ({ "PUB a 5\r\nhello\r\n" }, limits).events.size (), 1u);
    expectError ("PUB a 6\r\n", ParseErrorCode::PayloadTooLarge, limits);
}

TEST (MessageParser, EnforcesControlLineLimit) {
    const ParserLimits limits{ .maxControlLine = 16 };
    const std::string tooLong = "SUB " + std::string (20, 'a');
    expectError (tooLong + " 1\r\n", ParseErrorCode::ControlLineTooLong, limits);
    // Also when the line never ends.
    expectError (tooLong, ParseErrorCode::ControlLineTooLong, limits);
}

TEST (MessageParser, StopsAfterAnError) {
    const auto sameRead = parse ({ "PING\r\nBOGUS\r\nPING\r\n" });
    EXPECT_EQ (sameRead.events, Events{ "PING" });

    const auto laterRead = parse ({ "PI", "NG\r\nBOGUS\r\n", "PING\r\n" });
    EXPECT_EQ (laterRead.events, Events{ "PING" });
    ASSERT_TRUE (laterRead.error.has_value ());
    EXPECT_EQ (laterRead.error->code, ParseErrorCode::UnknownOperation);
}

TEST (MessageParser, HandlerCanStopTheParser) {
    class StoppingHandler : public RecordingHandler {
        public:
        MessageParser parser{ this };
        void processPing () override {
            RecordingHandler::processPing ();
            parser.stop ();
        }
    } handler;
    const std::string input = "PONG\r\nPING\r\nPONG\r\nBOGUS\r\n";
    EXPECT_FALSE (handler.parser.parseMessage (input).has_value ());
    EXPECT_FALSE (handler.parser.parseMessage (input).has_value ());
    EXPECT_EQ (handler.events, (Events{ "PONG", "PING" }));
}

TEST (MessageParser, ErrorMessagesMatchNatsServer) {
    EXPECT_EQ (ParserError{ ParseErrorCode::UnknownOperation }.message (),
    "Unknown Protocol Operation");
    EXPECT_EQ (ParserError{ ParseErrorCode::PayloadTooLarge }.message (),
    "Maximum Payload Violation");
    EXPECT_EQ (ParserError{ ParseErrorCode::ControlLineTooLong }.message (),
    "maximum control line exceeded");
    EXPECT_EQ (ParserError{ ParseErrorCode::BadArguments }.message (), "Parser Error");
}

TEST (MessageParser, CanAllowOnlyConnect) {
    for (const std::string input : { "PING\r\n", "PONG\r\n", "SUB a 1\r\n", "BOGUS\r\n",
         // Refused before the payload arrives.
         "PUB a 1000000\r\n" }) {
        RecordingHandler handler;
        MessageParser parser (&handler);
        parser.allowOnlyConnect (true);
        const auto error = parser.parseMessage (input);
        EXPECT_TRUE (handler.events.empty ()) << input;
        ASSERT_TRUE (error.has_value ()) << input;
        EXPECT_EQ (error->message (), "Authorization Violation");
    }
    RecordingHandler handler;
    MessageParser parser (&handler);
    parser.allowOnlyConnect (true);
    EXPECT_FALSE (parser.parseMessage (std::string_view ("connect {}\r\n")).has_value ());
    parser.allowOnlyConnect (false);
    EXPECT_FALSE (parser.parseMessage (std::string_view ("PING\r\n")).has_value ());
    EXPECT_EQ (handler.events, (Events{ "CONNECT {}", "PING" }));
}

TEST (MessageParser, PauseKeepsTheInput) {
    class PausingHandler : public RecordingHandler {
        public:
        MessageParser* parser{};
        void processPing () override {
            RecordingHandler::processPing ();
            parser->pause ();
        }
    };
    PausingHandler handler;
    MessageParser parser (&handler, {});
    handler.parser   = &parser;
    const auto parse = [&parser] (std::string_view text) {
        return parser.parseMessage (std::span (text.data (), text.size ()));
    };
    EXPECT_FALSE (parse ("PONG\r\nPING\r\nPONG\r\nPI"));
    EXPECT_FALSE (parse ("NG\r\nBAD\r\n"));
    EXPECT_EQ (handler.events, (Events{ "PONG", "PING" }));
    EXPECT_FALSE (parser.resume ());
    EXPECT_EQ (handler.events, (Events{ "PONG", "PING", "PONG", "PING" }));
    EXPECT_TRUE (parser.resume ());
}

TEST (MessageParser, CarriageReturnsInsideALine) {
    RecordingHandler handler;
    MessageParser parser (&handler, {});
    const std::string_view input =
    "SUB a\r1\r\nSUB a\rq \r2\r\r\nUNSUB 1\r\r\nPUB a\rb 0\r\n\r\n";
    EXPECT_FALSE (parser.parseMessage (std::span (input.data (), input.size ())));
    EXPECT_EQ (handler.events,
    (Events{ "SUB subject=a queue= id=1", "SUB subject=a queue=q id=2",
    "UNSUB id=1 max=0", "PUB subject=a\rb reply= headers=none data=" }));
}
