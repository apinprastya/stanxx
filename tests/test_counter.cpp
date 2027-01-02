#include "counter.h"
#include "jetstream_error.h"
#include <gtest/gtest.h>
#include <random>

using namespace stanxx;

namespace {

Integer number (const std::string& text) {
    const auto result = Integer::parse (text);
    EXPECT_TRUE (result) << text;
    return result.value_or (Integer{});
}

int codeOf (std::string_view headers, std::string_view data) {
    try {
        Counter::read (headers, data);
        return 0;
    } catch (const JetStreamError& error) {
        return error.code;
    }
}

} // namespace

TEST (Integer, ReadsNumbers) {
    for (const auto& [text, expected] :
    std::vector<std::pair<std::string, std::string>>{ { "0", "0" },
    { "-0", "0" }, { "+5", "5" }, { "007", "7" }, { "-10", "-10" },
    { "000", "0" }, { std::string (50, '9'), std::string (50, '9') } }) {
        EXPECT_EQ (number (text).toString (), expected);
    }
    for (const char* text : { "", "+", "-", "1.5", "1_0", "0x1", " 1", "1 ", "--1", "x" }) {
        EXPECT_FALSE (Integer::parse (text)) << text;
    }
}

TEST (Integer, Adds) {
    EXPECT_EQ ((number ("999") + number ("1")).toString (), "1000");
    EXPECT_EQ ((number ("1") + number ("-1000")).toString (), "-999");
    EXPECT_EQ ((number ("1000") + number ("-1000")).toString (), "0");
    EXPECT_EQ ((-number ("0")).toString (), "0");
    const std::string large = "1" + std::string (60, '0');
    EXPECT_EQ ((number (large) - number ("1")).toString (), std::string (60, '9'));
    std::mt19937_64 random (1);
    for (int i = 0; i < 20'000; i++) {
        const auto next = [&random] {
            return static_cast<int64_t> (random ()) >> (random () % 62 + 2);
        };
        const int64_t a = next (), b = next ();
        const Integer x = number (std::to_string (a)), y = number (std::to_string (b));
        ASSERT_EQ ((x + y).toString (), std::to_string (a + b)) << a << " " << b;
        ASSERT_EQ ((x - y).toString (), std::to_string (a - b)) << a << " " << b;
    }
}

TEST (Counter, ReadsMessages) {
    EXPECT_EQ (Counter::read ("", R"({"val":"-12"})").total.toString (), "-12");
    for (const char* nothing : { "{}", "null", R"({"val":null})" }) {
        EXPECT_EQ (Counter::read ("", nothing).total.toString (), "0");
    }
    for (const char* broken : { "", "x", "[]", "1", R"({"val":1})", R"({"val":"x"})" }) {
        EXPECT_EQ (codeOf ("", broken), 10172) << broken;
    }
    const auto sources = [] (const std::string& value) {
        return "NATS/1.0\r\nNats-Counter-Sources: " + value + "\r\n\r\n";
    };
    for (const char* broken : { "x", "[]", "{\"a\":1}", "{\"a\":{\"b\":1}}" }) {
        EXPECT_EQ (codeOf (sources (broken), "{}"), 10172) << broken;
    }
    EXPECT_TRUE (Counter::read (sources ("null"), "{}").sources.empty ());
    EXPECT_EQ (Counter::read (sources (R"({"b":{"s":"2"},"a":{}})"), "{}").describeSources (),
    R"({"a":{},"b":{"s":"2"}})");
    // What ended, starts again.
    EXPECT_EQ (
    Counter::read ("NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\n\r\n", "").total.toString (), "0");
}

TEST (Counter, AddsOnlyWhatIsNew) {
    Counter counter{ number ("5") };
    EXPECT_EQ (counter.update ("A 1 > > a.b id", "x", R"({"val":"10"})").toString (), "10");
    EXPECT_EQ (counter.update ("A 2 > > a.b id", "x", R"({"val":"7"})").toString (), "-3");
    EXPECT_EQ (counter.update ("B 2", "x", R"({"val":"1"})").toString (), "1");
    EXPECT_EQ (counter.data (), R"({"val":"13"})");
    EXPECT_EQ (counter.describeSources (), R"({"A":{"a.b":"7"},"B":{"x":"1"}})");
    EXPECT_THROW (counter.update ("A 3", "x", "?"), JetStreamError);
}
