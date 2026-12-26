#include "config.h"
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <unistd.h>

using namespace stanxx;

namespace {

const char* environment (const char* name) {
    const std::string_view key = name;
    return key == "NUMBER" ? "12kb" :
    key == "LIST"          ? "[a, b]" :
    key == "CYCLE"         ? "$CYCLE" :
    key == "BAD"           ? "[" :
                             nullptr;
}

// Compact text, in which the type of every value is visible.
std::string print (const ConfigValue::Map& map);
std::string print (const ConfigValue& value) {
    struct Printer {
        std::string operator() (bool v) const {
            return v ? "true" : "false";
        }
        std::string operator() (int64_t v) const {
            return std::to_string (v);
        }
        std::string operator() (double v) const {
            return std::to_string (v);
        }
        std::string operator() (const std::string& v) const {
            return "'" + v + "'";
        }
        std::string operator() (const ConfigValue::Array& v) const {
            std::string text = "[";
            for (const auto& item : v) {
                text += print (item) + " ";
            }
            return text + "]";
        }
        std::string operator() (const ConfigValue::Map& v) const {
            return print (v);
        }
    };
    return std::visit (Printer{}, value.data);
}
std::string print (const ConfigValue::Map& map) {
    std::string text = "{";
    for (const auto& [key, value] : map) {
        text += key + "=" + print (value) + " ";
    }
    return text + "}";
}

std::string parse (const std::string& text) {
    try {
        return print (parseConfig (text, "f", environment));
    } catch (const ConfigError& e) {
        return e.what ();
    }
}

} // namespace

// The expected results agree with the parser of nats-server v2.15.4.
TEST (Config, Forms) {
    for (const auto& [text, expected] :
    std::vector<std::pair<std::string, std::string>>{ { "", "{}" },
    { "a: 1", "{a=1 }" }, { "a = 1", "{a=1 }" }, { "a 1", "{a=1 }" },
    { "a: 1, b: 2; c: 3\nd: 4", "{a=1 b=2 c=3 d=4 }" },
    { R"({"a": 1, "b": {"c": [1, "x", true]}})", "{a=1 b={c=[1 'x' true ] } }" },
    { "{\n a: 1\n}\n", "{a=1 }" }, { "a { b: 1\n c { d: x } }", "{a={b=1 c={d='x' } } }" },
    { "a: [1 , 2\n 3 # three\n]", "{a=[1 2 3 ] }" },
    { "a: [{b: 1}\n {b: 2}]", "{a=[{b=1 } {b=2 } ] }" },
    { "# x\n// y\na: 1 # z\nb: 2 // z", "{a=1 b=2 }" },
    { "a: nats://host:4222/#x", "{a='nats://host:4222/#x' }" },
    { "a: 1\na: 2", "{a=2 }" }, { "a: 1\r\nb: 2\r\n", "{a=1 b=2 }" } }) {
        EXPECT_EQ (parse (text), expected) << text;
    }
}

TEST (Config, Values) {
    for (const auto& [text, expected] :
    std::vector<std::pair<std::string, std::string>>{ { "true", "true" },
    { "YES", "true" }, { "on", "true" }, { "False", "false" }, { "no", "false" },
    { "off", "false" }, { "12", "12" }, { "-12", "-12" }, { "1.5", "1.500000" },
    { "-1.5", "-1.500000" }, { "2k", "2000" }, { "2KB", "2048" },
    { "2kib", "2048" }, { "2Ki", "2048" }, { "1m", "1000000" }, { "1MB", "1048576" },
    { "1g", "1000000000" }, { "1tb", "1099511627776" }, { "10s", "'10s'" },
    { "127.0.0.1:4222", "'127.0.0.1:4222'" }, { "1.2.3.4", "'1.2.3.4'" },
    { "abc", "'abc'" }, { "a-b_c", "'a-b_c'" }, { "\"a b\"", "'a b'" },
    { "'a\\b'", "'a\\b'" }, { R"("\t\n\r\"\\\x41")", "'\t\n\r\"\\A'" },
    { "\"12\"", "'12'" }, { "(\n x\n  y\n)", "'\n x\n  y\n'" } }) {
        EXPECT_EQ (parse ("v: " + text), "{v=" + expected + " }") << text;
    }
}

TEST (Config, Variables) {
    EXPECT_EQ (parse ("a: 5\nb: $a"), "{a=5 b=5 }");
    EXPECT_EQ (parse ("a: 5\nb { a: 6, c: $a }"), "{a=5 b={a=6 c=6 } }");
    EXPECT_EQ (parse ("a: $NUMBER, b: $LIST"), "{a=12288 b=['a' 'b' ] }");
    EXPECT_EQ (parse ("a: $2a$11$xyz"), "{a='$2a$11$xyz' }");
    EXPECT_EQ (parse ("a: \"$b\""), "{a='$b' }");
    const auto map = parseConfig ("a: 5\nb: $a", "f", environment);
    EXPECT_TRUE (map.at ("a").usedAsVariable);
    EXPECT_FALSE (map.at ("b").usedAsVariable);
    EXPECT_EQ (map.at ("b").position, "f:2");
}

TEST (Config, Errors) {
    for (const auto& [text, expected] :
    std::vector<std::pair<std::string, std::string>>{ { "a: $b", "f:1: unknown variable: $b" },
    { "a: $CYCLE", "$CYCLE:1: nested too deeply" }, { "a: $BAD", "$BAD:1: missing ']'" },
    { "\n\na: x y", "f:3: expected a new line or a comma, but got 'y'" },
    { "a {", "f:1: missing '}'" }, { "a: [1", "f:1: missing ']'" },
    { "a: [1 2]", "f:1: expected a new line or a comma, but got '2'" },
    { "a: \"x", "f:1: missing quote after a text" },
    { "\"a: 1", "f:1: missing quote after a name" }, { "a: (x", "f:1: missing ')' on its own line" },
    { "a:", "f:1: expected a value" }, { "a", "f:1: expected a value" },
    { ": 1", "f:1: expected a name, but got ':'" }, { "a: .5", "f:1: not a number: .5" },
    { "a: -x", "f:1: not a number: -x" }, { "a: 1.", "f:1: not a number: 1." },
    { "a: 99999999999999999999", "f:1: the number is too big: 99999999999999999999" },
    { "a: 99999999999gb", "f:1: the number is too big: 99999999999gb" },
    { R"(a: "\q")", "f:1: unknown escape character after \\" },
    { R"(a: "\x4")", "f:1: expected two hexadecimal digits after \\x" },
    { "a: \"\\x", "f:1: expected two hexadecimal digits after \\x" },
    { "include 5", "f:1: include needs a file name" },
    { "{a: 1} b", "f:1: unexpected text after the end" },
    { "a: " + std::string (100000, '['), "f:1: nested too deeply" } }) {
        EXPECT_EQ (parse (text), expected) << text.substr (0, 100);
    }
}

TEST (Config, Includes) {
    const auto directory = std::filesystem::temp_directory_path () /
    ("stanxx_config_" + std::to_string (::getpid ()));
    std::filesystem::create_directories (directory / "sub");
    const auto write = [&] (const std::string& name, const std::string& text) {
        std::ofstream (directory / name) << text;
        return (directory / name).string ();
    };
    // Names are relative to the file that contains them.
    write ("sub/b.conf", "include 'c.conf'\nb: 2");
    write ("sub/c.conf", "c: 3");
    const auto main =
    write ("a.conf", "a: 1\ninclude sub/b.conf\nd { include \"sub/c.conf\" }");
    EXPECT_EQ (print (parseConfigFile (main, environment)), "{a=1 b=2 c=3 d={c=3 } }");

    const auto loop = write ("loop.conf", "include loop.conf");
    EXPECT_THROW (parseConfigFile (loop, environment), ConfigError);
    EXPECT_THROW (parseConfigFile (directory.string (), environment), ConfigError);
    EXPECT_THROW (parseConfigFile ((directory / "none").string (), environment), ConfigError);
    std::filesystem::remove_all (directory);
}

// nats-server only accepts blocks with Unix line ends.
TEST (Config, BlocksWithWindowsLineEnds) {
    EXPECT_EQ (parse ("a: (\r\n x\r\n)\r\nb: 1\r\n"), "{a='\r\n x\r\n' b=1 }");
    EXPECT_EQ (parse ("a: (\r\n x\r\n)"), "{a='\r\n x\r\n' }");
    EXPECT_EQ (parse ("a: (\n x\n)\r"), "{a='\n x\n' }");
    // Only a line of its own ends the block.
    EXPECT_EQ (parse ("a: (\r\n)x\r\n)\r\n"), "{a='\r\n)x\r\n' }");
}
