#include "json_object.h"
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

template <typename T> std::string errorFor (const json& value, T target) {
    try {
        const json body{ { "a", value } };
        JsonObject (body, "Thing").read ("a", target);
        return "";
    } catch (const JetStreamError& e) {
        EXPECT_EQ (e.code, 10025);
        return e.what ();
    }
}

} // namespace

TEST (JsonObject, ReadsFieldsInAnyCase) {
    const json body = json::parse (
    R"({"Text":"x","ON":true,"small":-5,"big":18446744073709551615,"list":["a","b"],"map":{"k":"v"},"none":null})");
    JsonObject fields (body, "Thing");
    std::string text, none = "before";
    bool on       = false;
    int64_t small = 0, missing = 7;
    uint64_t big = 0;
    std::vector<std::string> list{ "old" };
    std::map<std::string, std::string> map;
    fields.read ("text", text);
    fields.read ("on", on);
    fields.read ("small", small);
    fields.read ("big", big);
    fields.read ("list", list);
    fields.read ("map", map);
    fields.read ("none", none);
    fields.read ("missing", missing);
    fields.finish (true);
    EXPECT_EQ (text, "x");
    EXPECT_TRUE (on);
    EXPECT_EQ (small, -5);
    EXPECT_EQ (big, UINT64_MAX);
    EXPECT_EQ (list, (std::vector<std::string>{ "a", "b" }));
    EXPECT_EQ (map.at ("k"), "v");
    EXPECT_EQ (none, "before");
    EXPECT_EQ (missing, 7);
}

TEST (JsonObject, RefusesWrongTypes) {
    EXPECT_EQ (errorFor (1, std::string ()),
    "invalid JSON: json: cannot unmarshal number into Go struct field Thing.a "
    "of type string");
    EXPECT_EQ (errorFor ("x", int64_t ()), "invalid JSON: json: cannot unmarshal string into Go struct field Thing.a of type int64");
    EXPECT_EQ (errorFor (1.5, int64_t ()),
    "invalid JSON: json: cannot unmarshal number 1.5 into Go struct field "
    "Thing.a of type int64");
    EXPECT_NE (errorFor (UINT64_MAX, int64_t ()), "");
    EXPECT_EQ (errorFor (-1, uint64_t ()),
    "invalid JSON: json: cannot unmarshal number -1 into Go struct field "
    "Thing.a of type uint64");
    EXPECT_NE (errorFor (1, bool ()), "");
    EXPECT_NE (errorFor (true, std::vector<std::string> ()), "");
    EXPECT_NE (errorFor (json::array ({ 1 }), std::vector<std::string> ()), "");
    EXPECT_NE (errorFor (json::array (), std::map<std::string, std::string> ()), "");
    EXPECT_NE (errorFor (json{ { "k", 1 } }, std::map<std::string, std::string> ()), "");
}

TEST (JsonObject, RefusesWhatIsNoObject) {
    const json list = json::array ();
    EXPECT_THROW (JsonObject (list, "Thing"), JetStreamError);
    const json nothing;
    EXPECT_NO_THROW (JsonObject (nothing, "Thing").finish (true));
}

TEST (JsonObject, RefusesUnknownFieldsOnlyWhenStrict) {
    const json body{ { "Other", 1 } };
    const JsonObject fields (body, "Thing");
    EXPECT_NO_THROW (fields.finish (false));
    try {
        fields.finish (true);
        FAIL ();
    } catch (const JetStreamError& e) {
        EXPECT_STREQ (e.what (), "invalid JSON: json: unknown field \"Other\"");
    }
}

TEST (JsonObject, ParsesRequests) {
    EXPECT_TRUE (parseRequest ("").is_null ());
    EXPECT_TRUE (parseRequest (" \r\n").is_null ());
    EXPECT_EQ (parseRequest ("{\"a\":1}")["a"], 1);
    for (const char* broken : { "{", "x", "{} x", "[1e999]" }) {
        EXPECT_THROW (parseRequest (broken), JetStreamError) << broken;
    }
}

TEST (JsonObject, ReadsListsOfNumbers) {
    const auto read = [] (const char* text) {
        const json body = json::parse (text);
        JsonObject fields (body, "Thing");
        std::vector<int64_t> result{ 5 };
        fields.read ("a", result);
        return result;
    };
    EXPECT_EQ (read ("{\"a\":[1,-2]}"), (std::vector<int64_t>{ 1, -2 }));
    EXPECT_EQ (read ("{\"a\":[]}"), std::vector<int64_t>{});
    EXPECT_EQ (read ("{\"a\":null}"), std::vector<int64_t>{ 5 });
    for (const char* wrong : { "{\"a\":1}", "{\"a\":[1.5]}", "{\"a\":[\"1\"]}",
         "{\"a\":[9223372036854775808]}" }) {
        EXPECT_THROW (read (wrong), JetStreamError) << wrong;
    }
}

TEST (JsonObject, ReadsTimes) {
    const json body{ { "a", "1970-01-01T00:00:01Z" }, { "b", 5 }, { "c", "x" },
        { "d", nullptr } };
    JsonObject fields (body, "Thing");
    std::optional<Timestamp> time;
    fields.read ("d", time);
    EXPECT_FALSE (time);
    fields.read ("a", time);
    EXPECT_EQ (time, 1'000'000'000);
    EXPECT_THROW (fields.read ("b", time), JetStreamError);
    EXPECT_THROW (fields.read ("c", time), JetStreamError);
}
