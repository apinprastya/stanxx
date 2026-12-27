#include "direct_get.h"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

using namespace stanxx;
using nlohmann::json;

namespace {

StreamConfig withoutLimits () {
    StreamConfig config = readStreamConfig (R"({"name":"S"})", true);
    validate (config, {}, 0);
    return config;
}

// Each answer as "<sequence> <pending> <last>" and maybe " <up to>", or as the
// status. The data comes first when there are no headers.
struct DirectGetTest : testing::Test {
    MessageStore store{ withoutLimits () };
    int64_t maxBytes = 1'000'000;

    // Messages 1 to 8 for a.0, a.1 and a.2, at the times 10 to 80. Without 5.
    void fill () {
        for (int i = 0; i < 8; i++) {
            ASSERT_TRUE (store.store ("a." + std::to_string (i % 3), "",
            "d" + std::to_string (i + 1), (i + 1) * 10));
        }
        ASSERT_TRUE (store.remove (5));
    }

    static std::string valueOf (std::string_view headers, const std::string& name) {
        const size_t start = headers.find ("\r\n" + name + ": ");
        if (start == std::string_view::npos) {
            return "";
        }
        const size_t from = start + name.size () + 4;
        return std::string (headers.substr (from, headers.find ('\r', from) - from));
    }

    std::vector<std::string> ask (const std::string& body,
    const std::string& subject = "S",
    const std::string& headers = "") {
        std::vector<std::string> result;
        answerDirectGet ({ "$JS.API.DIRECT.GET." + subject, headers, body }, "S",
        store, maxBytes, [&result] (std::string_view headers, std::string_view data) {
            std::string text (data);
            const auto add = [&] (const std::string& name) {
                const std::string value = valueOf (headers, name);
                text += value.empty () ? "" : " " + value;
            };
            if (headers.starts_with ("NATS/1.0 ")) {
                EXPECT_TRUE (headers.ends_with ("\r\n\r\n"));
                text = headers.substr (9, headers.find ('\r') - 9);
            }
            add ("Nats-Num-Pending");
            add ("Nats-Last-Sequence");
            add ("Nats-UpTo-Sequence");
            result.push_back (text);
        });
        return result;
    }
    std::string askOne (const json& body, const std::string& subject = "S") {
        const auto result = ask (body.is_null () ? "" : body.dump (), subject);
        return result.size () == 1 ? result[0] : std::to_string (result.size ()) + " answers";
    }
};

using Answers = std::vector<std::string>;

const std::string EMPTY = "408 Empty Request", BAD = "408 Bad Request",
                  NOT_FOUND = "404 Message Not Found";

} // namespace

TEST_F (DirectGetTest, FindsOneMessage) {
    fill ();
    EXPECT_EQ (askOne ({ { "seq", 2 } }), "d2");
    EXPECT_EQ (askOne ({ { "SEQ", 2 }, { "unknown", 1 } }), "d2");
    EXPECT_EQ (askOne ({ { "last_by_subj", "a.1" } }), "d8");
    EXPECT_EQ (askOne ({ { "last_by_subj", "a.*" } }), "d8");
    EXPECT_EQ (askOne ({ { "next_by_subj", "a.1" } }), "d2");
    EXPECT_EQ (askOne ({ { "next_by_subj", "a.1" }, { "seq", 3 } }), "d8");
    EXPECT_EQ (askOne ({ { "start_time", "1970-01-01T00:00:00.000000085Z" } }),
    "404 Message Not Found");
    EXPECT_EQ (askOne ({ { "start_time", "1970-01-01T00:00:00.000000055Z" } }), "d6");
    EXPECT_EQ (askOne ({ { "start_time", "1970-01-01T00:00:00.000000045Z" },
               { "next_by_subj", "a.*" } }),
    "d6");
    EXPECT_EQ (askOne ({ { "seq", 5 } }), NOT_FOUND);
    EXPECT_EQ (askOne ({ { "seq", 9 } }), NOT_FOUND);
    EXPECT_EQ (askOne ({ { "last_by_subj", "b" } }), NOT_FOUND);

    // The same with the subject in the request.
    EXPECT_EQ (askOne (nullptr, "S.a.0"), "d7");
    EXPECT_EQ (askOne ({ { "no_hdr", true } }, "S.a.>"), "d8");
    EXPECT_EQ (askOne (nullptr, "S.b"), NOT_FOUND);
}

TEST_F (DirectGetTest, DescribesMessagesInHeaders) {
    ASSERT_TRUE (store.store ("a.b", "", "x", 1'500'000'000));
    ASSERT_TRUE (store.store ("a.b", "NATS/1.0\r\nA: 1\r\n\r\n", "y", 2'000'000'000));
    std::string all;
    const auto collect = [&all] (std::string_view headers, std::string_view data) {
        all = headers;
        all += data;
    };
    answerDirectGet ({ "$JS.API.DIRECT.GET.S", "", R"({"seq":1})" }, "S", store, 100, collect);
    EXPECT_EQ (all,
    "NATS/1.0\r\nNats-Stream: S\r\nNats-Subject: a.b\r\nNats-Sequence: "
    "1\r\nNats-Time-Stamp: 1970-01-01T00:00:01.5Z\r\n\r\nx");
    answerDirectGet ({ "$JS.API.DIRECT.GET.S", "", R"({"seq":2,"batch":1})" },
    "S", store, 100, [&] (std::string_view headers, std::string_view data) {
        if (!data.empty ()) {
            collect (headers, data);
        }
    });
    EXPECT_EQ (all,
    "NATS/1.0\r\nA: 1\r\nNats-Stream: S\r\nNats-Subject: a.b\r\nNats-Sequence: "
    "2\r\nNats-Time-Stamp: 1970-01-01T00:00:02Z\r\nNats-Num-Pending: "
    "0\r\nNats-Last-Sequence: 0\r\n\r\ny");
    answerDirectGet ({ "$JS.API.DIRECT.GET.S", "", R"({"seq":2,"no_hdr":true})" },
    "S", store, 100, collect);
    EXPECT_EQ (all, "y");
}

TEST_F (DirectGetTest, SaysWhatIsWrong) {
    fill ();
    EXPECT_EQ (askOne (nullptr), EMPTY);
    for (const char* body : { "{}", "null", R"({"batch":3})",
         R"({"no_hdr":true,"up_to_seq":3})", R"({"multi_last":[],"seq":0})" }) {
        EXPECT_EQ (ask (body), Answers{ EMPTY }) << body;
    }
    for (const char* body : { "x", "{} x", R"({"seq":-1})", R"({"seq":1.5})",
         R"({"seq":"1"})", R"({"start_time":"x"})", R"({"start_time":5})", "[]" }) {
        EXPECT_EQ (ask (body), Answers{ "408 Malformed Request" }) << body;
    }
    const json now = "2026-01-01T00:00:00Z", several = json::array ({ "a" });
    for (const json& body : { json{ { "seq", 1 }, { "last_by_subj", "a" } },
         json{ { "seq", 1 }, { "start_time", now } },
         json{ { "start_time", now }, { "last_by_subj", "a" } },
         json{ { "last_by_subj", "a" }, { "next_by_subj", "a" } },
         json{ { "last_by_subj", "a" }, { "batch", 1 } },
         json{ { "last_by_subj", "a" }, { "multi_last", several } },
         json{ { "next_by_subj", "a" }, { "multi_last", several } },
         json{ { "multi_last", several }, { "up_to_seq", 1 }, { "up_to_time", now } } }) {
        EXPECT_EQ (askOne (body), BAD) << body;
    }
    for (const json& body : { json{ { "last_by_subj", "a" } },
         json{ { "next_by_subj", "a" } }, json{ { "multi_last", several } },
         json{ { "seq", 1 } }, json{ { "batch", 1 } }, json{ { "start_time", now } },
         json{ { "up_to_seq", 1 } }, json{ { "up_to_time", now } } }) {
        EXPECT_EQ (askOne (body, "S.a.1"), BAD) << body;
    }
    EXPECT_EQ (ask (R"({"seq":1})", "S", "NATS/1.0\r\nNats-Required-Api-Level: 99\r\n\r\n"),
    Answers{ "412 Required Api Level" });
    EXPECT_EQ (ask (R"({"seq":1})", "S", "NATS/1.0\r\nNats-Required-Api-Level: 0\r\n\r\n"),
    Answers{ "d1" });
}

TEST_F (DirectGetTest, SendsBatches) {
    fill ();
    EXPECT_EQ (ask (R"({"seq":3,"batch":3})"),
    (Answers{ "d3 4 0", "d4 3 3", "d6 2 4", "204 EOB 2 6" }));
    EXPECT_EQ (ask (R"({"seq":7,"batch":9})"),
    (Answers{ "d7 1 0", "d8 0 7", "204 EOB 0 8" }));
    EXPECT_EQ (ask (R"({"next_by_subj":"a.0","batch":2})"),
    (Answers{ "d1 2 0", "d4 1 1", "204 EOB 1 4" }));
    EXPECT_EQ (ask (R"({"next_by_subj":"a.*","seq":7,"batch":2})"),
    (Answers{ "d7 1 0", "d8 0 7", "204 EOB 0 8" }));
    EXPECT_EQ (ask (R"({"start_time":"1970-01-01T00:00:00.000000065Z","batch":1})"),
    (Answers{ "d7 1 0", "204 EOB 1 7" }));
    // Nobody counts what is left.
    EXPECT_EQ (ask (R"({"seq":7,"batch":2,"no_hdr":true})"),
    (Answers{ "d7", "d8", "204 EOB 2 8" }));
    EXPECT_EQ (ask (R"({"seq":1,"batch":-1})"), (Answers{ "204 EOB 7 0" }));
    EXPECT_EQ (ask (R"({"seq":9,"batch":2})"), (Answers{ NOT_FOUND }));
}

TEST_F (DirectGetTest, LimitsTheSize) {
    fill ();
    // Every message has 5 bytes.
    EXPECT_EQ (ask (R"({"seq":1,"batch":5,"max_bytes":10})"),
    (Answers{ "d1 6 0", "d2 5 1", "204 EOB 5 2" }));
    EXPECT_EQ (ask (R"({"seq":1,"batch":5,"max_bytes":-1})"),
    (Answers{ "d1 6 0", "204 EOB 6 1" }));
    EXPECT_EQ (ask (R"({"multi_last":["a.*"],"max_bytes":6})"),
    (Answers{ "d6 2 0", "d7 1 6", "204 EOB 1 7 8" }));
    maxBytes = 5;
    EXPECT_EQ (ask (R"({"seq":1,"batch":5,"max_bytes":999})"),
    (Answers{ "d1 6 0", "204 EOB 6 1" }));
    EXPECT_EQ (ask (R"({"seq":1,"batch":5})"), (Answers{ "d1 6 0", "204 EOB 6 1" }));
}

TEST_F (DirectGetTest, SendsTheLastOfEachSubject) {
    EXPECT_EQ (ask (R"({"multi_last":["a.*"]})"), Answers{ "404 No Results" });
    fill ();
    EXPECT_EQ (ask (R"({"multi_last":["a.*"]})"),
    (Answers{ "d6 2 0", "d7 1 6", "d8 0 7", "204 EOB 0 8 8" }));
    // Like nats-server, which looks at no_hdr only for other requests.
    EXPECT_EQ (ask (R"({"multi_last":["a.0"],"no_hdr":true})"),
    (Answers{ "d7 0 0", "204 EOB 0 7 8" }));
    EXPECT_EQ (ask (R"({"multi_last":["a.0","a.0","a.1"],"batch":1})"),
    (Answers{ "d7 1 0", "204 EOB 1 7 8" }));
    EXPECT_EQ (ask (R"({"multi_last":["a.*"],"seq":7})"),
    (Answers{ "d7 1 0", "d8 0 7", "204 EOB 0 8 8" }));
    // Message 5 is gone.
    EXPECT_EQ (ask (R"({"multi_last":[">"],"up_to_seq":5})"),
    (Answers{ "d2 2 0", "d3 1 2", "d4 0 3", "204 EOB 0 4 5" }));
    EXPECT_EQ (ask (R"({"multi_last":[">"],"up_to_time":"1970-01-01T00:00:00.00000003Z"})"),
    (Answers{ "d1 1 0", "d2 0 1", "204 EOB 0 2 2" }));
    EXPECT_EQ (ask (R"({"multi_last":[">"],"up_to_time":"1970-01-01T00:00:00.00000001Z"})"),
    Answers{ "404 No Results" });
    EXPECT_EQ (ask (R"({"multi_last":["b"]})"), Answers{ "404 No Results" });

    for (int i = 0; i < 1025; i++) {
        ASSERT_TRUE (store.store ("b." + std::to_string (i), "", "", 100));
    }
    EXPECT_EQ (ask (R"({"multi_last":["b.*"]})"), Answers{ "413 Too Many Results" });
    EXPECT_EQ (ask (R"({"multi_last":["b.*"],"up_to_seq":1032})").size (), 1025);
}
