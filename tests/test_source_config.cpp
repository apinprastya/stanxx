#include "jetstream_error.h"
#include "stream_config.h"
#include <gtest/gtest.h>
#include <map>

using namespace stanxx;
using nlohmann::json;

namespace {

// Streams that are there already.
std::map<std::string, StreamConfig, std::less<>> others;

StreamConfig make (const json& changes) {
    json body{ { "name", "S" }, { "storage", "memory" } };
    body.update (changes);
    StreamConfig config = readStreamConfig (body.dump (), true);
    validate (config, {}, 0, [] (std::string_view name) {
        const auto it = others.find (name);
        return it == others.end () ? nullptr : &it->second;
    });
    return config;
}

void add (const std::string& name, json config) {
    config["name"]   = name;
    others[name]     = {};
    others.at (name) = make (config);
}

std::string errorFor (const json& changes) {
    try {
        make (changes);
        return "";
    } catch (const JetStreamError& e) {
        return std::to_string (e.code) + " " + e.what ();
    }
}
std::string mirrorError (const json& mirror) {
    return errorFor ({ { "mirror", mirror } });
}
std::string sourceError (const json& source) {
    return errorFor ({ { "sources", { source } } });
}

struct SourceConfigTest : testing::Test {
    SourceConfigTest () {
        others.clear ();
    }
};

const json TRANSFORMS = { { { "src", "a.*" }, { "dest", "b.$1" } },
    { { "src", "c" }, { "dest", "" } } };

} // namespace

TEST_F (SourceConfigTest, ReturnsWhatItRead) {
    const json mirror{ { "name", "O" }, { "opt_start_seq", 5 }, { "filter_subject", "a.>" },
        { "external", { { "api", "$JS.x.API" }, { "deliver", "x" } } } };
    EXPECT_EQ (toJson (make ({ { "mirror", mirror } }), false)["mirror"], mirror);
    const json sources{ { { "name", "O" }, { "opt_start_time", "2026-01-31T12:00:00Z" },
                        { "subject_transforms", TRANSFORMS } },
        { { "name", "P" }, { "consumer", { { "name", "c" }, { "deliver_subject", "d" } } } } };
    EXPECT_EQ (toJson (make ({ { "sources", sources } }), false)["sources"], sources);
}

TEST_F (SourceConfigTest, NeedsNoSubjectsAndNoDuplicateWindow) {
    for (const json& changes : { json{ { "mirror", { { "name", "O" } } } },
         json{ { "sources", { { { "name", "O" } } } } } }) {
        const auto config = make (changes);
        EXPECT_TRUE (config.subjects.empty ());
        EXPECT_EQ (config.duplicateWindow, 0);
    }
    const auto both = make ({ { "subjects", { "a" } },
    { "sources", { { { "name", "O" } } } }, { "duplicate_window", 100'000'000 } });
    EXPECT_EQ (both.subjects, std::vector<std::string>{ "a" });
    EXPECT_EQ (both.duplicateWindow, 100'000'000);
    EXPECT_EQ (
    errorFor ({ { "sources", { { { "name", "O" } } } }, { "duplicate_window", 5 } }),
    "10052 duplicates window needs to be >= 100ms");
}

TEST_F (SourceConfigTest, RefusesInvalidJson) {
    for (const json& changes : { json{ { "mirror", 1 } },
         json{ { "sources", 1 } }, json{ { "mirror", { { "nam", "x" } } } },
         json{ { "sources", { { { "external", 5 } } } } },
         json{ { "mirror", { { "name", "x" }, { "subject_transforms", 5 } } } } }) {
        EXPECT_TRUE (errorFor (changes).starts_with ("10025 ")) << changes;
    }
    EXPECT_EQ (errorFor ({ { "sources", { nullptr } } }), "10141 sourced stream name is invalid");
}

TEST_F (SourceConfigTest, ChecksMirrors) {
    const json mirror{ { "name", "O" } };
    EXPECT_EQ (errorFor ({ { "mirror", mirror }, { "first_seq", 5 } }),
    "10143 stream mirrors can not have first sequence configured");
    EXPECT_EQ (errorFor ({ { "mirror", mirror }, { "subjects", { "a" } } }),
    "10034 stream mirrors can not contain subjects");
    EXPECT_EQ (errorFor ({ { "mirror", mirror }, { "sources", { { { "name", "P" } } } } }),
    "10031 stream mirrors can not also contain other sources");
    EXPECT_EQ (errorFor ({ { "mirror", mirror }, { "subject_delete_marker_ttl", 1'000'000'000 } }),
    "10052 subject delete markers forbidden on mirrors");
    EXPECT_EQ (mirrorError (json::object ()), "10142 mirrored stream name is invalid");
    EXPECT_EQ (mirrorError ({ { "name", "O" }, { "filter_subject", "a" },
               { "subject_transforms", TRANSFORMS } }),
    "10150 mirror with multiple subject transforms cannot also have a single "
    "subject filter");
    EXPECT_EQ (mirrorError ({ { "name", "O" }, { "filter_subject", "a..b" } }),
    "10049 subject filter 'a..b' for the mirror invalid subject");
    const auto transformError = [] (const json& transforms) {
        return mirrorError ({ { "name", "O" }, { "subject_transforms", transforms } });
    };
    EXPECT_EQ (transformError ({ { { "src", "a b" } } }),
    "10151 mirror transform source: invalid subject a b");
    EXPECT_TRUE (
    transformError ({ { { "src", "a" }, { "dest", "$1" } } }).starts_with ("10154 mirror transform: "));
    EXPECT_EQ (transformError ({ { { "src", "a.*" } }, { { "src", "*.b" } } }),
    "10152 mirror subject filters can not overlap");
    EXPECT_EQ (transformError ({ { { "src", "a" } }, { { "src", "" } } }),
    "10152 mirror subject filters can not overlap");
}

TEST_F (SourceConfigTest, ChecksSources) {
    EXPECT_EQ (sourceError ({ { "name", "a.b" } }), "10141 sourced stream name is invalid");
    EXPECT_EQ (errorFor ({ { "sources",
               { { { "name", "O" } }, { { "name", "O" }, { "filter_subject", ">" } } } } }),
    "10140 duplicate source configuration detected");
    EXPECT_EQ (sourceError ({ { "name", "O" }, { "filter_subject", "a" },
               { "subject_transforms", TRANSFORMS } }),
    "10144 source with multiple subject transforms cannot also have a single "
    "subject filter");
    EXPECT_EQ (sourceError ({ { "name", "O" }, { "filter_subject", "a b" } }),
    "10145 source transform source: invalid subject a b");
    EXPECT_EQ (sourceError ({ { "name", "O" },
               { "subject_transforms", { { { "src", "a" } }, { { "src", ">" } } } } }),
    "10147 source filters can not overlap");
    EXPECT_EQ (
    sourceError ({ { "name", "O" }, { "filter_subject", std::string (5000, 'a') } }),
    "10052 subject is too long, maximum allowed is 4096");
}

TEST_F (SourceConfigTest, ChecksConsumers) {
    const json consumer{ { "name", "c" }, { "deliver_subject", "d" } };
    for (const json& changes : { json{ { "consumer", { { "name", "c" } } } },
         json{ { "consumer", { { "deliver_subject", "d" } } } },
         json{ { "consumer", { { "name", "c" }, { "deliver_subject", "d.*" } } } },
         json{ { "consumer", consumer }, { "opt_start_seq", 1 } },
         json{ { "consumer", consumer }, { "opt_start_time", "2026-01-31T12:00:00Z" } },
         json{ { "consumer", consumer }, { "filter_subject", "a" } } }) {
        json source{ { "name", "O" } };
        source.update (changes);
        EXPECT_EQ (mirrorError (source), "10213 stream mirror consumer config is invalid");
        EXPECT_EQ (sourceError (source), "10215 stream source consumer config is invalid");
    }
    const json once{ { "name", "O" }, { "consumer", consumer } };
    json twice                  = once;
    twice["subject_transforms"] = TRANSFORMS;
    EXPECT_EQ (errorFor ({ { "sources", { once, twice } } }),
    "10216 duplicate stream source consumer detected");
}

TEST_F (SourceConfigTest, ComparesWithTheOrigin) {
    add ("O", { { "subjects", { "a" } }, { "max_msg_size", 100 }, { "allow_direct", true } });
    EXPECT_EQ (errorFor ({ { "mirror", { { "name", "O" } } }, { "max_msg_size", 99 } }),
    "10030 stream mirror must have max message size >= source");
    EXPECT_EQ (
    errorFor ({ { "sources", { { { "name", "O" } } } }, { "max_msg_size", 99 } }),
    "10046 stream source must have max message size >= target");
    EXPECT_TRUE (
    make ({ { "mirror", { { "name", "O" } } }, { "max_msg_size", 100 } }).mirrorDirect);
    EXPECT_EQ (errorFor ({ { "mirror", { { "name", "O" } } }, { "pedantic", true } }),
    "10157 pedantic mode: origin stream has direct get set, mirror has it "
    "disabled");
    // That can be another one.
    EXPECT_FALSE (
    make ({ { "mirror", { { "name", "O" }, { "external", { { "api", "x" } } } } } })
    .mirrorDirect);
}

TEST_F (SourceConfigTest, ChecksOtherAccounts) {
    const auto errorWith = [] (const json& external) {
        return errorFor ({ { "sources",
        { { { "name", "O" }, { "external", external } }, { { "name", "P" } } } } });
    };
    add ("P", { { "subjects", { "x.>" } } });
    EXPECT_EQ (errorWith ({ { "deliver", "a.*" } }),
    "10024 stream external delivery prefix a.* must not contain wildcards");
    EXPECT_EQ (errorWith ({ { "deliver", "x" } }),
    "10022 stream external delivery prefix x overlaps with stream subject x.>");
    EXPECT_EQ (errorWith ({ { "api", "a.>" } }),
    "10052 stream external api prefix \"a.>\" must be a valid subject without "
    "wildcards");
    EXPECT_EQ (errorWith ({ { "api", "$JS.API" } }),
    "10021 stream external api prefix $JS.API must not overlap with $JS.API");
    EXPECT_EQ (errorWith ({ { "api", "$JS.o.API" }, { "deliver", "y" } }), "");
}

TEST_F (SourceConfigTest, FindsCycles) {
    EXPECT_EQ (mirrorError ({ { "name", "S" } }), "10052 detected cycle");
    add ("A", { { "sources", { { { "name", "S" } } } } });
    add ("B", { { "mirror", { { "name", "A" } } } });
    EXPECT_EQ (sourceError ({ { "name", "B" } }), "10052 detected cycle");
    // Only what has the same subjects comes back.
    add ("C",
    { { "subjects", { "a" } },
    { "sources", { { { "name", "S" }, { "filter_subject", "b" } } } } });
    EXPECT_EQ (sourceError ({ { "name", "C" } }), "");
    EXPECT_EQ (sourceError ({ { "name", "B" }, { "external", { { "api", "x" } } } }), "");
    // The same source in two ways is not a cycle.
    add ("D", { { "sources", { { { "name", "C" } } } } });
    EXPECT_EQ (
    errorFor ({ { "sources", { { { "name", "C" } }, { { "name", "D" } } } } }), "");
}

// The names are those of nats-server.
TEST_F (SourceConfigTest, HasNames) {
    SourceConfig source{ .name = "O" };
    EXPECT_EQ (source.indexName (), "O > >");
    EXPECT_EQ (hashText ("$JS.x.API"), "OaGFhlRI");
    source.external = SourceConfig::External{ "$JS.x.API", "" };
    source.consumer = SourceConfig::Consumer{ "c", "d" };
    source.filter   = "a";
    EXPECT_EQ (source.indexName (),
    "O:" + hashText ("$JS.x.API") + ":C=" + hashText ("c") + " a >");
    EXPECT_EQ (source.filters (), std::vector<std::string>{ "a" });
    source            = { .name = "O" };
    source.transforms = { { "a", "b" }, { "", "" } };
    EXPECT_EQ (source.indexName (), "O a\f> b\f>");
    EXPECT_EQ (source.filters (), std::vector<std::string>{ "a" });
}

TEST_F (SourceConfigTest, MarksMessages) {
    const auto mark = makeSourceMark ("O a >", 7, "a", "id");
    EXPECT_EQ (mark, "O 7 a > a id");
    const auto read = readSourceMark (mark);
    ASSERT_TRUE (read);
    EXPECT_EQ (read->stream, "O");
    EXPECT_EQ (read->indexName, "O a >");
    EXPECT_EQ (read->sequence, 7);
    EXPECT_EQ (read->identity, "id");
    EXPECT_EQ (makeSourceMark ("O > >", 1, "a", ""), "O 1 > > a");

    const auto old = readSourceMark ("$JS.ACK.O.C.1.5.6.7.8");
    ASSERT_TRUE (old);
    EXPECT_EQ (old->stream, "O");
    EXPECT_EQ (old->sequence, 5);
    EXPECT_EQ (readSourceMark ("$JS.ACK.d.h.O.C.1.5.6.7.8.r")->sequence, 5);
    EXPECT_EQ (readSourceMark ("O 5")->sequence, 5);
    for (const char* invalid : { "", "O", "O 1 >", "$JS.ACK.O" }) {
        EXPECT_FALSE (readSourceMark (invalid)) << invalid;
    }
    EXPECT_EQ (readSourceMark ("O x")->sequence, 0);
}
