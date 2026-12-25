#include "options.h"
#include <gtest/gtest.h>
#include <map>

using namespace stanxx;

namespace {

using Variables = std::map<std::string, std::string>;

Options parse (const std::vector<const char*>& arguments, const Variables& variables = {}) {
    return parseOptions (arguments, [&variables] (const char* name) -> const char* {
        const auto it = variables.find (name);
        return it == variables.end () ? nullptr : it->second.c_str ();
    });
}

std::string errorOf (const std::vector<const char*>& arguments,
const Variables& variables = {}) {
    try {
        parse (arguments, variables);
    } catch (const OptionsError& e) {
        return e.what ();
    }
    return "no error";
}

} // namespace

TEST (Options, Defaults) {
    const Options options = parse ({});
    EXPECT_EQ (options.address, "0.0.0.0");
    EXPECT_EQ (options.port, 4222);
    EXPECT_EQ (options.threads, 0u);
    EXPECT_FALSE (options.credentials.required ());
    EXPECT_FALSE (options.help);
}

TEST (Options, AcceptsEveryForm) {
    for (const auto& arguments : std::vector<std::vector<const char*>>{
         { "-a", "127.0.0.1", "-p", "5000", "--threads", "3", "--user", "bob", "--pass", "a=b" },
         { "--addr=127.0.0.1", "--port=5000", "--threads=3", "--user=bob", "--pass=a=b" } }) {
        const Options options = parse (arguments);
        EXPECT_EQ (options.address, "127.0.0.1");
        EXPECT_EQ (options.port, 5000);
        EXPECT_EQ (options.threads, 3u);
        EXPECT_EQ (options.credentials.user, "bob");
        EXPECT_EQ (options.credentials.password, "a=b");
    }
    EXPECT_EQ (parse ({ "--auth", "t0ken" }).credentials.token, "t0ken");
    EXPECT_TRUE (parse ({ "-h" }).help);
    EXPECT_TRUE (parse ({ "--help" }).help);
}

TEST (Options, ReadsSecretsFromTheEnvironment) {
    const Variables user{ { "STANXX_USER", "bob" }, { "STANXX_PASS", "s3cret" } };
    EXPECT_EQ (parse ({}, user).credentials.user, "bob");
    EXPECT_EQ (parse ({}, user).credentials.password, "s3cret");
    EXPECT_EQ (parse ({ "--pass", "other" }, user).credentials.password, "other");
    EXPECT_EQ (parse ({}, { { "STANXX_TOKEN", "t0ken" } }).credentials.token, "t0ken");
}

TEST (Options, RejectsBadNumbers) {
    for (const auto* port : { "", "abc", "65536", "-1", "42x" }) {
        EXPECT_EQ (errorOf ({ "-p", port }),
        "invalid value for -p: \"" + std::string (port) + "\"");
    }
    EXPECT_EQ (errorOf ({ "--threads", "1025" }), "invalid value for --threads: \"1025\"");
}

TEST (Options, RejectsUnknownAndIncompleteOptions) {
    EXPECT_EQ (errorOf ({ "--bogus" }), "unknown option: --bogus");
    EXPECT_EQ (errorOf ({ "file" }), "unknown option: file");
    EXPECT_EQ (errorOf ({ "--port" }), "--port needs a value");
}

// A mistake must stop the server instead of leaving it open.
TEST (Options, RejectsIncompleteCredentials) {
    const std::string pair =
    "a user needs a password, and a password needs a user";
    EXPECT_EQ (errorOf ({ "--user", "bob" }), pair);
    EXPECT_EQ (errorOf ({}, { { "STANXX_PASS", "x" } }), pair);
    EXPECT_EQ (errorOf ({ "--auth", "t", "--user", "u", "--pass", "p" }),
    "use either a token or a user with a password, not both");
    const std::string empty = "the user, password and token can not be empty";
    EXPECT_EQ (errorOf ({ "--auth=" }), empty);
    EXPECT_EQ (errorOf ({}, { { "STANXX_TOKEN", "" } }), empty);
    EXPECT_EQ (errorOf ({ "--user", "bob", "--pass", "" }), empty);
}
