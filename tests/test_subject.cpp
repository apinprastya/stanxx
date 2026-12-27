#include "subject.h"
#include <gtest/gtest.h>
#include <random>
#include <set>

using namespace stanxx;

namespace {

bool matches (const std::string& subscription, const std::string& subject) {
    SubjectTree<int> tree;
    EXPECT_TRUE (tree.insert (subscription, 1)) << subscription;
    int count = 0;
    tree.match (subject, [&count] (int) { count++; });
    EXPECT_LE (count, 1) << subscription << " matched " << subject << " twice";
    return count > 0;
}

std::vector<int> matchAll (const SubjectTree<int>& tree, const std::string& subject) {
    std::vector<int> result;
    tree.match (subject, [&result] (int item) { result.push_back (item); });
    std::ranges::sort (result);
    return result;
}

} // namespace

TEST (Subject, Split) {
    EXPECT_EQ (splitSubject ("a"), (std::vector<std::string_view>{ "a" }));
    EXPECT_EQ (splitSubject ("a.bc.d"), (std::vector<std::string_view>{ "a", "bc", "d" }));
    for (const auto* invalid : { "", ".", ".a", "a.", "a..b" }) {
        EXPECT_TRUE (splitSubject (invalid).empty ()) << invalid;
    }
}

TEST (SubjectTree, Literals) {
    EXPECT_TRUE (matches ("a", "a"));
    EXPECT_TRUE (matches ("a.b.c", "a.b.c"));
    EXPECT_FALSE (matches ("a.b", "a"));
    EXPECT_FALSE (matches ("a", "a.b"));
    EXPECT_FALSE (matches ("a.b", "a.c"));
    EXPECT_FALSE (matches ("a", "A"));
}

TEST (SubjectTree, SingleTokenWildcard) {
    EXPECT_TRUE (matches ("*", "a"));
    EXPECT_TRUE (matches ("a.*", "a.b"));
    EXPECT_TRUE (matches ("*.b.*", "a.b.c"));
    EXPECT_FALSE (matches ("*", "a.b"));
    EXPECT_FALSE (matches ("a.*", "a"));
    EXPECT_FALSE (matches ("a.*", "a.b.c"));
}

TEST (SubjectTree, TailWildcard) {
    EXPECT_TRUE (matches (">", "a"));
    EXPECT_TRUE (matches (">", "a.b.c"));
    EXPECT_TRUE (matches ("a.>", "a.b"));
    EXPECT_TRUE (matches ("a.>", "a.b.c.d"));
    EXPECT_TRUE (matches ("a.*.>", "a.b.c"));
    EXPECT_FALSE (matches ("a.>", "a"));
    EXPECT_FALSE (matches ("a.*.>", "a.b"));
    EXPECT_FALSE (matches ("a.>", "b.c"));
}

TEST (SubjectTree, WildcardCharactersInsideATokenAreLiteral) {
    EXPECT_TRUE (matches ("a*.b", "a*.b"));
    EXPECT_FALSE (matches ("a*.b", "ab.b"));
    EXPECT_TRUE (matches ("a>", "a>"));
}

TEST (SubjectTree, PublishedWildcardIsNotExpanded) {
    EXPECT_TRUE (matches ("a.*", "a.*"));
    EXPECT_TRUE (matches ("a.>", "a.>"));
    EXPECT_FALSE (matches ("a.b", "a.*"));
}

TEST (SubjectTree, DeepSubjects) {
    std::string subject = "t";
    for (int i = 0; i < 50; i++) {
        subject += ".t";
    }
    EXPECT_TRUE (matches (subject, subject));
    EXPECT_TRUE (matches ("t.>", subject));
    EXPECT_FALSE (matches (subject, subject + ".t"));
}

TEST (SubjectTree, RejectsInvalidSubjects) {
    SubjectTree<int> tree;
    for (const auto* invalid : { "", "a..b", ".a", "a.", ">.a", "a.>.b" }) {
        EXPECT_FALSE (tree.insert (invalid, 1)) << invalid;
        EXPECT_FALSE (tree.remove (invalid, 1)) << invalid;
    }
    EXPECT_TRUE (tree.empty ());
    ASSERT_TRUE (tree.insert (">", 1));
    EXPECT_TRUE (matchAll (tree, "a..b").empty ());
}

TEST (SubjectTree, FindsAllOverlappingSubscriptions) {
    SubjectTree<int> tree;
    tree.insert ("a.b", 1);
    tree.insert ("a.b", 2);
    tree.insert ("a.*", 3);
    tree.insert ("a.>", 4);
    tree.insert (">", 5);
    tree.insert ("a.c", 6);
    EXPECT_EQ (matchAll (tree, "a.b"), (std::vector<int>{ 1, 2, 3, 4, 5 }));
    EXPECT_EQ (matchAll (tree, "a.c"), (std::vector<int>{ 3, 4, 5, 6 }));
    EXPECT_EQ (matchAll (tree, "a"), (std::vector<int>{ 5 }));
}

TEST (SubjectTree, RemoveOnlyTakesTheGivenItemAndCleansUp) {
    SubjectTree<int> tree;
    const std::vector<std::string> subjects = { "a.b", "a.*", "a.>", "a.b.c" };
    for (size_t i = 0; i < subjects.size (); i++) {
        tree.insert (subjects[i], static_cast<int> (i));
    }
    EXPECT_FALSE (tree.remove ("a.b", 99));
    EXPECT_FALSE (tree.remove ("x.y", 0));
    EXPECT_FALSE (tree.remove ("*.b", 0));
    EXPECT_TRUE (tree.remove ("a.b", 0));
    EXPECT_EQ (matchAll (tree, "a.b"), (std::vector<int>{ 1, 2 }));
    EXPECT_EQ (matchAll (tree, "a.b.c"), (std::vector<int>{ 2, 3 }));
    for (size_t i = 1; i < subjects.size (); i++) {
        EXPECT_TRUE (tree.remove (subjects[i], static_cast<int> (i)));
    }
    EXPECT_TRUE (tree.empty ());
}

// Compares the tree with a direct implementation of the matching rules.
TEST (SubjectTree, AgreesWithSimpleMatcherOnRandomSubjects) {
    std::mt19937 random (42);
    const auto make = [&random] (std::vector<std::string> tokens, bool tail) {
        std::string subject;
        const size_t length = 1 + random () % 4;
        for (size_t i = 0; i < length; i++) {
            subject += (i ? "." : "") + tokens[random () % tokens.size ()];
        }
        return tail && random () % 3 == 0 ? subject + ".>" : subject;
    };
    const auto expected = [] (const std::string& subscription, const std::string& subject) {
        const auto want = splitSubject (subscription);
        const auto have = splitSubject (subject);
        for (size_t i = 0; i < want.size (); i++) {
            if (i >= have.size ()) {
                return false;
            }
            if (want[i] == ">") {
                return true;
            }
            if (want[i] != "*" && want[i] != have[i]) {
                return false;
            }
        }
        return want.size () == have.size ();
    };

    SubjectTree<int> tree;
    std::vector<std::string> subscriptions;
    for (int i = 0; i < 300; i++) {
        subscriptions.push_back (make ({ "a", "b", "c", "*" }, true));
        ASSERT_TRUE (tree.insert (subscriptions.back (), i));
    }
    for (int round = 0; round < 500; round++) {
        const std::string subject = make ({ "a", "b", "c" }, false);
        std::vector<int> want;
        for (int i = 0; i < 300; i++) {
            if (expected (subscriptions[i], subject)) {
                want.push_back (i);
            }
        }
        ASSERT_EQ (matchAll (tree, subject), want) << subject;
    }
}

TEST (Subject, CoveredBy) {
    using Pair = std::pair<const char*, const char*>;
    for (const auto& [subject, pattern] : { Pair{ "a", "a" }, { "a", "*" },
         { "a", ">" }, { "*", "*" }, { "*", ">" }, { ">", ">" }, { "a.*", "a.*" },
         { "a.b.c", "a.>" }, { "a.>", "a.>" }, { "a.>", ">" }, { "a.*.c", "*.*.c" } }) {
        EXPECT_TRUE (isCoveredBy (subject, pattern)) << subject << " " << pattern;
    }
    for (const auto& [subject, pattern] : { Pair{ "a", "b" }, { "*", "a" },
         { ">", "*" }, { ">", "a" }, { "a", "a.>" }, { "a", "a.b" }, { "a.b", "a" },
         { "a.>", "a.*" }, { "a..b", ">" }, { "", ">" }, { "", "" } }) {
        EXPECT_FALSE (isCoveredBy (subject, pattern)) << subject << " " << pattern;
    }
}

TEST (SubjectTree, MatchCoveringAgreesWithIsCoveredBy) {
    std::vector<std::string> all;
    const std::vector<std::string> tokens{ "a", "b", "*" };
    for (const auto& first : tokens) {
        all.push_back (first);
        all.push_back (first + ".>");
        for (const auto& second : tokens) {
            all.push_back (first + "." + second);
            all.push_back (first + "." + second + ".>");
        }
    }
    all.push_back (">");
    SubjectTree<std::string> tree;
    for (const auto& pattern : all) {
        ASSERT_TRUE (tree.insert (pattern, pattern));
    }
    for (const auto& subject : all) {
        std::set<std::string> found;
        tree.matchCovering (
        subject, [&found] (const std::string& item) { found.insert (item); });
        for (const auto& pattern : all) {
            EXPECT_EQ (found.contains (pattern), isCoveredBy (subject, pattern))
            << subject << " " << pattern;
        }
    }
    tree.matchCovering ("a..b", [] (const std::string&) { FAIL (); });
}

TEST (Subject, Intersect) {
    const struct {
        const char *first, *second, *result;
    } cases[]{
        { "a", "a", "a" },
        { "a.b", "a.*", "a.b" },
        { "a.*.c", "a.b.*", "a.b.c" },
        { "a.>", "a.b.*", "a.b.*" },
        { "a.>", "*.b.>", "a.b.>" },
        { ">", "a.*", "a.*" },
        { "*.>", ">", "*.>" },
        { "*.*", "a.>", "a.*" },
        { "a", "b", "" },
        { "a", "a.b", "" },
        { "a.>", "a", "" },
        { "a.*", "a.b.c", "" },
        { "a.b.>", "*.c.>", "" },
    };
    for (const auto& [first, second, result] : cases) {
        EXPECT_EQ (intersect (first, second).value_or (""), result) << first << " " << second;
        EXPECT_EQ (intersect (second, first).value_or (""), result)
        << second << " " << first;
    }
}

TEST (Subject, MatchesPattern) {
    const std::string subjects[]{ "a", "b", "a.b", "a.b.c", "b.b.c", "ab", "a.bc" };
    const std::string patterns[]{ "a", "*", ">", "a.*", "a.>", "*.b", "*.b.*",
        "a.b.c", "*.>", "a.b.>" };
    for (const auto& subject : subjects) {
        for (const auto& pattern : patterns) {
            EXPECT_EQ (matchesPattern (subject, pattern), isCoveredBy (subject, pattern))
            << subject << " " << pattern;
        }
    }
}

TEST (Subject, HasWildcards) {
    for (const char* subject : { "*", ">", "a.*", "a.>", "*.a" }) {
        EXPECT_TRUE (hasWildcards (subject)) << subject;
    }
    // Only a whole token is one.
    for (const char* subject : { "a", "a.b", "a*", "a.b>", "**" }) {
        EXPECT_FALSE (hasWildcards (subject)) << subject;
    }
}

TEST (Subject, IsReservedDestination) {
    for (const char* subject : { "_R_.a", "_GR_.a", "$GR.a", "$JS.API.INFO", "$JS.ACK.a",
         "$JS.FC.a", "$JS.EVENT.a", "$JS.SNAPSHOT.a", "$JS.domain.API.INFO" }) {
        EXPECT_TRUE (isReservedDestination (subject)) << subject;
    }
    for (const char* subject :
    { "a", "_R_", "_INBOX.a", "$JS.a", "$JS.a.b", "$JS.", "$KV.a" }) {
        EXPECT_FALSE (isReservedDestination (subject)) << subject;
    }
}
