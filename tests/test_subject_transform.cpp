#include "subject_transform.h"
#include <gtest/gtest.h>
#include <map>

using namespace stanxx;

namespace {

std::string transform (const std::string& source,
const std::string& destination,
const std::string& subject) {
    return SubjectTransform (source, destination).apply (subject);
}

// Whether they can not be used together.
bool isRefused (const std::string& source, const std::string& destination) {
    try {
        SubjectTransform{ source, destination };
        return false;
    } catch (const std::invalid_argument&) {
        return true;
    }
}
bool isRenamingRefused (const std::string& remote, const std::string& local) {
    try {
        SubjectRenaming{ remote, local };
        return false;
    } catch (const std::invalid_argument&) {
        return true;
    }
}

} // namespace

TEST (SubjectTransform, MovesWildcards) {
    EXPECT_EQ (transform ("a", "b.c", "a"), "b.c");
    EXPECT_EQ (transform ("a.*", "b.$1", "a.x"), "b.x");
    EXPECT_EQ (transform ("a.*.*", "$2.b.$1", "a.x.y"), "y.b.x");
    EXPECT_EQ (transform ("a.*.*", "b.{{ Wildcard( 2 ) }}", "a.x.y"), "b.y");
    EXPECT_EQ (transform ("a.*", "b.$1.$1", "a.x"), "b.x.x");
    EXPECT_EQ (SubjectTransform ("*", "$1.$1.$1.$1").apply ("abcd", 8), "abcd.abcd");
    EXPECT_EQ (transform ("a.>", "b.>", "a.x.y"), "b.x.y");
    EXPECT_EQ (transform ("a.*.>", "b.$1.c.>", "a.x.y.z"), "b.x.c.y.z");
    EXPECT_EQ (transform (">", "b.>", "a.x"), "b.a.x");
    EXPECT_EQ (transform ("a.>", ">", "a.x.y"), "x.y");
    // Not the number of a wildcard.
    EXPECT_EQ (transform ("a.*", "$JS.$x.$", "a.x"), "$JS.$x.$");
    // Subscriptions can be renamed as well.
    EXPECT_EQ (transform ("a.*.>", "b.$1.>", "a.*.>"), "b.*.>");
}

// The results are from nats-server.
TEST (SubjectTransform, KnowsTheFunctionsOfNatsServer) {
    const struct {
        const char *source, *destination, *subject, *result;
    } cases[]{
        { "p.*.*", "o.{{partition(7,1,2)}}.$1.$2", "p.a.b", "o.2.a.b" },
        { "p.*.*", "o.{{partition(7,1,2)}}.$1.$2", "p.foo.bar", "o.0.foo.bar" },
        { "p.*.*", "o.{{partition(7,1,2)}}", "p.\xe9.b", "o.1" },
        { "n.*", "o.{{partition(5)}}", "n.a", "o.0" },
        { "n.*", "o.{{partition(5)}}", "n.bcd", "o.1" },
        { "lit", "o.{{Partition( 5 )}}", "lit", "o.0" },
        { "l.*", "o.{{left(1,2)}}.{{right(1, 2)}}", "l.abcdef", "o.ab.ef" },
        { "l.*", "o.{{left(1,2)}}.{{right(1,2)}}", "l.a", "o.a.a" },
        { "s.*", "o.{{split(1,-)}}", "s.a-b-c", "o.a.b.c" },
        { "s.*", "o.{{split(1,-)}}", "s.-a--b-", "o.a.b" },
        { "s.*", "o.{{split(1,-)}}", "s.abc", "o.abc" },
        // Not valid, so nobody gets it.
        { "s.*", "o.{{split(1,-)}}", "s.---", "o." },
        { "s.*", "o.{{SplitFromLeft(1,2)}}", "s.abcdef", "o.ab.cdef" },
        { "s.*", "o.{{SplitFromLeft(1,2)}}", "s.ab", "o.ab" },
        { "s.*", "o.{{SplitFromRight(1,2)}}", "s.abcdef", "o.abcd.ef" },
        { "s.*", "o.{{SplitFromRight(1,2)}}", "s.ab", "o.ab" },
        { "s.*", "o.{{SliceFromLeft(1,3)}}", "s.abcdefgh", "o.abc.def.gh" },
        { "s.*", "o.{{SliceFromLeft(1,3)}}", "s.abc", "o.abc" },
        { "s.*", "o.{{SliceFromLeft(1,3)}}", "s.abcd", "o.abc.d" },
        { "s.*", "o.{{sliceFromRight(1,3)}}", "s.abcdefgh", "o.ab.cde.fgh" },
        { "s.*", "o.{{sliceFromRight(1,3)}}", "s.abcd", "o.a.bcd" },
        { "s.*", "o.{{sliceFromRight(1,3)}}", "s.ab", "o.ab" },
    };
    for (const auto& [source, destination, subject, result] : cases) {
        EXPECT_EQ (transform (source, destination, subject), result) << destination;
    }
    std::map<std::string, int> seen;
    const SubjectTransform random ("a", "{{random(3)}}");
    for (int i = 0; i < 300; i++) {
        seen[random.apply ("a")]++;
    }
    EXPECT_EQ (seen.size (), 3u);
    EXPECT_TRUE (seen.contains ("0") && seen.contains ("1") && seen.contains ("2"));
}

TEST (SubjectTransform, RefusesWhatCanNotWork) {
    for (const auto& [source, destination] :
    std::vector<std::pair<const char*, const char*>>{ { "", "a" }, { "a", "" },
    { "a..b", "a" }, { "a", "a..b" }, { "a b", "a" }, { "a", "a b" }, { "a.>", "b" },
    { "a", "b.>" }, { "a.*", "b.*" }, { "a.*", "b.$2" }, { "a.*", "b.$0" },
    { "a", "b.$1" }, { "a.*", "b.x{{wildcard(1)}}" }, { "a.*", "{{}}" },
    { "a.*", "{{x}}" }, { "a.*", "{{foo(1)}}" }, { "a.*", "{{wildcard()}}" },
    { "a.*", "{{wildcard(2)}}" }, { "a.*", "{{wildcard(-1)}}" },
    { "a.*", "{{wildcard(1,1)}}" }, { "a.*", "{{partition(0,1)}}" },
    { "a.*", "{{partition(3,2)}}" }, { "a.*", "{{partition(x)}}" },
    { "a.*", "{{partition(4294967295)}}" }, { "a.*", "{{left(1)}}" },
    { "a.*", "{{left(1,-2)}}" }, { "a", "{{left(1,2)}}" }, { "a", "{{random(0)}}" },
    { "a", "{{random(1,2)}}" }, { "a.*", "{{split(1,)}}" }, { "a.*", "{{split(1,.)}}" },
    { "a.*", "{{split(1,x y)}}" }, { "a", "{{account-hash()}}" } }) {
        EXPECT_TRUE (isRefused (source, destination)) << source << " to " << destination;
    }
}

TEST (SubjectRenaming, WorksInBothDirections) {
    const struct {
        const char *remote, *local, *pattern, *remoteSubject, *localSubject;
    } cases[]{
        { "a.>", "a.>", "a.>", "a.b.c", "a.b.c" },
        { "a.>", "x.a.>", "x.a.>", "a.b.c", "x.a.b.c" },
        { "a", "b", "b", "a", "b" },
        { "a.*", "b.*", "b.*", "a.x", "b.x" },
        { "a.*.*", "b.*.c.*", "b.*.c.*", "a.x.y", "b.x.c.y" },
        { "a.*.*", "b.$2.$1", "b.*.*", "a.x.y", "b.y.x" },
        { "a.*.*.>", "{{wildcard(2)}}.b.{{Wildcard( 1 )}}.>", "*.b.*.>", "a.x.y.z", "y.b.x.z" },
    };
    for (const auto& [remote, local, pattern, remoteSubject, localSubject] : cases) {
        const SubjectRenaming renaming (remote, local);
        EXPECT_EQ (renaming.local, pattern);
        EXPECT_EQ (renaming.toLocal.apply (remoteSubject), localSubject);
        EXPECT_EQ (renaming.toRemote.apply (localSubject), remoteSubject);
    }
}

TEST (SubjectRenaming, RefusesWhatCanNotBeReversed) {
    for (const auto& [remote, local] :
    std::vector<std::pair<const char*, const char*>>{ { "a.*", "b" },
    { "a", "b.*" }, { "a.*.*", "b.$1" }, { "a.*", "b.$1.$1" }, { "a.*", "b.$2" },
    { "a.>", "b" }, { "a.*", "{{left(1,2)}}" }, { "a", "{{random(2)}}" },
    { "a", "b..c" }, { "a", "b c" }, { "a.*.*", "$1.{{wildcard(1)}}" },
    { "a", "" }, { "a.*.$1", "b.x.$1" }, { "a.$1", "a.$1" }, { "a.{{x}}", "b" } }) {
        EXPECT_TRUE (isRenamingRefused (remote, local)) << remote << " as " << local;
    }
}

TEST (SubjectMapping, SharesMessagesByWeight) {
    const auto share = [] (const std::vector<SubjectMapping::Destination>& destinations) {
        const SubjectMapping mapping ("a", destinations);
        std::map<std::string, int> counts;
        for (int i = 0; i < 10000; i++) {
            counts[mapping.apply ("a")]++;
        }
        for (auto& [subject, count] : counts) {
            count = (count + 500) / 1000 * 10;
        }
        return counts;
    };
    using Counts = std::map<std::string, int>;
    EXPECT_EQ (share ({ { "x" } }), (Counts{ { "x", 100 } }));
    EXPECT_EQ (share ({ { "x", 20 }, { "y", 30 }, { "z", 50 } }),
    (Counts{ { "x", 20 }, { "y", 30 }, { "z", 50 } }));
    EXPECT_EQ (share ({ { "x", 40 } }), (Counts{ { "a", 60 }, { "x", 40 } }));
    // The rest is lost.
    EXPECT_EQ (share ({ { "x", 50 }, { "a", 20 } }),
    (Counts{ { "", 30 }, { "a", 20 }, { "x", 50 } }));
    EXPECT_EQ (share ({ { "x", 0 } }), (Counts{ { "a", 100 } }));
    EXPECT_EQ (share ({}), (Counts{ { "a", 100 } }));
    EXPECT_EQ (share ({ { "a", 0 } }), (Counts{ { "", 100 } }));
}

TEST (SubjectMapping, KeepsWildcardsWithoutADestination) {
    EXPECT_EQ (SubjectMapping ("a.*.>", {}).apply ("a.x.y"), "a.x.y");
    // Here this is just text.
    EXPECT_EQ (SubjectMapping ("a.*.$1", {}).apply ("a.x.$1"), "a.x.$1");
    EXPECT_THROW (SubjectMapping ("a..b", {}), std::invalid_argument);
}

TEST (SubjectMapping, RefusesWrongWeights) {
    EXPECT_THROW (SubjectMapping ("a", { { "x", 60 }, { "y", 50 } }), std::invalid_argument);
    EXPECT_THROW (SubjectMapping ("a", { { "x", 101 } }), std::invalid_argument);
    EXPECT_THROW (SubjectMapping ("a", { { "x", 1 }, { "x", 1 } }), std::invalid_argument);
    EXPECT_THROW (SubjectMapping ("a..b", { { "x" } }), std::invalid_argument);
}
