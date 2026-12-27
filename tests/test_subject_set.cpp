#include "subject.h"
#include "subject_set.h"
#include <gtest/gtest.h>
#include <random>
#include <string>
#include <vector>

using namespace stanxx;

TEST (SubjectSet, FindsNothingWhenEmpty) {
    EXPECT_EQ (SubjectSet ().findOverlap (">"), std::nullopt);
}

TEST (SubjectSet, FindsTheLowestNumber) {
    SubjectSet set;
    set.add ("a.b", 0);
    set.add ("a.*", 1);
    set.add ("b", 2);
    set.add ("a.b", 3);
    EXPECT_EQ (set.findOverlap ("a.b"), 0);
    EXPECT_EQ (set.findOverlap ("a.b", 1), 1);
    EXPECT_EQ (set.findOverlap ("a.b", 2), 3);
    EXPECT_EQ (set.findOverlap ("a.b", 4), std::nullopt);
    EXPECT_EQ (set.findOverlap ("a"), std::nullopt);
    EXPECT_EQ (set.findOverlap ("*"), 2);
}

// Has to find the same as comparing with every subject.
TEST (SubjectSet, AgreesWithIntersect) {
    std::mt19937 random{ 1 };
    const auto makeSubject = [&random] {
        std::string result;
        const int tokens = 1 + random () % 4;
        for (int i = 0; i < tokens; i++) {
            const bool isLast = i == tokens - 1;
            result += (i ? "." : "") +
            std::string (1, isLast && random () % 4 == 0 ? '>' : "abc*"[random () % 4]);
        }
        return result;
    };
    for (int round = 0; round < 2000; round++) {
        std::vector<std::string> subjects (random () % 6);
        SubjectSet set;
        for (size_t i = 0; i < subjects.size (); i++) {
            subjects[i] = makeSubject ();
            set.add (subjects[i], i);
        }
        const std::string wanted = makeSubject ();
        const size_t first       = random () % 3;
        std::optional<size_t> expected;
        for (size_t i = first; i < subjects.size () && !expected; i++) {
            if (intersect (subjects[i], wanted)) {
                expected = i;
            }
        }
        EXPECT_EQ (set.findOverlap (wanted, first), expected) << wanted;
    }
}
