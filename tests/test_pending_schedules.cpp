#include "pending_schedules.h"
#include <gtest/gtest.h>

using namespace stanxx;

TEST (PendingSchedules, AreOrderedByTime) {
    PendingSchedules schedules (false);
    EXPECT_FALSE (schedules.first ());
    schedules.set ("a", { 1, 30 });
    schedules.set ("b", { 2, 10 });
    schedules.set ("c", { 3, 10 });
    EXPECT_EQ (schedules.first ()->first, "b");
    schedules.set ("b", { 4, 40 });
    EXPECT_EQ (schedules.first ()->first, "c");
    schedules.remove (schedules.first ()->first);
    EXPECT_EQ (schedules.first ()->first, "a");
    EXPECT_EQ (schedules.size (), 2);
    EXPECT_FALSE (schedules.find ("c"));
    schedules.remove ("c");
    EXPECT_TRUE (schedules.changes ().empty ());
}

TEST (PendingSchedules, CanComeBack) {
    PendingSchedules schedules (true);
    schedules.set ("a", { 1, 30 });
    schedules.set ("b", { 2, 20, true });
    schedules.keep ();
    schedules.set ("a", { 3, 5 });
    schedules.set ("a", { 4, 6 });
    schedules.remove ("b");
    schedules.set ("c", { 5, 1 });
    EXPECT_EQ (schedules.changes ().size (), 4);
    schedules.takeBack ();
    EXPECT_EQ (schedules.size (), 2);
    EXPECT_EQ (*schedules.find ("a"), (PendingSchedules::Entry{ 1, 30 }));
    EXPECT_EQ (schedules.first ()->first, "b");
    EXPECT_EQ (schedules.first ()->second, (PendingSchedules::Entry{ 2, 20, true }));
}

TEST (PendingSchedules, ForgetWhatIsGone) {
    PendingSchedules schedules (false);
    int asked          = 0;
    const auto isThere = [&asked] (std::string_view, uint64_t sequence) {
        asked++;
        return sequence > 1000;
    };
    for (uint64_t i = 1; i < 1024; i++) {
        schedules.set ("a" + std::to_string (i), { i, 1 });
        schedules.trim (isThere);
    }
    EXPECT_EQ (asked, 0);
    schedules.set ("b", { 1024, 1 });
    schedules.trim (isThere);
    EXPECT_EQ (schedules.size (), 24);
    EXPECT_EQ (asked, 1024);
}
