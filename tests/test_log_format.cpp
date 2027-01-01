#include "checksum.h"
#include "log_format.h"
#include <gtest/gtest.h>
#include <random>

using namespace stanxx;

namespace {

constexpr uint64_t SEED = 7;

struct TestLog {
    Buffer file{ LogHeader{ 1, 2, 3, 4 }.encode (SEED) };

    void add (uint64_t sequence, std::string_view headers = "", std::string_view data = "x") {
        writeMessage (file, SEED,
        { sequence, static_cast<Timestamp> (sequence * 10), "a.b", headers, data });
    }
    LogContent content () const {
        return readLog (file.view (), SEED);
    }
};

std::vector<uint64_t> sequences (const LogContent& content) {
    std::vector<uint64_t> result;
    for (const auto& entry : content.entries) {
        result.push_back (entry.sequence);
    }
    return result;
}

} // namespace

TEST (Checksum, SeesEveryChange) {
    std::string data (100, 'x');
    std::vector<uint64_t> seen;
    for (size_t size = 0; size <= data.size (); size++) {
        seen.push_back (checksum (SEED, std::string_view (data).substr (0, size)));
    }
    for (char& c : data) {
        c ^= 1;
        seen.push_back (checksum (SEED, data));
        c ^= 1;
    }
    seen.push_back (checksum (SEED + 1, data));
    std::ranges::sort (seen);
    EXPECT_EQ (std::ranges::adjacent_find (seen), seen.end ());
    // Files must stay readable in later versions.
    EXPECT_EQ (checksum (0, "stanxx"), 3617484865690845890U);
}

TEST (LogFormat, KeepsMessages) {
    Buffer buffer;
    const LogMessage message{ 5, -6, "a.b", "NATS/1.0\r\n\r\n", "data" };
    writeMessage (buffer, SEED, message);
    // The same as in nats-server.
    EXPECT_EQ (buffer.size (), 30 + 3 + 4 + 12 + 4);
    const auto read = readMessage (buffer.view (), SEED);
    ASSERT_TRUE (read);
    EXPECT_EQ (read->sequence, 5);
    EXPECT_EQ (read->time, -6);
    EXPECT_EQ (read->subject, "a.b");
    EXPECT_EQ (read->headers, message.headers);
    EXPECT_EQ (read->data, "data");
    EXPECT_FALSE (readMessage (buffer.view (), SEED + 1));
    EXPECT_FALSE (readMessage (buffer.view ().substr (1), SEED));
    EXPECT_FALSE (readMessage ("", SEED));

    Buffer other;
    writeFirst (other, SEED, 5);
    EXPECT_FALSE (readMessage (other.view (), SEED));
    writeMessage (other, SEED, message);
    EXPECT_FALSE (readMessage (other.view (), SEED));
}

TEST (LogFormat, ReadsLogs) {
    TestLog log;
    log.add (3, "NATS/1.0\r\n\r\n");
    log.add (4);
    writeRemoved (log.file, SEED, std::vector<uint64_t>{ 1, 3 });
    writeFirst (log.file, SEED, 4);
    const auto content = log.content ();
    ASSERT_TRUE (content.header);
    EXPECT_EQ (content.header->id, 1);
    EXPECT_EQ (content.header->firstSequence, 2);
    EXPECT_EQ (content.header->nextSequence, 3);
    EXPECT_EQ (content.header->lastTime, 4);
    EXPECT_EQ (content.subjects, std::vector<std::string>{ "a.b" });
    EXPECT_EQ (sequences (content), (std::vector<uint64_t>{ 3, 4, 1, 3, 4 }));
    EXPECT_EQ (content.entries[0].headerSize, 12);
    EXPECT_EQ (content.entries[0].offset, LogHeader::SIZE);
    EXPECT_EQ (content.entries[1].time, 40);
    EXPECT_EQ (content.entries[2].kind, LogEntry::Kind::Removed);
    EXPECT_EQ (content.entries[4].kind, LogEntry::Kind::First);
    EXPECT_EQ (content.end, log.file.size ());
    EXPECT_EQ (content.damaged, 0);
    EXPECT_FALSE (LogHeader::decode (LogHeader{}.encode (SEED), SEED)->lastTime);
}

TEST (LogFormat, SplitsLongListsOfRemovedMessages) {
    TestLog log;
    writeRemoved (log.file, SEED, std::vector<uint64_t> (100'000, 5));
    EXPECT_EQ (log.content ().entries.size (), 100'000);
}

TEST (LogFormat, SkipsDamage) {
    TestLog log;
    log.add (3);
    const size_t second = log.file.size ();
    log.add (4);
    const size_t third = log.file.size ();
    log.add (5);
    const std::string intact (log.file.view ());
    for (size_t i = second; i < third; i++) {
        std::string damaged = intact;
        damaged[i] ^= 0x40;
        const auto content = readLog (damaged, SEED);
        EXPECT_EQ (sequences (content), (std::vector<uint64_t>{ 3, 5 })) << i;
        EXPECT_EQ (content.damaged, third - second);
    }
    // An unfinished write at the end.
    for (size_t size = third; size < intact.size (); size++) {
        const auto content = readLog (std::string_view (intact).substr (0, size), SEED);
        EXPECT_EQ (sequences (content), (std::vector<uint64_t>{ 3, 4 }));
        EXPECT_EQ (content.end, third);
        EXPECT_EQ (content.damaged, 0);
    }
    std::string noHeader = intact;
    noHeader[9] ^= 1;
    EXPECT_FALSE (readLog (noHeader, SEED).header);
    EXPECT_EQ (readLog (noHeader, SEED).entries.size (), 3);
    EXPECT_TRUE (readLog ("", SEED).entries.empty ());
    EXPECT_TRUE (readLog (std::string (1000, '\0'), SEED).entries.empty ());
}

// A client could send something that looks like another message.
TEST (LogFormat, DoesNotTrustTheContentOfMessages) {
    Buffer inner;
    writeMessage (inner, SEED + 1, { 9, 9, "secret", "", "forged" });
    TestLog log;
    log.add (3, "", inner.view ());
    std::string damaged (log.file.view ());
    damaged[LogHeader::SIZE] ^= 1;
    EXPECT_TRUE (readLog (damaged, SEED).entries.empty ());
}

TEST (LogFormat, SurvivesRandomData) {
    std::mt19937 random (1);
    TestLog log;
    for (int i = 1; i < 20; i++) {
        log.add (i, i % 2 == 0 ? "headers" : "");
    }
    const std::string index = encodeIndex (log.content (), SEED);
    for (int i = 0; i < 3000; i++) {
        std::string file (log.file.view ()), other = index;
        for (int j = 0; j < 1 + i % 5; j++) {
            file[random () % file.size ()]   = static_cast<char> (random ());
            other[random () % other.size ()] = static_cast<char> (random ());
        }
        file.resize (random () % (file.size () + 1));
        EXPECT_LE (readLog (file, SEED).entries.size (), 19);
        if (other != index) {
            EXPECT_FALSE (decodeIndex (other, SEED));
        }
        EXPECT_FALSE (decodeIndex (
        std::string_view (index).substr (0, random () % index.size ()), SEED));
    }
}

TEST (LogFormat, KeepsIndexes) {
    TestLog log;
    log.add (3);
    writeMessage (log.file, SEED, { 4, 5, "", "", "" });
    const auto content = log.content ();
    const auto index   = decodeIndex (encodeIndex (content, SEED), SEED);
    ASSERT_TRUE (index);
    EXPECT_EQ (index->header->id, 1);
    EXPECT_EQ (index->subjects, content.subjects);
    EXPECT_EQ (sequences (*index), sequences (content));
    EXPECT_EQ (index->size, log.file.size ());
    EXPECT_FALSE (decodeIndex (encodeIndex (content, SEED), SEED + 1));
    EXPECT_FALSE (decodeIndex (LogHeader{}.encode (SEED), SEED));
    EXPECT_TRUE (decodeIndex (encodeIndex ({}, SEED), SEED)->entries.empty ());
}

TEST (LogFormat, KnowsTheTimeToLive) {
    Buffer log (LogHeader{}.encode (1));
    writeMessage (log, 1, { 1, 1, "a", "NATS/1.0\r\nNats-TTL: 1m\r\n\r\n", "" });
    writeMessage (log, 1, { 2, 1, "a", "NATS/1.0\r\nNats-TTL: never\r\n\r\n", "" });
    writeMessage (log, 1, { 3, 1, "a", "NATS/1.0\r\nNats-TTL: x\r\n\r\n", "" });
    const auto content = decodeIndex (encodeIndex (readLog (log.view (), 1), 1), 1);
    ASSERT_TRUE (content);
    EXPECT_EQ (content->entries[0].timeToLive, 60);
    EXPECT_EQ (content->entries[1].timeToLive, -1);
    EXPECT_EQ (content->entries[2].timeToLive, 0);
}

TEST (LogFormat, StopsAtNotesThatItDoesNotKnow) {
    const LogHeader header{ .id = 1, .firstSequence = 1, .nextSequence = 1, .hasNotes = true };
    Buffer good;
    writeNotes (good, SEED, 1, { { "a", "1" }, { "b", "2" } });
    const std::string record (good.view ());
    // The second name has one of these as its size: one that never ends, one
    // that is no number, and one that is larger than the record.
    for (const std::string& end : { std::string ("\x80\x80\x80\x80"), std::string (11, '\xff'),
         std::string ("\x7f"
                      "b") }) {
        std::string changed = record.substr (0, record.size () - 4) + end;
        const auto size     = static_cast<uint32_t> (changed.size ());
        uint32_t old{};
        std::memcpy (&old, changed.data () + 8, 4);
        old += size - static_cast<uint32_t> (record.size ());
        std::memcpy (changed.data () + 8, &old, 4);
        const uint64_t sum = checksum (SEED, std::string_view (changed).substr (8));
        std::memcpy (changed.data (), &sum, 8);
        const auto content = readLog (header.encode (SEED) + changed, SEED);
        EXPECT_EQ (content.damaged, 0);
        ASSERT_TRUE (content.notes);
        EXPECT_EQ (*content.notes, (Notes{ { "a", "1" } }));
    }
}
