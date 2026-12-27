#include "backup_data.h"
#include "stream_archive.h"
#include <gtest/gtest.h>
#include <stdexcept>
#include <vector>

using namespace stanxx;
using namespace std::string_literals;

namespace {

struct Entry {
    std::string name;
    Timestamp time;
    uint64_t sequence;
    std::string headers;
    std::string data;

    bool operator== (const Entry&) const = default;
};

std::vector<Entry> read (ArchiveReader& reader, std::string_view data) {
    std::vector<Entry> result;
    reader.read (data, [&result] (const ArchiveEntry& entry) {
        result.push_back ({ std::string (entry.name), entry.time,
        entry.sequence, std::string (entry.headers), std::string (entry.data) });
    });
    return result;
}

std::string compress (std::string_view data) {
    S2Writer writer;
    writer.write (data);
    writer.finish ();
    return writer.output;
}

std::string errorOf (const std::string& archive, size_t limit = 1000) {
    ArchiveReader reader (limit);
    try {
        read (reader, compress (archive));
        return "";
    } catch (const std::runtime_error& error) {
        return error.what ();
    }
}

} // namespace

TEST (StreamArchive, ReadsWhatItWrites) {
    const std::vector<Entry> entries{ { "state.json", 5, 0, "", "{}" },
        { "a.b", -300, 1, "NATS/1.0\r\n\r\n", std::string (100'000, 'x') },
        { "c", INT64_MAX, 1ull << 62, "", "" }, { "d", INT64_MIN, UINT64_MAX, "", "y" } };
    ArchiveWriter writer;
    for (const auto& entry : entries) {
        writer.write (
        { entry.name, entry.time, entry.sequence, entry.headers, entry.data });
    }
    writer.finish ();
    ArchiveReader reader (1'000'000);
    EXPECT_EQ (read (reader, writer.output ()), entries);
    EXPECT_TRUE (reader.isFinished ());
}

TEST (StreamArchive, ReadsBackupsOfNatsServer) {
    const std::string data = natsServerBackup ();
    for (const size_t size : { size_t{ 1 }, size_t{ 7 }, data.size () }) {
        ArchiveReader reader (10'000);
        std::vector<Entry> entries;
        for (size_t i = 0; i < data.size (); i += size) {
            EXPECT_FALSE (reader.isFinished ());
            for (auto& entry : read (reader, data.substr (i, size))) {
                entries.push_back (std::move (entry));
            }
        }
        EXPECT_TRUE (reader.isFinished ());
        ASSERT_EQ (entries.size (), 5);
        EXPECT_EQ (entries[0].name, "state.json");
        EXPECT_NE (entries[0].data.find ("\"messages\":4"), std::string::npos);
        const int sequences[]{ 0, 1, 2, 4, 5 };
        for (size_t i = 1; i < 5; i++) {
            EXPECT_EQ (entries[i].sequence, sequences[i]);
            EXPECT_EQ (entries[i].data, backupText (sequences[i]));
            EXPECT_EQ (entries[i].name, sequences[i] % 2 == 1 ? "s.0" : "s.1");
            EXPECT_GT (entries[i].time, entries[i - 1].time - 1'000'000'000);
        }
        EXPECT_EQ (entries[3].headers, "NATS/1.0\r\nNats-Msg-Id: 3\r\n\r\n");
    }
}

TEST (StreamArchive, IgnoresWhatFollows) {
    const std::string end ("\0\0\0\0\0", 5);
    ArchiveReader reader (10);
    EXPECT_EQ (
    read (reader, compress ("NATSARC1" + end + "more") + "no compressed data").size (), 0);
    EXPECT_TRUE (reader.isFinished ());
    EXPECT_EQ (read (reader, "more").size (), 0);
}

TEST (StreamArchive, FindsDamage) {
    const std::string other =
    "this is not a backup, or one of a nats-server before 2.15";
    EXPECT_EQ (errorOf ("NATSARC2"), other);
    EXPECT_EQ (errorOf ("abc"), other);
    EXPECT_EQ (errorOf ("NATS"), "");
    // Numbers with more than 64 bits.
    EXPECT_EQ (errorOf ("NATSARC1" + std::string (11, '\xff')), "the backup is damaged");
    EXPECT_EQ (errorOf ("NATSARC1" + std::string (9, '\xff') + "\x02"), "the backup is damaged");

    ArchiveReader reader (10);
    EXPECT_THROW (read (reader, "no compressed data"), std::runtime_error);
}

TEST (StreamArchive, RefusesLargeEntriesEarly) {
    // The sizes are there, but none of the data.
    EXPECT_EQ (errorOf ("NATSARC1\x01\0\x05\x64\x64"s, 200), "");
    const std::string error = "message sequence 5 exceeds maximum payload size";
    EXPECT_EQ (errorOf ("NATSARC1\x01\0\x05\x64\x64"s, 199), error);
    EXPECT_EQ (errorOf ("NATSARC1\x01\0\x05\xff\xff\x03\0"s), error);
    EXPECT_EQ (errorOf ("NATSARC1\x81\x20\0\x05\0\0"s),
    "message sequence 5 has a too long subject");
    // The state can be larger than messages.
    EXPECT_EQ (errorOf ("NATSARC1\x01\0\0\0\xff\xff\x03"s), "");
}
