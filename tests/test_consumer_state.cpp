#include "consumer_state.h"
#include "varint.h"
#include <gtest/gtest.h>

using namespace stanxx;
using nlohmann::json;

namespace {

ConsumerState example () {
    ConsumerState state;
    state.created          = 1'700'000'000'000'000'000;
    state.delivered        = { 9, 20 };
    state.floor            = { 2, 3 };
    state.next             = 21;
    state.matches          = { 21, 25, 4000 };
    state.searched         = 5000;
    state.isLastPerSubject = true;
    state.replayEnd        = 12;
    state.filterStart      = 8;
    state.pending          = { { 5, { 3, 1'700'000'000'000'000'005, 0 } },
                 { 20, { 9, 1'600'000'000'000'000'000, 7 } } };
    state.repetitions      = { { 4, 2 }, { 20, 1 } };
    return state;
}

std::string stored (const ConsumerState& state) {
    std::string result;
    appendState (result, state);
    return result;
}

std::string errorOf (const char* text) {
    try {
        readConsumerState (json::parse (text), 1000);
        return "";
    } catch (const std::exception& error) {
        return error.what ();
    }
}

} // namespace

TEST (Varint, KeepsNumbers) {
    for (const uint64_t number :
    { uint64_t{ 0 }, uint64_t{ 127 }, uint64_t{ 128 }, UINT64_MAX }) {
        std::string data;
        appendNumber (data, number);
        data += "x";
        std::string_view rest = data;
        EXPECT_EQ (takeNumber (rest), number);
        EXPECT_EQ (rest, "x");
    }
    for (const int64_t number : { int64_t{ 0 }, int64_t{ -1 }, INT64_MIN, INT64_MAX }) {
        std::string data;
        appendSigned (data, number);
        std::string_view rest = data;
        EXPECT_EQ (toSigned (*takeNumber (rest)), number);
    }
    std::string_view incomplete = "\x80";
    EXPECT_FALSE (takeNumber (incomplete));
    const std::string endless (11, '\xff');
    std::string_view tooLong = endless;
    EXPECT_THROW (takeNumber (tooLong), std::runtime_error);
}

TEST (ConsumerState, IsTheSameInFiles) {
    for (const auto& state : { example (), ConsumerState{} }) {
        const std::string data = stored (state);
        std::string_view rest  = data;
        EXPECT_EQ (takeState (rest), state);
        EXPECT_TRUE (rest.empty ());
        for (size_t size = 0; size < data.size (); size++) {
            std::string_view part = std::string_view (data).substr (0, size);
            EXPECT_THROW (takeState (part), std::runtime_error) << size;
        }
    }
}

TEST (ConsumerState, CanOnlyStoreChanges) {
    ConsumerState state = example (), after = state;
    after.delivered = { 11, 22 };
    after.next      = 23;
    after.pending.erase (5);
    after.pending[20].queuedAt = 0;
    after.pending[22]          = { 11, 5, 0 };
    after.repetitions          = { { 20, 3 } };
    std::string data;
    appendChanges (data, after,
    std::vector<MessageChange>{ { 4, std::nullopt, 0 }, { 5, std::nullopt, 0 },
    { 20, after.pending[20], 3 }, { 22, after.pending[22], 0 } });
    std::vector<uint64_t> released;
    applyChanges (data, state, released);
    EXPECT_EQ (state, after);
    EXPECT_EQ (released, (std::vector<uint64_t>{ 4, 5 }));
    EXPECT_THROW (applyChanges (std::string_view (data).substr (0, 12), state, released),
    std::runtime_error);
}

// After a power failure, the last messages can be missing.
TEST (ConsumerState, FitsToAStreamThatKnowsLess) {
    ConsumerState state = example ();
    state.matches       = { 21, 25 };
    state.searched      = 26;
    ConsumerState same  = state;
    EXPECT_FALSE (fitToStream (same, {}, 25));
    EXPECT_EQ (same, state);

    EXPECT_TRUE (fitToStream (state, {}, 10));
    EXPECT_EQ (state.next, 11);
    EXPECT_EQ (state.delivered, (ConsumerPosition{ 9, 10 }));
    EXPECT_EQ (state.searched, 11);
    EXPECT_EQ (state.replayEnd, 10);
    EXPECT_TRUE (state.matches.empty ());
    EXPECT_EQ (state.pending.size (), 1);
    EXPECT_EQ (state.repetitions.size (), 1);
    EXPECT_EQ (state.floor, (ConsumerPosition{ 2, 3 }));
    // Nothing is open any more.
    EXPECT_TRUE (fitToStream (state, {}, 4));
    EXPECT_EQ (state.floor, state.delivered);

    // Waiting for a message that is far away is right.
    ConsumerConfig config;
    config.deliver       = ConsumerConfig::DeliverPolicy::ByStartSequence;
    config.startSequence = 100;
    ConsumerState far;
    far.next = far.searched = 100;
    far.delivered.stream = far.floor.stream = 99;
    EXPECT_FALSE (fitToStream (far, config, 4));
    EXPECT_EQ (far.next, 100);
    // Also when a backup has a reset to before the start.
    far.start = 1;
    EXPECT_FALSE (fitToStream (far, config, 4));
    EXPECT_EQ (far.next, 100);
    // A reset to an even later one counts.
    far.start = far.next = far.searched = 200;
    EXPECT_FALSE (fitToStream (far, config, 4));
    EXPECT_EQ (far.next, 200);
}

// Everything here is what nats-server does, except for resets.
TEST (ConsumerState, NeverBeginsBeforeTheStart) {
    ConsumerConfig config;
    config.deliver       = ConsumerConfig::DeliverPolicy::ByStartSequence;
    config.startSequence = 4;
    const auto read      = [&config] (ConsumerPosition delivered,
                      ConsumerPosition floor, uint64_t reset = 0) {
        ConsumerState state;
        state.delivered = delivered;
        state.floor     = floor;
        state.start     = reset;
        state = readConsumerState (json::parse (toJson (state).dump ()), 1000);
        requireStart (state, config);
        EXPECT_EQ (state.created, 1000);
        EXPECT_EQ (state.searched, state.next);
        return std::pair (state.next, state.delivered);
    };
    const auto at = [] (uint64_t consumer, uint64_t stream) {
        return std::pair (stream + 1, ConsumerPosition{ consumer, stream });
    };
    EXPECT_EQ (read ({ 0, 0 }, { 0, 0 }), at (0, 3));
    EXPECT_EQ (read ({ 0, 2 }, { 0, 2 }), at (0, 3));
    EXPECT_EQ (read ({ 2, 2 }, { 2, 2 }), at (0, 3));
    // Not even what was sent later counts then.
    EXPECT_EQ (read ({ 3, 9 }, { 2, 2 }), at (0, 3));
    EXPECT_EQ (read ({ 0, 3 }, { 0, 3 }), at (0, 3));
    EXPECT_EQ (read ({ 3, 6 }, { 1, 4 }), at (3, 6));
    // After a reset, until it has sent something.
    EXPECT_EQ (read ({ 0, 3 }, { 0, 3 }, 200), at (0, 199));
    EXPECT_EQ (read ({ 0, 199 }, { 0, 199 }, 200), at (0, 199));
    EXPECT_EQ (read ({ 1, 100 }, { 1, 100 }, 200), at (1, 100));
    EXPECT_EQ (read ({ 0, 0 }, { 0, 0 }, 1), at (0, 3));
    config = {};
    EXPECT_EQ (read ({ 0, 0 }, { 0, 0 }), at (0, 0));
    EXPECT_EQ (read ({ 0, 0 }, { 0, 0 }, 200), at (0, 199));
    EXPECT_EQ (read ({ 0, 5 }, { 0, 5 }, 3), at (0, 5));
}

TEST (ConsumerState, HasTheFormatOfNatsServerInBackups) {
    ConsumerState state = example ();
    const json j        = toJson (state);
    EXPECT_EQ (j["delivered"], (json{ { "consumer_seq", 9 }, { "stream_seq", 20 } }));
    EXPECT_EQ (j["ack_floor"], (json{ { "consumer_seq", 2 }, { "stream_seq", 3 } }));
    EXPECT_EQ (j["pending"]["5"],
    (json{ { "Sequence", 3 }, { "Timestamp", 1'700'000'000'000'000'005 } }));
    EXPECT_EQ (j["redelivered"], (json{ { "4", 2 }, { "20", 1 } }));

    const auto read = readConsumerState (json::parse (j.dump ()), 1'800'000'000'000'000'000);
    EXPECT_EQ (read.created, 1'800'000'000'000'000'000);
    EXPECT_EQ (read.next, 21);
    EXPECT_EQ (read.delivered, state.delivered);
    EXPECT_EQ (read.floor, state.floor);
    EXPECT_EQ (read.filterStart, 8);
    EXPECT_EQ (read.repetitions, state.repetitions);
    EXPECT_EQ (read.pending.at (20).time, state.pending.at (20).time);
    EXPECT_FALSE (toJson (ConsumerState{}).contains ("pending"));
    EXPECT_EQ (readConsumerState (json::object (), 1000).next, 1);
}

TEST (ConsumerState, ChecksWhatComesFromClients) {
    EXPECT_EQ (errorOf (R"({"ack_floor":{"consumer_seq":1}})"), "bad ack floor for consumer");
    EXPECT_EQ (errorOf (R"({"ack_floor":{"stream_seq":1}})"), "bad ack floor for stream");
    EXPECT_EQ (errorOf (R"({"delivered":{"consumer_seq":18446744073709551615,"stream_seq":1}})"),
    "the sequence numbers are too high");
    const auto errorWith = [] (const std::string& fields) {
        return errorOf (
        ("{\"delivered\":{\"consumer_seq\":3,\"stream_seq\":3},"
         "\"ack_floor\":{\"consumer_seq\":1,\"stream_seq\":1}," +
        fields + "}")
        .c_str ());
    };
    EXPECT_EQ (errorWith (R"("pending":{"1":{"Sequence":1}})"),
    "bad pending entry, sequence [1] out of range");
    EXPECT_EQ (errorWith (R"("pending":{"4":{"Sequence":1}})"),
    "bad pending entry, sequence [4] out of range");
    EXPECT_EQ (errorWith (R"("pending":{"2":{"Sequence":4}})"),
    "bad pending entry, delivery [4] out of range");
    EXPECT_EQ (errorWith (R"("pending":{"2":{"Sequence":2}},"redelivered":{"2":0})"), "");
    // Those can not have been sent, and would never go away.
    const auto state = readConsumerState (json::parse (R"({"delivered":{"consumer_seq":3,"stream_seq":3},
        "redelivered":{"0":1,"3":1,"4":1}})"),
    1000);
    EXPECT_EQ (state.repetitions, (std::map<uint64_t, uint64_t>{ { 3, 1 } }));
    for (const char* fields : { R"("pending":[])", R"("pending":{"x":{}})",
         R"("redelivered":{"2":"x"})", R"("redelivered":{"2":-1})" }) {
        EXPECT_TRUE (errorWith (fields).starts_with ("invalid JSON: ")) << fields;
    }
}
