#include "parser.h"
#include "subscriber.h"
#include <benchmark/benchmark.h>
#include <string>

namespace {

class NullHandler : public stanxx::ParserHandler {
    public:
    size_t messages{};

    void processError (std::string_view) override {
    }
    void processConnect (std::span<const char>) override {
    }
    void processPing () override {
    }
    void processPong () override {
    }
    void processSubscribe (const stanxx::SubscribeArg&) override {
    }
    void processUnsubscribe (const stanxx::UnsubscribeArg&) override {
    }
    void processPublish (const stanxx::PublishArg&, std::span<const char>) override {
        messages++;
    }
};

// Feeds published messages to the parser in 64 KB reads.
void BM_ParsePublish (benchmark::State& state) {
    const size_t payload = state.range (0);
    std::string message  = "PUB hello.world " + std::to_string (payload) +
    "\r\n" + std::string (payload, 'x') + "\r\n";
    std::string input;
    while (input.size () < 4 * 1024 * 1024) {
        input += message;
    }
    NullHandler handler;
    stanxx::MessageParser parser (&handler);
    for (auto _ : state) {
        for (size_t i = 0; i < input.size (); i += 65536) {
            parser.parseMessage (std::span (input).subspan (
            i, std::min<size_t> (65536, input.size () - i)));
        }
    }
    state.SetItemsProcessed (handler.messages);
    state.SetBytesProcessed (state.iterations () * input.size ());
}

void BM_MatchSubject (benchmark::State& state) {
    stanxx::SubjectTree<int> tree;
    for (int i = 0; i < 10000; i++) {
        tree.insert ("orders." + std::to_string (i) + ".*", i);
    }
    tree.insert ("orders.>", -1);
    for (auto _ : state) {
        tree.match ("orders.5000.created",
        [] (int item) { benchmark::DoNotOptimize (item); });
    }
}

} // namespace

BENCHMARK (BM_ParsePublish)->Arg (16)->Arg (256)->Arg (4096)->Arg (262144);
BENCHMARK (BM_MatchSubject);

BENCHMARK_MAIN ();
