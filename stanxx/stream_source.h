#pragma once

#include "source_config.h"
#include "stream.h"
#include "timestamp.h"
#include <cstdint>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace stanxx {

// What a StreamSource does outside of its stream.
class SourceOutput {
    public:
    virtual ~SourceOutput () = default;

    // Passes on messages to this subject, until disconnect ().
    virtual void listen (const std::string& subject) = 0;
    // Nothing that was on its way may come any more.
    virtual void disconnect () = 0;
    virtual void send (const std::string& subject,
    std::string_view headers,
    std::string_view data,
    const std::string& reply)  = 0;
    // To send a copy once the message is safe.
    virtual void stored (PublishResult result) = 0;
};

// Keeps a stream up to date with one other stream, by using a consumer there
// like any other client would. Everything must be on the thread of the stream.
class StreamSource {
    public:
    struct Message {
        std::string_view subject;
        std::string_view reply{};
        std::string_view headers{};
        std::string_view data{};
        // There was no room for it.
        bool isDropped{};
    };

    // For the mirror or one of the sources of the stream.
    StreamSource (Stream& stream,
    const std::string& account,
    const SourceConfig& config,
    SourceOutput& output,
    Timestamp now);

    // The name of its consumer, when that is not given.
    static std::string consumerName (const StreamConfig& stream,
    const std::string& account,
    const SourceConfig& source);

    const SourceConfig& config () const {
        return _config;
    }
    const std::string& consumerName () const {
        return _wantedName;
    }

    void receive (const Message& message, Timestamp now);
    // After the stream has written what came until now, or has lost it.
    void flushed (bool isDone, Timestamp now);
    // Does what is due. Returns when to call it again.
    Timestamp wake (Timestamp now);
    // With `remove`, also deletes the consumer, because nobody needs it again.
    void stop (bool remove);

    SourceStatus status (Timestamp now) const;
    // Whether the stream has nearly everything. Stays once it was so.
    bool isCaughtUp () const {
        return _isCaughtUp;
    }

    private:
    enum class State { Waiting, Requested, Connected };

    Stream& _stream;
    const SourceConfig _config;
    SourceOutput& _output;
    const bool _isMirror;
    const std::string _indexName;
    const std::string _account;
    const std::string _wantedName;
    std::vector<std::pair<std::string, std::optional<SubjectTransform>>> _transforms;

    State _state = State::Waiting;
    // The next time to do something without a message.
    Timestamp _wakeAt;
    Timestamp _requestedAt{};
    // How often in a row it did not get a consumer.
    int _fails{};
    std::string _inbox;
    std::string _deliverSubject;
    std::string _consumer;
    // The consumer sends this often, in nanoseconds.
    int64_t _heartbeat{};
    std::optional<Timestamp> _lastHeard;
    nlohmann::json _error;
    uint64_t _lag{};
    bool _isCaughtUp{};

    // The other stream is a new one, so that the saved position is wrong.
    bool _isRecreated{};
    std::string _identity;
    // What came last, as numbers of the other stream and of the consumer.
    uint64_t _known{};
    uint64_t _delivered{};
    // The same as `_known`, but also of messages that were there already.
    uint64_t _counted{};
    // Some message could not be stored.
    bool _hasFailed{};

    // Requests for flow control that have to wait until messages are safe.
    struct Answer {
        std::string subject;
        uint64_t delivered;
        uint64_t sequence;
    };
    std::vector<Answer> _answers;
    std::string _stalledOn;
    int _stalls{};

    void request (Timestamp now);
    nlohmann::json makeRequest () const;
    std::string apiSubject (std::string_view rest) const;
    void readStart (nlohmann::json& config) const;
    void connect (const Message& response, Timestamp now);
    // Starts again after what is stored.
    void retry (Timestamp now);
    void fail (nlohmann::json error, Timestamp now);
    void handleControl (const Message& message, Timestamp now);
    void clearStalled ();
    void store (const Message& message, uint64_t sequence, Timestamp time, Timestamp now);
};

} // namespace stanxx
