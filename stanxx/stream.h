#pragma once

#include "consumer_log.h"
#include "counter.h"
#include "fast_batches.h"
#include "jetstream_error.h"
#include "message_store.h"
#include "open_batches.h"
#include "pending_schedules.h"
#include "schedule.h"
#include "stream_config.h"
#include "timestamp.h"
#include <atomic>
#include <cstdint>
#include <deque>
#include <expected>
#include <filesystem>
#include <functional>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace stanxx {

// How much memory or disk space streams use, for an account or the whole
// server. Can be used from any thread.
struct StorageUsage {
    std::atomic<int64_t> used{};
    std::optional<int64_t> max{};

    bool isExceededBy (int64_t more) const {
        return max && used + more > *max;
    }
};

// A copy of a new message, for others than the stream.
struct Republication {
    std::string subject;
    // The headers and the data.
    std::string content;
    size_t headerSize;
};

struct PublishResult {
    uint64_t sequence;
    // The message is there since an earlier try.
    bool isDuplicate{};
    // To send once the message is safe. Usually null.
    std::unique_ptr<Republication> republication{};
    // Waits for the rest of its batch, so it has no number yet.
    bool isStaged{};
    // Was a part of a fast batch, so takeAnswers () has what there is to say.
    bool isAnswered{};
    // More fields of the answer, as JSON with a comma in front. Usually null.
    std::unique_ptr<std::string> details{};
};

struct PurgeRequest {
    std::string filter{};
    uint64_t sequence{};
    uint64_t keep{};
};

// Which message a client wants to have.
struct GetRequest {
    uint64_t sequence{};
    std::string lastFor{};
    std::string nextFor{};
    std::optional<Timestamp> since{};
};

// How far a stream has read one of its sources.
struct SourcePosition {
    uint64_t sequence{};
    // Of the other stream, or empty when it is not known.
    std::string identity{};

    bool operator== (const SourcePosition&) const = default;
};

// The messages of a stream, and the rules for adding and removing them. Knows
// nothing about clients. Belongs to one thread.
class Stream {
    public:
    // Where a stream in files is, and how it writes them.
    struct Files {
        std::filesystem::path directory;
        bool syncAlways{};
        Background background;
    };

    // A new stream. The settings must be valid. Both usages must outlive it.
    // With `files`, creates the directory, and throws std::system_error when
    // that fails or it exists.
    Stream (StreamConfig config,
    StorageUsage& account,
    StorageUsage& server,
    const std::optional<Files>& files = {});
    // Whether creating it was interrupted. Nobody knows about such a stream.
    static bool isUnfinished (const std::filesystem::path& directory);
    // One that is in files already. Throws std::exception.
    static std::unique_ptr<Stream>
    load (StorageUsage& account, StorageUsage& server, const Files& files, Timestamp now);
    ~Stream ();
    Stream (const Stream&)            = delete;
    Stream& operator= (const Stream&) = delete;

    const StreamConfig& config () const {
        return _config;
    }

    // The reply subject says whether the message is a part of a fast batch.
    std::expected<PublishResult, JetStreamError> publish (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp now,
    std::string_view reply = {});
    // For the publishers of fast batches. To send after flush ().
    std::vector<FastBatches::Answer> takeAnswers () {
        return _fastBatches->takeAnswers ();
    }

    // Whether publish () with these headers can store a batch. In files, that
    // needs a flush () right before and after it, so that nothing else gets lost
    // together with the batch. It also needs a new prepare () for what follows.
    bool endsBatch (std::string_view headers) const;
    // Otherwise it has its own limits.
    void setBatches (std::shared_ptr<SharedBatches> shared, size_t maxPayload);
    // Those that ended without being stored.
    std::vector<OpenBatches::Abandoned> takeAbandoned () {
        return _batches->takeAbandoned ();
    }

    // For messages that other streams have accepted already, so that fewer
    // rules apply. A mirror keeps their numbers and times, and
    // ignores those that it is already past.
    std::expected<PublishResult, JetStreamError>
    mirror (const StoredMessage& message, Timestamp now);
    // The origin has no messages up to this one.
    void skipMirrored (uint64_t last);
    // Remembers the position together with the message.
    std::expected<PublishResult, JetStreamError> source (std::string_view indexName,
    SourcePosition position,
    std::string_view originalSubject,
    std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp now);
    SourcePosition sourcePosition (std::string_view indexName) const;
    void setSourcePosition (std::string_view indexName, SourcePosition position);

    // Others can find out with this whether they still have the same stream.
    std::string identity () const;

    // For streams in files, messages are only safe after flush (). So nobody
    // may hear about them before. All other changes do that on their own.
    bool needsFlush () const {
        return _files.has_value ();
    }
    // Whether confirmations have to wait until the disk has everything.
    bool syncsAlways () const {
        return _files && _files->syncAlways && !_config.isAsync;
    }
    // Before publishing messages of about this size. When there is no space for
    // them, all are refused until the next call.
    void prepare (uint64_t size);
    // When that fails, returns the first message that is lost with all after
    // it, and why.
    struct Failure {
        uint64_t sequence;
        JetStreamError error;
    };
    std::optional<Failure> flush ();
    // The same, but throws JetStreamError with this code.
    void requireFlush (int code);
    // Starts to make everything safe against power failures.
    void startSync ();
    // For files. Returns something that makes all messages and removals until
    // now safe, on any thread. False when that does not work.
    std::function<bool ()> syncLater ();

    // No longer counts for the usages.
    void releaseUsage ();

    // Moves the files to another place, and does not use them any more. Then
    // the directory can be deleted. Throws std::system_error.
    void moveFiles (const std::filesystem::path& target);

    // These throw JetStreamError.
    void configure (StreamConfig config, Timestamp now);
    uint64_t purge (const PurgeRequest& request);
    // With `wipe`, also destroys the content in files at once.
    void remove (uint64_t sequence, bool wipe = false);
    StoredMessage get (const GetRequest& request) const;

    // Removes messages that no consumer needs any more, whatever the settings
    // say. When that can not be written, the next flush () does it.
    void release (std::span<const uint64_t> sequences);
    void releaseAll ();
    // Who needs new messages, for the retention "interest". Null for nobody.
    void setInterest (std::function<bool (std::string_view subject)> isWanted) {
        _isWanted = std::move (isWanted);
    }
    // For the consumers, or null when the stream is not in files.
    ConsumerLog* consumerLog () {
        return _consumerLog ? &*_consumerLog : nullptr;
    }
    // The consumers that were there before, or that come from a backup. Only
    // the first call returns them.
    ConsumerLog::Content takeConsumers () {
        return std::exchange (_consumers, {});
    }
    void setConsumers (ConsumerLog::Content consumers) {
        _consumers = std::move (consumers);
    }

    const MessageStore& messages () const {
        return _store;
    }
    void setObserver (MessageStore::Observer* observer) {
        _store.setObserver (observer);
    }

    // Only for info ().
    size_t consumerCount{};
    // Can be null.
    std::function<SourceStatus (const SourceConfig&)> sourceStatus;

    // For a new stream that gets the messages of a backup. Those have to fit to
    // the usages, but not to the limits: old ones are removed, and none is
    // refused. Must end with finishRestore (). These throw JetStreamError.
    void startRestore (uint64_t firstSequence);
    void restore (const StoredMessage& message);
    void finishRestore (uint64_t lastSequence, std::optional<Timestamp> lastTime, Timestamp now);
    // After startSync (). Waits until everything is safe.
    void finishSync ();
    // Moves the files to where a new stream would be. Throws std::system_error.
    void placeFiles (const std::filesystem::path& target);

    // Removes what is too old by now, and leaves markers for it if the settings
    // say so. Returns when to call it again.
    std::optional<Timestamp> expire (Timestamp now);
    // Stores what the schedules say, at most about a megabyte at once. Call
    // flush () afterwards, like for other messages.
    void runSchedules (Timestamp now);
    // When the next message is too old or due, or INT64_MAX.
    Timestamp nextExpiry ();
    // Copies of the markers, to send after expire (), of messages from
    // schedules, and of the messages of a batch, to send after flush ().
    std::vector<std::unique_ptr<Republication>> takeRepublications () {
        return std::exchange (_republications, {});
    }

    // With `deletedDetails`, lists the gaps. With a subject filter, counts the
    // messages of up to MAX_SUBJECTS subjects from `offset` on.
    struct InfoRequest {
        bool deletedDetails{};
        std::string subjectsFilter{};
        uint64_t offset{};
    };
    static constexpr uint64_t MAX_SUBJECTS = 100'000;
    // As clients see it.
    nlohmann::json info (bool serverMetadata, Timestamp now) const;
    nlohmann::json info (const InfoRequest& request, Timestamp now) const;

    private:
    struct MessageId {
        std::string id;
        Timestamp time;
    };
    struct KnownId {
        uint64_t sequence;
        Timestamp time;
    };

    // What a file says about the stream, next to its messages.
    struct Saved {
        StreamConfig config;
        Timestamp created;
        // For the checksums.
        uint64_t seed;
    };

    StreamConfig _config;
    std::optional<Files> _files;
    Timestamp _created;
    uint64_t _seed;
    MessageStore _store;
    std::optional<ConsumerLog> _consumerLog;
    ConsumerLog::Content _consumers;
    std::function<bool (std::string_view)> _isWanted;
    std::optional<SubjectTransform> _transform;
    std::optional<SubjectTransform> _republish;
    std::vector<std::unique_ptr<Republication>> _republications;
    std::unique_ptr<OpenBatches> _batches =
    std::make_unique<OpenBatches> (std::make_shared<SharedBatches> ());
    std::unique_ptr<FastBatches> _fastBatches;
    size_t _maxPayload = SIZE_MAX;
    PendingSchedules _schedules;
    // Not before this time, because files could not be written.
    Timestamp _scheduleAt{};
    // Not before this time, because there was no space for markers.
    Timestamp _expireAt{};
    // How much more can be restored before the next flush.
    uint64_t _room{};
    StorageUsage& _accountUsage;
    StorageUsage& _serverUsage;
    // Why there is no space, or empty.
    std::string _refusal;
    // What both usages know of.
    int64_t _reported{};

    std::unordered_map<std::string, KnownId, SubjectHash, std::equal_to<>> _ids;
    // The oldest one first.
    std::deque<MessageId> _idTimes;
    // Of the last message, which can be empty.
    std::string _lastId;
    // The one before everything that is not flushed yet.
    std::string _flushedId;

    // By their index names. Also of sources that it does not have any more.
    struct Position {
        SourcePosition current;
        SourcePosition flushed;
        bool isChanged{};
    };
    std::unordered_map<std::string, Position, SubjectHash, std::equal_to<>> _positions;
    std::vector<decltype (_positions)::value_type*> _changedPositions;

    Stream (Saved saved,
    StorageUsage& account,
    StorageUsage& server,
    const std::optional<Files>& files);
    static Saved create (StreamConfig config, const std::optional<Files>& files);
    // The same as for replaceFile ().
    static bool save (const std::filesystem::path& directory, const Saved& saved);
    static Saved readSaved (const std::filesystem::path& directory);
    void loadIds (Timestamp now);
    // `known` are all positions, except for those of messages after `until`.
    void loadPositions (const Notes& known, uint64_t until);

    void readTransforms ();
    std::unique_ptr<Republication>
    makeRepublication (const StoredMessage& message, uint64_t previous) const;
    // `known` are the notes that files have.
    void loadSchedules (const std::vector<uint64_t>& sequences, const Notes& known);
    // For a message that is new, or that was there before the stream could do this.
    void track (std::string_view subject,
    std::string_view headers,
    uint64_t sequence,
    Timestamp time,
    Timestamp now);
    // Returns the size of the message. `others` is that of those before it.
    uint64_t runSchedule (const PendingSchedules::Entries::value_type& due,
    Timestamp now,
    uint64_t others);
    enum class Origin { Client, Mirror, Source, Schedule };
    // Without a sequence number, it gets the next one.
    std::expected<PublishResult, JetStreamError> insert (Origin origin,
    std::optional<uint64_t> sequence,
    std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp time,
    Timestamp now);
    // Which older messages a new one replaces.
    enum class Rollup { None, Subject, All };
    // One on its way into the stream.
    struct NewMessage {
        std::string_view subject;
        std::string_view headers;
        std::string_view data;
        std::string_view id{};
        Rollup rollup{};
        MessageStore::Options options{};
        // For PublishResult.
        std::unique_ptr<std::string> details{};
        // What the views show when something had to change. Usually null,
        // because it takes time for every message.
        struct Changed {
            std::string subject{};
            std::string headers{};
            std::string data{};
        };
        std::unique_ptr<Changed> changed{};

        NewMessage (std::string_view subject, std::string_view headers, std::string_view data)
        : subject (subject), headers (headers), data (data) {
        }
        NewMessage (const NewMessage&)            = delete;
        NewMessage& operator= (const NewMessage&) = delete;

        Changed& change () {
            if (!changed) {
                changed = std::make_unique<Changed> ();
            }
            return *changed;
        }
        void setSubject (std::string value) {
            subject = change ().subject = std::move (value);
        }
        void setHeaders (std::string value) {
            headers = change ().headers = std::move (value);
        }
        void setData (std::string value) {
            data = change ().data = std::move (value);
        }
    };
    // What the first messages of a batch will change, for the checks of the others.
    struct BatchChanges {
        // Otherwise it is only one message of a fast batch.
        bool isAtomic = true;
        // The message with the same id, if that is the problem.
        uint64_t duplicate{};
        uint64_t count{};
        // Only of those that somebody wants.
        uint64_t messages{};
        uint64_t bytes{};
        struct OfSubject {
            // Can be 0.
            uint64_t messages{};
            // The last one.
            bool isSchedule{};
        };
        std::unordered_map<std::string, OfSubject, SubjectHash, std::equal_to<>> subjects{};
        std::unordered_set<std::string, SubjectHash, std::equal_to<>> ids{};
        std::unordered_map<std::string, Counter, SubjectHash, std::equal_to<>> counters{};
    };

    // These throw JetStreamError.
    void requireNotSealed () const;
    void checkSize (const NewMessage& message) const;
    void check (Origin origin, NewMessage& message) const;
    void checkHeaders (NewMessage& message) const;
    void checkIncrement (const NewMessage& message) const;
    void checkName (std::string_view headers) const;
    // Returns whether it has one. Then it will replace others of its subject.
    bool checkSchedule (NewMessage& message, const BatchChanges& before) const;
    void checkScheduler (const NewMessage& message, const BatchChanges& before) const;
    // When the message says so.
    void endSchedule (const NewMessage& message, uint64_t sequence);
    bool hasSubject (std::string_view subject) const;
    Rollup readRollup (Origin origin, std::string_view headers) const;
    void rename (NewMessage& message) const;
    // In a stream with counters: makes the content of the message. Without
    // `last`, asks the stream for it.
    void count (NewMessage& message, std::optional<Counter>& last) const;
    void raiseTimeToLive (NewMessage& message) const;
    PublishResult publishInBatch (std::string_view id, const NewMessage& message, Timestamp now);
    PublishResult commit (std::string_view id,
    const std::vector<OpenBatches::Message>& messages,
    Timestamp now);
    void checkInBatch (NewMessage& message, BatchChanges& before) const;
    // The reply subject can be another one, see originalReply ().
    PublishResult publishFast (std::string_view batchReply,
    std::string_view reply,
    const NewMessage& message,
    Timestamp now);
    // Says when the message was there already.
    std::expected<PublishResult, JetStreamError>
    placeFast (const NewMessage& message, Timestamp now, uint64_t& duplicate);
    JetStreamError wrongId () const;
    Timestamp nextSchedule () const;
    void rollUp (Rollup rollup, std::string_view subject, uint64_t sequence);
    bool isUnwanted (std::string_view subject) const {
        return _config.retention == StreamConfig::Retention::Interest &&
        !(_isWanted && _isWanted (subject));
    }
    // For a message that was checked.
    std::expected<PublishResult, JetStreamError>
    place (NewMessage& message, Timestamp time, Timestamp now);
    std::expected<PublishResult, MessageStore::Error> add (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp now,
    Rollup rollup,
    const MessageStore::Options& options);
    // Uses a number for a message that nobody wants.
    uint64_t skip (std::string_view subject, Timestamp now, Rollup rollup);
    // False when there is no space.
    bool removeExpired (Timestamp now);
    // Returns how much a marker in its place needs, or 0.
    uint64_t replaceByMarker (uint64_t sequence, Timestamp now);
    void forgetIds (Timestamp now);
    // For the last message, which can be without an id.
    void remember (std::string_view id, uint64_t sequence, Timestamp now);
    void reportUsage ();
    void describeSources (nlohmann::json& info) const;
    void noteSchedules ();
};

} // namespace stanxx
