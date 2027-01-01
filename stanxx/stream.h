#pragma once

#include "consumer_log.h"
#include "jetstream_error.h"
#include "message_store.h"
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

    std::expected<PublishResult, JetStreamError> publish (std::string_view subject,
    std::string_view headers,
    std::string_view data,
    Timestamp now);

    // For streams in files, messages are only safe after flush (). So nobody
    // may hear about them before. All other changes do that on their own.
    bool needsFlush () const {
        return _files.has_value ();
    }
    // Whether confirmations have to wait until the disk has everything.
    bool syncsAlways () const {
        return _files && _files->syncAlways;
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
    // When the next message is too old, or INT64_MAX.
    Timestamp nextExpiry ();
    // Copies of the markers, to send after expire ().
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

    Stream (Saved saved,
    StorageUsage& account,
    StorageUsage& server,
    const std::optional<Files>& files);
    static Saved create (StreamConfig config, const std::optional<Files>& files);
    // The same as for replaceFile ().
    static bool save (const std::filesystem::path& directory, const Saved& saved);
    static Saved readSaved (const std::filesystem::path& directory);
    void loadIds (Timestamp now);

    void readTransforms ();
    std::unique_ptr<Republication>
    makeRepublication (const StoredMessage& message, uint64_t previous) const;
    void check (std::string_view subject, std::string_view headers, std::string_view data) const;
    void checkHeaders (std::string_view subject, std::string_view headers) const;
    // Which older messages a new one replaces.
    enum class Rollup { None, Subject, All };
    Rollup readRollup (std::string_view headers) const;
    void rollUp (Rollup rollup, std::string_view subject, uint64_t sequence);
    bool isUnwanted (std::string_view subject) const {
        return _config.retention == StreamConfig::Retention::Interest &&
        !(_isWanted && _isWanted (subject));
    }
    // For a message that was checked.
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
};

} // namespace stanxx
