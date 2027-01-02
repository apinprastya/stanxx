#pragma once

#include "consumer.h"
#include "consumer_log.h"
#include "subject.h"
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace stanxx {

class Stream;

// The consumers of one stream. Belongs to the thread of the stream, and takes
// care that all of them get their turn. Whatever changes something here can
// make work for run (), settle () and an earlier nextWake ().
class Consumers : private MessageStore::Observer {
    public:
    // Both must outlive this. Goes on with those that Stream::takeConsumers ()
    // returns.
    Consumers (Stream& stream, ConsumerOutput& output, Timestamp now);
    ~Consumers () override;

    // The settings must be valid, and the name not used yet. These throw
    // JetStreamError when that can not be written, and then nothing has changed.
    Consumer& add (const std::string& name, ConsumerConfig config, Timestamp now);
    void configure (const std::string& name, ConsumerConfig config, Timestamp now);
    // Tells clients that wait. Returns whether there was one.
    bool remove (std::string_view name);
    // The same for those from wake (). Never throws.
    void removeInactive (const std::vector<std::string>& names);
    // Without changing any files.
    void removeAll ();
    // Null when there is none.
    const Consumer* find (std::string_view name) const;
    nlohmann::json info (std::string_view name, bool serverMetadata, Timestamp now);
    // In order, without those that clients must not see.
    std::vector<std::string> names () const {
        return names (false);
    }
    // Those of other servers, and of streams that read this one.
    std::vector<std::string> directNames () const {
        return names (true);
    }
    // The settings of those that the limits of the stream are about.
    std::vector<const ConsumerConfig*> limited () const;
    size_t size () const {
        return _all.size ();
    }
    // Whether messages to this subject reach anybody.
    bool hasReader (std::string_view subject) const;
    // Those that were added, changed or removed since the last call. Can have
    // the same name twice.
    std::vector<std::string> takeChanges () {
        return std::exchange (_changes, {});
    }
    // As they are now, also those that are not in files, but no direct ones.
    std::vector<SavedConsumer> save () const;
    // The stream has other settings now.
    void updateRetention ();

    // These do nothing when there is no such consumer.
    void pull (std::string_view name, std::string_view reply, std::string_view request, Timestamp now);
    void acknowledge (std::string_view name,
    std::string_view subject,
    std::string_view reply,
    std::string_view content,
    Timestamp now);

    // See Consumer. There must be one with this name for these two. The first
    // one returns where it goes on, and changes nothing when it throws
    // JetStreamError.
    uint64_t reset (std::string_view name, uint64_t sequence);
    void unpin (std::string_view name, std::string_view group);

    // See Consumer.
    void checkListener (std::string_view name, Timestamp now);
    void answerFlowControl (std::string_view name,
    std::string_view subject,
    std::string_view headers,
    Timestamp now);

    // Does what depends on the time. Returns those that nobody uses any more.
    std::vector<std::string> wake (Timestamp now);
    Timestamp nextWake () const {
        const Timestamp next = _wakes.empty () ? INT64_MAX : _wakes.begin ()->first;
        return hasUnsaved () ? std::min (next, _nextTry) : next;
    }
    // Sends some messages, which must be flushed. Returns whether there is more
    // to do right now.
    bool run (Timestamp now);
    // Writes what has changed. Only then answers confirmations, and removes
    // messages from the stream that nobody needs any more. So it has to come
    // after everything else here, and before others look at the stream. Returns
    // whether there is more to do right now.
    bool settle (Timestamp now);

    private:
    static constexpr size_t MAX_REMOVED = 4096;

    std::vector<std::string> names (bool direct) const;

    struct Entry {
        Consumer consumer;
        // Its number in files, or 0 when it is not there.
        uint64_t id{};
        // How much of _stored it knows. Only without a filter.
        uint64_t seen{};
        // The same for removed messages. With a filter, the first one only
        // prevents counting a message twice.
        uint64_t counted{};
        uint64_t seenRemoved{};
        // Its place in _wakes.
        Timestamp wakeAt = INT64_MAX;
        bool isReady{};
        // Whether it is in _unsettled.
        bool isUnsettled{};
    };

    Stream& _stream;
    ConsumerOutput& _output;
    std::map<std::string, std::unique_ptr<Entry>, std::less<>> _all;
    // Those with a filter. One can be there several times.
    SubjectTree<Entry*> _filtered;
    std::vector<Entry*> _unfiltered;
    // New messages so far. Those without a filter learn about them only when
    // they need to, because there can be many of them.
    uint64_t _stored{};
    uint64_t _announced{};
    uint64_t _lastSequence{};
    // Those that are gone since the last run, and how many there were before.
    std::vector<uint64_t> _removed;
    uint64_t _removedBefore{};
    bool _isRemovedSorted = true;
    size_t _filterCount{};
    // Those that may have something to send.
    std::deque<Entry*> _ready;
    std::set<std::pair<Timestamp, Entry*>> _wakes;
    std::vector<std::string> _changes;

    // For files.
    uint64_t _lastId{};
    std::vector<Entry*> _unsettled;
    // Who gets an answer once that is written.
    std::vector<std::string> _answers;
    ConsumerLog::Records _records;
    // The file is not usable any more, so that a new one must start.
    bool _needsStart{};
    // After an error.
    Timestamp _nextTry{};

    // For streams that only keep what somebody needs.
    bool _isReleasing{};
    // Messages that somebody does not need any more.
    std::vector<uint64_t> _released;
    // All messages from here on must be checked, or null.
    std::optional<uint64_t> _toCheck;
    // Leaves that to the next start.
    bool _isUnchecked{};
    // The one that needed the last message, which often needs the next one too.
    const Entry* _needing{};
    // Those that can have open messages which do not match their filter.
    std::set<Entry*> _withOthers;
    // Those messages that go now were counted already.
    bool _isRemoving{};

    Entry* entryOf (std::string_view name) const;
    void updateCount ();
    Entry& insert (Consumer consumer, uint64_t id);
    void erase (Entry& entry);
    void load (Timestamp now);
    void addFilter (Entry& entry);
    void removeFilter (Entry& entry);
    void makeReady (Entry& entry);
    // Tells it about new and removed messages.
    void update (Entry& entry);
    // Tells all about removed messages, and forgets these.
    void updateRemoved ();
    void updateWake (Entry& entry);
    void close (Entry& entry);
    // After everything that can change a consumer.
    void noteChange (Entry& entry);

    bool hasUnsaved () const {
        return _needsStart || !_unsettled.empty ();
    }
    bool isSaved (const ConsumerConfig& config) const;
    static SavedConsumer savedFrom (const Entry& entry);
    // All of them in a new file.
    bool startLog (bool sync);
    // Writes _records, or everything when that is necessary.
    bool write (bool sync);
    // The same for something that a client has asked for.
    void require (const ConsumerConfig& config, int code, const char* what);
    bool saveChanges (Timestamp now);
    void collectReleased (Entry& entry);
    // Whether a consumer had the message and does not need it any more. False
    // when that is not known.
    bool isDone (uint64_t sequence, std::string_view subject) const;
    bool isWanted (std::string_view subject) const;
    bool isNeeded (uint64_t sequence, std::string_view subject);
    // Returns whether there is more to do.
    bool removeReleased ();

    void stored (uint64_t sequence, std::string_view subject) override;
    void removed (uint64_t sequence, std::string_view subject) override;
    void purged (std::string_view filter) override;
    void takenBack () override;
};

} // namespace stanxx
