#pragma once

#include "consumer.h"
#include "subject.h"
#include <deque>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace stanxx {

class Stream;

// The consumers of one stream. Belongs to the thread of the stream, and takes
// care that all of them get their turn. Whatever changes something here can
// make work for run () and an earlier nextWake ().
class Consumers : private MessageStore::Observer {
    public:
    // Both must outlive this.
    Consumers (Stream& stream, ConsumerOutput& output);
    ~Consumers () override;

    // The settings must be valid, and the name not used yet.
    Consumer& add (const std::string& name, ConsumerConfig config, Timestamp now);
    void configure (const std::string& name, ConsumerConfig config, Timestamp now);
    // Tells clients that wait. Returns whether there was one.
    bool remove (std::string_view name);
    void removeAll ();
    // Null when there is none.
    const Consumer* find (std::string_view name) const;
    nlohmann::json info (std::string_view name, bool serverMetadata, Timestamp now);
    // In order.
    std::vector<std::string> names () const;
    size_t size () const {
        return _all.size ();
    }
    // Those that were added or removed since the last call. Can have the same
    // name twice.
    std::vector<std::string> takeChanges () {
        return std::exchange (_changes, {});
    }

    // These do nothing when there is no such consumer.
    void pull (std::string_view name, std::string_view reply, std::string_view request, Timestamp now);
    void acknowledge (std::string_view name,
    std::string_view subject,
    std::string_view reply,
    std::string_view content,
    Timestamp now);

    // Does what depends on the time. Returns those that nobody uses any more.
    std::vector<std::string> wake (Timestamp now);
    Timestamp nextWake () const {
        return _wakes.empty () ? INT64_MAX : _wakes.begin ()->first;
    }
    // Sends some messages, which must be flushed. Returns whether there is more
    // to do right now.
    bool run (Timestamp now);

    private:
    static constexpr size_t MAX_REMOVED = 4096;

    struct Entry {
        Consumer consumer;
        // How much of _stored it knows. Only without a filter.
        uint64_t seen{};
        // The same for removed messages. With a filter, the first one only
        // prevents counting a message twice.
        uint64_t counted{};
        uint64_t seenRemoved{};
        // Its place in _wakes.
        Timestamp wakeAt = INT64_MAX;
        bool isReady{};
    };

    Stream& _stream;
    ConsumerOutput& _output;
    std::map<std::string, std::unique_ptr<Entry>, std::less<>> _all;
    // Those with a filter. One can be there several times.
    SubjectTree<Entry*> _filtered;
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

    Entry* entryOf (std::string_view name) const;
    void addFilter (Entry& entry);
    void removeFilter (Entry& entry);
    void makeReady (Entry& entry);
    // Tells it about new and removed messages.
    void update (Entry& entry);
    // Tells all about removed messages, and forgets these.
    void updateRemoved ();
    void updateWake (Entry& entry);
    void close (Entry& entry);

    void stored (uint64_t sequence, std::string_view subject) override;
    void removed (uint64_t sequence, std::string_view subject) override;
    void purged (std::string_view filter) override;
    void takenBack () override;
};

} // namespace stanxx
