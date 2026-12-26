#pragma once

#include "account.h"
#include "output.h"
#include "subscriber.h"
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// A subscriber as seen by one shard.
struct Route {
    SubscriberPtr subscriber;
    // Messages not yet added to subscriber->delivered.
    uint64_t uncounted{};
};

struct Routes {
    std::vector<Route> subscribers;
    std::vector<std::vector<Route>> queueGroups;
    bool uncounted{};
    // The subject is one that may be published to.
    bool valid{};
};

struct Delivery {
    std::shared_ptr<Output> output;
    Buffer data;
};

class Shard;

// Where the messages of one account go, as far as one shard has looked it up.
// The clients of that shard and account share it.
class RouteCache : public std::enable_shared_from_this<RouteCache> {
    public:
    RouteCache (Shard& shard, SubscriberManager& manager)
    : _shard (shard), _manager (manager) {
    }

    // The result stays valid until the next call.
    Routes& route (std::string_view subject);
    size_t size () const {
        return _cache.size ();
    }

    // Counts a message for a route. Returns false when it must not be sent.
    bool countMessage (Routes& routes, Route& route);

    private:
    friend class Shard;
    static constexpr size_t MAX_SIZE = 4096;

    Shard& _shard;
    SubscriberManager& _manager;
    std::unordered_map<std::string, Routes, SubjectHash, std::equal_to<>> _cache;
    uint64_t _generation{};
    // The entry used last: publishers tend to repeat a subject.
    std::pair<const std::string, Routes>* _last{};
    std::vector<Routes*> _uncounted;
    // The shard will call reportCounts ().
    bool _reporting{};

    void reportCounts ();
    void clear ();
};

// What one thread needs to route messages. Every client belongs to one shard,
// and only the thread of that shard runs it. Messages are collected per
// receiving client while a read is processed, and flush () hands them over in
// one go, so the cost of crossing threads is paid per read and not per message.
class Shard {
    public:
    // Clients with more than maxPending unsent bytes are given up. From a
    // quarter of it they count as congested.
    //
    // Must make shard `target` call Shard::handOver () on its own thread, in
    // the order of the calls. Not used for the shard's own clients.
    using Transfer =
    std::function<void (size_t target, std::vector<Delivery>&& deliveries)>;

    Shard (size_t index, size_t count, Accounts& accounts, size_t maxPending, Transfer transfer);

    size_t index () const {
        return _index;
    }
    // How many shards there are.
    size_t count () const {
        return _outgoing.size ();
    }
    Accounts& accounts () {
        return _accounts;
    }

    // Lives as long as somebody uses it, so that accounts without clients need
    // no memory.
    std::shared_ptr<RouteCache> routes (Account& account);

    // Makes the counts of this shard visible in the subscribers.
    void reportCounts ();

    // Adds `size` bytes for a client, which the caller must fill in.
    char* write (const std::shared_ptr<Output>& output, size_t size);
    void write (const std::shared_ptr<Output>& output, std::string_view data);

    // Hands over everything written so far.
    void flush ();
    // Keeps a read, or a message with many receivers, from piling up too much.
    void flushIfLarge () {
        if (_unflushed > FLUSH_BYTES) {
            flush ();
        }
    }

    // A client that got messages since the last call and has too much unsent
    // data, or null. The publisher should give it time to catch up.
    std::shared_ptr<Output> takeCongested () {
        return std::exchange (_congested, nullptr);
    }
    bool isCongested (const Output& output) const {
        return !output.closed && output.pending > _maxPending / 4;
    }

    static void handOver (std::vector<Delivery>&& deliveries);

    private:
    friend class RouteCache;
    static constexpr size_t FLUSH_BYTES = 1024 * 1024;

    const size_t _index;
    Accounts& _accounts;
    const size_t _maxPending;
    Transfer _transfer;

    std::unordered_map<const Account*, std::weak_ptr<RouteCache>> _routes;
    // Those with messages that the subscribers do not know of yet.
    std::vector<std::shared_ptr<RouteCache>> _unreported;

    std::vector<std::shared_ptr<Output>> _written;
    std::vector<std::vector<Delivery>> _outgoing;
    size_t _unflushed{};
    std::shared_ptr<Output> _congested;
};

} // namespace stanxx
