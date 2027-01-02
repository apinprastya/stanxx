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
    // Only when it is from another account: what the client calls the subject.
    // On its own, to keep the usual routes small.
    std::unique_ptr<const std::string> localSubject{};
    // Messages not yet added to subscriber->delivered.
    uint64_t uncounted{};
};

class RouteCache;

// Another account that gets the message as a request.
struct ServiceRoute {
    const ServiceImport* import;
    // What the other account calls it.
    std::string subject;
    RouteCache* target;
};

struct Routes {
    std::vector<Route> subscribers;
    std::vector<std::vector<Route>> queueGroups;
    // Null when there are none. Shared, because following them can change the
    // cache.
    std::shared_ptr<const std::vector<ServiceRoute>> services;
    bool uncounted{};
    // The subject is one that may be published to.
    bool valid{};
};

struct Delivery {
    std::shared_ptr<Output> output;
    Buffer data;
    Counts counts;
};

class Shard;
class RouteCaches;

// Where the messages of one account go, as far as one shard has looked it up.
// The clients of that shard and account share it.
class RouteCache {
    public:
    RouteCache (Shard& shard, RouteCaches& all, Account& account);
    ~RouteCache ();

    Account& account () const {
        return _account;
    }
    // Of an account that requests or answers can go to.
    RouteCache& of (Account& account);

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
    RouteCaches& _all;
    Account& _account;
    SubscriberManager& _manager;
    ShardCounters& _counters;
    std::unordered_map<std::string, Routes, SubjectHash, std::equal_to<>> _cache;
    uint64_t _generation{};
    // The entry used last: publishers tend to repeat a subject.
    std::pair<const std::string, Routes>* _last{};
    // Of a subject that nobody uses again.
    Routes _once;
    std::vector<Routes*> _uncounted;
    // The shard will call reportCounts ().
    bool _reporting{};

    Routes find (std::string_view subject);
    void reportCounts ();
    void clear ();
};

// The caches of all accounts in a service group. They live and end together,
// because a message can go from one to the next.
class RouteCaches : public std::enable_shared_from_this<RouteCaches> {
    public:
    explicit RouteCaches (Shard& shard) : _shard (shard) {
    }
    RouteCache& of (Account& account) {
        return _caches.try_emplace (&account, _shard, *this, account).first->second;
    }

    private:
    Shard& _shard;
    // The references stay valid when others are added.
    std::unordered_map<const Account*, RouteCache> _caches;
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
    // The same for a message with `counted` bytes of content.
    char* writeMessage (const std::shared_ptr<Output>& output, size_t size, size_t counted);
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
        const size_t limit = output.internal ? output.internal->maxSize : _maxPending;
        return !output.closed && output.pending > limit / 4;
    }

    static void handOver (std::vector<Delivery>&& deliveries);

    private:
    char* writeTo (const std::shared_ptr<Output>& output, Output::Slot& slot, size_t size);

    friend class RouteCache;
    static constexpr size_t FLUSH_BYTES = 1024 * 1024;

    const size_t _index;
    Accounts& _accounts;
    const size_t _maxPending;
    Transfer _transfer;

    // By service group.
    std::unordered_map<const Account*, std::weak_ptr<RouteCaches>> _routes;
    // Those with messages that the subscribers do not know of yet.
    std::vector<std::shared_ptr<RouteCache>> _unreported;

    std::vector<std::shared_ptr<Output>> _written;
    std::vector<std::vector<Delivery>> _outgoing;
    size_t _unflushed{};
    std::shared_ptr<Output> _congested;
};

} // namespace stanxx
