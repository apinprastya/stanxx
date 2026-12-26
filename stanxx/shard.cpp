#include "shard.h"

namespace stanxx {

Shard::Shard (size_t index, size_t count, SubscriberManager& manager, size_t maxPending, Transfer transfer)
: _index (index), _manager (manager), _maxPending (maxPending),
  _transfer (std::move (transfer)), _outgoing (count) {
}

Routes& Shard::route (std::string_view subject) {
    // Read before the lookup: when a change slips in between, the entry only
    // looks older than it is.
    const uint64_t generation = _manager.generation ();
    if (generation != _generation) {
        clearCache ();
        _generation = generation;
    }
    if (_last && _last->first == subject) {
        return _last->second;
    }
    auto it = _cache.find (subject);
    if (it == _cache.end ()) {
        if (_cache.size () >= MAX_CACHE_SIZE) {
            clearCache ();
        }
        auto match = _manager.match (subject);
        Routes routes;
        routes.valid = isPublishSubject (subject);
        for (auto& subscriber : match.subscribers) {
            routes.subscribers.push_back ({ std::move (subscriber) });
        }
        for (auto& members : match.queueGroups) {
            auto& group = routes.queueGroups.emplace_back ();
            for (auto& subscriber : members) {
                group.push_back ({ std::move (subscriber) });
            }
        }
        it = _cache.emplace (subject, std::move (routes)).first;
    }
    _last = &*it;
    return it->second;
}

bool Shard::countMessage (Routes& routes, Route& route) {
    Subscriber& subscriber = *route.subscriber;
    if (subscriber.maxMessages.load (std::memory_order_relaxed) == 0) {
        route.uncounted++;
        if (!routes.uncounted) {
            routes.uncounted = true;
            _uncounted.push_back (&routes);
        }
        return true;
    }
    subscriber.delivered += std::exchange (route.uncounted, 0);
    return _manager.claim (route.subscriber);
}

void Shard::reportCounts () {
    const auto report = [this] (std::vector<Route>& routes) {
        for (auto& route : routes) {
            if (route.uncounted > 0) {
                _manager.addDelivered (
                route.subscriber, std::exchange (route.uncounted, 0));
            }
        }
    };
    for (Routes* routes : _uncounted) {
        report (routes->subscribers);
        std::ranges::for_each (routes->queueGroups, report);
        routes->uncounted = false;
    }
    _uncounted.clear ();
}

void Shard::clearCache () {
    reportCounts ();
    _last = nullptr;
    _cache.clear ();
}

char* Shard::write (const std::shared_ptr<Output>& output, size_t size) {
    Buffer& buffer = output->slots[_index].buffer;
    if (buffer.empty ()) {
        _written.push_back (output);
    }
    _unflushed += size;
    return buffer.extend (size);
}

void Shard::write (const std::shared_ptr<Output>& output, std::string_view data) {
    std::ranges::copy (data, write (output, data.size ()));
}

void Shard::flush () {
    reportCounts ();
    _unflushed = 0;
    for (auto& output : _written) {
        Buffer data = std::move (output->slots[_index].buffer);
        if (output->closed) {
            continue;
        }
        if ((output->pending += data.size ()) > _maxPending) {
            // Stops all shards from sending more. This last part still goes
            // out, and makes the owner close the connection.
            output->closed = true;
        }
        if (isCongested (*output)) {
            _congested = output;
        }
        const size_t target = output->shard;
        _outgoing[target].push_back ({ std::move (output), std::move (data) });
    }
    _written.clear ();
    // Its own clients come last: when a publisher gets its PONG, the messages
    // before it must be on their way to all others.
    for (size_t i = 1; i <= _outgoing.size (); i++) {
        const size_t target = (_index + i) % _outgoing.size ();
        if (_outgoing[target].empty ()) {
            continue;
        }
        auto deliveries = std::exchange (_outgoing[target], {});
        if (target == _index) {
            handOver (std::move (deliveries));
        } else {
            _transfer (target, std::move (deliveries));
        }
    }
}

void Shard::handOver (std::vector<Delivery>&& deliveries) {
    for (auto& [output, data] : deliveries) {
        if (output->sink) {
            output->sink->queue (std::move (data));
        }
    }
}

} // namespace stanxx
