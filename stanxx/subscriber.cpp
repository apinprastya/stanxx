#include "subscriber.h"
#include <mutex>

namespace stanxx {

namespace {

void callAll (const auto& watches) {
    for (const auto& watch : watches) {
        watch->changed ();
    }
}

} // namespace

bool SubscriberManager::subscribe (const std::shared_ptr<Output>& client,
const SubscribeArg& arg,
Access access) {
    auto subscriber     = std::make_shared<Subscriber> ();
    subscriber->subject = arg.subject;
    subscriber->queue   = arg.queue;
    subscriber->id      = arg.id;
    subscriber->output  = client;
    subscriber->access  = std::move (access);
    for (const auto& import : _imports) {
        const auto common = intersect (arg.subject, import.subjects.local);
        if (common && isSubscriptionSubject (arg.subject)) {
            auto copy     = std::make_shared<Subscriber> ();
            copy->subject = import.subjects.toRemote.apply (*common);
            copy->queue   = subscriber->queue;
            copy->id      = subscriber->id;
            copy->output  = client;
            copy->access  = subscriber->access;
            copy->import  = &import;
            subscriber->copies.push_back (std::move (copy));
        }
    }

    Watches watches;
    {
        const std::unique_lock lock (_mutex);
        auto& subscriptions = _clients[client.get ()];
        if (subscriptions.contains (subscriber->id)) {
            return true;
        }
        if (!_tree.insert (arg.subject, subscriber)) {
            return false;
        }
        subscriptions.emplace (subscriber->id, subscriber);
        _changes.added++;
        findWatches (*subscriber, watches);
        changed ();
    }
    // Never with two locks at once: accounts can import from each other. Nobody
    // else can remove the subscription yet, because it has no limit.
    for (const auto& copy : subscriber->copies) {
        SubscriberManager& source = copy->import->source;
        const std::unique_lock lock (source._mutex);
        source._tree.insert (copy->subject, copy);
        source._changes.added++;
        source.findWatches (*copy, watches);
        source.changed ();
    }
    callAll (watches);
    return true;
}

void SubscriberManager::unsubscribe (const Output& client, const UnsubscribeArg& arg) {
    SubscriberPtr subscriber;
    {
        const std::shared_lock lock (_mutex);
        const auto subscriptions = _clients.find (&client);
        if (subscriptions == _clients.end ()) {
            return;
        }
        const auto it = subscriptions->second.find (std::string (arg.id));
        if (it == subscriptions->second.end ()) {
            return;
        }
        subscriber = it->second;
    }
    // The limit goes first: from then on claim () does the counting.
    subscriber->maxMessages = arg.maxMessages;
    if (subscriber->delivered >= arg.maxMessages) {
        removeWithCopies (subscriber);
    }
}

void SubscriberManager::removeClient (const Output& client) {
    std::unordered_map<std::string, SubscriberPtr> removed;
    Watches watches;
    {
        const std::unique_lock lock (_mutex);
        const auto it = _clients.find (&client);
        if (it == _clients.end ()) {
            return;
        }
        removed = std::move (it->second);
        _clients.erase (it);
        _changes.removed += removed.size ();
        for (const auto& [id, subscriber] : removed) {
            _tree.remove (subscriber->subject, subscriber);
            findWatches (*subscriber, watches);
        }
        changed ();
    }
    callAll (watches);
    for (const auto& [id, subscriber] : removed) {
        removeCopies (*subscriber);
    }
}

size_t SubscriberManager::count (const Output& client) const {
    const std::shared_lock lock (_mutex);
    const auto it = _clients.find (&client);
    return it == _clients.end () ? 0 : it->second.size ();
}

SubscriberMatch SubscriberManager::match (std::string_view subject) const {
    SubscriberMatch result;
    const std::shared_lock lock (_mutex);
    _tree.match (subject, [&result, subject] (const SubscriberPtr& subscriber) {
        const auto& permissions = subscriber->access.permissions;
        if (permissions &&
        !permissions->mayReceive (subscriber->localSubject (subject), subscriber->queue)) {
            return;
        }
        if (subscriber->queue.empty ()) {
            result.subscribers.push_back (subscriber);
            return;
        }
        for (auto& group : result.queueGroups) {
            if (group.front ()->queue == subscriber->queue) {
                group.push_back (subscriber);
                return;
            }
        }
        result.queueGroups.push_back ({ subscriber });
    });
    return result;
}

bool SubscriberManager::claim (const SubscriberPtr& subscriber) {
    const uint64_t count = ++subscriber->delivered;
    const uint64_t limit = subscriber->maxMessages;
    if (count >= limit) {
        removeWithCopies (subscriber);
    }
    return count <= limit;
}

void SubscriberManager::addDelivered (const SubscriberPtr& subscriber, uint64_t count) {
    // unsubscribe () sets the limit before it reads the count, so one of the
    // two always notices.
    const uint64_t delivered = subscriber->delivered += count;
    const uint64_t limit     = subscriber->maxMessages;
    if (limit > 0 && delivered >= limit) {
        removeWithCopies (subscriber);
    }
}

void SubscriberManager::removeWithCopies (const SubscriberPtr& subscriber) {
    bool removed;
    Watches watches;
    {
        const std::unique_lock lock (_mutex);
        removed = remove (subscriber, watches);
    }
    callAll (watches);
    if (removed) {
        removeCopies (*subscriber);
    }
}

void SubscriberManager::removeCopies (const Subscriber& subscriber) {
    for (const auto& copy : subscriber.copies) {
        SubscriberManager& source = copy->import->source;
        Watches watches;
        {
            const std::unique_lock lock (source._mutex);
            source.remove (copy, watches);
        }
        callAll (watches);
    }
}

// Needs the lock. Returns false when it was removed before.
bool SubscriberManager::remove (const SubscriberPtr& subscriber, Watches& found) {
    if (!_tree.remove (subscriber->subject, subscriber)) {
        return false;
    }
    _changes.removed++;
    if (const auto it = _clients.find (subscriber->output.get ());
        it != _clients.end ()) {
        // A copy can have the id of another subscription of a client.
        const auto known = it->second.find (subscriber->id);
        if (known != it->second.end () && known->second == subscriber) {
            it->second.erase (known);
        }
    }
    findWatches (*subscriber, found);
    changed ();
    return true;
}

bool SubscriberManager::hasSubscription (std::string_view subject, std::string_view queue) const {
    bool result = false;
    const std::shared_lock lock (_mutex);
    _tree.match (subject, [&] (const SubscriberPtr& subscriber) {
        result = result || (subscriber->subject == subject && subscriber->queue == queue);
    });
    return result;
}

std::shared_ptr<void> SubscriberManager::watch (std::string subject,
std::string queue,
std::function<void ()> changed) {
    auto watch = std::make_shared<const Watch> (std::move (queue), std::move (changed));
    const std::unique_lock lock (_mutex);
    const auto place = _watches.emplace (std::move (subject), watch);
    // The place stays valid, whatever happens to others.
    return { nullptr, [this, place] (std::nullptr_t) {
                const std::unique_lock lock (_mutex);
                _watches.erase (place);
            } };
}

// Needs the lock.
void SubscriberManager::findWatches (const Subscriber& subscriber, Watches& found) const {
    if (_watches.empty ()) {
        return;
    }
    const auto [begin, end] = _watches.equal_range (subscriber.subject);
    for (auto it = begin; it != end; ++it) {
        if (it->second->queue == subscriber.queue) {
            found.push_back (it->second);
        }
    }
}

void SubscriberManager::changed () {
    _generation.fetch_add (1, std::memory_order_release);
}

} // namespace stanxx
