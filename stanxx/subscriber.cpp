#include "subscriber.h"
#include <mutex>

namespace stanxx {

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
        changed ();
    }
    // Never with two locks at once: accounts can import from each other. Nobody
    // else can remove the subscription yet, because it has no limit.
    for (const auto& copy : subscriber->copies) {
        SubscriberManager& source = copy->import->source;
        const std::unique_lock lock (source._mutex);
        source._tree.insert (copy->subject, copy);
        source.changed ();
    }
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
    {
        const std::unique_lock lock (_mutex);
        const auto it = _clients.find (&client);
        if (it == _clients.end ()) {
            return;
        }
        removed = std::move (it->second);
        _clients.erase (it);
        for (const auto& [id, subscriber] : removed) {
            _tree.remove (subscriber->subject, subscriber);
        }
        changed ();
    }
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
    {
        const std::unique_lock lock (_mutex);
        removed = remove (subscriber);
    }
    if (removed) {
        removeCopies (*subscriber);
    }
}

void SubscriberManager::removeCopies (const Subscriber& subscriber) {
    for (const auto& copy : subscriber.copies) {
        SubscriberManager& source = copy->import->source;
        const std::unique_lock lock (source._mutex);
        source.remove (copy);
    }
}

// Needs the lock. Returns false when it was removed before.
bool SubscriberManager::remove (const SubscriberPtr& subscriber) {
    if (!_tree.remove (subscriber->subject, subscriber)) {
        return false;
    }
    if (const auto it = _clients.find (subscriber->output.get ());
        it != _clients.end ()) {
        // A copy can have the id of another subscription of a client.
        const auto known = it->second.find (subscriber->id);
        if (known != it->second.end () && known->second == subscriber) {
            it->second.erase (known);
        }
    }
    changed ();
    return true;
}

void SubscriberManager::changed () {
    _generation.fetch_add (1, std::memory_order_release);
}

} // namespace stanxx
