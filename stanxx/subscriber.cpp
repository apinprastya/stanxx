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
    return true;
}

void SubscriberManager::unsubscribe (const Output& client, const UnsubscribeArg& arg) {
    const std::unique_lock lock (_mutex);
    const auto subscriptions = _clients.find (&client);
    if (subscriptions == _clients.end ()) {
        return;
    }
    const auto it = subscriptions->second.find (std::string (arg.id));
    if (it == subscriptions->second.end ()) {
        return;
    }
    const SubscriberPtr subscriber = it->second;
    // The limit goes first: from then on claim () does the counting.
    subscriber->maxMessages = arg.maxMessages;
    if (subscriber->delivered >= arg.maxMessages) {
        remove (subscriber);
    }
}

void SubscriberManager::removeClient (const Output& client) {
    const std::unique_lock lock (_mutex);
    const auto it = _clients.find (&client);
    if (it == _clients.end ()) {
        return;
    }
    for (const auto& [id, subscriber] : it->second) {
        _tree.remove (subscriber->subject, subscriber);
    }
    _clients.erase (it);
    changed ();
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
        if (permissions && !permissions->mayReceive (subject, subscriber->queue)) {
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
        const std::unique_lock lock (_mutex);
        remove (subscriber);
    }
    return count <= limit;
}

void SubscriberManager::addDelivered (const SubscriberPtr& subscriber, uint64_t count) {
    // unsubscribe () sets the limit before it reads the count, so one of the
    // two always notices.
    const uint64_t delivered = subscriber->delivered += count;
    const uint64_t limit     = subscriber->maxMessages;
    if (limit > 0 && delivered >= limit) {
        const std::unique_lock lock (_mutex);
        remove (subscriber);
    }
}

// Needs the lock. Does nothing when it was removed before.
void SubscriberManager::remove (const SubscriberPtr& subscriber) {
    if (!_tree.remove (subscriber->subject, subscriber)) {
        return;
    }
    if (const auto it = _clients.find (subscriber->output.get ());
        it != _clients.end ()) {
        it->second.erase (subscriber->id);
    }
    changed ();
}

void SubscriberManager::changed () {
    _generation.fetch_add (1, std::memory_order_release);
}

} // namespace stanxx
