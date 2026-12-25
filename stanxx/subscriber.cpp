#include "subscriber.h"
#include <algorithm>

namespace stanxx {

bool SubscriberManager::subscribe (Client* client, const SubscribeArg& arg) {
    auto& subscriptions = _clients[client];
    std::string id (arg.id);
    if (subscriptions.contains (id)) {
        return true;
    }
    auto subscriber = std::make_shared<Subscriber> (
    Subscriber{ std::string (arg.subject), std::string (arg.queue), id, client });
    if (!_tree.insert (arg.subject, subscriber)) {
        return false;
    }
    subscriptions.emplace (std::move (id), std::move (subscriber));
    _cache.clear ();
    return true;
}

void SubscriberManager::unsubscribe (Client* client, const UnsubscribeArg& arg) {
    const auto subscriptions = _clients.find (client);
    if (subscriptions == _clients.end ()) {
        return;
    }
    const auto it = subscriptions->second.find (std::string (arg.id));
    if (it == subscriptions->second.end ()) {
        return;
    }
    const SubscriberPtr subscriber = it->second;
    if (subscriber->delivered >= arg.maxMessages) {
        remove (subscriber);
    } else {
        subscriber->maxMessages = arg.maxMessages;
    }
}

void SubscriberManager::removeClient (Client* client) {
    const auto it = _clients.find (client);
    if (it == _clients.end ()) {
        return;
    }
    for (const auto& [id, subscriber] : it->second) {
        _tree.remove (subscriber->subject, subscriber);
    }
    _clients.erase (it);
    _cache.clear ();
}

std::shared_ptr<const SubscriberMatch> SubscriberManager::match (std::string_view subject) {
    std::string key (subject);
    if (const auto it = _cache.find (key); it != _cache.end ()) {
        return it->second;
    }
    auto result = std::make_shared<SubscriberMatch> ();
    _tree.match (subject, [&result] (const SubscriberPtr& subscriber) {
        if (subscriber->queue.empty ()) {
            result->subscribers.push_back (subscriber);
            return;
        }
        auto& groups = result->queueGroups;
        auto group   = std::ranges::find (
        groups, subscriber->queue, &SubscriberMatch::QueueGroup::name);
        if (group == groups.end ()) {
            group = groups.insert (groups.end (), { subscriber->queue, {} });
        }
        group->members.push_back (subscriber);
    });
    if (_cache.size () >= MAX_CACHE_SIZE) {
        _cache.clear ();
    }
    _cache.emplace (std::move (key), result);
    return result;
}

void SubscriberManager::delivered (const SubscriberPtr& subscriber) {
    ++subscriber->delivered;
    if (subscriber->maxMessages > 0 && subscriber->delivered >= subscriber->maxMessages) {
        // Copied, because the argument may live in the client's table.
        remove (SubscriberPtr (subscriber));
    }
}

void SubscriberManager::remove (const SubscriberPtr& subscriber) {
    _tree.remove (subscriber->subject, subscriber);
    if (const auto it = _clients.find (subscriber->client); it != _clients.end ()) {
        it->second.erase (subscriber->id);
    }
    _cache.clear ();
}

} // namespace stanxx
