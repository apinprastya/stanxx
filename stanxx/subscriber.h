#pragma once

#include "parser.h"
#include "subject.h"
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

class Client;

struct Subscriber {
    std::string subject;
    std::string queue;
    std::string id;
    Client* client{};
    uint64_t delivered{};
    // 0 means no limit.
    uint64_t maxMessages{};
};

using SubscriberPtr = std::shared_ptr<Subscriber>;

struct SubscriberMatch {
    struct QueueGroup {
        std::string name;
        std::vector<SubscriberPtr> members;
    };

    // Each of these gets the message.
    std::vector<SubscriberPtr> subscribers;
    // One member of each group gets the message.
    std::vector<QueueGroup> queueGroups;

    bool empty () const {
        return subscribers.empty () && queueGroups.empty ();
    }
};

// Not thread safe.
class SubscriberManager {
    public:
    // Returns false when the subject is not valid. An id the client already
    // uses is left as it is, like nats-server does.
    bool subscribe (Client* client, const SubscribeArg& arg);
    void unsubscribe (Client* client, const UnsubscribeArg& arg);
    void removeClient (Client* client);

    // The result stays valid when subscriptions change afterwards.
    std::shared_ptr<const SubscriberMatch> match (std::string_view subject);

    // Counts a delivery, and removes the subscription once it hits its limit.
    void delivered (const SubscriberPtr& subscriber);

    private:
    static constexpr size_t MAX_CACHE_SIZE = 1000;

    SubjectTree<SubscriberPtr> _tree;
    std::unordered_map<Client*, std::unordered_map<std::string, SubscriberPtr>> _clients;
    // Results per published subject. Any subscription change clears it, because
    // a wildcard can affect any number of entries.
    std::unordered_map<std::string, std::shared_ptr<const SubscriberMatch>> _cache;

    void remove (const SubscriberPtr& subscriber);
};

} // namespace stanxx
