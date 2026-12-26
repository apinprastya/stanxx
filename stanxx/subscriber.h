#pragma once

#include "output.h"
#include "parser.h"
#include "subject.h"
#include <atomic>
#include <cstdint>
#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

struct Subscriber {
    std::string subject;
    std::string queue;
    std::string id;
    std::shared_ptr<Output> output;
    // Can lag behind by what a shard has not reported yet.
    std::atomic<uint64_t> delivered{};
    // 0 means no limit.
    std::atomic<uint64_t> maxMessages{};
};

using SubscriberPtr = std::shared_ptr<Subscriber>;

struct SubscriberMatch {
    // Each of these gets the message.
    std::vector<SubscriberPtr> subscribers;
    // One member of each group gets the message.
    std::vector<std::vector<SubscriberPtr>> queueGroups;
};

// All subscriptions of the server. Can be used from any thread.
class SubscriberManager {
    public:
    // Returns false when the subject is not valid. An id the client already
    // uses is left as it is, like nats-server does.
    bool subscribe (const std::shared_ptr<Output>& client, const SubscribeArg& arg);
    void unsubscribe (const Output& client, const UnsubscribeArg& arg);
    void removeClient (const Output& client);
    // How many subscriptions the client has.
    size_t count (const Output& client) const;

    SubscriberMatch match (std::string_view subject) const;

    // Changes whenever a result of match () may have changed.
    uint64_t generation () const {
        return _generation.load (std::memory_order_acquire);
    }

    // Counts one message for a subscriber with a limit. Returns false when the
    // limit was already reached. The last message removes the subscription.
    bool claim (const SubscriberPtr& subscriber);

    // Adds messages that were sent without claim (), because there was no limit
    // yet. Removes the subscription when it has one by now and that is reached.
    void addDelivered (const SubscriberPtr& subscriber, uint64_t count);

    private:
    mutable std::shared_mutex _mutex;
    std::atomic<uint64_t> _generation{ 1 };
    SubjectTree<SubscriberPtr> _tree;
    std::unordered_map<const Output*, std::unordered_map<std::string, SubscriberPtr>> _clients;

    void remove (const SubscriberPtr& subscriber);
    void changed ();
};

} // namespace stanxx
