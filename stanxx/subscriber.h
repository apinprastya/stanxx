#pragma once

#include "output.h"
#include "parser.h"
#include "permissions.h"
#include "subject.h"
#include "subject_transform.h"
#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// The part of the permissions of a client that matters to its publishers. Null
// means no restrictions.
struct Access {
    std::shared_ptr<const Permissions> permissions;
    std::shared_ptr<OpenRequests> requests;
};

class SubscriberManager;
struct Subscriber;
using SubscriberPtr = std::shared_ptr<Subscriber>;

// Messages that an account gets from another one.
struct StreamImport {
    // The subscriptions of the other account.
    SubscriberManager& source;
    SubjectRenaming subjects;
};

struct Subscriber {
    std::string subject;
    std::string queue;
    std::string id;
    std::shared_ptr<Output> output;
    Access access;
    // Can lag behind by what a shard has not reported yet.
    std::atomic<uint64_t> delivered{};
    // 0 means no limit.
    std::atomic<uint64_t> maxMessages{};

    // Not null when the subscriber is from another account than the messages.
    const StreamImport* import{};
    // Such copies of this subscription in the accounts that it imports from.
    // Like in nats-server, only its own messages count for the limit.
    std::vector<SubscriberPtr> copies{};

    // What the client calls the subject of a message.
    std::string localSubject (std::string_view published) const {
        return import ? import->subjects.toLocal.apply (published) : std::string (published);
    }
};

struct SubscriberMatch {
    // Each of these gets the message.
    std::vector<SubscriberPtr> subscribers;
    // One member of each group gets the message.
    std::vector<std::vector<SubscriberPtr>> queueGroups;
};

// All subscriptions of one account. Can be used from any thread.
class SubscriberManager {
    public:
    // From then on, subscriptions also get matching messages from there. Only
    // before the first subscription.
    void addImport (SubscriberManager& source, SubjectRenaming subjects) {
        _imports.push_back ({ source, std::move (subjects) });
    }

    // Returns false when the subject is not valid. An id the client already
    // uses is left as it is, like nats-server does.
    bool subscribe (const std::shared_ptr<Output>& client,
    const SubscribeArg& arg,
    Access access = {});
    void unsubscribe (const Output& client, const UnsubscribeArg& arg);
    void removeClient (const Output& client);
    // How many subscriptions the client has.
    size_t count (const Output& client) const;
    // Calls visit (subscriber) for each of a client, and for those of all. It
    // must not use this object.
    template <typename Visitor>
    void visit (const Output& client, Visitor&& visit) const {
        const std::shared_lock lock (_mutex);
        const auto it = _clients.find (&client);
        if (it != _clients.end ()) {
            for (const auto& [id, subscriber] : it->second) {
                visit (*subscriber);
            }
        }
    }
    template <typename Visitor> void visit (Visitor&& visit) const {
        const std::shared_lock lock (_mutex);
        for (const auto& [client, subscriptions] : _clients) {
            for (const auto& [id, subscriber] : subscriptions) {
                visit (*subscriber);
            }
        }
    }
    // Since the start, also from other accounts that import from this one.
    struct Changes {
        uint64_t added{};
        uint64_t removed{};
    };
    Changes changes () const {
        const std::shared_lock lock (_mutex);
        return _changes;
    }

    // Leaves out those that may not get messages for this subject.
    SubscriberMatch match (std::string_view subject) const;

    // Changes whenever a result of match () may have changed.
    uint64_t generation () const {
        return _generation.load (std::memory_order_acquire);
    }

    // Whether somebody has subscribed to exactly this subject, in this queue
    // group or in none when it is empty. Wildcards do not count.
    bool hasSubscription (std::string_view subject, std::string_view queue) const;
    // Calls `changed` after each change that can matter for the result of
    // hasSubscription (), until the returned object is gone. This must outlive
    // that. `changed` can run on any thread, in the middle of anything, and
    // also a last time after that.
    std::shared_ptr<void>
    watch (std::string subject, std::string queue, std::function<void ()> changed);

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
    Changes _changes;
    std::unordered_map<const Output*, std::unordered_map<std::string, SubscriberPtr>> _clients;
    // Does not move: subscribers point to its items.
    std::deque<StreamImport> _imports;
    struct Watch {
        std::string queue;
        std::function<void ()> changed;
    };
    // By their subject.
    std::multimap<std::string, std::shared_ptr<const Watch>> _watches;
    using Watches = std::vector<std::shared_ptr<const Watch>>;

    // These add what must be called afterwards, without the lock.
    void findWatches (const Subscriber& subscriber, Watches& found) const;
    bool remove (const SubscriberPtr& subscriber, Watches& found);
    void removeWithCopies (const SubscriberPtr& subscriber);
    static void removeCopies (const Subscriber& subscriber);
    void changed ();
};

} // namespace stanxx
