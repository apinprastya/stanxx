#pragma once

#include "output.h"
#include "shard.h"
#include <cstddef>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>

namespace stanxx {

// All reserved subjects do. Checked first, because this runs for every message.
inline bool canBeReserved (std::string_view subject) {
    return !subject.empty () && (subject[0] == '$' || subject[0] == '_');
}

// Sends messages to everybody who should get them, also in other accounts.
// Belongs to the thread of its shard, and shard.flush () hands them over.
class Publisher {
    public:
    // A message on its way through the accounts.
    struct Message {
        std::string_view subject;
        std::string_view reply;
        // Of the headers, which are a part of the data.
        std::optional<size_t> headerLength;
        std::string_view data;
        // It came here as a request or an answer.
        bool isFromService{};
        // What the receivers see instead of the subject, unless it is empty.
        std::string_view shownSubject{};
    };
    // The services that a message went through so far, the last one first.
    struct Hop;

    protected:
    explicit Publisher (Shard& shard) : _shard (shard) {
    }
    virtual ~Publisher () = default;

    Shard& _shard;

    // Gets no messages from here. Null means that everybody does.
    void skipOutput (std::shared_ptr<Output> output) {
        _skipped = std::move (output);
    }

    // Whether anybody would get a message.
    static bool hasReceivers (RouteCache& cache, std::string_view subject) {
        const Routes& routes = cache.route (subject);
        return !routes.subscribers.empty () || !routes.queueGroups.empty () ||
        routes.services;
    }

    // These return whether somebody got the message.
    bool publish (RouteCache& cache, const Message& message, const Hop* last);
    // To the subscribers in one account.
    bool deliverAll (RouteCache& cache, Routes& routes, const Message& message);
    // To other accounts. The routes of all accounts can change.
    bool passOn (RouteCache& cache, const Routes& routes, const Message& message, const Hop* last);
    bool request (RouteCache& cache,
    const ServiceRoute& service,
    const Message& message,
    const Hop* last);
    void answer (RouteCache& cache, const Message& message, const Hop* last);
    bool deliver (RouteCache& cache, Routes& routes, Route& route, const Message& message);

    private:
    std::shared_ptr<Output> _skipped;

    // To the storage threads.
    bool queue (const std::shared_ptr<Output>& target,
    std::string_view subject,
    const Message& message);
    // Describes the sender for those that answer, as JSON. `via` is the last
    // account that passed the request on, if any.
    virtual std::string describe (bool details, bool server, std::string_view via) const = 0;
};

// A call for every message would be noticeable.
[[gnu::always_inline]] inline bool
Publisher::deliverAll (RouteCache& cache, Routes& routes, const Message& message) {
    bool delivered = false;
    for (auto& route : routes.subscribers) {
        delivered |= deliver (cache, routes, route, message);
    }
    static thread_local std::minstd_rand random{ std::random_device{}() };
    for (auto& group : routes.queueGroups) {
        // Starts at a random member, and moves on when one does not want it.
        const size_t size = group.size ();
        const size_t start = std::uniform_int_distribution<size_t> (0, size - 1) (random);
        for (size_t i = 0; i < size; i++) {
            if (deliver (cache, routes, group[(start + i) % size], message)) {
                delivered = true;
                break;
            }
        }
    }
    return delivered;
}

} // namespace stanxx
