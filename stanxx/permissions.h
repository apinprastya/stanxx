#pragma once

#include "subject.h"
#include <chrono>
#include <cstdint>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// What a user may do, as in the configuration file. Everything that is left out
// is allowed.
struct PermissionRules {
    std::optional<std::vector<std::string>> publishAllow;
    std::vector<std::string> publishDeny;
    // These can also be "<subject> <queue group>". The group can have wildcards.
    std::optional<std::vector<std::string>> subscribeAllow;
    std::vector<std::string> subscribeDeny;

    // Allows answers to the requests a client gets, whatever the rest says.
    struct Responses {
        // Per request. Negative means no limit, for both.
        int64_t maxMessages = 1;
        std::chrono::milliseconds expires{ std::chrono::minutes (2) };
    };
    std::optional<Responses> responses;
};

// Does not change, so it can be used from any thread.
class Permissions {
    public:
    // Throws std::invalid_argument when a subject is not valid.
    explicit Permissions (PermissionRules rules);

    bool restrictsPublishing () const {
        return _rules.publishAllow || !_rules.publishDeny.empty ();
    }
    bool mayPublish (std::string_view subject) const;
    // An empty queue means none.
    bool maySubscribe (std::string_view subject, std::string_view queue) const;
    // A subscription with wildcards can include denied subjects: messages to
    // those are left out.
    bool mayReceive (std::string_view subject, std::string_view queue) const;

    const PermissionRules& rules () const {
        return _rules;
    }
    const std::optional<PermissionRules::Responses>& responses () const {
        return _rules.responses;
    }

    private:
    // The items are queue groups, or empty for rules without one.
    using Tree = SubjectTree<std::string>;
    PermissionRules _rules;
    Tree _publishAllow;
    Tree _publishDeny;
    Tree _subscribeAllow;
    Tree _subscribeDeny;
};

// Remembers for one client which subjects it may publish to.
class PublishCache {
    public:
    bool allows (const Permissions& permissions, std::string_view subject);
    void clear () {
        _last = nullptr;
        _known.clear ();
    }

    private:
    static constexpr size_t MAX_SIZE = 1024;
    std::unordered_map<std::string, bool, SubjectHash, std::equal_to<>> _known;
    // The entry used last: publishers tend to repeat a subject.
    const std::pair<const std::string, bool>* _last{};
};

// The requests that a client may still answer. Other clients add to it from
// their threads.
class OpenRequests {
    public:
    // `maxBytes` limits the memory: beyond that, the oldest are forgotten.
    explicit OpenRequests (const PermissionRules::Responses& limits,
    size_t maxBytes = 64 * 1024 * 1024)
    : _limits (limits), _maxBytes (maxBytes) {
    }

    // Must happen before the client can see the request.
    void add (std::string_view reply);
    // Counts one answer. Returns false when it is not allowed.
    bool answer (std::string_view reply);
    size_t size () const;

    private:
    using Clock = std::chrono::steady_clock;
    struct Request {
        std::string reply;
        Clock::time_point time;
        int64_t answers{};
    };
    const PermissionRules::Responses _limits;
    const size_t _maxBytes;
    mutable std::mutex _mutex;
    // The oldest first.
    std::list<Request> _requests;
    // The keys are part of the requests.
    std::unordered_map<std::string_view, std::list<Request>::iterator> _byReply;
    size_t _bytes{};

    static size_t sizeOf (const Request& request);
    void erase (std::list<Request>::iterator request);
    void eraseExpired ();
};

} // namespace stanxx
