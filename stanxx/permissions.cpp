#include "permissions.h"
#include <algorithm>
#include <iterator>
#include <stdexcept>

namespace stanxx {

namespace {

bool isValidRule (std::string_view subject) {
    return subject.find_first_of (" \t\r\n\f") == std::string_view::npos &&
    isSubscriptionSubject (subject);
}

// Splits "<subject> [queue group]".
std::pair<std::string_view, std::string_view> splitRule (std::string_view rule) {
    constexpr std::string_view BLANKS = " \t";
    const size_t start = std::min (rule.find_first_not_of (BLANKS), rule.size ());
    rule.remove_prefix (start);
    const size_t end = std::min (rule.find_first_of (BLANKS), rule.size ());
    const size_t queue = std::min (rule.find_first_not_of (BLANKS, end), rule.size ());
    const size_t last = rule.find_last_not_of (BLANKS);
    return { rule.substr (0, end),
        queue < rule.size () ? rule.substr (queue, last + 1 - queue) : std::string_view{} };
}

void add (SubjectTree<std::string>& tree, const std::vector<std::string>& rules, bool withQueues) {
    for (const auto& rule : rules) {
        const auto [subject, queue] = withQueues ?
        splitRule (rule) :
        std::pair (std::string_view (rule), std::string_view{});
        if (!isValidRule (subject)) {
            throw std::invalid_argument ("\"" + rule + "\" is not a valid subject");
        }
        if (!queue.empty () && !isValidRule (queue)) {
            throw std::invalid_argument ("\"" + rule + "\" has no valid queue group");
        }
        tree.insert (subject, std::string (queue));
    }
}

// What the rules for a subject say.
struct Matches {
    std::string_view queue;
    // There is a rule without a queue group.
    bool plain{};
    bool anyQueue{};
    bool sameQueue{};

    void operator() (const std::string& ruleQueue) {
        if (ruleQueue.empty ()) {
            plain = true;
        } else {
            anyQueue = true;
            // The name can look like a pattern itself.
            sameQueue = sameQueue || queue == ruleQueue || isCoveredBy (queue, ruleQueue);
        }
    }
    bool denied () const {
        return plain || (!queue.empty () && sameQueue);
    }
};

} // namespace

Permissions::Permissions (PermissionRules rules) : _rules (std::move (rules)) {
    if (_rules.responses && !_rules.publishAllow) {
        // Otherwise there would be no need for it.
        _rules.publishAllow.emplace ();
    }
    if (_rules.publishAllow) {
        add (_publishAllow, *_rules.publishAllow, false);
    }
    add (_publishDeny, _rules.publishDeny, false);
    if (_rules.subscribeAllow) {
        add (_subscribeAllow, *_rules.subscribeAllow, true);
    }
    add (_subscribeDeny, _rules.subscribeDeny, true);
}

bool Permissions::mayPublish (std::string_view subject) const {
    const auto matches = [subject] (const Tree& tree) {
        bool found = false;
        tree.match (subject, [&found] (const std::string&) { found = true; });
        return found;
    };
    return (!_rules.publishAllow || matches (_publishAllow)) && !matches (_publishDeny);
}

bool Permissions::maySubscribe (std::string_view subject, std::string_view queue) const {
    if (_rules.subscribeAllow) {
        Matches allow{ queue };
        _subscribeAllow.matchCovering (subject, allow);
        // Rules with a queue group are more specific, so they win.
        if (!queue.empty () && allow.anyQueue ? !allow.sameQueue : !allow.plain) {
            return false;
        }
    }
    Matches deny{ queue };
    _subscribeDeny.matchCovering (subject, deny);
    return !deny.denied ();
}

bool Permissions::mayReceive (std::string_view subject, std::string_view queue) const {
    if (_subscribeDeny.empty ()) {
        return true;
    }
    Matches deny{ queue };
    _subscribeDeny.match (subject, deny);
    return !deny.denied ();
}

bool PublishCache::allows (const Permissions& permissions, std::string_view subject) {
    if (_last && _last->first == subject) {
        return _last->second;
    }
    auto it = _known.find (subject);
    if (it == _known.end ()) {
        if (_known.size () >= MAX_SIZE) {
            clear ();
        }
        it = _known.emplace (subject, permissions.mayPublish (subject)).first;
    }
    _last = &*it;
    return it->second;
}

// About what the containers need as well.
size_t OpenRequests::sizeOf (const Request& request) {
    return request.reply.size () + 160;
}

void OpenRequests::erase (std::list<Request>::iterator request) {
    _bytes -= sizeOf (*request);
    _byReply.erase (request->reply);
    _requests.erase (request);
}

void OpenRequests::eraseExpired () {
    const auto now = Clock::now ();
    while (!_requests.empty () && _limits.expires.count () >= 0 &&
    now - _requests.front ().time > _limits.expires) {
        erase (_requests.begin ());
    }
}

void OpenRequests::add (std::string_view reply) {
    const std::lock_guard lock (_mutex);
    eraseExpired ();
    // The same reply subject again starts from zero.
    if (const auto it = _byReply.find (reply); it != _byReply.end ()) {
        erase (it->second);
    }
    _requests.push_back ({ std::string (reply), Clock::now () });
    const auto added = std::prev (_requests.end ());
    _byReply.emplace (added->reply, added);
    _bytes += sizeOf (*added);
    while (_bytes > _maxBytes) {
        erase (_requests.begin ());
    }
}

bool OpenRequests::answer (std::string_view reply) {
    const std::lock_guard lock (_mutex);
    eraseExpired ();
    const auto it = _byReply.find (reply);
    if (it == _byReply.end ()) {
        return false;
    }
    if (++it->second->answers == _limits.maxMessages) {
        erase (it->second);
    }
    return true;
}

size_t OpenRequests::size () const {
    const std::lock_guard lock (_mutex);
    return _requests.size ();
}

} // namespace stanxx
