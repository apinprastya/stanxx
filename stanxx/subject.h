#pragma once

#include <algorithm>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// Splits "a.b.c" into its tokens. Returns an empty list when the subject is not
// valid, which means it has an empty token ("", ".a", "a..b", "a.").
inline std::vector<std::string_view> splitSubject (std::string_view subject) {
    std::vector<std::string_view> tokens;
    tokens.reserve (8);
    while (true) {
        const size_t dot             = subject.find ('.');
        const std::string_view token = subject.substr (0, dot);
        if (token.empty ()) {
            return {};
        }
        tokens.push_back (token);
        if (dot == std::string_view::npos) {
            return tokens;
        }
        subject.remove_prefix (dot + 1);
    }
}

// Whether a message may be published to this subject. Wildcards are only for
// subscriptions.
inline bool isPublishSubject (std::string_view subject) {
    const auto tokens = splitSubject (subject);
    return !tokens.empty () &&
    std::ranges::none_of (tokens,
    [] (std::string_view token) { return token == "*" || token == ">"; });
}

// Maps subscription subjects to items. In a subscription "*" matches exactly
// one token, and ">" in last position matches one or more.
template <typename T> class SubjectTree {
    public:
    // Returns false when the subject is not valid.
    bool insert (std::string_view subject, T item) {
        const auto tokens = splitSubject (subject);
        if (tokens.empty () ||
        std::find (tokens.begin (), tokens.end () - 1, ">") != tokens.end () - 1) {
            return false;
        }
        Node* node = &_root;
        for (const auto token : tokens) {
            auto& next = node->slot (token);
            if (!next) {
                next = std::make_unique<Node> ();
            }
            node = next.get ();
        }
        node->items.push_back (std::move (item));
        return true;
    }

    bool remove (std::string_view subject, const T& item) {
        const auto tokens = splitSubject (subject);
        return !tokens.empty () && remove (_root, tokens, 0, item);
    }

    // Calls visit (item) for every subscription matching a published subject.
    template <typename Visitor>
    void match (std::string_view subject, Visitor&& visit) const {
        const auto tokens = splitSubject (subject);
        if (!tokens.empty ()) {
            match (_root, tokens, 0, visit);
        }
    }

    bool empty () const {
        return _root.empty ();
    }

    private:
    struct Hash {
        using is_transparent = void;
        size_t operator() (std::string_view value) const {
            return std::hash<std::string_view>{}(value);
        }
    };

    struct Node {
        std::unordered_map<std::string, std::unique_ptr<Node>, Hash, std::equal_to<>> literals;
        // Kept apart from the literals, so that a message published to a
        // subject containing "*" does not match the same node twice.
        std::unique_ptr<Node> any;
        std::unique_ptr<Node> rest;
        std::vector<T> items;

        std::unique_ptr<Node>& slot (std::string_view token) {
            if (token == "*") {
                return any;
            }
            if (token == ">") {
                return rest;
            }
            if (auto it = literals.find (token); it != literals.end ()) {
                return it->second;
            }
            return literals[std::string (token)];
        }

        bool empty () const {
            return items.empty () && literals.empty () && !any && !rest;
        }
    };

    Node _root;

    static bool remove (Node& node,
    const std::vector<std::string_view>& tokens,
    size_t index,
    const T& item) {
        if (index == tokens.size ()) {
            return std::erase (node.items, item) > 0;
        }
        const auto token = tokens[index];
        if (token == "*" || token == ">") {
            auto& child = token == "*" ? node.any : node.rest;
            if (!child || !remove (*child, tokens, index + 1, item)) {
                return false;
            }
            if (child->empty ()) {
                child.reset ();
            }
            return true;
        }
        const auto it = node.literals.find (token);
        if (it == node.literals.end () || !remove (*it->second, tokens, index + 1, item)) {
            return false;
        }
        if (it->second->empty ()) {
            node.literals.erase (it);
        }
        return true;
    }

    template <typename Visitor>
    static void match (const Node& node,
    const std::vector<std::string_view>& tokens,
    size_t index,
    Visitor& visit) {
        if (index == tokens.size ()) {
            std::ranges::for_each (node.items, std::ref (visit));
            return;
        }
        if (node.rest) {
            std::ranges::for_each (node.rest->items, std::ref (visit));
        }
        if (node.any) {
            match (*node.any, tokens, index + 1, visit);
        }
        if (auto it = node.literals.find (tokens[index]); it != node.literals.end ()) {
            match (*it->second, tokens, index + 1, visit);
        }
    }
};

} // namespace stanxx
