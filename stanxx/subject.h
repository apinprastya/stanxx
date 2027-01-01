#pragma once

#include <algorithm>
#include <array>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// Splits "a.b.c" into its tokens, which can be empty.
inline std::vector<std::string_view> splitTokens (std::string_view subject) {
    std::vector<std::string_view> tokens;
    tokens.reserve (8);
    while (true) {
        const size_t dot = subject.find ('.');
        tokens.push_back (subject.substr (0, dot));
        if (dot == std::string_view::npos) {
            return tokens;
        }
        subject.remove_prefix (dot + 1);
    }
}

// The same, but returns an empty list when the subject is not valid, which
// means it has an empty token ("", ".a", "a..b", "a.").
inline std::vector<std::string_view> splitSubject (std::string_view subject) {
    auto tokens = splitTokens (subject);
    if (std::ranges::any_of (
        tokens, [] (std::string_view token) { return token.empty (); })) {
        return {};
    }
    return tokens;
}

// ">" may only be the last token.
inline bool isSubscriptionSubject (std::string_view subject) {
    const auto tokens = splitSubject (subject);
    return !tokens.empty () &&
    std::find (tokens.begin (), tokens.end () - 1, ">") == tokens.end () - 1;
}

// Whether `pattern` matches everything that `subject` matches. Both can have
// wildcards.
inline bool isCoveredBy (std::string_view subject, std::string_view pattern) {
    const auto tokens = splitSubject (subject);
    const auto wanted = splitSubject (pattern);
    for (size_t i = 0; i < wanted.size (); i++) {
        if (i >= tokens.size ()) {
            return false;
        }
        if (wanted[i] == ">") {
            return true;
        }
        if (tokens[i] == ">" || (wanted[i] != "*" && wanted[i] != tokens[i])) {
            return false;
        }
    }
    return !wanted.empty () && tokens.size () == wanted.size ();
}

// Whether a subscription gets messages to a subject that has no wildcards. For
// many subjects this is faster than the function above.
inline bool matchesPattern (std::string_view subject, std::string_view pattern) {
    while (true) {
        const size_t subjectEnd = subject.find ('.');
        const size_t patternEnd = pattern.find ('.');
        const auto wanted       = pattern.substr (0, patternEnd);
        if (wanted == ">" && patternEnd == std::string_view::npos) {
            return true;
        }
        if (wanted != "*" && wanted != subject.substr (0, subjectEnd)) {
            return false;
        }
        if (subjectEnd == std::string_view::npos || patternEnd == std::string_view::npos) {
            return subjectEnd == patternEnd;
        }
        subject.remove_prefix (subjectEnd + 1);
        pattern.remove_prefix (patternEnd + 1);
    }
}

inline bool hasWildcards (std::string_view subject) {
    return std::ranges::any_of (splitSubject (subject),
    [] (std::string_view token) { return token == "*" || token == ">"; });
}

// The subscription that matches exactly what both of these match, or nothing.
inline std::optional<std::string> intersect (std::string_view first, std::string_view second) {
    const auto a = splitSubject (first);
    const auto b = splitSubject (second);
    std::string result;
    for (size_t i = 0; i < std::max (a.size (), b.size ()); i++) {
        if (i >= a.size () || i >= b.size ()) {
            return std::nullopt;
        }
        // Where one ends with ">", the rest comes from the other.
        const bool useA = b[i] == ">" || (b[i] == "*" && a[i] != ">");
        if (!useA && a[i] != ">" && a[i] != "*" && a[i] != b[i]) {
            return std::nullopt;
        }
        const auto& tokens = useA ? a : b;
        result += result.empty () ? "" : ".";
        if (a[i] == ">" || b[i] == ">") {
            for (size_t j = i; j < tokens.size (); j++) {
                result += j > i ? "." : "";
                result += tokens[j];
            }
            return result;
        }
        result += tokens[i];
    }
    return result.empty () ? std::nullopt : std::optional (result);
}

// Lets maps with std::string as key be searched for a std::string_view.
struct SubjectHash {
    using is_transparent = void;
    size_t operator() (std::string_view value) const {
        return std::hash<std::string_view>{}(value);
    }
};

// Whether a message may be published to this subject. Wildcards are only for
// subscriptions.
inline bool isPublishSubject (std::string_view subject) {
    const auto tokens = splitSubject (subject);
    return !tokens.empty () &&
    std::ranges::none_of (tokens,
    [] (std::string_view token) { return token == "*" || token == ">"; });
}

// Whether a stream or a consumer can have this name.
inline bool isAssetName (std::string_view name) {
    return !name.empty () &&
    name.find_first_of (" \t\r\n\f.*>\\/") == std::string_view::npos;
}

// Whether a message there would do something in the name of its sender, such as
// an answer to a service or a request to JetStream. The server must not send
// any because a client asked for it.
inline bool isReservedDestination (std::string_view subject) {
    if (subject.starts_with ("_R_.") || subject.starts_with ("_GR_.") ||
    subject.starts_with ("$GR.")) {
        return true;
    }
    if (!subject.starts_with ("$JS.")) {
        return false;
    }
    const auto tokens = splitSubject (subject);
    constexpr std::array RESERVED{ "API", "ACK", "FC", "SNAPSHOT", "EVENT" };
    // The second one can be the name of a domain.
    return tokens.size () > 1 &&
    (std::ranges::find (RESERVED, tokens[1]) != RESERVED.end () ||
    (tokens.size () > 2 && tokens[2] == "API"));
}

// Maps subscription subjects to items. In a subscription "*" matches exactly
// one token, and ">" in last position matches one or more.
template <typename T> class SubjectTree {
    public:
    // Returns false when the subject is not valid.
    bool insert (std::string_view subject, T item) {
        if (!isSubscriptionSubject (subject)) {
            return false;
        }
        const auto tokens = splitSubject (subject);
        Node* node        = &_root;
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
        if (const auto tokens = splitSubject (subject); !tokens.empty ()) {
            matchTokens (tokens, visit);
        }
    }
    // The same for the tokens of a subject, which can be empty here.
    template <typename Visitor>
    void matchTokens (const std::vector<std::string_view>& tokens, Visitor&& visit) const {
        match (_root, tokens, 0, visit);
    }

    // Calls visit (item) for every subscription that matches everything which
    // another subscription matches: "a.*" and ">" for "a.*", but not "a.b".
    template <typename Visitor>
    void matchCovering (std::string_view subject, Visitor&& visit) const {
        const auto tokens = splitSubject (subject);
        if (!tokens.empty ()) {
            matchCovering (_root, tokens, 0, visit);
        }
    }

    bool empty () const {
        return _root.empty ();
    }

    private:
    struct Node {
        std::unordered_map<std::string, std::unique_ptr<Node>, SubjectHash, std::equal_to<>> literals;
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

    template <typename Visitor>
    static void matchCovering (const Node& node,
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
        if (tokens[index] == ">") {
            return;
        }
        if (node.any) {
            matchCovering (*node.any, tokens, index + 1, visit);
        }
        if (tokens[index] == "*") {
            return;
        }
        if (auto it = node.literals.find (tokens[index]); it != node.literals.end ()) {
            matchCovering (*it->second, tokens, index + 1, visit);
        }
    }
};

} // namespace stanxx
