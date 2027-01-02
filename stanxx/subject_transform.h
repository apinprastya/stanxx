#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// Turns subjects that match a pattern into others, such as "a.*.>" into
// "b.$1.>". Besides $1 for the first "*", a token of the destination can be one
// of the functions of nats-server, like {{partition(3,1)}}. Does not change, so
// it can be used from any thread.
class SubjectTransform {
    public:
    // Throws std::invalid_argument when something is not valid.
    SubjectTransform (std::string_view source, std::string_view destination);

    // The subject must match the source. It can have wildcards itself, which
    // are then handled like any other token. Stops once the result is longer
    // than `limit`, because $1 can be there many times.
    std::string apply (std::string_view subject, size_t limit = SIZE_MAX) const;

    private:
    enum class Function {
        Text,
        Wildcard,
        Partition,
        Random,
        SplitFromLeft,
        SplitFromRight,
        SliceFromLeft,
        SliceFromRight,
        Split,
        Left,
        Right
    };
    struct Token {
        Function function{ Function::Text };
        // The text itself, or where to split.
        std::string text{};
        // Which tokens of the subject to use, from 0.
        std::vector<size_t> inputs{};
        size_t number{};
    };
    std::vector<Token> _tokens;
    // With ">", everything from this token on is kept.
    size_t _rest = SIZE_MAX;

    static Token parse (std::string_view text, const std::vector<size_t>& wildcards);
    static void append (std::string& result, const Token& token, std::string_view input);
};

// Whether a part of the subject means something else in a destination: $1, or a
// function.
bool hasReferences (std::string_view subject);

// How an account calls the subjects that it imports from another one.
struct SubjectRenaming {
    // `local` is a pattern that can use each wildcard of `remote` once: as "*"
    // in the same order, or as $1. Throws std::invalid_argument when it can not
    // be reversed.
    SubjectRenaming (std::string_view remote, std::string_view local);

    std::string remote;
    // Only with "*" and ">".
    std::string local;
    SubjectTransform toLocal;
    SubjectTransform toRemote;
};

// Messages to some subjects of an account go to others instead.
class SubjectMapping {
    public:
    struct Destination {
        std::string subject;
        // In percent. What is missing to 100 keeps its subject, unless the
        // source is a destination itself: then the rest is lost.
        unsigned weight = 100;
    };

    // Throws std::invalid_argument when something is not valid.
    SubjectMapping (std::string source, const std::vector<Destination>& destinations);

    const std::string& source () const {
        return _source;
    }
    const std::vector<Destination>& destinations () const {
        return _destinations;
    }
    // Empty when the message is to be lost.
    std::string apply (std::string_view subject) const;

    private:
    struct Choice {
        // Nothing keeps the subject.
        std::optional<SubjectTransform> transform;
        // Of this and those before.
        unsigned weight;
    };
    std::string _source;
    std::vector<Destination> _destinations;
    std::vector<Choice> _choices;
};

} // namespace stanxx
