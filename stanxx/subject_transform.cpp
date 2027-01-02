#include "subject_transform.h"
#include "subject.h"
#include <algorithm>
#include <charconv>
#include <limits>
#include <optional>
#include <random>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace stanxx {

namespace {

std::string quoted (std::string_view text) {
    return "\"" + std::string (text) + "\"";
}

std::string_view trim (std::string_view text) {
    const size_t start = text.find_first_not_of (' ');
    return start == std::string_view::npos ?
    std::string_view{} :
    text.substr (start, text.find_last_not_of (' ') - start + 1);
}

// Nothing when it is not a number from 1 on that fits. nats-server also takes
// smaller ones, but does nothing useful with them.
std::optional<size_t> toNumber (std::string_view text) {
    uint32_t value{};
    const auto [end, error] =
    std::from_chars (text.data (), text.data () + text.size (), value);
    if (error != std::errc{} || end != text.data () + text.size () ||
    value == 0 || value > std::numeric_limits<int32_t>::max ()) {
        return std::nullopt;
    }
    return value;
}

uint32_t randomNumber (uint32_t limit) {
    static thread_local std::minstd_rand random{ std::random_device{}() };
    return std::uniform_int_distribution<uint32_t> (0, limit - 1) (random);
}

// The FNV-1a hash, which nats-server uses too: a partition must have the same
// number on both.
uint32_t hash (uint32_t value, std::string_view text) {
    for (const char c : text) {
        value = (value ^ static_cast<unsigned char> (c)) * 16777619;
    }
    return value;
}
constexpr uint32_t HASH_START = 2166136261;

// Such as "$1".
bool isWildcardNumber (std::string_view token) {
    return token.size () > 1 && token[0] == '$' &&
    token.find_first_not_of ("0123456789", 1) == std::string_view::npos;
}

std::vector<std::string_view> tokensOf (std::string_view subject) {
    if (!isSubscriptionSubject (subject) ||
    subject.find_first_of (" \t\r\n\f") != std::string_view::npos) {
        throw std::invalid_argument (quoted (subject) + " is not a valid subject");
    }
    return splitSubject (subject);
}

} // namespace

SubjectTransform::SubjectTransform (std::string_view source, std::string_view destination) {
    const auto from = tokensOf (source);
    if (!isSubscriptionSubject (destination)) {
        throw std::invalid_argument (quoted (destination) + " is not a valid subject");
    }
    const auto to = splitSubject (destination);
    std::vector<size_t> wildcards;
    for (size_t i = 0; i < from.size (); i++) {
        if (from[i] == "*") {
            wildcards.push_back (i);
        }
    }
    if ((from.back () == ">") != (to.back () == ">")) {
        throw std::invalid_argument ("either both " + quoted (source) +
        " and " + quoted (destination) + " must end with >, or none");
    }
    for (const auto token : to) {
        if (token == ">") {
            _rest = from.size () - 1;
        } else {
            _tokens.push_back (parse (token, wildcards));
        }
    }
}

SubjectTransform::Token SubjectTransform::parse (std::string_view text,
const std::vector<size_t>& wildcards) {
    const auto fail = [text] (const std::string& reason) {
        throw std::invalid_argument (quoted (text) + " " + reason);
    };
    const auto wildcard = [&] (std::string_view number) {
        const auto index = toNumber (number);
        if (!index || *index > wildcards.size ()) {
            fail ("does not refer to a * of the source");
        }
        return wildcards[*index - 1];
    };
    if (text == "*") {
        fail (
        "must be $1 for the first wildcard, $2 for the second, and so on");
    }
    if (isWildcardNumber (text)) {
        return { .function = Function::Wildcard, .inputs = { wildcard (text.substr (1)) } };
    }
    if (!text.contains ("{{") && !text.contains ("}}")) {
        if (text.find_first_of (" \t\r\n\f") != std::string_view::npos) {
            fail ("is not valid in a subject");
        }
        return { .text = std::string (text) };
    }

    // {{name(argument, ...)}}
    std::string_view call = text;
    if (!call.starts_with ("{{") || !call.ends_with ("}}") || call.size () < 4) {
        fail ("must be a function as a whole, such as {{wildcard(1)}}");
    }
    call             = trim (call.substr (2, call.size () - 4));
    const size_t end = call.find ('(');
    if (end == std::string_view::npos || !call.ends_with (')')) {
        fail ("must be a function, such as {{wildcard(1)}}");
    }
    std::string name (trim (call.substr (0, end)));
    std::ranges::transform (name, name.begin (), [] (char c) {
        return c >= 'A' && c <= 'Z' ? static_cast<char> (c + 'a' - 'A') : c;
    });
    std::vector<std::string_view> arguments;
    call = call.substr (end + 1, call.size () - end - 2);
    while (true) {
        const size_t comma = call.find (',');
        arguments.push_back (trim (call.substr (0, comma)));
        if (comma == std::string_view::npos) {
            break;
        }
        call.remove_prefix (comma + 1);
    }

    static const std::unordered_map<std::string_view, Function> functions{
        { "wildcard", Function::Wildcard }, { "partition", Function::Partition },
        { "random", Function::Random }, { "splitfromleft", Function::SplitFromLeft },
        { "splitfromright", Function::SplitFromRight },
        { "slicefromleft", Function::SliceFromLeft },
        { "slicefromright", Function::SliceFromRight }, { "split", Function::Split },
        { "left", Function::Left }, { "right", Function::Right }
    };
    const auto known = functions.find (name);
    if (known == functions.end ()) {
        fail (name.starts_with ("account-hash") ? "is not supported yet" :
                                                  "is not a known function");
    }
    Token token{ .function = known->second };
    const auto number = [&] (std::string_view argument) {
        const auto value = toNumber (argument);
        if (!value) {
            fail ("needs a number of at least 1");
        }
        return *value;
    };
    const auto expect = [&] (size_t count) {
        if (arguments.size () != count) {
            fail ("needs " + std::to_string (count) + (count == 1 ? " argument" : " arguments"));
        }
    };
    switch (token.function) {
    case Function::Wildcard:
        expect (1);
        token.inputs = { wildcard (arguments[0]) };
        break;
    case Function::Random:
        expect (1);
        token.number = number (arguments[0]);
        break;
    case Function::Partition:
        token.number = number (arguments[0]);
        for (size_t i = 1; i < arguments.size (); i++) {
            token.inputs.push_back (wildcard (arguments[i]));
        }
        break;
    case Function::Split:
        expect (2);
        token.inputs = { wildcard (arguments[0]) };
        token.text   = arguments[1];
        if (token.text.empty () || token.text.contains (' ')) {
            fail ("needs the text to split at");
        }
        break;
    default:
        expect (2);
        token.inputs = { wildcard (arguments[0]) };
        token.number = number (arguments[1]);
    }
    return token;
}

void SubjectTransform::append (std::string& result, const Token& token, std::string_view input) {
    const size_t size = token.number;
    // Too short for the function: it stays as it is.
    const bool isShort = size >= input.size ();
    const auto parts   = [&result, input] (size_t first, size_t step) {
        result += input.substr (0, first);
        for (size_t i = first; i < input.size (); i += step) {
            if (i > 0) {
                result += '.';
            }
            result += input.substr (i, step);
        }
    };
    switch (token.function) {
    case Function::SplitFromLeft:
        parts (isShort ? 0 : size, input.size ());
        break;
    case Function::SplitFromRight:
        parts (isShort ? 0 : input.size () - size, input.size ());
        break;
    case Function::SliceFromLeft: parts (0, size); break;
    case Function::SliceFromRight:
        parts (isShort ? 0 : input.size () % size, size);
        break;
    case Function::Left: result += input.substr (0, size); break;
    case Function::Right:
        result += input.substr (isShort ? 0 : input.size () - size);
        break;
    case Function::Split: {
        bool first = true;
        while (true) {
            const size_t end = input.find (token.text);
            if (end != 0 && !input.empty ()) {
                if (!std::exchange (first, false)) {
                    result += '.';
                }
                result += input.substr (0, end);
            }
            if (end == std::string_view::npos) {
                break;
            }
            input.remove_prefix (end + token.text.size ());
        }
        break;
    }
    default: result += input;
    }
}

std::string SubjectTransform::apply (std::string_view subject, size_t limit) const {
    const auto input = splitSubject (subject);
    std::string result;
    result.reserve (subject.size () + 32);
    for (const auto& token : _tokens) {
        if (result.size () > limit) {
            return result;
        }
        if (!result.empty ()) {
            result += '.';
        }
        switch (token.function) {
        case Function::Text: result += token.text; break;
        case Function::Random:
            result +=
            std::to_string (randomNumber (static_cast<uint32_t> (token.number)));
            break;
        case Function::Partition: {
            uint32_t value = HASH_START;
            for (const size_t i : token.inputs) {
                value = hash (value, input.at (i));
            }
            if (token.inputs.empty ()) {
                value = hash (value, subject);
            }
            result += std::to_string (value % token.number);
            break;
        }
        default: append (result, token, input.at (token.inputs[0]));
        }
    }
    for (size_t i = _rest; i < input.size (); i++) {
        if (!result.empty ()) {
            result += '.';
        }
        result += input[i];
    }
    return result;
}

namespace {

// "a.*.*" becomes "a.$1.$2".
std::string numberWildcards (std::string_view pattern) {
    if (!isSubscriptionSubject (pattern)) {
        throw std::invalid_argument (quoted (pattern) + " is not a valid subject");
    }
    std::string result;
    size_t count = 0;
    for (const auto token : splitSubject (pattern)) {
        result += result.empty () ? "" : ".";
        result += token == "*" ? "$" + std::to_string (++count) : std::string (token);
    }
    return result;
}

struct Reversed {
    // The destination as a pattern: "b.$2.$1" becomes "b.*.*".
    std::string pattern;
    // Where each "*" of the source is in there: 2 and 1 here.
    std::vector<size_t> positions;
};

Reversed reverse (const std::string& source, const std::string& destination) {
    const auto from = splitSubject (source);
    Reversed result;
    result.positions.resize (std::ranges::count (from, "*"));
    size_t count = 0;
    for (const auto token : splitSubject (destination)) {
        std::string_view number;
        if (token[0] == '$') {
            number = token.substr (1);
        } else if (token.starts_with ("{{") && token.contains ('(')) {
            const size_t start = token.find ('(') + 1;
            number = trim (token.substr (start, token.find (')') - start));
        }
        result.pattern += result.pattern.empty () ? "" : ".";
        if (const auto index = toNumber (number)) {
            // The number is right, because the transform has checked it.
            if (std::exchange (result.positions.at (*index - 1), ++count) != 0) {
                throw std::invalid_argument (
                quoted (destination) + " uses a wildcard more than once");
            }
            result.pattern += '*';
        } else {
            result.pattern += token;
        }
    }
    if (count < result.positions.size ()) {
        throw std::invalid_argument (
        quoted (destination) + " must use all wildcards of " + quoted (source));
    }
    return result;
}

std::string checkedDestination (std::string_view remote, std::string_view local) {
    const std::string result = numberWildcards (local);
    for (const auto token : splitSubject (result)) {
        if (token.contains ("{{")) {
            std::string name (token);
            std::ranges::transform (name, name.begin (), [] (char c) {
                return c >= 'A' && c <= 'Z' ? static_cast<char> (c + 'a' - 'A') : c;
            });
            if (!trim (std::string_view (name).substr (2)).starts_with ("wildcard")) {
                throw std::invalid_argument (quoted (token) + " can not be used in an import");
            }
        }
    }
    // Checks everything else.
    SubjectTransform (remote, result);
    return result;
}

std::string reversedDestination (const std::string& remote, const std::string& destination) {
    const auto positions = reverse (remote, destination).positions;
    std::string result;
    size_t count = 0;
    for (const auto token : splitSubject (remote)) {
        result += result.empty () ? "" : ".";
        result += token == "*" ? "$" + std::to_string (positions[count++]) :
                                 std::string (token);
    }
    return result;
}

} // namespace

bool hasReferences (std::string_view subject) {
    return subject.contains ("{{") || subject.contains ("}}") ||
    std::ranges::any_of (splitSubject (subject), isWildcardNumber);
}

namespace {

// The way back uses it as a destination, where these would not stay as they are.
std::string checkedRemote (std::string_view remote) {
    if (hasReferences (remote)) {
        throw std::invalid_argument (
        quoted (remote) + " can not have $1 or a function as a part of it");
    }
    return std::string (remote);
}

} // namespace

SubjectRenaming::SubjectRenaming (std::string_view remoteSubject, std::string_view localSubject)
: remote (checkedRemote (remoteSubject)),
  local (reverse (remote, checkedDestination (remote, localSubject)).pattern),
  toLocal (remote, checkedDestination (remote, localSubject)),
  toRemote (local, reversedDestination (remote, checkedDestination (remote, localSubject))) {
}

SubjectMapping::SubjectMapping (std::string source, const std::vector<Destination>& destinations)
: _source (std::move (source)), _destinations (destinations) {
    unsigned total  = 0;
    bool hasSource  = false;
    const auto fail = [this] (const std::string& reason) {
        throw std::invalid_argument ("the mapping of " + quoted (_source) + " " + reason);
    };
    for (size_t i = 0; i < destinations.size (); i++) {
        const auto& [subject, weight] = destinations[i];
        for (size_t other = 0; other < i; other++) {
            if (destinations[other].subject == subject) {
                fail ("has the destination " + quoted (subject) + " twice");
            }
        }
        total += weight;
        if (weight > 100 || total > 100) {
            fail ("has weights of more than 100% in total");
        }
        hasSource |= subject == _source;
        SubjectTransform transform (_source, subject);
        if (weight > 0) {
            _choices.push_back ({ std::move (transform), total });
        }
    }
    if (total < 100 && !hasSource) {
        tokensOf (_source);
        _choices.push_back ({ std::nullopt, 100 });
    }
}

std::string SubjectMapping::apply (std::string_view subject) const {
    const unsigned value =
    !_choices.empty () && _choices.front ().weight == 100 ? 0 : randomNumber (100);
    for (const auto& [transform, weight] : _choices) {
        if (value < weight) {
            return transform ? transform->apply (subject) : std::string (subject);
        }
    }
    return {};
}

} // namespace stanxx
