#pragma once

#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// A whole number of any size. Clients can only add and subtract, so it stays as
// decimal digits.
class Integer {
    public:
    Integer () = default;
    // Null when it is not a number. The sign can also be a plus.
    static std::optional<Integer> parse (std::string_view text);

    std::string toString () const;
    Integer operator- () const;
    Integer operator+ (const Integer& other) const;
    Integer operator- (const Integer& other) const {
        return *this + -other;
    }

    private:
    // Without zeros at the front. Empty for 0, which is never negative.
    std::string _digits;
    bool _isNegative{};
};

// What the last message of a subject says in a stream with counters. These
// throw JetStreamError when a message is damaged.
struct Counter {
    Integer total{};
    // The last value from each origin, by the names of its stream and subject.
    std::map<std::string, std::map<std::string, std::string>> sources{};

    static Counter read (std::string_view headers, std::string_view data);
    // For a message that another stream has counted already. Returns how much
    // is new. `mark` is its header that says where it is from.
    Integer update (std::string_view mark, std::string_view subject, std::string_view data);
    // The content of a message.
    std::string data () const;
    // For the header, when there are sources.
    std::string describeSources () const;
};

} // namespace stanxx
