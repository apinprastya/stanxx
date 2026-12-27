#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace stanxx {

// Finds subjects that have messages in common, without comparing each of them
// with all others. The subjects must be valid, short enough for a recursion
// over their tokens, and outlive this.
class SubjectSet {
    public:
    // In the order of their numbers.
    void add (std::string_view subject, size_t number = 0);

    // The lowest number from `first` on whose subject has messages in common.
    std::optional<size_t> findOverlap (std::string_view subject, size_t first = 0) const;

    private:
    // One token. Refers to others by their index.
    struct Node {
        std::unordered_map<std::string_view, uint32_t> next;
        // Of the subjects that end here.
        std::vector<size_t> numbers;
    };
    struct Search;
    std::vector<Node> _nodes{ 1 };
};

} // namespace stanxx
