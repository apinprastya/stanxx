#include "subject_set.h"
#include "subject.h"
#include <algorithm>
#include <span>

namespace stanxx {

void SubjectSet::add (std::string_view subject, size_t number) {
    uint32_t node = 0;
    for (const auto token : splitSubject (subject)) {
        const auto [it, isNew] = _nodes[node].next.try_emplace (
        token, static_cast<uint32_t> (_nodes.size ()));
        node = it->second;
        if (isNew) {
            _nodes.emplace_back ();
        }
    }
    _nodes[node].numbers.push_back (number);
}

struct SubjectSet::Search {
    const std::vector<Node>& nodes;
    size_t first;
    std::optional<size_t> found{};

    void use (const Node& node) {
        const auto it = std::ranges::lower_bound (node.numbers, first);
        if (it != node.numbers.end ()) {
            found = std::min (found.value_or (*it), *it);
        }
    }
    void useAll (const Node& node) {
        use (node);
        for (const auto& [token, next] : node.next) {
            useAll (nodes[next]);
        }
    }
    void visit (const Node& node, std::span<const std::string_view> tokens) {
        if (tokens.empty ()) {
            use (node);
            return;
        }
        const auto token = tokens.front ();
        const auto rest  = tokens.subspan (1);
        if (token == ">") {
            for (const auto& [name, next] : node.next) {
                useAll (nodes[next]);
            }
            return;
        }
        if (const auto it = node.next.find (">"); it != node.next.end ()) {
            use (nodes[it->second]);
        }
        if (token == "*") {
            for (const auto& [name, next] : node.next) {
                if (name != ">") {
                    visit (nodes[next], rest);
                }
            }
            return;
        }
        for (const auto name : { token, std::string_view ("*") }) {
            if (const auto it = node.next.find (name); it != node.next.end ()) {
                visit (nodes[it->second], rest);
            }
        }
    }
};

std::optional<size_t> SubjectSet::findOverlap (std::string_view subject, size_t first) const {
    Search search{ _nodes, first };
    search.visit (_nodes.front (), splitSubject (subject));
    return search.found;
}

} // namespace stanxx
