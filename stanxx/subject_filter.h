#pragma once

#include "subject.h"
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace stanxx {

// Which messages somebody wants, as any number of subscription subjects that
// must be valid. Without any, all of them.
class SubjectFilter {
    public:
    explicit SubjectFilter (std::vector<std::string> subjects = {})
    : _subjects (std::move (subjects)) {
        for (const auto& subject : _subjects) {
            _isEverything = _isEverything || subject == ">";
            if (!hasWildcards (subject)) {
                _names.insert (subject);
            } else {
                _patterns.push_back (subject);
                _tree.insert (subject, 0);
            }
        }
        _isEverything = _isEverything || _subjects.empty ();
    }

    const std::vector<std::string>& subjects () const {
        return _subjects;
    }
    bool isEverything () const {
        return _isEverything;
    }
    bool isWithoutWildcards () const {
        return !_isEverything && _patterns.empty ();
    }

    bool matches (std::string_view subject) const {
        if (_isEverything || (!_names.empty () && _names.contains (subject))) {
            return true;
        }
        // For a few this is faster than the tree.
        constexpr size_t FEW = 4;
        if (_patterns.size () <= FEW) {
            return std::ranges::any_of (_patterns, [subject] (const auto& pattern) {
                return matchesPattern (subject, pattern);
            });
        }
        bool result = false;
        _tree.matchTokens (
        splitTokens (subject), [&result] (char) { result = true; });
        return result;
    }

    private:
    std::vector<std::string> _subjects;
    bool _isEverything{};
    std::unordered_set<std::string, SubjectHash, std::equal_to<>> _names;
    std::vector<std::string> _patterns;
    SubjectTree<char> _tree;
};

} // namespace stanxx
