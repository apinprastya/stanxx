#include "distinguished_name.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <utility>

namespace stanxx {

namespace {

using Attribute = DistinguishedName::Attribute;
using Part      = DistinguishedName::Part;

bool sameAttribute (const Attribute& a, const Attribute& b) {
    return a.value == b.value &&
    std::ranges::equal (a.type, b.type, [] (unsigned char x, unsigned char y) {
        return std::tolower (x) == std::tolower (y);
    });
}

bool samePart (const Part& a, const Part& b) {
    const auto contains = [] (const Part& part, const Part& wanted) {
        return std::ranges::all_of (wanted, [&part] (const Attribute& attribute) {
            return std::ranges::any_of (part, [&attribute] (const Attribute& own) {
                return sameAttribute (own, attribute);
            });
        });
    };
    return a.size () == b.size () && contains (a, b) && contains (b, a);
}

// Reads up to one of the characters in `ends`, without the blanks around it.
// Returns nothing when an escape sequence is not valid.
std::optional<std::string> readText (std::string_view& text, std::string_view ends) {
    std::string result;
    // Blanks at the end do not count, unless they are escaped.
    size_t length = 0;
    while (!text.empty () && ends.find (text[0]) == std::string_view::npos) {
        char c = text[0];
        text.remove_prefix (1);
        if (c == '\\') {
            if (text.empty ()) {
                return std::nullopt;
            }
            c = text[0];
            if (std::string_view (" \"#+,;<=>\\").find (c) != std::string_view::npos) {
                text.remove_prefix (1);
            } else {
                unsigned char byte{};
                const std::string_view digits = text.substr (0, 2);
                const char* end               = digits.data () + digits.size ();
                if (digits.size () < 2 ||
                std::from_chars (digits.data (), end, byte, 16).ptr != end) {
                    return std::nullopt;
                }
                c = static_cast<char> (byte);
                text.remove_prefix (2);
            }
            result += c;
            length = result.size ();
        } else if (c != ' ') {
            result += c;
            length = result.size ();
        } else if (!result.empty ()) {
            result += c;
        }
    }
    result.resize (length);
    return result;
}

} // namespace

std::optional<DistinguishedName> DistinguishedName::parse (std::string_view text) {
    DistinguishedName result;
    Part part;
    while (true) {
        const auto type = readText (text, "=,+");
        // Values that start with '#' are in a binary form.
        if (!type || type->empty () || !text.starts_with ('=') || text.starts_with ("=#")) {
            return std::nullopt;
        }
        text.remove_prefix (1);
        const auto value = readText (text, ",+=");
        if (!value || text.starts_with ('=')) {
            return std::nullopt;
        }
        part.push_back ({ *type, *value });
        const char separator = text.empty () ? ',' : text[0];
        if (separator == ',') {
            result.parts.push_back (std::exchange (part, {}));
        }
        if (text.empty ()) {
            return result;
        }
        text.remove_prefix (1);
    }
}

bool DistinguishedName::equals (const DistinguishedName& other) const {
    return std::ranges::equal (parts, other.parts, samePart);
}

bool DistinguishedName::hasSameParts (const DistinguishedName& other) const {
    return parts.size () == other.parts.size () &&
    std::ranges::is_permutation (parts, other.parts, samePart);
}

} // namespace stanxx
