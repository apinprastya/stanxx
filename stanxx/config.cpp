#include "config.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>

namespace stanxx {

namespace {

constexpr int MAX_DEPTH = 32;

std::string toLower (std::string_view text) {
    std::string result (text);
    std::ranges::transform (
    result, result.begin (), [] (unsigned char c) { return std::tolower (c); });
    return result;
}

bool isDigit (char c) {
    return c >= '0' && c <= '9';
}

bool isSpace (char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

class Parser {
    public:
    Parser (std::string_view text, const std::string& fileName, const Environment& environment, int depth)
    : _text (text), _fileName (fileName), _environment (environment), _depth (depth) {
    }

    ConfigValue::Map parse () {
        ConfigValue::Map map;
        skipSpace ();
        // Like JSON, the whole file may be in braces.
        const bool braces = accept ('{');
        parseEntries (map, braces);
        skipSpace ();
        if (!atEnd ()) {
            fail ("unexpected text after the end");
        }
        return map;
    }

    private:
    std::string_view _text;
    const std::string& _fileName;
    const Environment& _environment;
    // Of includes, variables and braces together.
    int _depth;
    size_t _at{};
    size_t _line{ 1 };
    // The maps around the current position, where variables are looked up.
    std::vector<ConfigValue::Map*> _scopes;

    std::string position () const {
        return _fileName + ":" + std::to_string (_line);
    }
    [[noreturn]] void fail (const std::string& message) const {
        throw ConfigError (position () + ": " + message);
    }

    bool atEnd () const {
        return _at >= _text.size ();
    }
    char peek () const {
        return atEnd () ? '\0' : _text[_at];
    }
    char next () {
        const char c = peek ();
        if (c == '\n') {
            _line++;
        }
        _at++;
        return c;
    }
    bool accept (char c) {
        if (atEnd () || peek () != c) {
            return false;
        }
        next ();
        return true;
    }

    bool atComment () const {
        return peek () == '#' || _text.substr (_at, 2) == "//";
    }
    void skipComment () {
        while (!atEnd () && peek () != '\n') {
            next ();
        }
    }
    void skipBlanks () {
        while (peek () == ' ' || peek () == '\t') {
            next ();
        }
    }
    // Also skips comments.
    void skipSpace () {
        while (!atEnd () && (isSpace (peek ()) || atComment ())) {
            atComment () ? skipComment () : static_cast<void> (next ());
        }
    }

    // After an entry of a map or an array.
    void parseSeparator (char closing, char extraSeparator) {
        skipBlanks ();
        if (atComment ()) {
            skipComment ();
        }
        if (atEnd () || (closing != '\0' && peek () == closing)) {
            return;
        }
        const char c = peek ();
        if (c != '\n' && c != '\r' && c != ',' && c != extraSeparator) {
            fail (std::string ("expected a new line or a comma, but got '") + c + "'");
        }
        next ();
    }

    void parseEntries (ConfigValue::Map& map, bool braces) {
        _scopes.push_back (&map);
        while (true) {
            skipSpace ();
            if (braces && accept ('}')) {
                break;
            }
            if (atEnd ()) {
                if (braces) {
                    fail ("missing '}'");
                }
                break;
            }
            parseEntry (map);
            parseSeparator (braces ? '}' : '\0', ';');
        }
        _scopes.pop_back ();
    }

    void parseEntry (ConfigValue::Map& map) {
        const std::string where = position ();
        const bool quoted       = peek () == '"' || peek () == '\'';
        const std::string key   = parseKey ();
        if (!quoted && toLower (key) == "include" && (peek () == ' ' || peek () == '\t')) {
            include (map);
            return;
        }
        skipSpace ();
        if (peek () == '=' || peek () == ':') {
            next ();
        }
        skipBlanks ();
        ConfigValue value = parseValue ();
        value.position    = where;
        map.insert_or_assign (key, std::move (value));
    }

    std::string parseKey () {
        if (peek () == '"' || peek () == '\'') {
            const char quote   = next ();
            const size_t start = _at;
            while (!atEnd () && peek () != quote) {
                next ();
            }
            const std::string key (_text.substr (start, _at - start));
            if (!accept (quote)) {
                fail ("missing quote after a name");
            }
            return key;
        }
        const size_t start = _at;
        while (!atEnd () && !isSpace (peek ()) && peek () != '=' && peek () != ':') {
            next ();
        }
        if (_at == start) {
            fail (std::string ("expected a name, but got '") + peek () + "'");
        }
        return std::string (_text.substr (start, _at - start));
    }

    void include (ConfigValue::Map& map) {
        skipBlanks ();
        const ConfigValue name = parseValue ();
        const auto* fileName   = std::get_if<std::string> (&name.data);
        if (!fileName) {
            fail ("include needs a file name");
        }
        const auto path = std::filesystem::path (_fileName).parent_path () / *fileName;
        for (auto& [key, value] : parseFile (path.string (), _environment, nested ())) {
            map.insert_or_assign (key, std::move (value));
        }
    }

    int nested () const {
        if (_depth >= MAX_DEPTH) {
            fail ("nested too deeply");
        }
        return _depth + 1;
    }

    ConfigValue parseValue () {
        ConfigValue value;
        value.position = position ();
        switch (peek ()) {
        case '{': {
            next ();
            _depth = nested ();
            ConfigValue::Map map;
            parseEntries (map, true);
            value.data = std::move (map);
            _depth--;
            break;
        }
        case '[': {
            next ();
            _depth     = nested ();
            value.data = parseArray ();
            _depth--;
            break;
        }
        case '(': value.data = parseBlock (); break;
        case '"':
            next ();
            value.data = parseString ('"');
            break;
        case '\'':
            next ();
            value.data = parseString ('\'');
            break;
        default: value.data = parseWord (); break;
        }
        return value;
    }

    ConfigValue::Array parseArray () {
        ConfigValue::Array array;
        while (true) {
            skipSpace ();
            if (accept (']')) {
                return array;
            }
            if (atEnd ()) {
                fail ("missing ']'");
            }
            array.push_back (parseValue ());
            parseSeparator (']', ',');
        }
    }

    // Everything between "(" and a line with only ")".
    std::string parseBlock () {
        next ();
        const size_t start = _at;
        while (!atEnd ()) {
            if (next () == '\n' && peek () == ')') {
                const size_t end = _at;
                next ();
                if (atEnd () || peek () == '\n' || peek () == '\r') {
                    return std::string (_text.substr (start, end - start));
                }
            }
        }
        fail ("missing ')' on its own line");
    }

    std::string parseString (char quote) {
        std::string text;
        while (!atEnd ()) {
            const char c = next ();
            if (c == quote) {
                return text;
            }
            text += c == '\\' && quote == '"' ? parseEscape () : c;
        }
        fail ("missing quote after a text");
    }

    char parseEscape () {
        switch (const char c = next ()) {
        case 't': return '\t';
        case 'n': return '\n';
        case 'r': return '\r';
        case '"':
        case '\\': return c;
        case 'x': {
            const std::string_view digits =
            _text.substr (std::min (_at, _text.size ()), 2);
            unsigned value{};
            const auto [stop, error] = std::from_chars (
            digits.data (), digits.data () + digits.size (), value, 16);
            if (digits.size () != 2 || error != std::errc () ||
            stop != digits.data () + digits.size ()) {
                fail ("expected two hexadecimal digits after \\x");
            }
            _at += 2;
            return static_cast<char> (value);
        }
        default: fail ("unknown escape character after \\");
        }
    }

    // A value without quotes: a number, a boolean, a variable or a text.
    decltype (ConfigValue::data) parseWord () {
        std::string word;
        bool escaped = false;
        while (!atEnd () && !isSpace (peek ()) &&
        std::string_view (",;]}").find (peek ()) == std::string_view::npos) {
            const char c = next ();
            escaped |= c == '\\';
            word += c == '\\' ? parseEscape () : c;
        }
        if (word.empty ()) {
            fail ("expected a value");
        }
        if (escaped) {
            return word;
        }
        if (word[0] == '$') {
            return lookUp (word);
        }
        const std::string lower = toLower (word);
        if (lower == "true" || lower == "yes" || lower == "on") {
            return true;
        }
        if (lower == "false" || lower == "no" || lower == "off") {
            return false;
        }
        if (isDigit (word[0]) || word[0] == '-') {
            if (auto number = parseNumber (lower)) {
                return *number;
            }
        }
        // Also for "1.".
        const bool brokenFraction =
        word.find_first_not_of ("0123456789") == word.size () - 1 && word.back () == '.';
        if (word[0] == '-' || word[0] == '.' || brokenFraction) {
            fail ("not a number: " + word);
        }
        return word;
    }

    // Nothing when it is something else, such as an address or a duration.
    std::optional<decltype (ConfigValue::data)> parseNumber (const std::string& word) const {
        int64_t number{};
        const char* end          = word.data () + word.size ();
        const auto [stop, error] = std::from_chars (word.data (), end, number);
        if (error == std::errc::result_out_of_range) {
            fail ("the number is too big: " + word);
        }
        if (error != std::errc ()) {
            return std::nullopt;
        }
        if (stop == end) {
            return number;
        }
        if (*stop == '.') {
            double fraction{};
            const auto [fractionStop, fractionError] =
            std::from_chars (word.data (), end, fraction, std::chars_format::fixed);
            if (fractionError == std::errc () && fractionStop == end &&
            isDigit (end[-1])) {
                return fraction;
            }
            return std::nullopt;
        }
        // "k" is 1000, and "kb", "ki" and "kib" are 1024.
        const size_t power          = std::string_view ("kmgtpe").find (*stop);
        const std::string_view rest = std::string_view (stop, end).substr (1);
        if (power == std::string_view::npos ||
        (!rest.empty () && rest != "b" && rest != "i" && rest != "ib")) {
            return std::nullopt;
        }
        for (size_t i = 0; i <= power; i++) {
            if (__builtin_mul_overflow (number, rest.empty () ? 1000 : 1024, &number)) {
                fail ("the number is too big: " + word);
            }
        }
        return number;
    }

    decltype (ConfigValue::data) lookUp (const std::string& word) {
        // An encrypted password, not a variable.
        if (word.starts_with ("$2a$")) {
            return word;
        }
        const std::string name = word.substr (1);
        for (auto scope = _scopes.rbegin (); scope != _scopes.rend (); ++scope) {
            if (const auto it = (*scope)->find (name); it != (*scope)->end ()) {
                it->second.usedAsVariable = true;
                return it->second.data;
            }
        }
        if (const char* text = _environment (name.c_str ())) {
            // Can be any value, also a number or a list.
            const std::string entry = "value=" + std::string (text);
            const std::string where = "$" + name;
            auto map = Parser (entry, where, _environment, nested ()).parse ();
            if (const auto it = map.find ("value"); it != map.end ()) {
                return std::move (it->second.data);
            }
        }
        fail ("unknown variable: " + word);
    }

    static ConfigValue::Map
    parseFile (const std::string& fileName, const Environment& environment, int depth) {
        std::ifstream file (fileName, std::ios::binary);
        if (!file || std::filesystem::is_directory (fileName)) {
            throw ConfigError ("can not read the configuration file " + fileName);
        }
        const std::string text{ std::istreambuf_iterator<char> (file), {} };
        return Parser (text, fileName, environment, depth).parse ();
    }

    friend ConfigValue::Map stanxx::parseConfigFile (const std::string&, const Environment&);
};

} // namespace

ConfigValue::Map parseConfig (std::string_view text,
const std::string& fileName,
const Environment& environment) {
    return Parser (text, fileName, environment, 0).parse ();
}

ConfigValue::Map parseConfigFile (const std::string& fileName, const Environment& environment) {
    return Parser::parseFile (fileName, environment, 0);
}

} // namespace stanxx
