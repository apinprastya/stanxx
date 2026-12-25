#pragma once

#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

// What clients must log in with: a token, a user with a password, or nothing.
struct Credentials {
    std::optional<std::string> user;
    std::optional<std::string> password;
    std::optional<std::string> token;

    // Takes over the login that `other` has. The two kinds exclude each other,
    // so this also drops the other kind.
    void overrideWith (const Credentials& other) {
        if (other.token) {
            user.reset ();
            password.reset ();
            token = other.token;
        }
        if (other.user || other.password) {
            token    = other.token;
            user     = other.user ? other.user : user;
            password = other.password ? other.password : password;
        }
    }

    bool required () const {
        return user || password || token;
    }

    // Checks what a client sent. Clients may only leave out what is not needed.
    bool accept (const std::optional<std::string>& givenUser,
    const std::optional<std::string>& givenPassword,
    const std::optional<std::string>& givenToken) const {
        // Always looks at everything, so that the time does not tell which
        // part was wrong.
        const bool userMatches     = matches (user, givenUser);
        const bool passwordMatches = matches (password, givenPassword);
        const bool tokenMatches    = matches (token, givenToken);
        return userMatches & passwordMatches & tokenMatches;
    }

    private:
    // Takes the same time wherever the first difference is.
    static bool matches (const std::optional<std::string>& wanted,
    const std::optional<std::string>& given) {
        if (!wanted) {
            return true;
        }
        const std::string_view value =
        given ? std::string_view (*given) : std::string_view ();
        volatile unsigned char difference = wanted->size () != value.size ();
        for (size_t i = 0; i < value.size (); i++) {
            // The terminating zero stands in when `wanted` is shorter.
            const char expected = i < wanted->size () ? (*wanted)[i] : '\0';
            difference = difference | static_cast<unsigned char> (value[i] ^ expected);
        }
        return difference == 0;
    }
};

} // namespace stanxx
