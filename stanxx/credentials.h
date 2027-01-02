#pragma once

#include "account.h"
#include "distinguished_name.h"
#include "permissions.h"
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace stanxx {

struct User {
    // Without one, nobody can log in with the name only.
    std::optional<std::string> password{};
    // Null means everything is allowed.
    std::shared_ptr<const Permissions> permissions{};
    // Not when the user is only for other kinds of connections.
    bool enabled = true;
    std::string account{ Accounts::GLOBAL };
    // The same as `enabled` for clients with WebSocket. Their credentials have it there.
    bool enabledForWebSocket = true;
};

// What a client sent to log in.
struct Login {
    std::optional<std::string> user;
    std::optional<std::string> password;
    std::optional<std::string> token;
    // Null without a certificate.
    const CertificateNames* certificate{};
    // A public key, and what its owner made from the nonce.
    std::optional<std::string> key{};
    std::optional<std::string> signature{};
    std::string_view nonce{};
};

// A login whose password is still to be checked.
struct LoginCheck {
    // Null when the server has no list of users.
    const User* user{};
    // Refused whatever the password is.
    bool refused{};
    // Nothing when no password is needed.
    std::optional<std::string> wanted;
    std::string given;

    // The password is encrypted with bcrypt. Checking that takes about a tenth
    // of a second, on purpose, so it must not happen on a thread that serves
    // other clients.
    bool isSlow () const;
    // Can be called from any thread.
    bool passes () const;
};

// What clients must log in with: a token, a user with a password, one of
// several users, or nothing. Users have a password or a key. Passwords and tokens can be encrypted with bcrypt.
struct Credentials {
    std::optional<std::string> user;
    std::optional<std::string> password;
    std::optional<std::string> token;

    // Excludes the above.
    std::map<std::string, User, std::less<>> users{};
    // The same, but their names are public keys (U...), and they must sign a nonce.
    std::map<std::string, User, std::less<>> keyUsers{};
    // Clients that do not log in are this user, by name or key.
    std::string defaultUser{};
    // The name of the user is in the certificate of the client. Only for `users`.
    bool fromCertificate{};

    // Takes over the login that `other` has. The kinds exclude each other, so
    // this also drops the other kinds.
    void overrideWith (const Credentials& other);

    bool required () const {
        return user || password || token || hasUsers ();
    }
    bool hasUsers () const {
        return !users.empty () || !keyUsers.empty ();
    }
    // The name or key of a user from `check ()`. Empty for null.
    std::string_view nameOf (const User* user) const;
    bool hasEncrypted () const;

    LoginCheck check (const Login& login) const;

    private:
    LoginCheck checkUsers (const Login& login) const;
    LoginCheck checkKey (const Login& login, const std::string& key) const;
    const User* findUser (const CertificateNames& names) const;
};

// Looks like it was made by bcrypt, so it is not compared as plain text.
bool isEncrypted (std::string_view password);
// It is also complete.
bool isValidEncrypted (std::string_view password);

} // namespace stanxx
