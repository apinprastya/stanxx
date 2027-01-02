#include "credentials.h"
#include "nkey.h"
#include <algorithm>
#include <cctype>
#include <crypt.h>

namespace stanxx {

namespace {

// Takes the same time wherever the first difference is.
bool matches (std::string_view wanted, std::string_view given) {
    volatile unsigned char difference = wanted.size () != given.size ();
    for (size_t i = 0; i < given.size (); i++) {
        const char expected = i < wanted.size () ? wanted[i] : '\0';
        difference = difference | static_cast<unsigned char> (given[i] ^ expected);
    }
    return difference == 0;
}

bool matchesEncrypted (const std::string& wanted, const std::string& given) {
    // crypt would ignore everything from there on.
    if (given.find ('\0') != std::string::npos) {
        return false;
    }
    const auto memory = std::make_unique<crypt_data> ();
    // For nats-server the variants $2a$, $2x$ and $2y$ are the same as $2b$.
    std::string setting = wanted;
    setting[2]          = 'b';
    const char* result = ::crypt_r (given.c_str (), setting.c_str (), memory.get ());
    // Without the salt: crypt clears the bits of it that have no meaning.
    const auto hash = [] (std::string_view text) {
        return text.substr (std::min<size_t> (text.size (), 29));
    };
    return result && wanted.size () == 60 && matches (hash (wanted), hash (result));
}

} // namespace

bool isEncrypted (std::string_view password) {
    const auto digit = [&password] (size_t i) {
        return password[i] >= '0' && password[i] <= '9';
    };
    return password.size () >= 7 && password.starts_with ("$2") &&
    std::string_view ("abxy").find (password[2]) != std::string_view::npos &&
    password[3] == '$' && digit (4) && digit (5) && password[6] == '$';
}

bool isValidEncrypted (std::string_view password) {
    if (!isEncrypted (password) || password.size () != 60) {
        return false;
    }
    // Nobody could log in with other costs.
    const std::string_view cost = password.substr (4, 2);
    return cost >= "04" && cost <= "31" &&
    std::ranges::all_of (password.substr (7),
    [] (unsigned char c) { return std::isalnum (c) || c == '.' || c == '/'; });
}

bool LoginCheck::isSlow () const {
    return wanted && isEncrypted (*wanted);
}

bool LoginCheck::passes () const {
    // Always looks at the password, so that the time does not tell whether the
    // user exists.
    const bool right = !wanted ||
    (isEncrypted (*wanted) ? matchesEncrypted (*wanted, given) : matches (*wanted, given));
    return right && !refused;
}

void Credentials::overrideWith (const Credentials& other) {
    if (other.hasUsers ()) {
        *this = other;
        return;
    }
    if (other.required ()) {
        users.clear ();
        keyUsers.clear ();
        defaultUser.clear ();
        fromCertificate = false;
    }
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

bool Credentials::hasEncrypted () const {
    return (password && isEncrypted (*password)) || (token && isEncrypted (*token)) ||
    std::ranges::any_of (users, [] (const auto& entry) {
        return entry.second.password && isEncrypted (*entry.second.password);
    });
}

LoginCheck Credentials::check (const Login& login) const {
    if (hasUsers ()) {
        return checkUsers (login);
    }
    LoginCheck result;
    if (token) {
        result.wanted = token;
        result.given  = login.token.value_or ("");
    } else if (password) {
        result.refused = user && !matches (*user, login.user.value_or (""));
        result.wanted  = password;
        result.given   = login.password.value_or ("");
    }
    return result;
}

std::string_view Credentials::nameOf (const User* user) const {
    for (const auto* entries : { &users, &keyUsers }) {
        const auto it = std::ranges::find_if (
        *entries, [user] (const auto& entry) { return &entry.second == user; });
        if (it != entries->end ()) {
            return it->first;
        }
    }
    return "";
}

// The default user does not need to sign anything.
LoginCheck Credentials::checkKey (const Login& login, const std::string& key) const {
    LoginCheck result;
    const auto it = keyUsers.find (key);
    if (it == keyUsers.end () || !it->second.enabled) {
        result.refused = true;
        return result;
    }
    result.user = &it->second;
    if (key != defaultUser) {
        const auto publicKey = decodeKey (KeyKind::User, key);
        const auto signature = decodeSignature (login.signature.value_or (""));
        result.refused       = !publicKey || !signature ||
        !isSignedBy (*publicKey, login.nonce, *signature);
    }
    return result;
}

// A user without a password must not send one: nats-server compares it with the
// empty text, and refuses the client.
LoginCheck Credentials::checkUsers (const Login& login) const {
    const std::string name   = login.user.value_or ("");
    const bool isAnonymous   = name.empty () &&
    login.password.value_or ("").empty () && login.token.value_or ("").empty ();
    if (!keyUsers.empty ()) {
        std::string key = login.key.value_or ("");
        if (key.empty () && isAnonymous && keyUsers.contains (defaultUser)) {
            key = defaultUser;
        }
        // Nothing else counts then, not even the right password.
        if (!key.empty ()) {
            return checkKey (login, key);
        }
    }
    LoginCheck result;
    if (users.empty ()) {
        result.refused = true;
        return result;
    }
    result.given = login.password.value_or ("");
    if (fromCertificate) {
        result.user = login.certificate ? findUser (*login.certificate) : nullptr;
        result.refused = !result.user;
        // A password in the configuration is needed as well.
        result.wanted = result.user ? result.user->password.value_or ("") : "";
        return result;
    }
    if (isAnonymous && !defaultUser.empty ()) {
        result.user    = &users.at (defaultUser);
        result.refused = !result.user->enabled;
        return result;
    }
    const auto it  = users.find (name);
    result.refused = it == users.end () || !it->second.enabled ||
    (!it->second.password && name != defaultUser);
    // Any password will do when there is no such user, see passes ().
    result.user   = it == users.end () ? &users.begin ()->second : &it->second;
    result.wanted = result.user->password.value_or ("");
    return result;
}

const User* Credentials::findUser (const CertificateNames& names) const {
    const auto byName = [this] (const std::vector<std::string>& candidates) -> const User* {
        for (const auto& name : candidates) {
            const auto it = users.find (name);
            if (it != users.end () && it->second.enabled) {
                return &it->second;
            }
        }
        return nullptr;
    };
    if (const User* found = byName (names.alternatives)) {
        return found;
    }
    if (names.subject) {
        const User* reordered = nullptr;
        for (const auto& [name, user] : users) {
            const auto subject = DistinguishedName::parse (name);
            if (!subject || !user.enabled) {
                continue;
            }
            if (subject->equals (*names.subject)) {
                return &user;
            }
            if (!reordered && subject->hasSameParts (*names.subject)) {
                reordered = &user;
            }
        }
        if (reordered) {
            return reordered;
        }
    }
    return byName (names.subjectTexts);
}

} // namespace stanxx
