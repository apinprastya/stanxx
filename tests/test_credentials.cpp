#include "credentials.h"
#include "signing_key.h"
#include <gtest/gtest.h>

using namespace stanxx;

namespace {

// "s3cret"
const std::string ENCRYPTED =
"$2b$04$abcdefghijklmnopqrstuuLZYjhNQAOdpbzt4WxWlUHjv1wsyH5DG";

struct Tried {
    bool passes;
    const User* user;
};

Tried tryLogin (const Credentials& credentials,
std::optional<std::string> user,
std::optional<std::string> password,
std::optional<std::string> token    = {},
const CertificateNames* certificate = nullptr) {
    const auto check = credentials.check ({ user, password, token, certificate });
    return { check.passes (), check.user };
}

DistinguishedName parsed (std::string_view text) {
    const auto name = DistinguishedName::parse (text);
    EXPECT_TRUE (name) << text;
    return name.value_or (DistinguishedName{});
}

} // namespace

TEST (Credentials, RecognizesEncryptedPasswords) {
    EXPECT_TRUE (isValidEncrypted (ENCRYPTED));
    for (const auto* broken : { "$2a$11$", "$2a$11$short", "$2y$10$x" }) {
        EXPECT_TRUE (isEncrypted (broken)) << broken;
        EXPECT_FALSE (isValidEncrypted (broken)) << broken;
    }
    EXPECT_FALSE (isValidEncrypted (ENCRYPTED.substr (0, 59) + "!"));
    // Bcrypt knows costs from 4 to 31.
    for (const auto& [cost, valid] :
    std::map<std::string, bool>{ { "00", false }, { "03", false },
    { "04", true }, { "31", true }, { "32", false }, { "99", false } }) {
        EXPECT_EQ (isValidEncrypted ("$2b$" + cost + ENCRYPTED.substr (6)), valid) << cost;
    }
    for (const auto* plain :
    { "", "$2a$11", "$2c$11$abc", "$1$11$abc", "$2a$1x$abc", "x$2a$11$" }) {
        EXPECT_FALSE (isEncrypted (plain)) << plain;
    }
}

TEST (Credentials, EncryptedPasswordsOfAllKinds) {
    // The last character of the salt has bits without a meaning.
    const Credentials salt{ "bob",
        "$2b$04$abcdefghijklmnopqrstuvLZYjhNQAOdpbzt4WxWlUHjv1wsyH5DG", {} };
    EXPECT_TRUE (tryLogin (salt, "bob", "s3cret").passes);
    EXPECT_FALSE (tryLogin (salt, "bob", "s3cre").passes);
    // For nats-server all variants are the same, also with other than ASCII.
    std::string hash =
    "$2b$04$abcdefghijklmnopqrstuug2662CyBnaPTz1VhzCWKrldGERd6FOO";
    for (const char variant : { 'a', 'b', 'x', 'y' }) {
        hash[2] = variant;
        const Credentials user{ "bob", hash, {} };
        EXPECT_TRUE (tryLogin (user, "bob", "\xc2\xa3\xc3\xa9\xc3\xbf").passes) << variant;
        EXPECT_FALSE (tryLogin (user, "bob", "\xc2\xa3\xc3\xa9\xc3\xbe").passes) << variant;
    }
}

TEST (Credentials, EncryptedPasswordsAndTokens) {
    const Credentials user{ "bob", ENCRYPTED, {} };
    EXPECT_TRUE (user.hasEncrypted ());
    EXPECT_TRUE (user.check ({}).isSlow ());
    EXPECT_TRUE (tryLogin (user, "bob", "s3cret").passes);
    EXPECT_FALSE (tryLogin (user, "eve", "s3cret").passes);
    EXPECT_FALSE (tryLogin (user, "bob", "s3cre").passes);
    EXPECT_FALSE (tryLogin (user, "bob", std::string ("s3cret\0x", 8)).passes);
    EXPECT_FALSE (tryLogin (user, "bob", ENCRYPTED).passes);
    EXPECT_FALSE (tryLogin (user, "bob", {}).passes);

    const Credentials token{ {}, {}, ENCRYPTED };
    EXPECT_TRUE (token.hasEncrypted ());
    EXPECT_TRUE (tryLogin (token, {}, {}, "s3cret").passes);
    EXPECT_FALSE (tryLogin (token, {}, {}, ENCRYPTED).passes);
    EXPECT_FALSE (Credentials ({ "bob", "s3cret", {} }).hasEncrypted ());
}

TEST (Credentials, SeveralUsers) {
    Credentials credentials;
    credentials.users["bob"]  = { "b" };
    credentials.users["eve"]  = { ENCRYPTED };
    credentials.users["web"]  = { "w", {}, false };
    credentials.users["none"] = {};
    EXPECT_TRUE (credentials.required ());
    EXPECT_TRUE (credentials.hasEncrypted ());

    const auto bob = tryLogin (credentials, "bob", "b");
    EXPECT_TRUE (bob.passes);
    EXPECT_EQ (bob.user, &credentials.users["bob"]);
    EXPECT_TRUE (tryLogin (credentials, "eve", "s3cret").passes);
    EXPECT_FALSE (tryLogin (credentials, "bob", "s3cret").passes);
    EXPECT_FALSE (tryLogin (credentials, "eve", "b").passes);
    EXPECT_FALSE (tryLogin (credentials, "web", "w").passes);
    EXPECT_FALSE (tryLogin (credentials, "none", "").passes);
    EXPECT_FALSE (tryLogin (credentials, "nobody", "b").passes);
    EXPECT_FALSE (tryLogin (credentials, {}, {}).passes);
    EXPECT_FALSE (tryLogin (credentials, {}, {}, "b").passes);
}

TEST (Credentials, DefaultUser) {
    Credentials credentials;
    credentials.users["anyone"] = { ENCRYPTED };
    credentials.users["bob"]    = { "b" };
    credentials.defaultUser     = "anyone";
    const auto check            = credentials.check ({});
    EXPECT_TRUE (check.passes ());
    EXPECT_FALSE (check.isSlow ());
    EXPECT_EQ (check.user, &credentials.users["anyone"]);
    EXPECT_TRUE (tryLogin (credentials, "", "", "").passes);
    EXPECT_EQ (tryLogin (credentials, "bob", "b").user, &credentials.users["bob"]);
    // Without a password, sending one is wrong.
    credentials.users["anyone"].password.reset ();
    EXPECT_TRUE (tryLogin (credentials, "anyone", {}).passes);
    EXPECT_TRUE (tryLogin (credentials, "anyone", "").passes);
    EXPECT_FALSE (tryLogin (credentials, "anyone", "x").passes);
    // A wrong login must not become the default user.
    EXPECT_FALSE (tryLogin (credentials, "bob", {}).passes);
    EXPECT_FALSE (tryLogin (credentials, {}, "x").passes);
    EXPECT_FALSE (tryLogin (credentials, {}, {}, "x").passes);
    credentials.users["anyone"].enabled = false;
    EXPECT_FALSE (tryLogin (credentials, {}, {}).passes);
}

TEST (Credentials, UsersWithKeys) {
    const SigningKey alice (1), web (2), stranger (3);
    Credentials credentials;
    credentials.keyUsers[alice.name] = {};
    credentials.keyUsers[web.name]   = { {}, {}, false };
    EXPECT_TRUE (credentials.required ());
    EXPECT_FALSE (credentials.hasEncrypted ());

    const auto passes = [&] (const SigningKey& key, const std::string& signature) {
        Login login{ "bob", "b", {} };
        login.key       = key.name;
        login.signature = signature;
        login.nonce     = "nonce";
        const auto check = credentials.check (login);
        EXPECT_FALSE (check.isSlow ());
        EXPECT_TRUE (!check.passes () || credentials.nameOf (check.user) == key.name);
        return check.passes ();
    };
    // Once without other users, and once with them.
    for (int i = 0; i < 2; i++) {
        EXPECT_TRUE (passes (alice, alice.signature ("nonce")));
        EXPECT_TRUE (passes (alice, alice.signature ("nonce", false)));
        EXPECT_FALSE (passes (alice, alice.signature ("other")));
        EXPECT_FALSE (passes (alice, stranger.signature ("nonce")));
        EXPECT_FALSE (passes (alice, ""));
        EXPECT_FALSE (passes (alice, "?"));
        EXPECT_FALSE (passes (web, web.signature ("nonce")));
        // The right password does not help.
        EXPECT_FALSE (passes (stranger, stranger.signature ("nonce")));
        EXPECT_EQ (tryLogin (credentials, "bob", "b").passes, i == 1);
        EXPECT_FALSE (tryLogin (credentials, {}, {}).passes);
        // A key is not a name.
        EXPECT_FALSE (tryLogin (credentials, alice.name, {}).passes);
        credentials.users["bob"] = { "b" };
    }
    EXPECT_EQ (credentials.nameOf (&credentials.users["bob"]), "bob");
    EXPECT_EQ (credentials.nameOf (nullptr), "");

    credentials.defaultUser = alice.name;
    EXPECT_EQ (tryLogin (credentials, {}, {}).user, &credentials.keyUsers[alice.name]);
    EXPECT_TRUE (tryLogin (credentials, "", "").passes);
    EXPECT_TRUE (passes (alice, ""));
    EXPECT_FALSE (passes (stranger, ""));
    EXPECT_FALSE (tryLogin (credentials, "bob", "x").passes);
    EXPECT_FALSE (tryLogin (credentials, {}, {}, "x").passes);
    EXPECT_EQ (tryLogin (credentials, "bob", "b").user, &credentials.users["bob"]);

    // Keys come before certificates.
    credentials.fromCertificate = true;
    EXPECT_TRUE (passes (alice, ""));
}

TEST (Credentials, OverrideWith) {
    Credentials users;
    users.users["bob"]    = { "b" };
    users.defaultUser     = "bob";
    users.fromCertificate = true;
    users.keyUsers["U"]   = {};

    Credentials credentials{ "a", "b", {} };
    credentials.overrideWith (users);
    EXPECT_FALSE (credentials.user);
    EXPECT_EQ (credentials.users.size (), 1u);
    credentials.overrideWith ({});
    EXPECT_EQ (credentials.defaultUser, "bob");
    credentials.overrideWith ({ {}, {}, "t" });
    EXPECT_FALSE (credentials.hasUsers ());
    EXPECT_TRUE (credentials.defaultUser.empty ());
    EXPECT_FALSE (credentials.fromCertificate);
    EXPECT_EQ (credentials.token, "t");
}

TEST (Credentials, UserFromTheCertificate) {
    Credentials credentials;
    credentials.fromCertificate = true;
    CertificateNames names{ { "b@x.io", "h.x.io" }, parsed ("CN=bob,O=Acme"),
        { "CN=bob,DC=x", "CN=bob" } };
    const auto found = [&] () -> std::string {
        const auto result = tryLogin (credentials, "ignored", {}, {}, &names);
        for (const auto& [name, user] : credentials.users) {
            if (result.passes && result.user == &user) {
                return name;
            }
        }
        return "";
    };
    // From the least to the most important.
    for (const auto* name : { "CN=bob", "CN=bob,DC=x", "O=Acme,CN=bob",
         "cn=bob, o=Acme", "h.x.io", "b@x.io" }) {
        credentials.users[name]         = {};
        credentials.users["not a name"] = {};
        EXPECT_EQ (found (), name);
    }
    EXPECT_FALSE (tryLogin (credentials, "b@x.io", {}).passes);
    // Checked against nats-server v2.15.4.
    EXPECT_TRUE (tryLogin (credentials, {}, "", {}, &names).passes);
    EXPECT_FALSE (tryLogin (credentials, {}, "x", {}, &names).passes);

    credentials.users["b@x.io"].enabled = false;
    EXPECT_EQ (found (), "h.x.io");

    // Then it takes both.
    credentials.users["h.x.io"].password = "p";
    EXPECT_EQ (found (), "");
    EXPECT_TRUE (tryLogin (credentials, {}, "p", {}, &names).passes);

    names = { {}, std::nullopt, { "CN=eve" } };
    EXPECT_EQ (found (), "");
}

TEST (DistinguishedName, Parse) {
    const auto name = parsed (R"( CN = b\2Cb\+ \ , OU=a  b +UID=7,O=)");
    ASSERT_EQ (name.parts.size (), 3u);
    EXPECT_EQ (name.parts[0][0].type, "CN");
    EXPECT_EQ (name.parts[0][0].value, "b,b+  ");
    ASSERT_EQ (name.parts[1].size (), 2u);
    EXPECT_EQ (name.parts[1][0].value, "a  b");
    EXPECT_EQ (name.parts[1][1].type, "UID");
    EXPECT_EQ (name.parts[2][0].value, "");
    for (const auto* wrong : { "", "bob", "=x", "CN=a,", "CN=a,b", "CN=#04",
         "CN=a=b", "CN=\\", "CN=\\4", "CN=\\zz", "a,CN=b", "CN=\\4g" }) {
        EXPECT_FALSE (DistinguishedName::parse (wrong)) << wrong;
    }
}

TEST (DistinguishedName, Compare) {
    const auto name = parsed ("CN=bob+UID=7,OU=x,OU=y");
    EXPECT_TRUE (name.equals (parsed ("uid=7+cn=bob,ou=x,ou=y")));
    EXPECT_FALSE (name.equals (parsed ("CN=bob+UID=7,OU=y,OU=x")));
    EXPECT_TRUE (name.hasSameParts (parsed ("OU=y,CN=bob+UID=7,OU=x")));
    for (const auto* other : { "CN=bob,UID=7,OU=x,OU=y", "CN=Bob+UID=7,OU=x,OU=y",
         "CN=bob+UID=7,OU=x", "CN=bob+UID=7,OU=x,OU=x", "CN=bob+CN=bob,OU=x,OU=y" }) {
        EXPECT_FALSE (name.equals (parsed (other))) << other;
        EXPECT_FALSE (name.hasSameParts (parsed (other))) << other;
    }
}
