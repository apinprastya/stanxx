#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// The subject of a certificate, such as "CN=bob,OU=sales,O=acme".
struct DistinguishedName {
    struct Attribute {
        std::string type;
        std::string value;
    };
    // The most specific part comes first. A part can have several attributes,
    // written as "CN=bob+UID=7", whose order does not matter.
    using Part = std::vector<Attribute>;
    std::vector<Part> parts;

    // Reads the format of RFC 4514. Returns nothing when it is not valid.
    static std::optional<DistinguishedName> parse (std::string_view text);

    bool equals (const DistinguishedName& other) const;
    // The parts can be in another order.
    bool hasSameParts (const DistinguishedName& other) const;
};

// Everything in a certificate that can be the name of a user.
struct CertificateNames {
    // Mail addresses, then host names, then URIs.
    std::vector<std::string> alternatives;
    // Empty when it has attributes that nats-server does not know either.
    std::optional<DistinguishedName> subject;
    // The subject as Go writes it: with and without the domain (DC).
    std::vector<std::string> subjectTexts;
};

} // namespace stanxx
