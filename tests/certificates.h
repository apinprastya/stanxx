#pragma once

#include <cstdio>
#include <filesystem>
#include <memory>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

// Files with fresh certificates, which exist as long as this object:
// "ca" signs "server", "client" and "detailed", and "stranger" is signed by
// nobody.
class Certificates {
    public:
    Certificates () {
        std::filesystem::create_directories (_directory);
        const Pair ca = make ("ca", nullptr, nullptr);
        make ("server", &ca, "serverAuth");
        make ("client", &ca, "clientAuth");
        make ("stranger", nullptr, "clientAuth");
        make ("detailed", &ca, "clientAuth",
        { { "DC", "com" }, { "DC", "acme" }, { "C", "US" }, { "O", "Acme, Inc" },
        { "OU", "Sales" }, { "OU", "West" }, { "+CN", "bob" } },
        "URI:spiffe://acme/bob,DNS:bob.acme.com,email:bob@acme.com");
        make ("unusual", &ca, "clientAuth",
        { { "CN", "eve" }, { "emailAddress", "eve@acme.com" } });
    }
    ~Certificates () {
        std::filesystem::remove_all (_directory);
    }
    Certificates (const Certificates&)            = delete;
    Certificates& operator= (const Certificates&) = delete;

    std::string certificate (const std::string& name) const {
        return (_directory / (name + ".pem")).string ();
    }
    std::string key (const std::string& name) const {
        return (_directory / (name + ".key")).string ();
    }

    private:
    template <auto function> struct Free {
        void operator() (auto* object) const {
            function (object);
        }
    };
    struct Pair {
        std::unique_ptr<EVP_PKEY, Free<EVP_PKEY_free>> key;
        std::unique_ptr<X509, Free<X509_free>> certificate;
    };

    const std::filesystem::path _directory = std::filesystem::temp_directory_path () /
    ("stanxx_certificates_" + std::to_string (::getpid ()));

    static void add (X509* certificate, X509* issuer, int type, const std::string& value) {
        X509V3_CTX context;
        X509V3_set_ctx (&context, issuer, certificate, nullptr, nullptr, 0);
        const std::unique_ptr<X509_EXTENSION, Free<X509_EXTENSION_free>> extension (
        X509V3_EXT_conf_nid (nullptr, &context, type, value.c_str ()));
        if (!extension || X509_add_ext (certificate, extension.get (), -1) != 1) {
            throw std::runtime_error ("can not make a certificate");
        }
    }

    // Attributes that start with "+" belong to the same part as the one before.
    using Subject = std::vector<std::pair<std::string, std::string>>;

    // Signs with its own key when there is no issuer.
    Pair make (const std::string& name,
    const Pair* issuer,
    const char* usage,
    Subject subject          = {},
    const std::string& names = "DNS:localhost,IP:127.0.0.1") const {
        Pair pair{ decltype (Pair::key) (EVP_EC_gen ("P-256")),
            decltype (Pair::certificate) (X509_new ()) };
        X509* certificate  = pair.certificate.get ();
        static long serial = 1;
        X509_set_version (certificate, 2);
        ASN1_INTEGER_set (X509_get_serialNumber (certificate), serial++);
        X509_gmtime_adj (X509_getm_notBefore (certificate), -3600);
        X509_gmtime_adj (X509_getm_notAfter (certificate), 24 * 3600);
        X509_set_pubkey (certificate, pair.key.get ());
        if (subject.empty ()) {
            subject = { { "CN", name } };
        }
        for (const auto& [type, value] : subject) {
            const bool samePart = type.starts_with ('+');
            X509_NAME_add_entry_by_txt (X509_get_subject_name (certificate),
            type.c_str () + samePart, MBSTRING_ASC,
            reinterpret_cast<const unsigned char*> (value.c_str ()), -1, -1,
            samePart ? -1 : 0);
        }
        X509* signer = issuer ? issuer->certificate.get () : certificate;
        X509_set_issuer_name (certificate, X509_get_subject_name (signer));
        add (certificate, signer, NID_basic_constraints,
        usage ? "critical,CA:FALSE" : "critical,CA:TRUE");
        if (usage) {
            add (certificate, signer, NID_ext_key_usage, usage);
            add (certificate, signer, NID_subject_alt_name, names);
        }
        X509_sign (certificate, issuer ? issuer->key.get () : pair.key.get (),
        EVP_sha256 ());

        const std::unique_ptr<FILE, Free<std::fclose>> certificateFile (
        std::fopen (this->certificate (name).c_str (), "w"));
        const std::unique_ptr<FILE, Free<std::fclose>> keyFile (
        std::fopen (key (name).c_str (), "w"));
        if (!certificateFile || !keyFile ||
        !PEM_write_X509 (certificateFile.get (), certificate) ||
        !PEM_write_PrivateKey (keyFile.get (), pair.key.get (), nullptr,
        nullptr, 0, nullptr, nullptr)) {
            throw std::runtime_error ("can not write a certificate");
        }
        return pair;
    }
};
