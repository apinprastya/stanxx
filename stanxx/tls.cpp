#include "tls.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <unordered_map>

namespace stanxx {

namespace {

// Takes the oldest error, which is the cause of the others.
std::string takeOpenSslError () {
    const auto code = ERR_get_error ();
    ERR_clear_error ();
    if (code == 0) {
        return "unknown error";
    }
    if (const char* text = ERR_reason_error_string (code)) {
        return text;
    }
    std::array<char, 256> text{};
    ERR_error_string_n (code, text.data (), text.size ());
    return text.data ();
}

// Secure ones only, like nats-server does by default.
constexpr std::array TLS12_CIPHER_SUITES{
    std::string_view ("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"),
    std::string_view ("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"),
    std::string_view ("TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384"),
    std::string_view ("TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"),
    std::string_view ("TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256"),
    std::string_view ("TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"),
    std::string_view ("TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA"),
    std::string_view ("TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA"),
    std::string_view ("TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA"),
    std::string_view ("TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA"),
};
constexpr std::array TLS13_CIPHER_SUITES{
    std::string_view ("TLS_AES_128_GCM_SHA256"),
    std::string_view ("TLS_AES_256_GCM_SHA384"),
    std::string_view ("TLS_CHACHA20_POLY1305_SHA256"),
};

// Names as OpenSSL wants them, separated by colons.
std::string join (const auto& names, const auto& translate) {
    std::string result;
    for (const auto& name : names) {
        result += (result.empty () ? "" : ":") + std::string (translate (name));
    }
    return result;
}

std::string curveName (const std::string& name) {
    static const std::unordered_map<std::string_view, const char*> names{
        { "CurveP256", "P-256" },
        { "CurveP384", "P-384" },
        { "CurveP521", "P-521" },
    };
    const auto it = names.find (name);
    return it == names.end () ? name : it->second;
}

void loadCertificate (ssl_ctx_st* context, const TlsSettings& settings) {
    if (settings.certFile.empty () || settings.keyFile.empty ()) {
        throw TlsError ("TLS needs both a certificate and its key");
    }
    if (SSL_CTX_use_certificate_chain_file (context, settings.certFile.c_str ()) != 1) {
        throw TlsError ("can not use the certificate " + settings.certFile +
        ": " + takeOpenSslError ());
    }
    // Also checks that it belongs to the certificate.
    if (SSL_CTX_use_PrivateKey_file (
        context, settings.keyFile.c_str (), SSL_FILETYPE_PEM) != 1) {
        throw TlsError (
        "can not use the key " + settings.keyFile + ": " + takeOpenSslError ());
    }
}

void loadAuthorities (ssl_ctx_st* context, const std::string& caFile) {
    if (caFile.empty ()) {
        SSL_CTX_set_default_verify_paths (context);
        return;
    }
    // The names tell clients which of their certificates fits.
    auto* names = SSL_load_client_CA_file (caFile.c_str ());
    SSL_CTX_set_client_CA_list (context, names);
    if (!names || SSL_CTX_load_verify_locations (context, caFile.c_str (), nullptr) != 1) {
        throw TlsError ("can not use the certificate authorities in " + caFile +
        ": " + takeOpenSslError ());
    }
    // Everything in the file is trusted, not only authorities at the top.
    X509_VERIFY_PARAM_set_flags (SSL_CTX_get0_param (context), X509_V_FLAG_PARTIAL_CHAIN);
}

void selectAlgorithms (ssl_ctx_st* context, const TlsSettings& settings) {
    const auto known = [] (const auto& all, std::string_view name) {
        return std::ranges::find (all, name) != all.end ();
    };
    // TLS 1.3 has suites of its own, which always stay on, as in nats-server.
    std::vector<std::string> suites;
    for (const auto& name : settings.cipherSuites) {
        if (known (TLS12_CIPHER_SUITES, name)) {
            suites.push_back (name);
        } else if (!known (TLS13_CIPHER_SUITES, name)) {
            throw TlsError ("unknown or insecure cipher suite: " + name);
        }
    }
    if (settings.cipherSuites.empty ()) {
        suites.assign (TLS12_CIPHER_SUITES.begin (), TLS12_CIPHER_SUITES.end ());
    }
    const bool only13 = settings.onlyTls13 || suites.empty ();
    SSL_CTX_set_min_proto_version (context, only13 ? TLS1_3_VERSION : TLS1_2_VERSION);
    // From fast to slow. Clients that are slow with AES get the last one.
    SSL_CTX_set_ciphersuites (
    context, "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256");
    if (!suites.empty ()) {
        const std::string list = join (suites, [] (const std::string& name) {
            return OPENSSL_cipher_name (name.c_str ());
        });
        if (SSL_CTX_set_cipher_list (context, list.c_str ()) != 1) {
            throw TlsError ("can not use the cipher suites: " + takeOpenSslError ());
        }
    }
    if (!settings.curves.empty ()) {
        const std::string list = join (settings.curves, curveName);
        if (SSL_CTX_set1_groups_list (context, list.c_str ()) != 1) {
            ERR_clear_error ();
            throw TlsError (
            "this version of OpenSSL does not know all of these curves: " + list);
        }
    }
}

} // namespace

void TlsContext::Free::operator() (ssl_ctx_st* context) const {
    SSL_CTX_free (context);
}

TlsContext::TlsContext (TlsSettings settings)
: _settings (std::move (settings)), _context (SSL_CTX_new (TLS_server_method ())) {
    using enum TlsSettings::ClientCertificate;
    // Nobody could connect, because clients only send a certificate when asked.
    if (!_settings.pinnedKeys.empty () && _settings.clientCertificate == Ignored) {
        throw TlsError ("pinned_certs needs verify to be true or optional");
    }
    auto* context = _context.get ();
    if (!context) {
        throw TlsError ("can not start OpenSSL: " + takeOpenSslError ());
    }
    ERR_clear_error ();
    // The default would ask on the terminal.
    SSL_CTX_set_default_passwd_cb (
    context, [] (char*, int, int, void*) { return 0; });
    SSL_CTX_set_options (context,
    SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_COMPRESSION | SSL_OP_NO_TICKET |
    SSL_OP_CIPHER_SERVER_PREFERENCE | SSL_OP_PRIORITIZE_CHACHA);
    // Without sessions to resume, every connection shows its certificate.
    SSL_CTX_set_session_cache_mode (context, SSL_SESS_CACHE_OFF);
    SSL_CTX_set_num_tickets (context, 0);
    SSL_CTX_set_mode (context, SSL_MODE_RELEASE_BUFFERS);
    selectAlgorithms (context, _settings);
    loadCertificate (context, _settings);
    if (_settings.clientCertificate != Ignored) {
        loadAuthorities (context, _settings.caFile);
        SSL_CTX_set_verify (context,
        _settings.clientCertificate == Required ? SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT :
                                                  SSL_VERIFY_PEER,
        nullptr);
    } else if (!_settings.caFile.empty ()) {
        // Not used, but a wrong file is a mistake all the same.
        loadAuthorities (context, _settings.caFile);
    }
}

// Connects OpenSSL directly to the buffers of a session.
struct TlsIo {
    static int read (BIO* bio, char* data, size_t size, size_t* used) {
        auto& input = session (bio)._input;
        BIO_clear_retry_flags (bio);
        *used = std::min (size, input.size ());
        if (*used == 0) {
            BIO_set_retry_read (bio);
            return 0;
        }
        std::memcpy (data, input.data (), *used);
        input.remove_prefix (*used);
        return 1;
    }
    static int write (BIO* bio, const char* data, size_t size, size_t* used) {
        BIO_clear_retry_flags (bio);
        session (bio)._output.append ({ data, size });
        *used = size;
        return 1;
    }
    static long control (BIO*, int command, long, void*) {
        return command == BIO_CTRL_FLUSH ? 1 : 0;
    }
    static BIO* make (TlsSession& session) {
        static BIO_METHOD* const method = [] {
            auto* result = BIO_meth_new (
            BIO_get_new_index () | BIO_TYPE_SOURCE_SINK, "stanxx buffers");
            BIO_meth_set_read_ex (result, read);
            BIO_meth_set_write_ex (result, write);
            BIO_meth_set_ctrl (result, control);
            return result;
        }();
        BIO* bio = BIO_new (method);
        BIO_set_data (bio, &session);
        BIO_set_init (bio, 1);
        return bio;
    }

    private:
    static TlsSession& session (BIO* bio) {
        return *static_cast<TlsSession*> (BIO_get_data (bio));
    }
};

void TlsSession::Free::operator() (ssl_st* session) const {
    SSL_free (session);
}

TlsSession::TlsSession (const TlsContext& context)
: _context (context), _session (SSL_new (context._context.get ())) {
    if (!_session) {
        throw TlsError ("can not start a TLS session: " + takeOpenSslError ());
    }
    BIO* bio = TlsIo::make (*this);
    SSL_set_bio (_session.get (), bio, bio);
    SSL_set_accept_state (_session.get ());
}

void TlsSession::fail (std::string error) {
    _ended = true;
    _error = std::move (error);
}

bool TlsSession::handshake () {
    if (_ready || _ended) {
        return !_ended;
    }
    if (!_started && !_input.empty ()) {
        // OpenSSL would answer with an alert, which such a client can not read.
        if (_input.front () != FIRST_BYTE) {
            fail ("the client did not start with a TLS handshake");
            return false;
        }
        _started = true;
    }
    // Old errors of other sessions would confuse SSL_get_error ().
    ERR_clear_error ();
    const int result = SSL_do_handshake (_session.get ());
    if (result == 1) {
        if (!hasPinnedKey ()) {
            fail ("the key of the client is not one of the pinned ones");
            return false;
        }
        _ready = true;
        return true;
    }
    if (SSL_get_error (_session.get (), result) == SSL_ERROR_WANT_READ) {
        return true;
    }
    fail (takeOpenSslError ());
    return false;
}

std::optional<size_t> TlsSession::read (std::span<char> buffer) {
    if (_ended) {
        return std::nullopt;
    }
    ERR_clear_error ();
    size_t size = 0;
    const int result =
    SSL_read_ex (_session.get (), buffer.data (), buffer.size (), &size);
    if (result == 1) {
        return size;
    }
    switch (SSL_get_error (_session.get (), result)) {
    case SSL_ERROR_WANT_READ: return 0;
    case SSL_ERROR_ZERO_RETURN: return std::nullopt;
    default: fail (takeOpenSslError ()); return std::nullopt;
    }
}

void TlsSession::write (std::string_view data) {
    // At once, because growing step by step copies everything again. Records of
    // up to 16 KB get some bytes of their own.
    _output.reserve (data.size () + (data.size () / 16384 + 1) * 64);
    ERR_clear_error ();
    size_t size = 0;
    if (SSL_write_ex (_session.get (), data.data (), data.size (), &size) != 1) {
        fail (takeOpenSslError ());
    }
}

bool TlsSession::close () {
    if (!isOpen ()) {
        return false;
    }
    _ended = true;
    ERR_clear_error ();
    SSL_shutdown (_session.get ());
    return true;
}

namespace {

std::string toText (const ASN1_STRING* value) {
    unsigned char* text = nullptr;
    const int size      = ASN1_STRING_to_UTF8 (&text, value);
    if (size < 0) {
        ERR_clear_error ();
        return {};
    }
    std::string result (reinterpret_cast<char*> (text), size);
    OPENSSL_free (text);
    return result;
}

// The types that nats-server knows, in the order in which Go writes them.
struct AttributeType {
    int id;
    const char* name;
};
constexpr std::array ATTRIBUTE_TYPES{
    AttributeType{ NID_serialNumber, "SERIALNUMBER" },
    AttributeType{ NID_commonName, "CN" },
    AttributeType{ NID_postalCode, "POSTALCODE" },
    AttributeType{ NID_streetAddress, "STREET" },
    AttributeType{ NID_stateOrProvinceName, "ST" },
    AttributeType{ NID_localityName, "L" },
    AttributeType{ NID_organizationalUnitName, "OU" },
    AttributeType{ NID_organizationName, "O" },
    AttributeType{ NID_countryName, "C" },
    AttributeType{ NID_domainComponent, "DC" },
};

std::string escaped (const std::string& value) {
    std::string result;
    for (size_t i = 0; i < value.size (); i++) {
        const bool isEdge = i == 0 || i == value.size () - 1;
        if (std::string_view (",+\"\\<>;").find (value[i]) != std::string_view::npos ||
        (value[i] == ' ' && isEdge) || (value[i] == '#' && i == 0)) {
            result += '\\';
        }
        result += value[i];
    }
    return result;
}

std::optional<DistinguishedName> readName (const X509_NAME* name) {
    DistinguishedName result;
    int previousPart = -1;
    for (int i = X509_NAME_entry_count (name) - 1; i >= 0; i--) {
        const auto* entry = X509_NAME_get_entry (name, i);
        const int id      = OBJ_obj2nid (X509_NAME_ENTRY_get_object (entry));
        const auto type = std::ranges::find (ATTRIBUTE_TYPES, id, &AttributeType::id);
        if (type == ATTRIBUTE_TYPES.end ()) {
            return std::nullopt;
        }
        if (result.parts.empty () || X509_NAME_ENTRY_set (entry) != previousPart) {
            result.parts.emplace_back ();
            previousPart = X509_NAME_ENTRY_set (entry);
        }
        result.parts.back ().push_back (
        { type->name, toText (X509_NAME_ENTRY_get_data (entry)) });
    }
    return result;
}

// As Go writes it: attributes of the same type together, in a fixed order.
std::vector<std::string> nameTexts (const X509_NAME* name) {
    std::string subject, domain;
    for (const auto& [id, type] : ATTRIBUTE_TYPES) {
        std::string part;
        for (int i = X509_NAME_get_index_by_NID (name, id, -1); i >= 0;
             i     = X509_NAME_get_index_by_NID (name, id, i)) {
            const std::string value =
            toText (X509_NAME_ENTRY_get_data (X509_NAME_get_entry (name, i)));
            if (id == NID_domainComponent) {
                domain += ",DC=" + value;
            } else if (part.empty () || id == NID_commonName || id == NID_serialNumber) {
                // Of these two it only knows the last one.
                part = std::string (type) + "=" + escaped (value);
            } else {
                part += "+" + std::string (type) + "=" + escaped (value);
            }
        }
        if (!part.empty ()) {
            subject += (subject.empty () ? "" : ",") + part;
        }
    }
    std::vector<std::string> result;
    if (!domain.empty ()) {
        result.push_back (subject + domain);
    }
    result.push_back (subject);
    return result;
}

} // namespace

namespace {

// SHA-256 as hexadecimal digits.
std::string toHex (const std::array<unsigned char, EVP_MAX_MD_SIZE>& hash, size_t size) {
    std::string result;
    for (size_t i = 0; i < size; i++) {
        result += "0123456789abcdef"[hash[i] >> 4];
        result += "0123456789abcdef"[hash[i] & 15];
    }
    return result;
}

ConnectionInfo::Certificate describeCertificate (const X509* certificate) {
    std::array<unsigned char, EVP_MAX_MD_SIZE> hash{};
    unsigned int size = 0;
    X509_digest (certificate, EVP_sha256 (), hash.data (), &size);
    const std::string whole = toHex (hash, size);

    unsigned char* key = nullptr;
    const int keySize = i2d_X509_PUBKEY (X509_get_X509_PUBKEY (certificate), &key);
    std::string keyHash;
    if (keySize > 0) {
        EVP_Digest (key, static_cast<size_t> (keySize), hash.data (), &size,
        EVP_sha256 (), nullptr);
        keyHash = toHex (hash, size);
    }
    OPENSSL_free (key);
    return { nameTexts (X509_get_subject_name (certificate)).back (), keyHash, whole };
}

} // namespace

void TlsSession::describe (ConnectionInfo& info) const {
    if (!_ready) {
        return;
    }
    const std::string_view version = SSL_get_version (_session.get ());
    info.tlsVersion                = version.substr (version.find ('v') + 1);
    if (const auto* cipher = SSL_get_current_cipher (_session.get ())) {
        info.tlsCipherSuite = SSL_CIPHER_standard_name (cipher);
    }
    if (const X509* own = SSL_get0_peer_certificate (_session.get ())) {
        info.certificates.push_back (describeCertificate (own));
        // On the side of the server, this is without the first one.
        const auto* others = SSL_get_peer_cert_chain (_session.get ());
        for (int i = 0; i < sk_X509_num (others); i++) {
            info.certificates.push_back (describeCertificate (sk_X509_value (others, i)));
        }
    }
}

std::optional<CertificateNames> TlsSession::certificateNames () const {
    const X509* certificate = SSL_get0_peer_certificate (_session.get ());
    if (!certificate) {
        return std::nullopt;
    }
    CertificateNames result;
    if (auto* names = static_cast<GENERAL_NAMES*> (
        X509_get_ext_d2i (certificate, NID_subject_alt_name, nullptr, nullptr))) {
        for (const int type : { GEN_EMAIL, GEN_DNS, GEN_URI }) {
            for (int i = 0; i < sk_GENERAL_NAME_num (names); i++) {
                const GENERAL_NAME* name = sk_GENERAL_NAME_value (names, i);
                if (name->type == type) {
                    result.alternatives.push_back (toText (name->d.ia5));
                }
            }
        }
        GENERAL_NAMES_free (names);
    }
    const X509_NAME* subject = X509_get_subject_name (certificate);
    result.subject           = readName (subject);
    result.subjectTexts      = nameTexts (subject);
    return result;
}

bool TlsSession::hasPinnedKey () const {
    const auto& pinned = _context.settings ().pinnedKeys;
    if (pinned.empty ()) {
        return true;
    }
    const X509* certificate = SSL_get0_peer_certificate (_session.get ());
    if (!certificate) {
        return false;
    }
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned size      = 0;
    unsigned char* key = nullptr;
    const int length = i2d_X509_PUBKEY (X509_get_X509_PUBKEY (certificate), &key);
    if (length <= 0) {
        return false;
    }
    EVP_Digest (key, length, digest.data (), &size, EVP_sha256 (), nullptr);
    OPENSSL_free (key);
    std::string text;
    for (unsigned i = 0; i < size; i++) {
        text += "0123456789abcdef"[digest[i] >> 4];
        text += "0123456789abcdef"[digest[i] & 15];
    }
    return pinned.contains (text);
}

} // namespace stanxx
