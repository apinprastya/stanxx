#include "tls.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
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
