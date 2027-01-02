#pragma once

#include "buffer.h"
#include "connection_info.h"
#include "distinguished_name.h"
#include <chrono>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

struct ssl_ctx_st;
struct ssl_st;

namespace stanxx {

struct TlsSettings {
    std::string certFile;
    std::string keyFile;
    // Who signs the certificates of clients. Empty means the authorities that
    // this machine trusts.
    std::string caFile;
    enum class ClientCertificate { Ignored, Optional, Required };
    ClientCertificate clientCertificate{};
    // When not empty, only clients with one of these keys may connect: SHA-256
    // of the public key, in lower case hexadecimal. Not with Ignored.
    std::set<std::string> pinnedKeys;
    // Otherwise 1.2 is allowed too.
    bool onlyTls13{};
    // For TLS 1.2, with their official names. Empty means the default.
    std::vector<std::string> cipherSuites;
    // As Go names them. Empty means the default.
    std::vector<std::string> curves;

    // How long a client may take for the handshake.
    std::chrono::milliseconds timeout{ 2000 };
    // Clients may also connect without TLS.
    bool allowPlain{};
    // Clients start with the handshake, and get the INFO after it.
    bool handshakeFirst{};
    // With handshakeFirst: a client that waits this long gets the INFO before
    // the handshake after all. 0 means never.
    std::chrono::milliseconds fallbackDelay{};
};

class TlsError : public std::runtime_error {
    public:
    using std::runtime_error::runtime_error;
};

// The certificates and rules that all connections share. Can be used from any
// thread.
class TlsContext {
    public:
    // Reads the files. Throws TlsError when something is wrong with them.
    explicit TlsContext (TlsSettings settings);

    const TlsSettings& settings () const {
        return _settings;
    }

    private:
    friend class TlsSession;
    struct Free {
        void operator() (ssl_ctx_st* context) const;
    };
    TlsSettings _settings;
    std::unique_ptr<ssl_ctx_st, Free> _context;
};

// The server side of one encrypted connection. Only transforms bytes: it knows
// nothing about sockets.
class TlsSession {
    public:
    // Of every handshake. No NATS command starts with it.
    static constexpr char FIRST_BYTE = 0x16;

    explicit TlsSession (const TlsContext& context);
    TlsSession (const TlsSession&)            = delete;
    TlsSession& operator= (const TlsSession&) = delete;

    // Hands over what the client sent. It is not copied, so handshake () and
    // read () must use all of it before `data` goes away.
    void receive (std::string_view data) {
        _input = data;
    }
    // Continues the handshake. Returns false when it failed, see error ().
    // There can be output in both cases.
    bool handshake ();
    // The handshake is complete.
    bool isReady () const {
        return _ready;
    }
    // write () makes sense.
    bool isOpen () const {
        return _ready && !_ended;
    }
    // Decrypts into `buffer` and returns the size: 0 when it needs more input,
    // and nothing when the client has ended the session or broke the rules.
    std::optional<size_t> read (std::span<char> buffer);
    // Encrypts. Only when isOpen (), and that is over when it fails.
    void write (std::string_view data);
    // Says goodbye to the client. Returns false when that is not possible, or
    // was done before.
    bool close ();

    // What must be sent to the client.
    size_t outputSize () const {
        return _output.size ();
    }
    Buffer takeOutput () {
        return std::move (_output);
    }

    // Fills in what the handshake has agreed on, and the certificates of the
    // client.
    void describe (ConnectionInfo& info) const;
    // Of the client. Nothing when it has shown no certificate.
    std::optional<CertificateNames> certificateNames () const;

    const std::string& error () const {
        return _error;
    }

    private:
    friend struct TlsIo;
    struct Free {
        void operator() (ssl_st* session) const;
    };
    const TlsContext& _context;
    std::string_view _input;
    Buffer _output;
    std::unique_ptr<ssl_st, Free> _session;
    bool _started{};
    bool _ready{};
    bool _ended{};
    std::string _error;

    bool hasPinnedKey () const;
    void fail (std::string error);
};

} // namespace stanxx
