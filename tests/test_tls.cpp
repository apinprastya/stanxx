#include "certificates.h"
#include "running_server.h"
#include "tls.h"
#include <asio/ssl.hpp>
#include <ctime>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <openssl/ssl.h>

using namespace std::chrono_literals;
using ClientCertificate = TlsSettings::ClientCertificate;

namespace {

const Certificates& certificates () {
    static const Certificates instance;
    return instance;
}

TlsSettings settings () {
    TlsSettings result;
    result.certFile = certificates ().certificate ("server");
    result.keyFile  = certificates ().key ("server");
    return result;
}

// Changes the settings that work.
std::shared_ptr<const TlsContext> makeTls (
const std::function<void (TlsSettings&)>& change = {}) {
    TlsSettings result = settings ();
    if (change) {
        change (result);
    }
    return std::make_shared<const TlsContext> (std::move (result));
}

class RunningTlsServer : public RunningServer {
    public:
    explicit RunningTlsServer (std::shared_ptr<const TlsContext> tls,
    ConnectionLimits limits = {},
    Credentials credentials = {})
    : RunningServer (limits, 2, std::move (credentials), {}, std::move (tls)) {
    }
};

// Blocking client that uses TLS. Reads give up after 5 seconds.
class TlsClient {
    public:
    struct Settings {
        // The INFO only comes after the handshake.
        bool first{};
        // The name of its certificate.
        std::string certificate{};
        int maxVersion = TLS1_3_VERSION;
    };

    explicit TlsClient (uint16_t port) : TlsClient (port, Settings{}) {
    }
    TlsClient (uint16_t port, const Settings& settings)
    : _stream (_ioContext, _context) {
        _context.load_verify_file (certificates ().certificate ("ca"));
        SSL* ssl = _stream.native_handle ();
        SSL_set1_verify_cert_store (
        ssl, SSL_CTX_get_cert_store (_context.native_handle ()));
        SSL_set_max_proto_version (ssl, settings.maxVersion);
        if (!settings.certificate.empty ()) {
            const std::string file = certificates ().certificate (settings.certificate);
            const std::string key = certificates ().key (settings.certificate);
            SSL_use_certificate_file (ssl, file.c_str (), SSL_FILETYPE_PEM);
            SSL_use_PrivateKey_file (ssl, key.c_str (), SSL_FILETYPE_PEM);
        }
        _stream.set_verify_mode (asio::ssl::verify_peer);
        auto& socket = _stream.next_layer ();
        socket.connect ({ asio::ip::address_v4::loopback (), port });
        socket.set_option (tcp::no_delay (true));
        const timeval timeout{ 5, 0 };
        ::setsockopt (socket.native_handle (), SOL_SOCKET, SO_RCVTIMEO,
        &timeout, sizeof (timeout));
        if (!settings.first) {
            // Byte by byte, to leave the rest to TLS.
            while (!info.ends_with ('\n')) {
                char c = 0;
                asio::read (socket, asio::buffer (&c, 1));
                info += c;
            }
        }
        _stream.handshake (asio::ssl::stream_base::client);
        if (settings.first) {
            info = readLine ();
        }
    }

    void send (std::string_view data) {
        asio::write (_stream, asio::buffer (data));
    }
    void connect () {
        send ("CONNECT {\"verbose\":false,\"pedantic\":false}\r\n");
    }
    std::string read (size_t size) {
        while (_buffer.size () < size && receive ()) {
        }
        const std::string result = _buffer.substr (0, size);
        _buffer.erase (0, size);
        return result;
    }
    std::string readLine () {
        size_t end = 0;
        while ((end = _buffer.find ('\n')) == std::string::npos && receive ()) {
        }
        return read (end == std::string::npos ? _buffer.size () : end + 1);
    }
    std::string readToEnd () {
        while (receive ()) {
        }
        return std::exchange (_buffer, {});
    }
    void sync () {
        send ("PING\r\n");
        ASSERT_EQ (readLine (), "PONG\r\n");
    }
    nlohmann::json infoFields () const {
        return nlohmann::json::parse (info.substr (5));
    }
    void sendRaw (std::string_view data) {
        asio::write (_stream.next_layer (), asio::buffer (data));
    }
    SSL* native () {
        return _stream.native_handle ();
    }

    std::string info;
    // Why reading ended.
    asio::error_code error;

    private:
    asio::io_context _ioContext;
    asio::ssl::context _context{ asio::ssl::context::tls_client };
    asio::ssl::stream<tcp::socket> _stream;
    std::string _buffer;

    bool receive () {
        std::array<char, 65536> data;
        const size_t size = _stream.read_some (asio::buffer (data), error);
        _buffer.append (data.data (), size);
        return !error;
    }
};

std::string publish (const std::string& subject, const std::string& payload) {
    return "PUB " + subject + " " + std::to_string (payload.size ()) + "\r\n" +
    payload + "\r\n";
}

std::string contextError (const std::function<void (TlsSettings&)>& change) {
    try {
        makeTls (change);
    } catch (const TlsError& e) {
        return e.what ();
    }
    return "no error";
}

// The key of a certificate, as in pinned_certs.
std::string pinOf (const std::string& name) {
    const std::unique_ptr<FILE, int (*) (FILE*)> file (
    std::fopen (certificates ().certificate (name).c_str (), "r"), std::fclose);
    X509* certificate  = PEM_read_X509 (file.get (), nullptr, nullptr, nullptr);
    unsigned char* key = nullptr;
    const int size = i2d_X509_PUBKEY (X509_get_X509_PUBKEY (certificate), &key);
    std::array<unsigned char, 32> digest{};
    EVP_Digest (key, size, digest.data (), nullptr, EVP_sha256 (), nullptr);
    OPENSSL_free (key);
    X509_free (certificate);
    std::string text;
    for (const unsigned char byte : digest) {
        char hex[3];
        std::snprintf (hex, sizeof (hex), "%02x", byte);
        text += hex;
    }
    return text;
}

} // namespace

TEST (Tls, EncryptsMessages) {
    RunningTlsServer running (makeTls ());
    for (const int version : { TLS1_2_VERSION, TLS1_3_VERSION }) {
        TlsClient client (running.port, { .maxVersion = version });
        EXPECT_EQ (SSL_version (client.native ()), version);
        EXPECT_EQ (client.infoFields ()["tls_required"], true);
        EXPECT_FALSE (client.infoFields ().contains ("tls_verify"));
        client.connect ();
        client.send ("SUB a 1\r\n" + publish ("a", "hello"));
        EXPECT_EQ (client.readLine (), "MSG a 1 5\r\n");
        EXPECT_EQ (client.readLine (), "hello\r\n");
        client.sync ();
    }
}

TEST (Tls, KeepsTheOrderOfLargeAndSmallMessages) {
    RunningTlsServer running (makeTls ());
    TlsClient receiver (running.port), publisher (running.port);
    receiver.connect ();
    receiver.send ("SUB a 1\r\n");
    receiver.sync ();
    publisher.connect ();
    std::string expected;
    std::jthread thread ([&publisher] {
        for (int i = 0; i < 300; i++) {
            publisher.send (
            publish ("a", std::string (i % 10 == 0 ? 500000 : i, 'a' + i % 26)));
        }
    });
    for (int i = 0; i < 300; i++) {
        const size_t size = i % 10 == 0 ? 500000 : i;
        ASSERT_EQ (receiver.readLine (), "MSG a 1 " + std::to_string (size) + "\r\n");
        ASSERT_TRUE (receiver.read (size + 2) == std::string (size, 'a' + i % 26) + "\r\n")
        << i;
    }
}

TEST (Tls, DisconnectsASlowConsumer) {
    RunningTlsServer running (makeTls (), { .maxPending = 4 * 1024 * 1024 });
    TlsClient slow (running.port), publisher (running.port);
    slow.connect ();
    slow.send ("SUB a 1\r\n");
    slow.sync ();
    publisher.connect ();
    for (int i = 0; i < 100; i++) {
        publisher.send (publish ("a", std::string (500000, 'x')));
    }
    publisher.sync ();
    EXPECT_LT (slow.readToEnd ().size (), 100u * 500000u);
    EXPECT_TRUE (slow.error);
    EXPECT_NE (slow.error, asio::error::would_block);
}

TEST (Tls, ReportsErrorsBeforeClosing) {
    RunningTlsServer running (makeTls (), {}, { {}, {}, "secret" });
    TlsClient client (running.port);
    client.connect ();
    EXPECT_EQ (client.readToEnd (), "-ERR 'Authorization Violation'\r\n");
    // And not an unexpected end, which could be an attack.
    EXPECT_EQ (client.error, asio::error::eof);
}

TEST (Tls, TellsClientsThatTheirDataIsCorrupt) {
    RunningTlsServer running (makeTls ());
    TlsClient client (running.port);
    client.connect ();
    client.sync ();
    client.sendRaw (std::string ("\x17\x03\x03\x00\x20", 5) + std::string (32, 'x'));
    EXPECT_EQ (client.readToEnd (), "");
    EXPECT_NE (client.error.message ().find ("bad record mac"), std::string::npos)
    << client.error.message ();
}

TEST (Tls, TheLoginTimeStartsAfterTheHandshake) {
    RunningTlsServer running (makeTls (), { .loginTimeout = 100ms }, { {}, {}, "secret" });
    TlsClient client (running.port);
    EXPECT_EQ (client.readToEnd (), "-ERR 'Authentication Timeout'\r\n");
}

TEST (Tls, ClosesClientsWithoutTls) {
    RunningTlsServer running (makeTls ([] (TlsSettings& s) { s.timeout = 200ms; }));
    TestSocket plain (running.port);
    EXPECT_EQ (plain.readToEnd (), "");
    EXPECT_TRUE (plain.closedByServer ());
    TestSocket silent (running.port, "");
    EXPECT_EQ (silent.readToEnd (), "");
    EXPECT_TRUE (silent.closedByServer ());
}

TEST (Tls, RefusesClientsOverTheLimitWithoutTls) {
    RunningTlsServer running (makeTls (), { .maxConnections = 1 });
    TlsClient first (running.port);
    TestSocket second (running.port, "");
    EXPECT_EQ (second.readToEnd (), "-ERR 'maximum connections exceeded'\r\n");
}

TEST (Tls, CanAlsoAllowPlainClients) {
    RunningTlsServer running (makeTls ([] (TlsSettings& s) {
        s.allowPlain = true;
        s.timeout    = 100ms;
    }));
    TlsClient encrypted (running.port);
    EXPECT_EQ (encrypted.infoFields ()["tls_available"], true);
    EXPECT_FALSE (encrypted.infoFields ().contains ("tls_required"));
    encrypted.connect ();
    encrypted.send ("SUB a 1\r\n");
    encrypted.sync ();
    TestSocket plain (running.port);
    plain.send (publish ("a", "x"));
    EXPECT_EQ (encrypted.readLine (), "MSG a 1 1\r\n");
    // Says nothing until the server gives up waiting for a handshake.
    TestSocket late (running.port, "");
    std::this_thread::sleep_for (200ms);
    late.send ("CONNECT {\"verbose\":false}\r\n");
    late.sync ();
}

// They once kept a thread busy until the time for the handshake was over.
TEST (Tls, ClientsThatLeaveAtOnceCostNothing) {
    RunningTlsServer running (makeTls ([] (TlsSettings& s) {
        s.allowPlain = true;
        s.timeout    = 60s;
    }));
    asio::io_context ioContext;
    for (int i = 0; i < 3000; i++) {
        tcp::socket socket (ioContext);
        socket.connect ({ asio::ip::address_v4::loopback (), running.port });
        // Closing resets the connection, so that sending the INFO can fail. The
        // destructor would not do that.
        socket.set_option (asio::socket_base::linger (true, 0));
        socket.close ();
    }
    TlsClient (running.port).sync ();
    const auto start = std::clock ();
    std::this_thread::sleep_for (500ms);
    EXPECT_LT (std::clock () - start, CLOCKS_PER_SEC / 4);
}

TEST (Tls, ClientCertificates) {
    const auto connects = [] (uint16_t port, const std::string& certificate, int version) {
        try {
            TlsClient client (port, { .certificate = certificate, .maxVersion = version });
            client.connect ();
            client.send ("PING\r\n");
            return client.readLine () == "PONG\r\n";
        } catch (const std::system_error&) {
            return false;
        }
    };
    for (const auto rule : { ClientCertificate::Required, ClientCertificate::Optional }) {
        RunningTlsServer running (makeTls ([rule] (TlsSettings& s) {
            s.clientCertificate = rule;
            s.caFile            = certificates ().certificate ("ca");
        }));
        for (const int version : { TLS1_2_VERSION, TLS1_3_VERSION }) {
            EXPECT_TRUE (connects (running.port, "client", version));
            EXPECT_EQ (connects (running.port, "", version),
            rule == ClientCertificate::Optional);
            EXPECT_FALSE (connects (running.port, "stranger", version));
            // Signed, but not for clients.
            EXPECT_FALSE (connects (running.port, "server", version));
        }
        TestSocket socket (running.port, "");
        EXPECT_EQ (socket.info.contains ("\"tls_verify\":true"),
        rule == ClientCertificate::Required);
    }
    for (const auto& [pinned, accepted] :
    { std::pair{ "client", true }, { "server", false } }) {
        RunningTlsServer running (makeTls ([&pinned] (TlsSettings& s) {
            s.clientCertificate = ClientCertificate::Optional;
            s.caFile            = certificates ().certificate ("ca");
            s.pinnedKeys        = { pinOf (pinned) };
        }));
        EXPECT_EQ (connects (running.port, "client", TLS1_3_VERSION), accepted);
        EXPECT_FALSE (connects (running.port, "", TLS1_3_VERSION));
    }
}

TEST (Tls, HandshakeBeforeInfo) {
    RunningTlsServer running (makeTls ([] (TlsSettings& s) {
        s.handshakeFirst = true;
        s.allowPlain     = true;
    }));
    TlsClient client (running.port, { .first = true });
    // Also when it is not required, because it was right to use it.
    EXPECT_EQ (client.infoFields ()["tls_required"], true);
    client.connect ();
    client.sync ();
    asio::io_context ioContext;
    tcp::socket plain (ioContext);
    plain.connect ({ asio::ip::address_v4::loopback (), running.port });
    asio::write (plain, asio::buffer (std::string ("PING\r\n")));
    std::string output;
    asio::error_code error;
    asio::read (plain, asio::dynamic_buffer (output), error);
    EXPECT_EQ (output, "");
}

TEST (Tls, HandshakeBeforeInfoWithFallback) {
    RunningTlsServer running (makeTls ([] (TlsSettings& s) {
        s.handshakeFirst = true;
        s.fallbackDelay  = 200ms;
    }));
    for (const bool first : { true, false }) {
        TlsClient client (running.port, { .first = first });
        client.connect ();
        client.sync ();
    }
}

TEST (Tls, StopsInEveryPhase) {
    RunningTlsServer running (makeTls ([] (TlsSettings& s) {
        s.timeout    = 60s;
        s.allowPlain = true;
    }));
    // Still deciding, in the handshake, and connected.
    TestSocket undecided (running.port, ""), started (running.port, "");
    started.send (std::string ("\x16\x03\x01", 3));
    TlsClient connected (running.port);
    connected.connect ();
    connected.sync ();
    const auto start = std::chrono::steady_clock::now ();
    running.stop ();
    EXPECT_LT (std::chrono::steady_clock::now () - start, 5s);
    EXPECT_EQ (connected.readToEnd (), "");
    EXPECT_EQ (connected.error, asio::error::eof);
}

// Every byte on its own, in both directions, without a network.
TEST (TlsSession, InputCanBeSplitAnywhere) {
    const auto context = makeTls ();
    TlsSession session (*context);
    const std::unique_ptr<SSL_CTX, void (*) (SSL_CTX*)> clientContext (
    SSL_CTX_new (TLS_client_method ()), SSL_CTX_free);
    const std::unique_ptr<SSL, void (*) (SSL*)> client (
    SSL_new (clientContext.get ()), SSL_free);
    BIO* toClient = BIO_new (BIO_s_mem ());
    BIO* toServer = BIO_new (BIO_s_mem ());
    SSL_set_bio (client.get (), toClient, toServer);
    SSL_set_connect_state (client.get ());

    std::string received;
    const auto exchange = [&] {
        char byte = 0;
        while (BIO_read (toServer, &byte, 1) == 1) {
            session.receive ({ &byte, 1 });
            ASSERT_TRUE (session.handshake ()) << session.error ();
            std::array<char, 100> buffer;
            while (const size_t size =
                   session.isReady () ? session.read (buffer).value () : 0) {
                received.append (buffer.data (), size);
            }
        }
        const Buffer output = session.takeOutput ();
        BIO_write (toClient, output.data (), static_cast<int> (output.size ()));
    };
    for (int i = 0; i < 5 && SSL_do_handshake (client.get ()) != 1; i++) {
        exchange ();
    }
    exchange ();
    ASSERT_TRUE (session.isReady ());
    const std::string text (1000, 'x');
    SSL_write (client.get (), text.data (), static_cast<int> (text.size ()));
    exchange ();
    EXPECT_EQ (received, text);

    session.write ("answer");
    EXPECT_TRUE (session.close ());
    EXPECT_FALSE (session.close ());
    exchange ();
    std::array<char, 100> buffer;
    EXPECT_EQ (SSL_read (client.get (), buffer.data (), buffer.size ()), 6);
    EXPECT_EQ (SSL_read (client.get (), buffer.data (), buffer.size ()), 0);
    EXPECT_EQ (SSL_get_shutdown (client.get ()) & SSL_RECEIVED_SHUTDOWN, SSL_RECEIVED_SHUTDOWN);
}

TEST (TlsSession, BrokenInputEndsIt) {
    const auto context = makeTls ();
    TlsSession session (*context);
    session.receive ("\x16nonsense that is long enough for a record");
    EXPECT_FALSE (session.handshake ());
    EXPECT_NE (session.error (), "");
    EXPECT_FALSE (session.isOpen ());
    EXPECT_FALSE (session.handshake ());
    std::array<char, 10> buffer;
    EXPECT_FALSE (session.read (buffer));
}

TEST (TlsContext, RejectsWhatCanNotWork) {
    const std::string server = certificates ().certificate ("server");
    EXPECT_EQ (contextError ({}), "no error");
    EXPECT_EQ (contextError ([] (TlsSettings& s) { s.keyFile = ""; }),
    "TLS needs both a certificate and its key");
    EXPECT_EQ (
    contextError ([] (TlsSettings& s) { s.pinnedKeys = { pinOf ("client") }; }),
    "pinned_certs needs verify to be true or optional");
    EXPECT_TRUE (contextError ([] (TlsSettings& s) {
        s.certFile = "/nowhere";
    }).starts_with ("can not use the certificate /nowhere: "));
    EXPECT_TRUE (contextError ([] (TlsSettings& s) {
        s.keyFile = certificates ().key ("client");
    }).ends_with ("key values mismatch"));
    EXPECT_TRUE (contextError ([] (TlsSettings& s) {
        s.caFile = certificates ().key ("client");
    }).starts_with ("can not use the certificate authorities in "));
}

TEST (TlsContext, SelectsAlgorithms) {
    EXPECT_EQ (contextError ([] (TlsSettings& s) {
        s.cipherSuites = { "TLS_RSA_WITH_RC4_128_SHA" };
    }),
    "unknown or insecure cipher suite: TLS_RSA_WITH_RC4_128_SHA");
    EXPECT_TRUE (contextError ([] (TlsSettings& s) {
        s.curves = { "Bogus" };
    }).ends_with ("does not know all of these curves: Bogus"));

    RunningTlsServer chosen (makeTls ([] (TlsSettings& s) {
        s.cipherSuites = { "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384" };
        s.curves       = { "CurveP384", "X25519" };
    }));
    TlsClient client (chosen.port, { .maxVersion = TLS1_2_VERSION });
    EXPECT_STREQ (SSL_get_cipher_name (client.native ()), "ECDHE-ECDSA-AES256-GCM-SHA384");

    for (const auto& change : std::vector<std::function<void (TlsSettings&)>>{
         [] (TlsSettings& s) { s.onlyTls13 = true; },
         [] (TlsSettings& s) { s.cipherSuites = { "TLS_AES_128_GCM_SHA256" }; } }) {
        RunningTlsServer modern (makeTls (change));
        TlsClient newClient (modern.port);
        EXPECT_THROW (TlsClient (modern.port, { .maxVersion = TLS1_2_VERSION }),
        std::system_error);
    }
}

// Checked against nats-server v2.15.4 with the same kinds of certificates.
TEST (Tls, UsersFromCertificates) {
    const auto logsIn = [] (const std::string& certificate, const std::string& user) {
        Credentials credentials;
        credentials.fromCertificate   = true;
        credentials.users[user]       = {};
        credentials.users["somebody"] = {};
        RunningTlsServer running (makeTls ([] (TlsSettings& s) {
            s.clientCertificate = ClientCertificate::Required;
            s.caFile            = certificates ().certificate ("ca");
        }),
        {}, credentials);
        TlsClient client (running.port, { .certificate = certificate });
        client.connect ();
        client.send ("PING\r\n");
        return client.readLine () == "PONG\r\n";
    };
    for (const auto* user : { "bob@acme.com", "bob.acme.com", "spiffe://acme/bob",
         "CN=bob+OU=West,OU=Sales,O=Acme\\, Inc,C=US,DC=acme,DC=com",
         "DC=com,DC=acme,C=US,O=Acme\\, Inc,OU=Sales,OU=West+CN=bob",
         "CN=bob,OU=Sales+OU=West,O=Acme\\, Inc,C=US,DC=com,DC=acme",
         "CN=bob,OU=Sales+OU=West,O=Acme\\, Inc,C=US" }) {
        EXPECT_TRUE (logsIn ("detailed", user)) << user;
    }
    for (const auto* user : { "bob", "CN=bob", "CN=bob,OU=West,OU=Sales,O=Acme\\, Inc,C=US,DC=acme,DC=com",
         "CN=Bob+OU=West,OU=Sales,O=Acme\\, Inc,C=US,DC=acme,DC=com" }) {
        EXPECT_FALSE (logsIn ("detailed", user)) << user;
    }
    // One of its attributes has no name that nats-server knows.
    EXPECT_TRUE (logsIn ("unusual", "CN=eve"));
    EXPECT_FALSE (logsIn ("unusual", "emailAddress=eve@acme.com,CN=eve"));
}

TEST (Tls, PlainClientsHaveNoCertificate) {
    Credentials credentials;
    credentials.fromCertificate    = true;
    credentials.users["CN=client"] = {};
    RunningTlsServer running (makeTls ([] (TlsSettings& s) {
        s.clientCertificate = ClientCertificate::Required;
        s.caFile            = certificates ().certificate ("ca");
        s.allowPlain        = true;
    }),
    {}, credentials);
    TestSocket client (running.port, "{\"user\":\"CN=client\"}");
    EXPECT_EQ (client.readToEnd (), "-ERR 'Authorization Violation'\r\n");
}
