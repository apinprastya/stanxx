// Load generator for any NATS server. It does as little work per message as
// possible, so that the server is what gets measured.
//
//   load_test <port> pairs   <pairs> <payload size> <messages per publisher>
//   load_test <port> fanout  <publishers>x<subscribers> <size> <messages>
//   load_test <port> publish <publishers> <size> <messages>
//   load_test <port> latency <pairs> <size> <round trips>
//   load_test <port> stream  <publishers>x<window> <size> <messages>
//   load_test <port> files   <publishers>x<window> <size> <messages>
//   load_test <port> read    <clients>x<window> <size> <messages>
//   load_test <port> work    <clients>x<batch> <size> <messages per client>
//   load_test <port> queue   <clients>x<batch> <size> <messages per client>
//   load_test <port> consume <clients>x<batch> <size> <messages per client>
//   load_test <port> push    <clients>x<batch> <size> <messages per client>
//
// "stream" and "files" give every publisher a stream, in memory or in files. At
// most `window` of its messages wait for a confirmation. "read" gets the last
// message of a subject again and again, all from one stream in memory. With
// "work", all clients share one consumer and confirm every message. "queue" is
// the same with a work queue in files, which removes what is confirmed. With
// "consume" each client has its own consumer and confirms nothing. "push" is
// the same with consumers that send without being asked; <batch> has no effect.
#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <netinet/tcp.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

class Connection {
    public:
    explicit Connection (int port) : _fd (::socket (AF_INET, SOCK_STREAM, 0)) {
        sockaddr_in address{};
        address.sin_family      = AF_INET;
        address.sin_port        = htons (static_cast<uint16_t> (port));
        address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
        if (::connect (_fd, reinterpret_cast<sockaddr*> (&address), sizeof (address)) != 0) {
            throw std::runtime_error ("can not connect");
        }
        const int on = 1;
        ::setsockopt (_fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof (on));
        send ("CONNECT {\"verbose\":false,\"headers\":true}\r\n");
        sync ();
    }
    Connection (const Connection&) = delete;
    ~Connection () {
        ::close (_fd);
    }

    void send (std::string_view data) {
        while (!data.empty ()) {
            const ssize_t size = ::send (_fd, data.data (), data.size (), MSG_NOSIGNAL);
            if (size <= 0) {
                throw std::runtime_error ("the server closed the connection");
            }
            data.remove_prefix (size);
        }
    }
    size_t receive (char* data, size_t size) {
        const ssize_t received = ::recv (_fd, data, size, 0);
        if (received <= 0) {
            throw std::runtime_error ("the server closed the connection");
        }
        return received;
    }
    void sync () {
        send ("PING\r\n");
        std::string input;
        char data[4096];
        while (!input.contains ("PONG\r\n")) {
            input.append (data, receive (data, sizeof (data)));
        }
        // nats-server can send another INFO right after the first PONG.
        ::usleep (20000);
        while (::recv (_fd, data, sizeof (data), MSG_DONTWAIT) > 0) {
        }
    }

    private:
    int _fd;
};

std::string subjectName (int index) {
    return "bench." + std::to_string (100 + index);
}

std::string
publishCommand (const std::string& subject, size_t size, const std::string& reply = "") {
    return "PUB " + subject + reply + " " + std::to_string (size) + "\r\n" +
    std::string (size, 'x') + "\r\n";
}

double secondsSince (Clock::time_point start) {
    return std::chrono::duration<double> (Clock::now () - start).count ();
}

template <typename Body> std::thread start (std::atomic<bool>& go, Body body) {
    return std::thread ([&go, body] {
        while (!go) {
            std::this_thread::yield ();
        }
        try {
            body ();
        } catch (const std::exception& e) {
            std::printf ("FAILED: %s\n", e.what ());
            std::exit (1);
        }
    });
}

void throughput (int port, int publishers, int subscribers, bool pairs, size_t size, size_t messages) {
    std::vector<std::unique_ptr<Connection>> pubs, subs;
    for (int i = 0; i < subscribers; i++) {
        subs.push_back (std::make_unique<Connection> (port));
        subs.back ()->send ("SUB " + subjectName (pairs ? i : 0) + " 1\r\n");
        subs.back ()->sync ();
    }
    for (int i = 0; i < publishers; i++) {
        pubs.push_back (std::make_unique<Connection> (port));
    }
    const size_t perMessage =
    ("MSG " + subjectName (0) + " 1 " + std::to_string (size) + "\r\n").size () + size + 2;
    const size_t expected = messages * (pairs ? 1 : publishers) * perMessage;

    std::atomic<bool> go{};
    std::vector<std::thread> threads;
    for (auto& connection : subs) {
        threads.push_back (start (go, [&connection, expected] {
            std::vector<char> data (1024 * 1024);
            for (size_t left = expected; left > 0;) {
                left -=
                connection->receive (data.data (), std::min (left, data.size ()));
            }
        }));
    }
    for (int i = 0; i < publishers; i++) {
        threads.push_back (start (go, [&, i] {
            const std::string one = publishCommand (subjectName (pairs ? i : 0), size);
            const size_t batch = std::max<size_t> (1, 256 * 1024 / one.size ());
            std::string many;
            for (size_t n = 0; n < batch; n++) {
                many += one;
            }
            for (size_t left = messages; left > 0;) {
                const size_t count = std::min (left, batch);
                pubs[i]->send (std::string_view (many).substr (0, count * one.size ()));
                left -= count;
            }
            pubs[i]->sync ();
        }));
    }
    const auto begin = Clock::now ();
    go               = true;
    for (auto& thread : threads) {
        thread.join ();
    }
    const double seconds   = secondsSince (begin);
    const double published = static_cast<double> (messages) * publishers;
    const double delivered = published * (pairs ? 1 : subscribers);
    std::printf ("in %.2f M/s, out %.2f M/s, %.2f GB/s out (%.2f s)\n",
    published / seconds / 1e6, delivered / seconds / 1e6,
    delivered * size / seconds / 1e9, seconds);
}

void latency (int port, int pairs, size_t size, size_t rounds) {
    std::atomic<bool> go{};
    std::vector<std::thread> threads;
    std::vector<std::vector<double>> results (pairs);
    std::vector<std::unique_ptr<Connection>> connections;
    const auto exchange = [size, rounds] (Connection& connection, const std::string& send,
                          size_t replySize, bool first, std::vector<double>* times) {
        std::vector<char> data (replySize + 4096);
        for (size_t i = 0; i < rounds; i++) {
            const auto begin = Clock::now ();
            if (first) {
                connection.send (send);
            }
            for (size_t left = replySize; left > 0;) {
                left -= connection.receive (data.data (), left);
            }
            if (!first) {
                connection.send (send);
            }
            if (times) {
                times->push_back (secondsSince (begin) * 1e6);
            }
        }
    };
    for (int i = 0; i < pairs; i++) {
        const std::string there = subjectName (2 * i), back = subjectName (2 * i + 1);
        const size_t bytes =
        ("MSG " + there + " 1 " + std::to_string (size) + "\r\n").size () + size + 2;
        for (const bool first : { false, true }) {
            connections.push_back (std::make_unique<Connection> (port));
            auto& connection = *connections.back ();
            connection.send ("SUB " + (first ? back : there) + " 1\r\n");
            connection.sync ();
            threads.push_back (start (go, [&, first, i, bytes, there, back] {
                exchange (connection, publishCommand (first ? there : back, size),
                bytes, first, first ? &results[i] : nullptr);
            }));
        }
    }
    const auto begin = Clock::now ();
    go               = true;
    for (auto& thread : threads) {
        thread.join ();
    }
    const double seconds = secondsSince (begin);
    std::vector<double> all;
    for (const auto& times : results) {
        all.insert (all.end (), times.begin (), times.end ());
    }
    std::ranges::sort (all);
    std::printf ("%.0f round trips/s, p50 %.1f us, p99 %.1f us\n",
    all.size () / seconds, all[all.size () / 2], all[all.size () * 99 / 100]);
}

// At most `window` messages wait for a confirmation.
void store (Connection& connection, const std::string& one, size_t window, size_t messages) {
    // Not one by one, unless there is only one.
    const size_t batch = std::max<size_t> (1, window / 4);
    std::string many;
    for (size_t n = 0; n < batch; n++) {
        many += one;
    }
    std::vector<char> data (256 * 1024);
    size_t sent = 0, lines = 0;
    // Every confirmation has two lines.
    while (lines < 2 * messages) {
        while (sent < messages && sent + batch <= lines / 2 + window) {
            const size_t count = std::min (batch, messages - sent);
            connection.send (std::string_view (many).substr (0, count * one.size ()));
            sent += count;
        }
        const size_t received = connection.receive (data.data (), data.size ());
        lines += std::count (data.begin (), data.begin () + received, '\n');
    }
}

void stream (const std::string& storage, int port, int publishers, size_t window, size_t size, size_t messages) {
    std::vector<std::unique_ptr<Connection>> connections;
    for (int i = 0; i < publishers; i++) {
        const std::string name   = "BENCH" + std::to_string (i);
        const std::string config = R"({"storage":")" + storage +
        R"(","max_msgs":100000,"name":")" + name + R"(","subjects":[")" +
        subjectName (i) + "\"]}";
        auto& connection =
        *connections.emplace_back (std::make_unique<Connection> (port));
        connection.send ("PUB $JS.API.STREAM.DELETE." + name + " 0\r\n\r\n");
        connection.sync ();
        connection.send ("PUB $JS.API.STREAM.CREATE." + name + " " +
        std::to_string (config.size ()) + "\r\n" + config + "\r\nSUB confirm" +
        std::to_string (i) + " 1\r\n");
        connection.sync ();
    }
    std::atomic<bool> go{};
    std::vector<std::thread> threads;
    for (int i = 0; i < publishers; i++) {
        threads.push_back (start (go, [&, i] {
            const std::string one =
            publishCommand (subjectName (i), size, " confirm" + std::to_string (i));
            store (*connections[i], one, window, messages);
        }));
    }
    const auto begin = Clock::now ();
    go               = true;
    for (auto& thread : threads) {
        thread.join ();
    }
    const double seconds = secondsSince (begin);
    std::printf ("stored %.3f M/s (%.2f s)\n", messages * publishers / seconds / 1e6, seconds);
}

void read (int port, int clients, size_t window, size_t size, size_t messages) {
    constexpr int SUBJECTS = 1000;
    std::vector<std::unique_ptr<Connection>> connections;
    for (int i = 0; i < clients; i++) {
        connections.push_back (std::make_unique<Connection> (port));
        connections[i]->send ("SUB answer" + std::to_string (i) + " 1\r\n");
        connections[i]->sync ();
    }
    auto& first = *connections[0];
    const std::string config =
    R"({"storage":"memory","allow_direct":true,"name":"BENCHREAD","subjects":["read.*"]})";
    first.send ("PUB $JS.API.STREAM.DELETE.BENCHREAD 0\r\n\r\n");
    first.sync ();
    first.send ("PUB $JS.API.STREAM.CREATE.BENCHREAD " +
    std::to_string (config.size ()) + "\r\n" + config + "\r\n");
    first.sync ();
    // Nobody confirms these.
    ::usleep (200000);
    for (int i = 0; i < SUBJECTS; i++) {
        first.send (publishCommand ("read." + std::to_string (i), size));
    }
    first.sync ();
    ::usleep (200000);

    std::atomic<bool> go{};
    std::vector<std::thread> threads;
    for (int i = 0; i < clients; i++) {
        threads.push_back (start (go, [&, i] {
            const size_t batch = std::max<size_t> (1, window / 4);
            std::vector<char> data (256 * 1024);
            size_t sent = 0, lines = 0, subject = i;
            // The first line, the six of the headers, and the data.
            constexpr size_t LINES = 8;
            while (lines < LINES * messages) {
                while (sent < messages && sent + batch <= lines / LINES + window) {
                    std::string many;
                    for (size_t n = std::min (batch, messages - sent); n > 0; n--, sent++) {
                        many += "PUB $JS.API.DIRECT.GET.BENCHREAD.read." +
                        std::to_string (subject++ % SUBJECTS) + " answer" +
                        std::to_string (i) + " 0\r\n\r\n";
                    }
                    connections[i]->send (many);
                }
                const size_t received =
                connections[i]->receive (data.data (), data.size ());
                lines += std::count (data.begin (), data.begin () + received, '\n');
            }
        }));
    }
    const auto begin = Clock::now ();
    go               = true;
    for (auto& thread : threads) {
        thread.join ();
    }
    const double seconds = secondsSince (begin);
    std::printf ("read %.3f M/s (%.2f s)\n", messages * clients / seconds / 1e6, seconds);
}

void consume (int port, int clients, size_t batch, size_t size, size_t messages, const std::string& mode) {
    const bool isPush   = mode == "push";
    const bool isShared = mode != "consume" && !isPush;
    // Only whole batches.
    messages = std::max<size_t> (1, messages / batch) * batch;
    const auto request = [] (const std::string& subject, const std::string& body) {
        return "PUB $JS.API." + subject + " " + std::to_string (body.size ()) +
        "\r\n" + body + "\r\n";
    };
    Connection first (port);
    first.send (request ("STREAM.DELETE.BENCHWORK", ""));
    first.sync ();
    first.send (request ("STREAM.CREATE.BENCHWORK",
    std::string (R"({"name":"BENCHWORK","subjects":["bench.work"],)") +
    (mode == "queue" ? R"("storage":"file","retention":"workqueue"})" : R"("storage":"memory"})")));
    first.send ("SUB confirm 1\r\n");
    first.sync ();
    ::usleep (200000);
    store (first, publishCommand ("bench.work", size, " confirm"), 1000,
    isShared ? messages * clients : messages);

    std::vector<std::unique_ptr<Connection>> connections;
    for (int i = 0; i < clients; i++) {
        const std::string name = "C" + std::to_string (isShared ? 0 : i);
        // Those that push start as soon as somebody listens.
        first.send (request ("CONSUMER.CREATE.BENCHWORK." + name,
        R"({"stream_name":"BENCHWORK","config":{"name":")" + name +
        R"(","max_ack_pending":-1,"inactive_threshold":60000000000,"ack_policy":")" +
        (isShared ? "explicit" : "none") + "\"" +
        (isPush ? R"(,"flow_control":true,"idle_heartbeat":1000000000,"deliver_subject":"work)" +
        std::to_string (i) + "\"" :
                  "") +
        "}}"));
        connections.push_back (std::make_unique<Connection> (port));
        if (!isPush) {
            connections[i]->send ("SUB work" + std::to_string (i) + " 1\r\n");
        }
        connections[i]->sync ();
    }
    ::usleep (200000);

    std::atomic<bool> go{};
    std::vector<std::thread> threads;
    for (int i = 0; i < clients; i++) {
        threads.push_back (start (go, [&, i] {
            const std::string body = std::to_string (batch);
            const std::string pull =
            "PUB $JS.API.CONSUMER.MSG.NEXT.BENCHWORK.C" +
            std::to_string (isShared ? 0 : i) + " work" + std::to_string (i) +
            " " + std::to_string (body.size ()) + "\r\n" + body + "\r\n";
            std::vector<char> data (256 * 1024);
            std::string input, output = pull;
            if (isPush) {
                output = "SUB work" + std::to_string (i) + " 1\r\n";
            }
            size_t received = 0;
            while (received < messages) {
                connections[i]->send (output);
                output.clear ();
                input.append (data.data (),
                connections[i]->receive (data.data (), data.size ()));
                size_t used = 0;
                // MSG <subject> 1 <subject for the confirmation> <size>
                for (size_t end; (end = input.find ("\r\n", used)) != std::string::npos;) {
                    if (input.compare (used, 4, "PING") == 0) {
                        output += "PONG\r\n";
                        used = end + 2;
                        continue;
                    }
                    if (input.compare (used, 4, "HMSG") == 0) {
                        // HMSG <subject> 1 [reply] <headers> <size>, for flow control.
                        const std::string line = input.substr (used, end - used);
                        const size_t length =
                        std::stoul (line.substr (line.rfind (' ') + 1));
                        if (input.size () < end + length + 4) {
                            break;
                        }
                        const size_t start = line.find ("$JS.FC.");
                        if (start != std::string::npos) {
                            output += "PUB " +
                            line.substr (start, line.find (' ', start) - start) + " 0\r\n\r\n";
                        }
                        used = end + length + 4;
                        continue;
                    }
                    if (input.size () < end + size + 4) {
                        break;
                    }
                    used = end + size + 4;
                    if (isShared) {
                        const size_t stop  = input.rfind (' ', end);
                        const size_t start = input.rfind (' ', stop - 1) + 1;
                        output += "PUB ";
                        output.append (input, start, stop - start);
                        output += " 0\r\n\r\n";
                    }
                    if (++received % batch == 0 && received < messages && !isPush) {
                        output += pull;
                    }
                }
                input.erase (0, used);
            }
            connections[i]->send (output);
        }));
    }
    const auto begin = Clock::now ();
    go               = true;
    for (auto& thread : threads) {
        thread.join ();
    }
    const double seconds = secondsSince (begin);
    std::printf ("consumed %.3f M/s (%.2f s)\n", messages * clients / seconds / 1e6, seconds);
}

} // namespace

int main (int argc, char** argv) {
    if (argc != 6) {
        std::fprintf (stderr, "usage: load_test <port> pairs|fanout|publish|latency|stream|files|read|work|queue|consume|push <count> <size> <messages>\n");
        return 2;
    }
    try {
        const int port         = std::atoi (argv[1]);
        const std::string mode = argv[2], count = argv[3];
        const int first       = std::atoi (argv[3]);
        const size_t size     = std::strtoull (argv[4], nullptr, 10);
        const size_t messages = std::strtoull (argv[5], nullptr, 10);
        if (mode == "pairs") {
            throughput (port, first, first, true, size, messages);
        } else if (mode == "fanout") {
            const int subscribers =
            std::atoi (count.substr (count.find ('x') + 1).c_str ());
            throughput (port, first, subscribers, false, size, messages);
        } else if (mode == "publish") {
            throughput (port, first, 0, false, size, messages);
        } else if (mode == "latency") {
            latency (port, first, size, messages);
        } else if (mode == "stream" || mode == "files") {
            const size_t window =
            std::strtoull (count.substr (count.find ('x') + 1).c_str (), nullptr, 10);
            stream (mode == "files" ? "file" : "memory", port, first, window, size, messages);
        } else if (mode == "read") {
            const size_t window =
            std::strtoull (count.substr (count.find ('x') + 1).c_str (), nullptr, 10);
            read (port, first, window, size, messages);
        } else if (mode == "work" || mode == "queue" || mode == "consume" || mode == "push") {
            const size_t batch =
            std::strtoull (count.substr (count.find ('x') + 1).c_str (), nullptr, 10);
            consume (port, first, batch, size, messages, mode);
        } else {
            return 2;
        }
    } catch (const std::exception& e) {
        std::printf ("FAILED: %s\n", e.what ());
        return 1;
    }
}
