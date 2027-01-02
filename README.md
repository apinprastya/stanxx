# stanxx

A fast [NATS](https://nats.io) server in C++23, built on standalone Asio.

stanxx speaks the same protocol as nats-server, so existing NATS clients work
with it unchanged: only the URL is different. CI runs the official Go, C,
JavaScript and Python clients against both servers and compares the results.

> **Status:** early development. Core NATS and JetStream work on a single server, with
> pull and push consumers. Clustering is not there yet, see
> [What works](#what-works).

## Speed

Messages per second, compared with nats-server 2.15.4:

| Test (128 byte messages) | nats-server | stanxx | |
|---|---|---|---|
| 1 publisher to 1 subscriber | 2.3 million | 10.4 million | 4.6x |
| 4 publishers, each to its own subscriber | 5.1 million | 24.3 million | 4.7x |
| 4 publishers, all to 4 subscribers (delivered) | 4.7 million | 31.5 million | 6.7x |

| Round trips (16 byte messages) | nats-server | stanxx |
|---|---|---|
| 1 pair of clients, median time | 47 µs | 43 µs |
| 16 pairs of clients, per second | 120,000 | 160,000 |

| Storing in streams in memory (128 byte messages) | nats-server | stanxx | |
|---|---|---|---|
| 1 publisher, 4000 messages on their way | 0.65 million/s | 4.6 million/s | 7.1x |
| 4 publishers, each with its own stream | 1.6 million/s | 12 million/s | 7.6x |
| 16 publishers that wait for every confirmation | 240,000/s | 230,000/s | the same |

| The same with streams on disk | nats-server | stanxx | |
|---|---|---|---|
| 1 publisher, 4000 messages on their way | 0.26 million/s | 3 million/s | 11x |
| 4 publishers, each with its own stream | 0.89 million/s | 9 million/s | 10x |
| 16 publishers that wait for every confirmation | 210,000/s | 210,000/s | the same |

| Reading single messages directly from a stream | nats-server | stanxx | |
|---|---|---|---|
| 1 client, 1000 requests on their way | 0.3 million/s | 2.4 million/s | 8x |
| 4 clients, all from the same stream | 0.46 million/s | 2 million/s | 4.4x |
| 1 client that waits for every answer | 26,000/s | 30,000/s | 1.2x |

| Reading a stream with consumers | nats-server | stanxx | |
|---|---|---|---|
| 4 clients, each with its own consumer | 1.8 million/s | 3.9 million/s | 2.2x |
| The same with push consumers and flow control | 1.5 million/s | 4.5 million/s | 3x |
| 1 client that confirms every message | 0.3 million/s | 0.73 million/s | 2.4x |
| 4 clients that share the work, and confirm | 0.24 million/s | 1.8 million/s | 7.6x |
| The same with a work queue on disk | 0.14 million/s | 0.54 million/s | 3.9x |

Measured in December 2026 on an AMD Ryzen 7 6800H (16 threads), with the server
and the clients on the same machine. Your numbers will differ;
[measure them yourself](#measure-it).

## Get started

[Releases](https://github.com/apinprastya/stanxx/releases) have a program for Linux on x86-64
and ARM. It needs glibc 2.39, libstdc++ and OpenSSL 3, so at least Ubuntu 24.04 or Debian 13.

There is also a Docker image for both:

```bash
docker run --rm -p 4222:4222 ghcr.io/apinprastya/stanxx

# With JetStream, and streams that are still there for the next container
docker run --rm -p 4222:4222 -v stanxx:/data ghcr.io/apinprastya/stanxx --jetstream --store_dir /data
```

Or build it yourself. On Ubuntu 24.04:

```bash
sudo apt-get install g++ cmake make libasio-dev libssl-dev libspdlog-dev \
    libfmt-dev nlohmann-json3-dev libcrypt-dev libgtest-dev libgmock-dev \
    libbenchmark-dev

cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release
cmake --build build/release --parallel "$(nproc)"

./build/release/stanxx-server/stanxx-server
```

It now listens on port 4222, and any NATS client can connect to
`nats://localhost:4222`. For example with the
[NATS command line tool](https://github.com/nats-io/natscli):

```bash
nats sub "hello.*"            # in one terminal
nats pub hello.world "Hi!"    # in another one
```

Without a login, anyone who can reach the port has full access. By default that is
every network of the machine; `--addr 127.0.0.1` keeps it local.

Such a build uses all features of the CPU it was built on, so it may not run on
another one. Add `-DSTANXX_PORTABLE=ON` to the first `cmake` command to prevent that.

## Configuration

The most common settings are also command line options, see
`stanxx-server --help`. Everything else goes into a file in the format of
nats-server:

```
# server.conf
listen: 127.0.0.1:4222
max_payload: 1MB

accounts {
    SHOP {
        users: [
            { user: orders, password: "change-me" }
            { user: reports, password: "change-me-too", permissions: {
                subscribe: "orders.>"
                publish: { deny: ">" }
            } }
        ]
        limits { max_connections: 100 }
    }
    # Sees nothing of what happens in SHOP.
    TEST { users: [ { user: tester, password: "test" } ] }
}
```

```bash
./build/release/stanxx-server/stanxx-server -c server.conf -t    # only check it
./build/release/stanxx-server/stanxx-server -c server.conf
```

`--jetstream`, or `jetstream: enabled` in the file, turns on JetStream. With
accounts, those that may use it need the same setting. Say where the streams go:

```
jetstream {
    store_dir: "/var/lib/stanxx"
    max_file: 100GB
    sync_interval: always    # optional, see below
}
```

A confirmed message survives a crash of the server. When the whole machine fails,
the last two minutes can be lost, like with nats-server. `sync_interval: always`
prevents that, but storing gets slower. The files are not those of nats-server, so
streams can not be moved from one to the other by copying them. A backup works in both
directions, with nats-server 2.15 or newer.

Passwords can also be encrypted with bcrypt. A user can also have an NKey instead of a
name and password: `{ nkey: "U..." }`, with the public key. The server refuses to start when a
setting is wrong, or not supported yet and clients would notice.

Browsers connect with WebSocket, which has a port of its own:

```
websocket {
    port: 8443
    tls { cert_file: "server.pem", key_file: "server.key" }    # or no_tls: true, for tests
    allowed_origins: ["https://app.example.com"]               # which pages may connect
}
```

Without `same_origin` or `allowed_origins`, a page from any site can connect with the browser
of its visitors. Users with `allowed_connection_types: [WEBSOCKET]` can only log in this way.

Programs can watch the server with a page for each kind of number, and a health check:

```
http: "127.0.0.1:8222"    # /varz, /connz, /subsz, /accountz, /accstatz, /jsz, /healthz
accounts {
    $SYS { users: [ { user: admin, password: "change-me" } ] }
}
```

These pages need no login, so only offer them to networks that you trust. Users of the
account `$SYS` hear when clients come and go, and can ask for the same numbers
with requests such as `$SYS.REQ.SERVER.PING.VARZ`. `system_account` chooses another account for that.

## What works

| | |
|---|---|
| ✅ Messaging | Publish/subscribe, wildcards, queue groups, request/reply, headers |
| ✅ Login | Users, tokens, bcrypt, NKeys, client certificates |
| ✅ WebSocket | For browsers: TLS, allowed origins, login with cookies. Messages are not compressed |
| ✅ Security | TLS, permissions per user, separate accounts |
| ✅ Sharing | Streams and services between accounts, subject mappings |
| ✅ Operation | Configuration files, limits, lame duck mode, monitoring over HTTP, system account |
| ✅ JetStream | Streams in memory and on disk: limits, work queues, interest, deduplication, direct get, subject transforms, republish, backup and restore |
| ✅ Consumers | Pull and push consumers in memory and on disk: filters, all kinds of acknowledgements, redelivery, ordered consumers, flow control, pause and reset, priority groups |
| ✅ Key-Value and Object Store | With history, watching, a time to live for each key, and links |
| ✅ Mirrors and sources | Copies of streams, and streams that collect from several others, also of other accounts |
| ✅ Batches and counters | Messages that are stored together or not at all, fast batches with few acknowledgements, and subjects that count |
| ✅ Schedules | Messages that are sent later, at intervals, or at cron times in any time zone |
| ❌ Later | JWT (`.creds` files), auth callout, clustering |

[ROADMAP.md](ROADMAP.md) has the whole plan.

## Development

```bash
cmake -S . -B build -DCMAKE_CXX_FLAGS="-O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-sanitize-recover=undefined"
cmake --build build --parallel "$(nproc)"
ctest --test-dir build --output-on-failure
```

- [ARCHITECTURE.md](ARCHITECTURE.md) explains how the server works inside.
- [AGENTS.md](AGENTS.md) has the rules for changing the code, for people and AI
  agents.

### Measure it

The load generator works with any NATS server. Start one, and give its port:

```bash
./build/release/benchmarks/load_test 4222 pairs 4 128 5000000
./build/release/benchmarks/load_test 4222 fanout 4x4 128 1000000
./build/release/benchmarks/load_test 4222 latency 16 16 20000
./build/release/benchmarks/load_test 4222 stream 4x4000 128 1000000   # needs --jetstream
./build/release/benchmarks/load_test 4222 files 4x4000 128 1000000    # the same on disk
```

## License

[Apache License 2.0](LICENSE)
