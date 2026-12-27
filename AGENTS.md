# AGENTS.md

stanxx is a NATS server in C++23, built on standalone Asio. Goals: behave
exactly like nats-server for clients, and be much faster.

Supported: core publish/subscribe, queue groups, request/reply (including
no-responders), headers, login with a token or users (also from client
certificates), permissions, accounts and sharing between them (imports, exports,
mappings), TLS, limits, lame duck mode, and configuration files. Not supported:
the system account, NKeys, monitoring, clustering, JetStream.
`ROADMAP.md` has the order of work, and `ARCHITECTURE.md` explains how the parts
work together: update it when that changes.

## Build and test

Packages (Ubuntu 24.04): see `PACKAGES` in `.github/workflows/ci.yml`.

```bash
# Development build, with the address and undefined behaviour sanitizers
cmake -S . -B build -DCMAKE_CXX_FLAGS="-O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-sanitize-recover=undefined"
cmake --build build --parallel "$(nproc)"
ctest --test-dir build --output-on-failure

# One test
./build/tests/test_client --gtest_filter='ClientLogin.*'

# Thread sanitizer: required after touching anything that threads share
cmake -S . -B build/tsan -DCMAKE_CXX_FLAGS="-O1 -g -fsanitize=thread"
cmake --build build/tsan --parallel "$(nproc)"
setarch --addr-no-randomize ctest --test-dir build/tsan --output-on-failure

# Release build, for running and measuring
cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release
cmake --build build/release --parallel "$(nproc)"
./build/release/stanxx-server/stanxx-server --help
```

Release builds use `-march=native`, so they may not run on another CPU.

CI runs the tests in all three builds, compares the official clients, and fails
below 80% line coverage of `stanxx/`. New code needs tests that cover at least 80% of it.

## Layout

- `stanxx/`: the server as a library. All logic belongs here.
- `stanxx-server/main.cpp`: the program. Keep it thin; it has no tests.
- `tests/`: GoogleTest, one `test_<name>.cpp` per part.
- `benchmarks/`: parser benchmark, and `load_test` for any NATS server.
- `compat/`: the official clients, run against nats-server and stanxx.

New files must be listed in the `CMakeLists.txt` of their directory.

| File in `stanxx/` | Role |
|---|---|
| `transport_tcp` | Sockets, worker threads, timers, backpressure |
| `parser` | Incremental protocol parser; input can be split at any byte |
| `client` | Protocol behaviour of one connection; knows nothing about sockets |
| `account` | Clients that see each other's messages, with their subscriptions, limits, imports and exports |
| `service_replies` | Where the answers to requests from other accounts go |
| `subject_transform` | Renaming of subjects, for imports and mappings |
| `shard` | Per-thread routing caches, one per account, and output batching |
| `output.h` | The part of a client that other threads may use |
| `subscriber` | The subscriptions of one account; shared by the threads |
| `subject.h` | Subject validation and wildcard matching |
| `tls` | Encryption on OpenSSL; only transforms bytes, knows nothing about sockets |
| `server` | Puts it together: signals, listen/run/stop, lame duck mode |
| `info` | The INFO message and the server id |
| `program` | The whole program: logging, pid and ports files, exit codes |
| `options` | Command line, environment and settings |
| `credentials` | Login check: users, tokens, bcrypt, names in certificates |
| `permissions` | What a user may publish, subscribe to and answer |
| `distinguished_name` | Certificate subjects as text, such as `CN=bob,O=acme` |
| `config` | Parser for the configuration format of nats-server |

## Threading rules

Most serious bugs here would come from breaking one of these:

- Every connection belongs to one `Worker`, which has one thread, one
  `io_context` and one `Shard`. Only that thread runs its `Connection` and
  `Client`.
- Other threads reach a client only through its `Output`: the atomics, and their
  own entry in `slots`. `Output::sink` is only for the owning thread, and null
  once the client is gone.
- Never send per message. `Shard::write ()` collects data, and
  `Shard::flush ()` hands it over once per read (or per 1 MB).
- `SubscriberManager` takes a lock, so the publish path must not call it for
  every message. `RouteCache::route ()` caches matches until `generation ()`
  changes. Every account has its own, so that a change in one does not slow down
  the others. A client keeps a pointer to the cache of its account.
- A subscription that matches a stream import has a copy in the other account.
  `SubscriberManager` adds and removes copies after releasing its own lock: two
  accounts can import from each other, so holding both would be a deadlock.
- Requests go from one account to the next within `Client::publish ()`. That can
  change every route cache on the way, so it follows services last, and does not
  use its `Routes` afterwards.
- Accounts that share services have their route caches in one `RouteCaches`,
  which lives as long as any client of these accounts on that thread.
- Shards count deliveries on their own until a subscription has an `UNSUB`
  limit; from then on every message goes through `claim ()`. Both must end an
  exhausted subscription.
- `Permissions` never change, so any thread can use them. What a client may
  receive is part of the cached routes: a new login removes its subscriptions.
  `OpenRequests` has a lock, but only for users with `allow_responses`.
- Checking a bcrypt password takes a tenth of a second. It runs on
  `TransportTcp::_helpers`, while the parser of the client is paused.
- With TLS, `Connection::encrypt ()` encrypts only what the next write sends, so
  encrypted copies stay small. `pending` counts the data before encryption.
- Memory per receiver must stay limited, also within a single message with many
  receivers. Fast publishers are slowed down for a moment; clients over
  `maxPending` are disconnected.
- Messages from one publisher to one subscriber keep their order. A flush serves
  other shards first, so that a `PONG` never overtakes messages to them.

## Protocol behaviour

nats-server is the reference, not the documentation. Before adding or changing
behaviour, send the same input to a real nats-server and compare the bytes,
error texts and disconnects. Things that are easy to get wrong:

- `verbose` and `pedantic` are on by default, but all official clients turn them
  off. So also try raw input with both off.
- A later CONNECT keeps options it leaves out.
- After a parse error the connection closes, once the `-ERR` is sent. Never close
  a socket right after an error: a reset can destroy the message on its way.
  Every way to close goes through `Connection::startClosing ()`, which sets a
  deadline, so that no connection can stay open by mistake.
- With TLS, the INFO still goes out unencrypted, before the handshake, unless
  `handshake_first` is set. A client that starts without TLS gets no error text,
  only the end of the connection. Login and ping timers start after the handshake.
- Clients refuse an INFO without some fields, even ones that seem useless (`go`).
- With credentials set, only CONNECT is accepted before login. With
  `no_auth_user`, everything is, and only the first INFO leaves out
  `auth_required`.
- Every CONNECT logs in again, maybe as another user, and ends all subscriptions.
- A refused publish or subscribe gets an `-ERR` and no `+OK`, and the connection
  stays open. Official clients look at the exact text.
- Rules for subscribing must cover the whole subject: `a.*` allows `a.b`, but not
  `a.>`. Subscribing to `a.*` works although `a.b` is denied; those messages are
  left out.
- With `verify_and_map`, a user with a password needs that as well.
- Only a successful login puts a client into an account and counts for its
  `max_connections`. A later CONNECT can move it to another one. Clients see the
  limits of the account only in the INFO after their first PING.
- In the limits of an account, 0 means none, and not the default.
- Mappings come before the permissions, so errors name the new subject. They
  apply once, and also to requests that come from another account.
- Permissions and subjects in errors are always those of the own account.
- Requests from other accounts have a `Nats-Request-Info` header and a reply
  subject `_R_.<account>.<request>`. Publishing to one of the own account never
  gives a "no responders" message, even when nobody waits any more.
- What came through a service is never passed on to a stream import. An answer
  can become a request to another service, but not to the same one.
- Messages from a stream import do not count for `UNSUB <id> <max>`.

Deliberately stricter: the program refuses to start with incomplete or empty
credentials or an empty address, instead of running more open than the user
expected. Settings that are not supported yet are errors too, unless clients can
not notice. A `--tls…` argument replaces only its own setting of the
configuration file, while nats-server also forgets `verify` and the others.
`pinned_certs` without `verify` is an error: nats-server starts, but nobody can
connect with TLS. Users without a password, empty lists of users or allowed
subjects (nats-server allows everything then), and login arguments next to
`users` are errors too. So are accounts without any login (nats-server lets
everybody in), and `max_subscriptions: 0` for an account. For sharing, whatever
nats-server accepts but ignores or can not use is an error: invalid subjects to
export, an empty list of `accounts` (everybody, there), `accounts` together with
`account_token_position`, the same export twice, `prefix` for a service or
together with `to`, imports from the own account, functions with numbers below 1,
and functions inside a longer token. An import can use each wildcard only once
(nats-server crashes), and its subject in the other account can not have `$1`.

Deliberately different: a `no_auth_user` with a bcrypt password works, while
nats-server refuses everybody who uses it. A second request with the same reply
subject can always be answered again. A client gets no "no responders" message
on a reply subject that it is not allowed to receive. A client that asks for an
account in its CONNECT is always refused as unauthorized, also when the account
of its user is full. When several mappings or exports match, the most specific
one is used, while nats-server chooses one at random. Circles of imports are only refused when
requests really come back to the same import; for nats-server it depends on the
order. An answer that becomes a request to a service with wildcards gets the right
subject there, not one made from `_R_`. A request from another account stays open
when nobody listens on its reply subject for a moment; nats-server forgets it. An
answer that reaches nobody ends it on both, also for `response: stream`. Clients
can not send their own `Nats-Request-Info` to another account in any spelling;
nats-server only removes the exact one.

### Official clients

They find what raw input does not. The commands are in the `compatibility` job of
`.github/workflows/ci.yml`; `compat/run.py` prints every check that differs. New
behaviour that clients can see needs a check there, in every client that has it.

## Performance

Measure changes to the publish path (`parser`, `client`, `shard`, `subscriber`,
`transport_tcp`) with a release build before and after. Repeat runs: a few
percent of difference is noise.

```bash
./build/release/benchmarks/load_test 4222 pairs 4 128 5000000
./build/release/benchmarks/load_test 4222 fanout 4x4 128 1000000
./build/release/benchmarks/load_test 4222 latency 16 16 20000
```

## Code style

- Run `clang-format -i` on changed C++ files. CI does not check this.
- Types are `PascalCase`, functions and variables `camelCase`, private members
  `_camelCase`, constants `UPPER_CASE`. There is a space before parentheses.
- Comments are short and explain why, or what a caller must know.
- `tests/running_server.h` has a server and a client for tests,
  `tests/clients_without_sockets.h` has clients of a single thread, and
  `tests/certificates.h` makes certificates.
- Server tests use real sockets on port 0. Wait for an event (such as a `PING`
  answered by `PONG`) instead of sleeping.

## Git

Work on a branch and open a pull request to `main`. Commit or push only when
asked to.
