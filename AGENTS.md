# AGENTS.md

stanxx is a NATS server in C++23, built on standalone Asio. Goals: behave
exactly like nats-server for clients, and be much faster.

Supported: core publish/subscribe, queue groups, request/reply (including
no-responders), headers, login with a token or users (also with NKeys, or from client
certificates), permissions, accounts and sharing between them (imports, exports,
mappings), the system account, monitoring over HTTP, TLS, WebSocket, limits, lame duck mode, configuration files, and JetStream streams
in memory and on disk, with direct get, subject transforms, republish, backup and
restore, `workqueue` and `interest`, rollup, TTLs for messages and delete markers (so
also Key-Value and Object Store), mirrors and sources, atomic and fast batches, counters, schedules, and pull and push consumers in memory and on disk, with
pause, reset, priority groups and sampling.
Not supported: JWT, auth callout, reloading the configuration, clustering.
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

Release builds use `-march=native`, so they may not run on another CPU. With
`-DSTANXX_PORTABLE=ON` they do, and contain fmt and spdlog.

CI runs the tests in all three builds, compares the official clients, and fails
below 80% line coverage of `stanxx/`. New code needs tests that cover at least 80% of it.

## Layout

- `stanxx/`: the server as a library. All logic belongs here.
- `stanxx-server/main.cpp`: the program. Keep it thin; it has no tests.
- `tests/`: GoogleTest, one `test_<name>.cpp` per part.
- `benchmarks/`: parser benchmark, and `load_test` for any NATS server.
- `compat/`: the official clients, run against nats-server and stanxx.
- `docker/`: the image, made from the programs of a release.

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
| `publisher` | Sends a message to everybody who should get it, also in other accounts |
| `internal_message.h` | How messages reach parts of the server, such as streams |
| `jetstream` | Requests to `$JS.API`, the streams of each account, events |
| `stream` | The rules of one stream: limits, duplicates, expectations |
| `consumers` | The consumers of one stream: who has something to do, and when |
| `consumer` | The state of one consumer: requests, deliveries, confirmations |
| `consumer_config` | Settings of a consumer: reading, checking, changing |
| `consumer_state` | What must not be forgotten about a consumer, for files and backups |
| `consumer_log` | The file with the consumers of one stream |
| `consumer_api` | Creating, listing and deleting consumers |
| `subject_filter.h` | Whether a subject matches one of several patterns |
| `direct_get` | Answers to `$JS.API.DIRECT.GET` |
| `stream_backup` | Makes a backup of a stream, and a stream from a backup |
| `stream_archive`, `s2` | The format of backups, and its compression |
| `open_batches` | Messages of atomic batches that are not complete yet |
| `fast_batches` | The batches of `allow_batched`: what came, and when to answer |
| `schedule` | When a message with a schedule is due: once, at intervals, cron |
| `pending_schedules` | The next times of all schedules of one stream |
| `counter` | Numbers of any size, and the sums of counter streams |
| `message_store` | The messages of one stream, in memory or in a `message_log` |
| `message_index`, `sequence_list`, `packed.h` | Which messages a stream and a subject have, in about 10 bytes per message |
| `message_log` | The files of one stream: writing, loading, giving back space |
| `log_format`, `checksum.h`, `varint.h` | How messages and numbers look in files |
| `file` | Reading and writing files |
| `stream_config` | Settings of a stream: reading, checking, changing |
| `source_config` | The same for its mirror and sources, and the header of their messages |
| `stream_source` | Keeps a stream up to date with one other stream |
| `jetstream_error.h` | Errors with the codes that clients know |
| `subject_set` | Finds overlaps between many subjects |
| `message_headers`, `json_object`, `timestamp`, `duration` | Reading headers, JSON and times like the Go server |
| `subscriber` | The subscriptions of one account; shared by the threads |
| `subject.h` | Subject validation and wildcard matching |
| `tls` | Encryption on OpenSSL; only transforms bytes, knows nothing about sockets |
| `websocket` | WebSocket: the HTTP request, messages and the end of a session; only transforms bytes, too |
| `http` | Reading HTTP requests, for `websocket` and `http_server` |
| `http_server` | Answers HTTP requests of programs that watch the server; knows nothing about NATS |
| `system` | The system account: its events, requests to `$SYS.REQ`, and which page is where |
| `monitor_pages` | The numbers about the server as JSON, for HTTP and `$SYS.REQ` |
| `monitoring.h` | Settings of both |
| `connection_info.h` | What others may know about a connection, and the reasons for its end |
| `traffic.h` | Counters that one thread changes and all can read |
| `utf8.h` | Reading UTF-8 |
| `server` | Puts it together: signals, listen/run/stop, lame duck mode |
| `info` | The INFO message and the server id |
| `program` | The whole program: logging, pid and ports files, exit codes |
| `random_text.h` | Random names and ids |
| `unused_memory` | Gives freed memory back to the system |
| `options` | Command line, environment and settings |
| `credentials` | Login check: users, tokens, bcrypt, public keys, names in certificates |
| `nkey` | Ed25519 keys as text, nonces, and the check of signatures |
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
- Requests go from one account to the next within `Publisher::publish ()`. That can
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
- `WebSocketSession` changes its input in place, which is the buffer that all connections of a
  worker share. Whatever needs the bytes later must copy them.
- `Connection::queueRaw ()` is only for bytes that are no content for WebSocket. Everything else
  goes through `queue ()`, which also counts the headers of messages in `pending`.
- Both coroutines that accept connections run on the first thread. Otherwise the limit of
  connections, which both ports share, would not hold.
- The last worker is for `System`, `MonitorPages` and `HttpServer`, and has no connections. What
  happens to clients gets there with `asio::post`, also the numbers of a connection
  (`TransportTcp::describeConnections ()`), so that no client ever waits for somebody who watches.
- Count with `OwnCounter` of the own shard, and once per read or flush, never with an atomic
  addition for every message. What publishers read for every message (`Output::closed`) must not share a
  cache line with what another thread writes (`Output::sent`): that costs about 5%.
- Only `Client::leave ()` tells the `ConnectionObserver` about the end. The destructor must not: the
  last clients are destroyed after `System`.
- The server stops in this order: `System` sends its last event, then JetStream stops, then all threads.
- Never write `a && co_await f (temporary)`: GCC also destroys the temporary when `a` is false.
- Streams run on storage threads: workers without connections, after those with
  connections. A stream belongs to one of them. Clients never wait for it.
- Streams and the API are subscribers with an internal `Output`. Their sink must
  not handle anything right away, because a shard can call it in the middle of
  publishing: it only puts the data into the inbox of its thread.
- An internal `Output` is never closed for being slow. Above its limit, messages
  are dropped, and those who wait for a confirmation get a `429`. These take memory
  as well, so above twice the limit they end too.
- Only the first storage thread creates, changes and deletes streams. Requests about
  the content of a stream must stay in line with its messages, so the publishing
  thread puts them into the queue of the stream (`RequestRouter`). Never pass them on
  from another thread. `Host::use ()` has a lock, because the first thread also reads
  and changes streams.
- Nobody may hear about a message in a file before `Stream::flush ()` worked: not in
  a confirmation, not in an answer to a request, and not from `republish`. When it fails, all since the
  last flush is taken back, also what is known about duplicates, and old messages
  that the limits have removed for the lost ones come back.
- Never destroy something old in a file before the record that replaces it is
  synced (`MessageLog::syncNow ()`). The order of writes is otherwise lost when the
  power fails.
- The format of the files must stay readable. Change `FORMAT` in `stream.cpp` or the
  magic numbers in `log_format.cpp` when it can not.
- Slow work with files goes to `JetStream::Impl::_background`. It must not touch the
  stream, and the directory can be gone when it runs. There can even be a new stream in a
  directory of the same name, so never remove anything by its path there: use a `Directory`,
  or a name from `temporaryDirectory ()`.
- `Host::config ()` is only for the first storage thread. All others need `use ()`, and
  the stream can be gone each time.
- A backup sends one chunk at a time and then lets others use the thread. A stream
  that is restored belongs to the thread it will have, but only `Restore` knows it
  until the first storage thread has moved its files and added it. Its directory
  starts with `~deleted-`, so nothing stays of it after a crash.
- What a client sends in a backup is not trusted: never unpack more than one block at
  a time, because a few bytes can become megabytes. `Restore::proceed ()` lets others
  use the thread after each block.
- A `MessageIndex` returns copies of its entries, which do not change with it. Change
  one only through its functions, and never add a field for each message without
  measuring the memory: streams can have 100 million of them.
- What a new message replaces must go through `MessageStore::replace ()`, so that it comes back
  when the new one can not be written. That is also true for a marker and the message that it
  replaces: otherwise nobody hears that a key has ended.
- `_expiries` can have messages that are gone, so check that they are there. Numbers of messages
  that were taken back are used again, so those must be removed from it at once.
- Consumers run on the thread of their stream, and only after `Host::confirm ()`: they
  must not send what is not in a file yet. `Host::_mutex` protects them as well. Other
  threads may only call `Host::accepts ()`.
- `Consumers` is the `MessageStore::Observer`, called in the middle of a change. It must
  only count. What is gone can come back until the next flush, so `Consumer::dropRemoved ()`
  looks again later.
- Counting must not need a step per message and consumer, see `Consumers::update ()`. Call
  that before anything that uses or changes a consumer.
- Whatever changes a consumer must be followed by `Host::serve ()`, and one run must
  stay short: use the `Budget`.
- What a consumer remembers in files is `ConsumerState`. Whatever changes the state of a
  message must call `Consumer::touch ()`, unless a restart may forget it.
- Clients get the answer to a confirmation, and streams lose confirmed messages, only after
  `Consumers::settle ()` has written them. Never the other way round. When it can not write,
  there is no answer, and it tries again a second later with a whole new file.
- A reset of a consumer stays in line with its confirmations: the publishing thread puts it
  into the queue of the stream, like a request for messages. `Consumers::reset ()` writes the
  new state first, and changes nothing when that fails.
- Whether somebody listens to a push consumer is known from `SubscriberManager::watch ()`. It
  calls without a lock, but on any thread and in the middle of anything, so `Host::listen ()`
  only posts a check to the thread of the stream. The check looks again, because the news can
  be old.
- `Consumers::settle ()` must come before others look at the stream, because it removes
  messages.
- Files are not safe in the order in which they were written. Only the old file of a
  `ConsumerLog` tells which messages the stream had to remove, so a new one starts with a
  note that all messages must be checked at the next start. Another record cancels it, once
  what the stream has removed is synced. Never rely on the order of syncing instead.
- Such a check may remove from a `workqueue` only what a consumer surely had, see
  `Consumer::isDoneWith ()`: messages without a consumer wait for one, and so do those that a
  consumer has passed with another filter. With `interest`, everything that nobody needs goes.
- After a power failure, new messages get the numbers of lost ones. Whatever files say about
  numbers after the last message must be gone before that (`wasAhead` in `Consumers::load ()`).
- What a `StreamSource` listens to goes into a `Link`, and never to the `Host` itself: each new
  try has its own, so that nothing old can arrive. `Host::_mutex` protects the sources, but only
  the thread of the stream may make them do something, also when the stream is deleted.
- A `StreamSource` must not answer flow control before `flushed ()`: the other stream can then
  delete the messages.
- The position of a source must be in the same write as its messages (`MessageLog::note ()`).
  Each file starts with all notes, so older files can go.
- A batch must be alone in one write: `Host` flushes before and after it. Between
  `MessageStore::startBatch ()` and the flush, nothing else may be stored.
- All records of a batch have a mark in the log, and count only when all are intact. Never change
  one in place without `MessageLog::settle ()` before: the others would be lost at the next start.
- `Stream::commit ()` must find every error before it stores the first message of a batch. A new
  check for messages must go into `check ()` and into `checkInBatch ()`.
- What is known about fast batches goes back to the last flush when a write fails, and their answers
  wait for it: send them only from `Stream::takeAnswers ()`.
- `PendingSchedules` can have schedules whose message is gone. `Stream::runSchedule ()` checks that
  the message is still the last one of its subject.
- The next time of a schedule that was sent is a note of the log, in the same write as the message.
  Names of such notes start with a blank, and those of sources never do.
- `NewMessage` has views into its headers, which move when those change: read `id` and others again
  after `setHeaders ()`.
- `RouteCache` does not remember subjects with `$JS.ACK.`, because each is used once.
- `std::expected<json, JetStreamError>` takes an error as a value, because it can
  become JSON. Always return `std::unexpected`.
- A `Host` lives as long as something can be on its way to it: requests need an
  answer also when the stream was deleted meanwhile.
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
- With WebSocket, TLS comes first, then the HTTP request, and then the INFO. That has the host and port for
  WebSocket, and always `auth_required` when somebody needs a login, also with a `no_auth_user`.
- Every account can ask for `$SYS.REQ.USER.INFO`, `$SYS.REQ.SERVER.PING.CONNZ` and
  `$SYS.REQ.ACCOUNT.PING.{CONNZ,STATZ}`, and hears only about itself. All other requests to `$SYS`
  get a "no responders" message, unless the client is in the system account.
- When an account imports one of these subjects, the other account answers, and not `System`.
- Most answers have `server` and `data`, or `error` with `data: null` for wrong options. But `STATSZ` uses
  `statsz` instead of `data`, `IDZ` has neither, and events have all at the top.
- `received` and `sent` in a `DISCONNECT` event are what the client has received and sent, while
  `in_msgs` and `received` on the pages are what the server got.
- A login error makes two events: `CLIENT.AUTH.ERR`, and a `DISCONNECT` in `$G`, with the name that the client
  sent. A full account makes only the `DISCONNECT`. A second CONNECT looks like leaving and coming back.
- There are no `CONNS` events for `$G`.
- Requests whose filter (`server_name`, `host`, `cluster`, `tags`, `domain`) does not match get no answer.
- `/healthz` is the only page without indentation, and only `$SYS.REQ.SERVER.PING.HEALTHZ` has a `status_code`.
- With users only in the system account, all others still come in without a login (`addDefaultUser ()`).
- Errors of WebSocket itself give only a close message with `1002` and the reason. After other errors,
  it follows the `-ERR`, and the numbers and texts are in `WebSocketSession::closeAfter ()`.
- A user, token or `no_auth_user` in `websocket` replaces that of the other clients, but users and their
  permissions are the same. `verify_and_map` counts only from the `tls` block in `websocket`.
- Cookies fill only what CONNECT leaves out or has empty, each value on its own.
- `allowed_origins` and `same_origin` apply only to clients that send an `Origin`, as browsers do.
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
- Once any user has an `nkey`, the first INFO of each client has a `nonce`, and later ones do not.
  A client that names a key is checked only by that: a right password or certificate does not help.
  Without such users, the key is ignored. A `no_auth_user` with an `nkey` needs no signature, but
  a CONNECT, unlike one with a name.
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
- JetStream: features that are missing must give an error, and never be ignored.
  Nobody answers API subjects that do not exist.
- Clients read the error codes (`err_code`), and some of them the texts.
- Streams store only messages to their own account. Requests from other accounts
  lose their `Nats-Request-Info` header before they are stored.
- The checks of a message have a fixed order, which clients can see when several
  fail. An id counts as a duplicate before the limits are checked.
- Some limits look wrong, but are like this in nats-server: creating a stream again
  with the same settings needs room for its `max_bytes` a second time, and lowering
  the limits of a stream with `discard: new` removes nothing.
- With `interest`, messages that nobody wants get a normal confirmation and use up a number.
  All checks of the message itself still apply to them, but not the limits of the stream and
  the account, because they need no room: also a full stream accepts them. The exception is an
  invalid `Nats-TTL`, which is an error only when somebody wants the message. `workqueue` keeps them until there is a consumer.
- A message that was sent too often stays in such streams, until somebody confirms it.
- Deleting a message that is not there has other errors for streams in files than for
  those in memory.
- Only messages that get too old leave a marker, and only when no other message has their
  subject. Purging and deleting leave none, and neither does the end of a marker or of a
  message with `KV-Operation: PURGE`.
- A `Nats-TTL` below `subject_delete_marker_ttl` is raised to that, also in the stored header,
  except with `max_msgs_per_subject: 1`. `never` also protects from `max_age`.
- `subject_delete_marker_ttl` turns on `allow_msg_ttl` and `allow_rollup_hdrs`, and turns off
  `deny_purge`. With `pedantic`, it is an error instead. An update can not turn off
  `allow_msg_ttl`.
- The limits apply before a rollup removes anything, so old messages of other subjects can go
  although there would be room afterwards. Only `discard_new_per_subject` ignores rollups.
- Direct gets have only a status in the headers as error, ignore unknown fields, and
  count nowhere. Without `allow_direct`, it looks as if nobody listens. `no_hdr` does
  nothing together with `multi_last`.
- Clients can publish to `a.*` and to subjects with control characters, only not with
  blanks, tabs and line feeds. Whatever a stream can store, a restore must accept.
- The new subject of a `subject_transform` is the one for all checks. Copies from
  `republish` go out before the confirmation. Restored messages get neither.
- Consumers: requests for messages get a status in the headers instead of an error, and
  clients read the exact texts. Without `expires`, `no_wait` ends with a `404` or `408`.
  Requests of clients that are gone end silently.
- Requests to consumers that do not exist get a "no responders" message, also their
  confirmations, and so do confirmations when the consumer wants none.
- The reply subject of a delivered message (`$JS.ACK.…`) has numbers that clients read, so
  it stays the same in other accounts.
- Push consumers send only while somebody has subscribed to exactly their `deliver_subject`:
  wildcards do not count, and with a `deliver_group` only that queue group does. An import of
  another account counts as well.
- A heartbeat shows the last flow control request that nobody has answered
  (`Nats-Consumer-Stalled`). Clients answer that one, so a lost request does no harm.
- With `ack_policy: flow_control`, the answers to flow control confirm messages in their
  headers, and `$JS.ACK.` does nothing. Such messages are never sent again by themselves.
- A paused consumer still sends heartbeats, ends requests with `no_wait`, and is deleted when
  nobody uses it. Creating or updating it can not change `pause_until`; only `PAUSE` can.
  Each create or update of a paused consumer sends a `PAUSE` event, also without a change.
- Nobody answers a reset of a consumer that does not exist, and there is no "no responders"
  message either. Resets do not count as requests to the API.
- Requests that are only a number, or empty, have no priority group and skip all checks for
  groups. They can get messages while nobody is pinned, but are never pinned themselves:
  the `Nats-Pin-Id` header is empty then. That header does not count for `max_bytes`.
  Who is pinned is forgotten after a restart.
- There is only one pinned client for all groups of a consumer, and `priority_groups` in the
  information shows only the first group. `UNPIN` with any group of the consumer removes that
  client, and always sends an event with the group of the request, also when nobody was pinned.
- `UNPIN` and `RESET` ignore unknown fields, unlike other requests to the API.
- Clients look at the `version` in the INFO: the JavaScript client refuses to reset consumers
  before 2.14. `JETSTREAM_API_LEVEL` is 4, because that is the highest level which a setting of a
  stream or consumer needs in nats-server. Its own is higher.
- A schedule gets `Nats-Rollup: sub`, so each subject has only one. Any other message on its subject
  ends it, and so does one with `Nats-Schedule-Next: purge` and `Nats-Scheduler`.
- Messages of a fast batch say everything in their reply subject, which ends with `.$FI`. Requests from
  other accounts have it in `Nats-Request-Info`, and the export needs `response: stream`.
- In a fast batch, errors and gaps end it with a result of what is stored, unless the client allows gaps.
  Going back in the numbers always ends it. Batches that time out end silently.
- `no_ack` does not turn off the answers in fast batches, except the first one.
- An export has one answer for each request, unless it has `response: stream`. Reading a stream
  of another account needs that for `$JS.API.>`.
- Messages for a mirror or from a source have passed the checks of the other stream. They lose
  `Nats-Expected-…` and `Nats-Batch-…`, and a rollup or TTL has no effect without the setting,
  instead of an error. Sources notice duplicates, mirrors do not.
- Messages of a batch get an empty answer, and only the last one the result. Publishers without a
  reply subject hear of a lost batch only in the `BATCH_ABANDONED` event, which comes for gaps,
  timeouts and too many messages, but not when the checks at the end fail.
- In a batch, `Nats-Expected-Last-Sequence` is allowed only in the first message, and errors about
  expectations within the batch have another code (`10164`) than those about the stream (`10071`).
  `Nats-Batch-Commit: eob` ends a batch without being a message.
- Counters take only messages with `Nats-Incr` and without data, and refuse rollups and
  expectations. Streams without `allow_msg_counter` refuse `Nats-Incr`, but not from a source.
- Consumers with `direct` are in no list and no count, except in `consumers` of the account, and
  not in files. With `sourcing` and a stream that is not `limits`, they become durable ones with
  `flow_control`, so that messages stay until the other stream has them.
- `Nats-Stream-Identity` in the request for such a consumer, or for a reset, asks for the
  identity of the stream. That is a hash of its creation time, the same as in nats-server.
- All consumers of streams in files survive a restart, also those without a name, except with
  `mem_storage`. Their time without use starts again, and open messages are sent again only
  after a second. A backup has all consumers, also those in memory.
- A restored consumer goes on after its last delivery, and never uses its `deliver_policy`
  again, not even when nothing was sent yet. Only when its `ack_floor` in the backup is before
  `opt_start_seq`, it begins there and forgets its state, like in nats-server. Backups do not have the selection of
  `last_per_subject`, so the consumer then also gets the messages between, like with
  nats-server. Do not select again: that would leave out messages that came later.
- Backups have the format that nats-server uses since 2.15, in both directions.
  Every part of a restore gets an empty answer, and errors come only at the end.
- Without any `accounts`, all clients can use JetStream. Otherwise only accounts
  with a `jetstream` setting can, and the others get an error from the API.

Deliberately stricter: the program refuses to start with incomplete or empty
credentials or an empty address, instead of running more open than the user
expected. Settings that are not supported yet are errors too, unless clients can
not notice. A `--tls…` argument replaces only its own setting of the
configuration file, while nats-server also forgets `verify` and the others.
`pinned_certs` without `verify` is an error: nats-server starts, but nobody can
connect with TLS. Users without a password or `nkey`, an empty `nkey`, empty lists of users or allowed
subjects (nats-server allows everything then), and login arguments next to
`users` are errors too. So are accounts without any login (nats-server lets
everybody in), and `max_subscriptions: 0` for an account. For sharing, whatever
nats-server accepts but ignores or can not use is an error: invalid subjects to
export, an empty list of `accounts` (everybody, there), `accounts` together with
`account_token_position`, the same export twice, `prefix` for a service or
together with `to`, imports from the own account, functions with numbers below 1,
and functions inside a longer token. An import can use each wildcard only once
(nats-server crashes), and its subject in the other account can not have `$1`.
For JetStream, these are errors: an account that uses it while the server has it
turned off, accounts that together may use more memory than the server, and 0 for
a limit where nats-server takes that as unlimited, such as `max_streams`. A
stream can not have a `first_seq`, and a purge no `seq`, above half of the possible
numbers: nats-server starts again at 0 after the last one. An empty `store_dir`, or
one that is there twice, is an error, and so is a directory that another server uses. The subject of a stream
can have 4096 characters. Recursion over longer ones needs too much stack.
For `websocket`, these are errors: a block without a `port` (0 turns it off, like in nats-server),
both `websocket` and `ws` (nats-server mixes them in a random order),
an `authorization` that is empty or not complete, a user or token together with `no_auth_user`, and
control characters in `headers`.
For monitoring, `system_account: "$G"` and a `state` of `connz` that does not exist are errors.

Deliberately different: a `no_auth_user` with a bcrypt password works, while
nats-server refuses everybody who uses it. A client that was a `no_auth_user` with an `nkey` can log in
as another user later; nats-server ignores that. A second request with the same reply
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
nats-server only removes the exact one. The texts for invalid JSON and `sample_freq` are not
those of Go, but the error codes are the same. Reading from a `start_time` before 1678 finds
the first message, while nats-server finds none. JetStream requests that find no
room to wait get a `429`; nats-server drops them silently. Requests about the content
of a stream keep their order with messages of the same client, while in nats-server
they often overtake them. Changing a stream to `mirror_direct` without a mirror is
an error, like when creating it; nats-server accepts it. Streams are in a directory
`stanxx` in the `store_dir`, in a format of their own. On a full disk, publishers get the
reason as an error, and the server goes on; nats-server gives no answer. `compression:
s2` is accepted, but the files are not compressed. After a restart, the `last_ts` of an
empty stream stays as it was, and a stream never shows `lost` messages: what is damaged
is in the log of the server. Streams that can not be loaded stay on the disk and block
their name, also when only a consumer needs something that is not supported. An empty
destination for `republish` always means none, while in nats-server an update then sends every message to its own subject again. `up_to_seq` of a direct get
can be above the last message, also for streams in files. A restore that fails leaves
nothing behind; nats-server sometimes keeps a part of the stream. Backups from
before nats-server 2.15, or with subjects or headers that no client could send are
errors. So are messages to a stream whose subject has more than 4096 characters, also
after its `subject_transform`; copies for `republish` with a longer one are left out.
The `max_bytes` of a direct get can not be above `max_pending`, and the end says what is
left. Unfinished restores count for `max_streams` when another one starts. A direct get with
more than 1024 different filters with wildcards in `multi_last` gets a `413`.
The texts of errors about transforms and damaged backups are not the same.
A delete marker is stored at once also in a full stream with `discard: new`, because it takes
the place of a message; nats-server waits for room. A `Nats-TTL` that is too large for the
calculation means 68 years, while nats-server deletes the message at once. In a sealed stream,
messages with a TTL end without a marker.
For consumers: `ack_floor` goes on when a message was sent `max_deliver` times, while
nats-server keeps it until the next confirmation. A message that did not fit into a
request keeps its place; nats-server puts it behind others that are sent again, and with
`last_per_subject` it loses the message. Requests that wait get new messages also after a
purge. It forgets at once exactly those open messages that it removed, whatever the filters
are: open messages can be from before the last change of a filter, and nats-server then loses
some that are still there. `num_pending` is always exact, also when filters overlap, when the first message is
still far ahead, and with `last_per_subject` after messages were deleted. With
`ack_policy: all`, confirming a message that is not open any more still confirms all
before it. After a new filter, `last_per_subject` sends nothing any more that does not
match it, but also the last messages of subjects that did not match before. Messages that
are sent again come in the order in which their time was over, while nats-server sorts those
that it notices together by their number.
For mirrors and sources: only real circles of streams are refused; nats-server also refuses some
streams that read the same one in two ways, depending on the order. Filters of one source that
overlap are an error at once, because its consumer could never have them. The name in `mirror`
is checked also with `external`. A mirror that becomes a normal stream loses `mirror_direct`. A
mirror with that answers direct gets only when the stream itself can not; in nats-server, they
share them. It waits for room when it is full, while nats-server leaves those messages out. What can
never be stored in a mirror is left out, with a warning. So is a message from a source
whose subject has more than 4096 characters, also after its transform, and one that is no
counter for a stream with `allow_msg_counter`, where nats-server tries the same message for ever. The `lag` is right before the
first message comes. In a sealed stream, nothing is read from others.
For batches and counters: open batches of one stream can have as many bytes as can wait for it
(`max_buffered_size`, at most 1 GB); the one that goes above gets a `429` and ends, with the reason `large`. 0 is
an error for the limits in `batch`. Messages that nobody wants need no room in a batch either. A
counter starts again at 0 after a delete marker; nats-server calls it broken.
For fast batches: a wrong `Nats-Expected-Last-Msg-Id` has its usual code (`10070`) and not `10077`,
and no batch can stay open after an error without the client hearing its result.
For schedules: those that are due come in the order of their times. What was missed while the server
was down is sent once. Without any interest in the target, a repeating schedule still goes on, while
nats-server stops it. When there is no room, it tries again every second, without stopping others.
After clock changes at midnight, cron patterns match the right days, while nats-server can choose a wrong
one or miss some. Patterns that match nothing are an error at once; nats-server can hang. Time zones come from the system (`tzdata`).
`persist_mode: async` only turns off `sync_interval: always` for that stream: confirmations still wait
until the message is written, so a killed server loses nothing.
Consumers get messages after each batch from the publishers, so the limits of a very
small stream can remove some before that. After a restart, refused messages are still sent
again at once, `last_per_subject` goes on with the messages that it has chosen, and the first
answer to a change shows the current state. Confirmations that were answered also survive
when the server is killed. Restored consumers that are ahead of their stream go back to its
end. The state of one consumer in a backup can have 64 MB. In a `workqueue`, messages that a
consumer has passed with another filter are never removed without being confirmed;
nats-server removes them after a restart or restore, when they match the new filter. Backups
have `stanxx_filter_start` for that, which nats-server ignores.
A restore ignores `redelivered` messages that the consumer can not have sent yet;
nats-server shows them in `num_redelivered`.
A push consumer counts only messages that somebody got. nats-server also counts and
loses for a while those that it sends after the last subscription is gone, such as after an
`UNSUB` with a limit. `push_bound` is shown only while somebody listens, also right after a
change of `deliver_subject`. A new `deliver_group` works at once, and gets the open messages
again, like a new `deliver_subject`; flow control starts again for both. It counts the
subject that clients see, and not the `deliver_subject`. When messages can not
be delivered because of permissions, it tries again every 100 ms. The setting `direct` is
only for servers, so it is an error.
For monitoring: numbers of `received` messages in `CONNS` events are right, while nats-server often shows 0. Answers over NATS are
compressed only with `snappy` (or `s2`), and never with gzip. `/healthz` also finds streams in memory. `RELOAD` is an
error. There is no `config_digest`, `write_deadline` or `feature_flags`, and no `/stacksz`, `/debug/vars`, `/raftz`,
`/ipqueuesz` and nothing like them in `$SYS.REQ`. Connections over HTTP are limited to 100, and to 10 seconds for a
request. Of closed connections, at most 100 subscriptions each are remembered, and 64 MB in all.
For WebSocket: after an error in the request, the connection closes, and a request can have 64 KB.
Nobody gets an answer on paths that end with `/leafnode`, except a `404`. Clients always get the
`-ERR` and the close message after a protocol error; nats-server mostly loses both. Without a
`handshake_timeout`, clients have 10 seconds; nats-server waits for ever. `compression` is
accepted, but never agreed on with a client.
A reset to a sequence above half of the possible numbers is an error. After a reset to a
message that is still far ahead, the consumer waits for it also after a restart. Only a client
that can take the message becomes the pinned one. When the policy or the group of the
pinned client is gone after an update, it is not pinned any more, with an event. A client that
reads too slowly keeps its place with `prioritized`. The `ack_time` of a sample is never
negative. When a consumer loses its last filter, it gets all new messages from then on, and with
`interest` they are kept for it; nats-server misses some.
With `interest`, open messages stay when the filter of their consumer changes, and new
ones do not when they are before the start of all consumers. Messages that nobody needs go
at once, when the last consumer that matched them is deleted or gets another filter, and
when the stream changes from `limits`. With `ack_policy: all`, a confirmation also removes
earlier messages that were sent too often. Messages that are deleted while they are open
are dropped also when the filter does not match them any more. An `opt_start_time` before
1678 or after 2262 is shown as the first or last possible time.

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
./build/release/benchmarks/load_test 4222 stream 4x4000 128 1000000   # needs --jetstream
./build/release/benchmarks/load_test 4222 files 4x4000 128 1000000    # the same on disk
./build/release/benchmarks/load_test 4222 read 4x1000 128 1000000     # direct gets
./build/release/benchmarks/load_test 4222 work 4x100 128 1000000      # one consumer for all
./build/release/benchmarks/load_test 4222 queue 4x100 128 1000000     # the same as a work queue on disk
./build/release/benchmarks/load_test 4222 consume 4x1000 128 1000000  # each its own, no acks
./build/release/benchmarks/load_test 4222 push 4x1000 128 1000000     # the same with push consumers
```

## Code style

- Run `clang-format -i` on changed C++ files. CI does not check this.
- Types are `PascalCase`, functions and variables `camelCase`, private members
  `_camelCase`, constants `UPPER_CASE`. There is a space before parentheses.
- Comments are short and explain why, or what a caller must know.
- `tests/running_server.h` has a server and a client for tests,
  `tests/jetstream_client.h` has the same for JetStream,
  `tests/clients_without_sockets.h` has clients of a single thread, and
  `tests/http_client.h` reads the pages, `tests/certificates.h` makes certificates, `tests/signing_key.h` private keys. `tests/backup_data.h` has a backup made by
  nats-server. `tests/file_size_limit.h` makes writing
  fail, like on a full disk, and `tests/power_failure.h` shows what is left after a power failure.
- Server tests use real sockets on port 0. Wait for an event (such as a `PING`
  answered by `PONG`) instead of sleeping.

## Git

Work on a branch and open a pull request to `main`. Commit or push only when
asked to.

## Releases

1. Change `VERSION` in `stanxx/program.cpp`, and merge that to `main`.
2. Wait for CI on `main`, then push a tag of the same version: `git tag v0.1.0 && git push origin v0.1.0`.

`.github/workflows/release.yml` then builds and tests the program for x86-64 and ARM, and publishes both,
also as the image `ghcr.io/apinprastya/stanxx` (`docker/Dockerfile`).
Versions with a `-`, such as `v0.1.0-rc.1`, become prereleases, and not `latest`. Started by hand, it only
builds, to try it out.
