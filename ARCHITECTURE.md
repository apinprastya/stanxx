# Architecture of stanxx

stanxx is a NATS server in C++23, built on standalone Asio. It behaves like
nats-server for clients, but is organised differently inside to be faster. This
document explains how the parts work together, and why.

- [AGENTS.md](AGENTS.md) has the rules for changing the code: building, testing,
  threading rules, and protocol details that are easy to get wrong.
- [ROADMAP.md](ROADMAP.md) says what comes next.

## The main ideas

1. **One thread per CPU, and every client belongs to one of them.** Only that
   thread reads from, writes to and runs the client, so most code needs no locks.
2. **Look up once, then remember.** All threads share the subscriptions, but each
   thread caches where the messages for a subject go.
3. **Batch everything.** Messages are collected while one read is processed, and
   handed over once at the end. Crossing threads costs once per read, not once
   per message.
4. **Memory stays limited.** Fast publishers are slowed down, and clients that can
   not keep up are disconnected.

## Overview

```mermaid
flowchart TB
    main["main.cpp"] --> program["program<br>logging, pid file, exit codes"]
    program --> options["options and config<br>arguments, environment, file"]
    program --> server["Server<br>signals, start and stop"]
    server --> accounts["Accounts<br>shared by all threads"]
    server --> transport["TransportTcp<br>accepts connections"]
    transport --> w1["Worker 1"]
    transport --> w2["Worker 2 ..."]
    transport --> w3["Storage threads<br>only with JetStream"]
    server --> jetstream["JetStream<br>API and streams"]
    jetstream --> w3
    server --> system["System<br>system account, monitoring"]
    system --> w4["System thread"]
    transport --> w4
    transport -.-> helpers["Helper threads<br>slow password checks"]
    w1 --> shard["Shard<br>route caches, batching"]
    w1 --> connection["Connection<br>socket, timers, TLS, WebSocket"]
    connection --> client["Client<br>protocol of one connection"]
    client --> parser["MessageParser"]
    client --> shard
    shard --> accounts
```

`main.cpp` only calls `runProgram ()`. Everything else is in the library in
`stanxx/`, so tests can use all of it.

| Layer | Files | Knows about |
|---|---|---|
| Program | `program`, `options`, `config`, `unused_memory` | Files, arguments, the environment |
| Server | `server` | Signals, starting and stopping |
| Network | `transport_tcp`, `tls`, `websocket` | Sockets, threads, timers, encryption |
| Protocol | `client`, `parser`, `info` | NATS commands, but no sockets |
| Login | `credentials`, `nkey`, `permissions`, `distinguished_name` | Users and what they may do |
| Routing | `publisher`, `account`, `subscriber`, `shard`, `subject.h`, `subject_transform`, `service_replies` | Who gets which message |
| Watching | `system`, `monitor_pages`, `http_server`, `http` | Numbers and events, but not how clients work |
| Streams | `jetstream`, `stream`, `stream_config`, `message_store`, `direct_get`, `stream_backup` | Stored messages, but no connections |
| Files | `message_log`, `log_format`, `file` | Bytes on the disk, but no rules of streams |
| Backups | `stream_archive`, `s2` | The format of nats-server for backups |

`Client` writes into buffers and never touches a socket. So the protocol can be
tested without a network, and TLS and WebSocket needed hardly any changes there.

## Threads and ownership

```mermaid
flowchart LR
    subgraph one["Worker 1: one thread"]
        c1["Connections and Clients"] --> s1["Shard 1"]
    end
    subgraph two["Worker 2: one thread"]
        s2["Shard 2"] --> c2["Connections and Clients"]
    end
    s1 -- "batch of messages" --> s2
    s1 -. "lookup, only when not cached" .-> subs[("Subscriptions<br>of an account")]
    s2 -.-> subs
```

A `Worker` is one thread with one `io_context`, one `Shard` and its connections.
New connections are given to the workers in turn, and stay there.

| Object | Used by | Protected by |
|---|---|---|
| `Connection`, `Client`, `Shard`, `RouteCache` | One thread | Nothing needed |
| `Output` | Its owner, and all shards that send to it | Atomics, and one slot per shard |
| `System`, `MonitorPages`, `HttpServer` | The system thread | Others give it work with `asio::post` |
| `OwnCounter` | One thread changes it, all read it | It is an atomic, but never needs a locked addition |
| `SubscriberManager` | All threads | A read/write lock, avoided by caching |
| `Account` | All threads | An atomic connection count |
| `Permissions`, `Credentials`, `TlsContext` | All threads | They never change |
| `ServiceReplies` | All threads | 16 parts with a lock each |
| `OpenRequests` | All threads | A lock, only for users with `allow_responses` |
| `Stream` | Its storage thread, and the first one | A lock, taken once per batch |

**`Output` is the meeting point between threads.** Each client has one, and it
has a separate buffer (slot) for every shard. A shard only writes into its own
slot, so adding a message for a client of another thread needs no lock.
Subscriptions keep the `Output` alive, not the `Client`, so a message that is on
its way when a client leaves does no harm.

## The way of a message

```mermaid
sequenceDiagram
    participant P as Publisher
    participant C as Client on worker 1
    participant S as Shard 1
    participant T as Worker 2
    participant R as Subscriber
    P->>C: PUB subject and payload
    C->>C: check permissions
    C->>S: where does this subject go?
    Note over S: answered from the cache,<br>or looked up and remembered
    C->>S: write MSG into the slots of the receivers
    Note over C,S: repeated for every message of this read
    S->>T: flush, one batch per worker
    T->>R: one write to the socket
```

1. **Read.** `Connection::read ()` reads up to 64 KB into a buffer that all
   connections of the worker share. With TLS, `TlsSession` decrypts it first.
2. **Parse.** `MessageParser` calls the `Client` for each command. The input can
   be split at any byte. Only incomplete commands are copied.
3. **Check.** `Client::processPublish ()` applies the mappings of the account,
   then checks permissions and reserved subjects. It remembers the answer per subject.
4. **Route.** `RouteCache::route ()` returns the subscribers, and the members of
   each queue group. A queue group gets the message once, starting at a random
   member.
5. **Write.** The `MSG` or `HMSG` is written directly into the slot of each
   receiver.
6. **Flush.** After the read (or after 1 MB), `Shard::flush ()` hands the
   buffers over: to other workers first, and to its own clients last. So when a
   publisher gets a `PONG`, its earlier messages are already on their way.
7. **Send.** The owning worker queues the buffers and sends everything it has in
   one write. What arrives during a write goes out together in the next one.

Messages from one publisher to one subscriber always keep their order.

## Subscriptions and route caches

A `SubscriberManager` stores the subscriptions of one account in a `SubjectTree`.
This tree has one level per part of the subject, with separate branches for `*`
and `>`.

Looking up needs a lock, so results are cached. Every change increases a number,
the *generation*. A `RouteCache` compares it before each use, and starts again
when it has changed.

Subscriptions with a limit (`UNSUB <id> <max>`) need an exact count over all
threads. Without a limit, each shard counts on its own and reports the sum at the
next flush. Once there is a limit, every message is counted at once with
`claim ()`.

## Accounts

Clients only see messages from their own account. Each `Account` has its own
`SubscriberManager`, limits and number of connections, and users without an
account are in `$G`.

Each shard has one `RouteCache` per account, which the clients of that account
share. A client points directly to it, so publishing never has to look up the
account. Separate caches also mean that new subscriptions in one account do not
slow down the others. The cache is freed when the last of these clients leaves.

## Sharing between accounts

An account can export subjects, and others can import them, under other names if
they like. There are two kinds, and they work differently.

**Streams** are messages for others. A subscription that matches the import gets a
copy in the exporting account, with the subject as it is called there. From then
on, that account treats it like any of its own subscriptions, so publishers there
do no extra work. The new name is part of the cached route.

**Services** are requests to others:

```mermaid
sequenceDiagram
    participant B as Requester in account B
    participant S as Client of the requester
    participant R as ServiceReplies of account A
    participant A as Service in account A
    B->>S: PUB ask, reply inbox
    S->>R: remember "B, inbox"
    R-->>S: _R_.x.1
    S->>A: MSG help, reply _R_.x.1
    A->>R: PUB _R_.x.1 (on the client of the service)
    R-->>A: "B, inbox"
    A->>B: MSG inbox
```

The service never sees the reply subject of the other account, and can answer only
to what `ServiceReplies` made. One answer ends the request, unless the export
allows several; then an empty one does, or a pause (2 minutes by default). Above
128 MB per account, the oldest requests are forgotten.

A request can pass through several accounts. `Publisher::publish ()` calls itself for
each of them, still on the thread of the requester. The route caches of all these
accounts belong together (`RouteCaches`), so that none of them disappears on the
way.

Exports, imports and mappings never change while the server runs. `Accounts`
connects them at the start, and refuses what is not exported or goes round in a
circle.

## JetStream

A stream stores the messages to its subjects, and confirms each of them to the
publisher. Consumers read them, and remember for their clients how far they are.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant C as Client on worker 1
    participant H as Host on a storage thread
    participant S as Stream
    P->>C: PUB orders.new, reply inbox (many of them)
    C->>H: one batch, like for any other subscriber
    loop every message
        H->>S: publish
        S->>S: check headers, duplicates and limits, then store
        H->>H: write the confirmation
    end
    Note over H,S: streams on disk: write all of them to the file,<br>and only then confirm
    H->>C: flush, one batch of confirmations
    C->>P: MSG inbox
```

**A stream is a subscriber.** It subscribes to its subjects in its account, so
normal routing finds it, and subjects without a stream cost nothing extra. Instead
of a client, a `Host` gets the messages.

**Storage threads** are workers without connections, one for every four with
connections. Each stream belongs to one of them, which gives its messages their
order and numbers. Slow storage never holds up clients.

| Part | Role |
|---|---|
| `JetStream` | Creates everything below, one per server |
| `Tenant` | One account: answers `$JS.API` requests, and knows its streams |
| `Host` | Connects one `Stream` with its account, its thread and a timer |
| `Backup`, `Restore` | One transfer from or to a client |
| `Stream` | The rules: limits, duplicates, expected sequence numbers |
| `Consumers` | All consumers of one stream: who has something to do, and when |
| `Consumer` | What one consumer has sent, to whom, and what is confirmed |
| `MessageStore` | Which messages there are, by number and by subject. Has their content too, or a `MessageLog` |
| `MessageLog` | The files of one stream with its messages |
| `ConsumerLog` | The file with its consumers |

`Stream`, `MessageStore` and `Consumers` know nothing about threads or clients, so
they are tested on their own.

**Requests** go to the first storage thread, which creates, changes, lists and
deletes all streams. Requests about the content of one stream (its state, purging,
reading and deleting messages) go into the queue of that stream instead: the
publishing thread finds it with `RequestRouter`. So they stay in line with the
messages of the same client, even when it does not wait for answers.

**Direct gets** take the same way, but skip everything the rest of the API does, such
as events and counting. Many clients read like this, for example those of the Key-Value
store.

**Other subjects.** `Stream::publish ()` renames the subject first, if the settings say
so. With `republish`, it also returns a copy for others, which the `Host` sends together
with the confirmation.

**Key-Value and Object Store** are only streams with special settings; the clients do the
rest. Each key is a subject. With a `Nats-Rollup` header, a new message removes the older
ones of its subject, or all. `MessageStore::replaceOlder ()` does that like for the limits,
so they come back when the new one can not be written.

**Messages end** because of the `max_age` of the stream, or their own `Nats-TTL`. Only those
with a TTL take extra memory for it, in a heap with the next one first. What was removed
meanwhile stays in there until its turn or until there is too much of it. With
`subject_delete_marker_ttl`, a marker takes the place of the last message of a subject, so
that those who watch a key hear about its end (`Stream::replaceByMarker ()`).

**Batches** (`allow_atomic`) wait in `OpenBatches` until their last message comes. Then
`Stream::commit ()` checks all of them first, each as if the ones before it were stored
already, and only then stores them. So nothing has to be taken back when one is wrong.

**Fast batches** (`allow_batched`) are stored message by message, but only some get an answer,
which says how many more the client may send before the next one. `FastBatches` follows each batch
and collects the answers. They go out after `Stream::flush ()`. When that fails, each batch goes
back to what is safe, and its client hears about that instead.

**Schedules** (`allow_msg_schedules`) are normal messages with a `Nats-Schedule` header, the last
ones of their subjects. `PendingSchedules` only knows when each is due, and the timer of the
stream calls `Stream::runSchedules ()`, which looks for the message again and stores a new one for
the target. `Schedule` calculates the times. For schedules that repeat, the next time is a note in
the log, in the same write as the new message. So a restart sends nothing twice, and what
was missed while the server was down is sent once.

**Counters** (`allow_msg_counter`) keep the sum of each subject in its last message. A new one
with `Nats-Incr` becomes the next sum. For messages from a source, `Counter` remembers in a
header what each source had last, so the sum stays right when some are missing between.

**When a stream can not keep up,** publishers are slowed down as for any other
receiver. Above 128 MB that wait for one stream, messages are dropped, and their
publishers get the error `429 Too Many Requests`.

### Consumers

A consumer sends messages of its stream to clients that ask for them, and sends them
again until somebody confirms them.

```mermaid
sequenceDiagram
    participant W as Client
    participant H as Host on the thread of the stream
    participant C as Consumer
    W->>H: $JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>
    H->>C: pull
    Note over C: waits until there are messages
    H->>C: deliver, at the end of every batch
    C->>W: message, reply subject $JS.ACK.<stream>.<consumer>.<numbers>
    W->>H: $JS.ACK… with +ACK, -NAK, +WPI, +NXT or +TERM
    H->>C: acknowledge
```

**Everything runs on the thread of the stream,** in line with its messages. So a
consumer needs no locks, and never sees a message before it is stored safely. Other
threads only know the names of the consumers: requests to one that does not exist get
a "no responders" message without asking that thread.

**What a consumer knows.** `_next` is the first message it has not looked at. `_pending`
has those that were sent, but not confirmed, and `_redeliveries` those of them that
must be sent again. `MessageStore::findMatches ()` looks for the next messages, a limited
number at a time. For each search, it chooses between going through the messages and asking
every subject, whatever takes less time.

**Counting.** Clients see with every message how many are left. Consumers hear about
new and removed messages (`MessageStore::Observer`) and count them. With a thousand
consumers on a stream, that must not cost a thousand steps for every message. So
those with a filter are found by the subject, and all others count later: they
only need to know how many there were since the last time.

**Taking turns.** `Consumers::run ()` gives each consumer that has something to do a limited
number of messages, and stops after about a megabyte, so that a new message or another
stream on the same thread does not wait for long. All waiting (expired requests,
heartbeats, missing confirmations, unused consumers) needs only one timer per stream:
`nextWake ()` says when it must ring.

**Slow clients** get nothing until they have read what is on its way to them. Their
requests wait meanwhile, and others get their turn.

**Push consumers** send to one subject instead of answering requests, as long as somebody
listens there. The stream can not ask for that before every message, so
`SubscriberManager::watch ()` tells it when a subscription for exactly this subject comes or
goes. With flow control, only 2 MB can be on their way at first, and twice as much after
each answer, up to 32 MB. When half of that is used, the client gets a message with the reply
subject `$JS.FC.<stream>.<consumer>.<id>`, and answers it once it has handled everything
before. A rate limit delays the next message until its bytes are allowed.

**Priority groups** change who gets the next message, and only `Consumer::findRequest ()`
decides that. Usually, requests take turns. With `prioritized`, they are sorted instead.
With `overflow`, some are left out until enough is waiting. With `pinned_client`, the first
one that gets a message gets an id with it, and from then on only requests with this id
count, until the client has asked for nothing during the `priority_timeout`.

**Pausing and resetting.** A paused consumer keeps its requests and heartbeats, but sends
nothing. A reset makes a new `ConsumerState`, as if the consumer had just been created at
another message. It is written first, and only then used.

**On disk.** Consumers of streams on disk are saved too, unless they have `mem_storage`.
Each remembers what has changed. `Consumers::settle ()` writes that for all of them at
once, after each round of work. Only then does it answer those who asked for an answer to
their confirmation. So a crash can make a message arrive twice, but a confirmed one never
comes back, and an open one is never forgotten.

**Work queues and interest.** With these settings, a stream removes what nobody needs any
more: with `workqueue` what its only consumer has confirmed, and with `interest` what all
consumers have confirmed that match the subject. A consumer collects what it lets go, and
`settle ()` asks the others. That comes after writing the confirmations, because a message
that is gone can not be sent again. After a crash in between, the file still tells what was
confirmed, and the messages are removed at the start. When a consumer is deleted or gets
another filter, or when the stream starts to work like this, all messages are checked, a
part at a time. The file remembers that this is not finished.

### Streams on disk

```
<store_dir>/stanxx/lock                         only one server at a time
<store_dir>/stanxx/<account>/<stream>/
    stream.json                                 the settings
    0000000001.log, 0000000002.log, ...         the messages, up to 32 MB per file
    0000000001.index, ...                       to start faster
    0000000001.consumers                        the consumers
```

**Files only grow at the end.** A `.log` file is a list of records: messages, and
notes about which older ones are gone. A whole batch is one write. The rules of the
stream are the same as in memory: `MessageStore` has about 10 bytes per message in
memory, with the place in the file instead of the content.
`MessageIndex` keeps 64 neighbours together, and each field in as few bytes as these
need. `SequenceList` does the same for the messages of each subject.

**Only confirmed when written.** `Host` keeps the confirmations of a batch until
`Stream::flush ()` has worked. Space for a batch is reserved before it changes
anything, so a full disk refuses new messages without removing old ones. When a
write fails anyway, its messages are taken back, and their publishers get an error.
Old messages that had to go for them come back (`MessageStore::restoreEvicted ()`).

**Starting reads the logs.** Every record has a checksum. An unfinished write at the
end is cut off, and damage in the middle loses only the records it hit. The
`.index` files say the same as the logs without the content, and how long messages with a
`Nats-TTL` stay. They can be deleted at any time: a missing or wrong one is made again.

**A batch counts only as a whole.** It starts with a record that has its size, and each of its
records has a mark. When reading finds any of them damaged or missing, it skips them all. So
a single message in there must never be overwritten: that would look like damage, and the
others would be lost at the next start. Before that, a `settled` record at the end of the file
says that the batches before it are safe on the disk.

**Space comes back** by deleting files without messages. Files that are mostly empty
are written again without the gaps. Something old is only destroyed once the record
that replaces it is safe on the disk (`MessageLog::syncNow ()`).

**Consumers have their own file** (`ConsumerLog`). It starts with the state of all, and then
has only changes. When these are a lot, a new file starts, and the old one is deleted as
soon as the new one is safe. The same happens at each start of the server. The new file says
that all messages must be checked, until it is sure that a power failure can not bring back
what the stream has removed.

**Power failures** can take what the operating system has not written yet. A
background thread syncs every two minutes, and every finished file. With
`sync_interval: always`, this happens before each confirmation. The files of the messages
and of the consumers can lose a different amount. When consumers know more messages than
the stream, `fitToStream ()` sets them back, because new messages get the same numbers
again.

### Backup and restore

```mermaid
sequenceDiagram
    participant C as Client
    participant T as Storage thread of the stream
    participant M as First storage thread
    C->>T: STREAM.SNAPSHOT
    T-->>C: settings and state
    loop as long as enough parts are confirmed
        T->>C: part of the backup
        C->>T: empty message
    end
    T->>C: empty message: the end
    Note over C,M: later, maybe with another server
    C->>M: STREAM.RESTORE with the settings
    M-->>C: where to send the parts
    loop every part
        C->>T: part of the backup
        T-->>C: empty message
    end
    C->>T: empty message: the end
    T->>T: sync the files
    T->>M: the stream is complete
    M->>C: the new stream
```

A backup is made while it is sent, so it needs no space on the disk. The stream goes on
meanwhile: newer messages are left out, and what is removed before its turn is missing.
The consumers come first, as they were at the start.

A restored stream is built next to the others, under a name that is deleted at every
start. Only once all of it is safe on the disk, one rename makes it visible. So a stream
is there completely, or not at all.

### Mirrors and sources

A mirror is a copy of another stream, with the same numbers. A stream with sources
collects messages from several others. For each of them, a `StreamSource` asks for a push
consumer with a normal request to `$JS.API`, and gets the messages like any client. So it
does not matter whether the other stream is in the same account, in another one, or later
on another server.

```mermaid
flowchart LR
    origin["Origin and<br>its consumer"] -- "messages, heartbeats" --> link["Link<br>(inbox)"]
    link --> source["StreamSource"]
    source -- "store" --> stream["Stream"]
    stream -- "flush" --> source
    source -- "answers to flow control" --> origin
```

- `StreamSource` only knows its stream, the time that it is told, and a `SourceOutput`. So
  tests can play the other side.
- Each new try has its own `Link`. What was on its way to the last one ends there.
- When messages are missing, heartbeats stop, or the stream could not store something, it
  starts again after the last stored message, at most every two seconds.
- Answers to flow control wait for the flush, because a work queue then deletes the
  messages.
- A mirror finds its place by its last number. For sources, the log remembers how far each
  one was: as notes, in the same write as the messages, and all of them at the start of every
  file. Messages also say it in `Nats-Stream-Source`, which is enough after a restore.
- Another stream with the name of a source has another identity. The source then starts
  again from its beginning.

## Login and permissions

```mermaid
flowchart LR
    connect["CONNECT"] --> check["Credentials::check"]
    check -- "plain password, token,<br>key or certificate" --> result{"Correct?"}
    check -- "bcrypt" --> helper["Helper thread,<br>parser is paused"]
    helper --> result
    result -- "no" --> close["-ERR, then close"]
    result -- "yes" --> room{"Room in the<br>account?"}
    room -- "no" --> close
    room -- "yes" --> enter["Enter the account,<br>use its limits and permissions"]
```

- Checking a bcrypt password takes about a tenth of a second on purpose. It would
  hold up all other clients of the worker, so helper threads do it.
- Users with a key sign the nonce from their first INFO. Checking that takes only a
  tenth of a millisecond, so the worker does it.
- Every `CONNECT` logs in again. It ends all subscriptions, and can move the
  client to another account.
- What a subscriber may *receive* is part of the cached routes, so it costs
  nothing per message.
- `allow_responses` lets a user answer requests without other rights to publish.
  `OpenRequests` remembers the reply subjects, up to 64 MB per client.

## TLS

`TlsSession` only transforms bytes with OpenSSL and knows nothing about sockets.
`Connection` decides when TLS starts: usually after the first `INFO`, or before it
with `handshake_first`.

Encrypted data is a copy for one client, so `Connection` encrypts only as much as
the next write sends.

## WebSocket

```mermaid
flowchart LR
    socket["Socket"] --> tls["TlsSession<br>only with TLS"]
    tls --> upgrade["WebSocketUpgrade<br>the HTTP request"]
    upgrade -- "then" --> session["WebSocketSession<br>messages"]
    session --> client["Client"]
```

Clients with WebSocket have a port of their own. What is different for them is in an
`Entrance`: limits, login, TLS and the address in the `INFO`. `TransportTcp` has one for each
port, and gives the connections of both to the same workers.

Like `TlsSession`, the two classes only transform bytes. `WebSocketUpgrade` checks the request
and where the page comes from, and takes the cookies. `WebSocketSession` removes the mask in
place, so nothing is copied, and passes on the content of messages. NATS commands can begin
and end anywhere in these. In the other direction, `Connection::queue ()` puts all that one
flush has collected into one message, or into several of 4 KB for browsers.

At the end, the client gets a close message after everything else. `Client::closeReason ()`
tells which error it was.

## System account and monitoring

```mermaid
flowchart LR
    client["Client"] -- "ConnectionObserver" --> system["System<br>on its own thread"]
    web["HTTP request"] --> http["HttpServer"] --> system
    request["$SYS.REQ request"] -- "internal Output" --> system
    system --> pages["MonitorPages"]
    pages -- "reads" --> counters["Counters of each shard"]
    pages -- "asks with post" --> workers["Workers and storage threads"]
    system -- "publishes events" --> accounts["Accounts"]
```

Watching the server must not slow it down, so all of this has one thread of its own, the last worker.

- **Counting.** Each shard has a `ShardCounters` for each account, which only its own thread changes.
  A client adds its numbers once per read, and `Shard::handOver ()` once per batch. Whoever wants the
  numbers adds up those of all shards.
- **Connections.** Only the thread of a connection can describe it. So `describeConnections ()` asks all
  workers, and continues on the system thread when the last one has answered. JetStream works the same way.
- **Pages.** `MonitorPages` makes the JSON for a page. `System` sends it to whoever asked: to an HTTP
  client, or as the answer to a `$SYS.REQ` request. So both always show the same.
- **Requests.** `System` subscribes in every account, with an internal `Output` like JetStream. In most
  accounts these are only the requests that everybody can send, and the answers are only about the own account.
- **Events.** Clients tell the `ConnectionObserver` when they log in or leave. An event is made only when
  somebody in the system account listens.

`MonitorPages` also remembers the last 10,000 closed connections, for `/connz?state=closed`.

## Slow clients and memory

`Output::pending` counts the bytes that a client has not taken yet. With the
default `max_pending` of 64 MB:

| Pending | What happens |
|---|---|
| Below 16 MB | Nothing |
| From 16 MB (a quarter) | Its publishers pause up to 10 ms after each read |
| Above 64 MB | The slow client is disconnected |

The pause is short, so that one stuck client does not hold up the others. The
other caches are limited as well: 4096 subjects per route cache, and 1024 per
client for permissions.

## Closing and stopping

- **Closing a connection** always goes through `Connection::startClosing ()`,
  which sets a deadline. After an error, the server first sends the `-ERR`, then
  waits a moment for the client to leave. Closing at once could destroy the
  message on its way.
- **Stopping** (`SIGINT`, `SIGTERM`): no new connections, then all are closed
  after sending what is queued. Before that, `System` tells the system account.
- **Lame duck mode** (`SIGUSR2`): clients are asked to move to another server, and
  are closed one after the other.

## Configuration

Settings come from the environment, the configuration file and the arguments; the
later ones win. `config` parses the format of nats-server into plain values, and
`options` checks them.

The server refuses to start when a setting is wrong, or not supported yet and
clients would notice. It also refuses settings that would leave it more open than
expected.

## Tests

| What | Where |
|---|---|
| Each part on its own, and whole servers with real sockets | `tests/` |
| Official Go, C, JavaScript and Python clients, compared with nats-server | `compat/` |
| Speed, for any NATS server | `benchmarks/load_test.cpp` |

CI runs the tests with the address, undefined behaviour and thread sanitizers,
and as a release build. It also requires 80% line coverage.

## Where to change what

| Task | Start here |
|---|---|
| A new protocol command | `parser`, then `ParserHandler` and `Client` |
| A new setting | `ConfigReader` in `options.cpp` |
| A new way to log in | `Credentials::check ()` |
| Who gets a message | `SubscriberManager::match ()` and `RouteCache` |
| What accounts share | `Accounts::add ()`, `Publisher::publish ()` |
| A new JetStream request | `handleStream ()` or `handleConsumer ()` in `jetstream.cpp` |
| A new setting of streams | `StreamConfig`, and `Stream` or `MessageStore` |
| Batches and counters | `Stream::commit ()`, `OpenBatches`, `Counter`, and `readLog ()` for files |
| Fast batches | `FastBatches`, and `Stream::publishFast ()` |
| Schedules | `Schedule` for times, `Stream::checkSchedule ()` and `runSchedule ()` for the rest |
| How a stream reads from others | `StreamSource`, and `Host::Source` in `jetstream.cpp` |
| A new setting of consumers | `ConsumerConfig`, and `Consumer` |
| Sockets, timers or threads | `transport_tcp` |
| A new page or number | `MonitorPages::answer ()`, and the names in `system.cpp` |
| A new event | `System::Impl::sendEvent ()` |
| How browsers connect | `websocket`, and `readWebSocket ()` in `options.cpp` |

## Not there yet

JWT, auth callout, reloading the configuration, and clustering.
