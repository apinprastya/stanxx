# Stanxx: phases to full NATS client compatibility

**Goal:** any official NATS client works against stanxx unchanged, by switching only the URL. We write no SDK.

**Already done:** gap report sections 1 and 2 (except `pedantic`), multi-core, one user or token, address and port.

**Every phase ends with:** official clients (Go, Python, JavaScript, C) giving the same results on stanxx and nats-server, 80% coverage, and no real loss of speed.

1. **Compatibility tests and core leftovers** (small) - done
   - Run the official clients against both servers in CI. This tells us what is really missing.
   - Unique server ID (it is hardcoded today), `pedantic`, and connection and subscription limits.
   - Config file and flags in nats-server's format, so client test suites can start stanxx themselves.
   - Lame duck mode: clients are told to move before a shutdown.
2. **Secure connections and accounts** (medium) - done
   - TLS and client certificates - done
   - Several users, and publish/subscribe permissions - done
   - Accounts as separate subject spaces, with their own limits - done
   - Sharing subjects between accounts: imports, exports and subject mappings - done
3. **JetStream streams** (large) - done
   - Streams in memory: the `$JS.API` requests, limits, deduplication, expectations - done
   - Streams on disk, with crash recovery. Disk work runs outside the network threads, so plain publish/subscribe stays fast. - done
   - Direct get, subject transforms, republish, backup and restore - done
4. **JetStream consumers** (large)
   - Pull consumers in memory: all acknowledgement types, redelivery, filters, ordered consumers - done
   - Consumers that survive a restart, work queues (`workqueue` and `interest`), and backups with consumers - done
   - Push consumers: queue groups, heartbeats, flow control, rate limits, ordered ones - done
   - Pausing, resetting, priority groups, and sampling of acknowledgements - done
5. **Key-Value, Object Store and newer JetStream features** (medium) - done
   - Mostly client code on top of streams. We add what it needs.
   - Key-Value and Object Store: rollup, message TTL, delete markers - done
   - Mirrors and sources, also of other accounts - done
   - Atomic batches and counters - done
   - Scheduled messages, fast batches, and the API level that belongs to them - done
6. **Remaining ways to connect, and operations** (medium)
   - NKeys - done
   - WebSocket for browsers - done
   - The system account with `$SYS` events, and monitoring (`/varz`, `/healthz`) - done
   - JWT (`.creds` files)
   - Auth callout
7. **Clustering** (large): routes between servers, `connect_urls` for failover, and queue groups across servers.
8. **Replicated JetStream** (largest): Raft, replicated streams and consumers, and leader changes.

After phase 5, most single-server applications should work. Phases 7 and 8 are for surviving the loss of a server.

**Please decide (my suggestion first):**
- Clusters contain only stanxx servers. Joining existing nats-server clusters would mean copying its internal protocol too.
- Leave out MQTT, gateways and leaf nodes: NATS clients do not need them.
- Move phase 6's NKey/JWT into phase 2 only if you use `.creds` files or Synadia Cloud-style logins.
