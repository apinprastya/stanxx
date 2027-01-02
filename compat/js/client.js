// Checks for the official JavaScript client, see ../run.py.
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { startFastIngest } from "@nats-io/jetstream/internal";
import { Kvm } from "@nats-io/kv";
import { Objm } from "@nats-io/obj";
import { Svcm } from "@nats-io/services";
import { connect as natsConnect, headers, nkeyAuthenticator, wsconnect } from "@nats-io/transport-node";

const wait = 5000;
const connect = (server, options = {}) =>
  natsConnect({ servers: process.env["NATS_" + server], reconnect: false, ...options });

async function check(name, run) {
  try {
    console.log(`${name}: ${JSON.stringify(await run())}`);
  } catch (e) {
    console.log(`${name}: failed: ${e.name} ${e.message}`);
  }
}

// Waits for the given number of messages.
async function texts(sub, count) {
  const result = [];
  const timer = setTimeout(() => sub.unsubscribe(), wait);
  for await (const m of sub) {
    result.push([m.subject, m.reply, m.string()]);
    if (result.length === count) break;
  }
  clearTimeout(timer);
  return result;
}

async function errorOf(run) {
  try {
    await run();
    return "no error";
  } catch (e) {
    return `${e.name} ${e.message}`;
  }
}

const nc = await connect("OPEN");
const other = await connect("OPEN");

await check("server", () => [nc.info.max_payload, nc.info.headers, nc.info.server_id.length]);
await check("publish and subscribe", async () => {
  const sub = nc.subscribe("ps.a");
  await nc.flush();
  other.publish("ps.a", "hello");
  other.publish("ps.a", "a\r\nb\0", { reply: "reply.to" });
  return texts(sub, 2);
});
await check("wildcards", async () => {
  const one = nc.subscribe("wild.*.x");
  const rest = nc.subscribe("wild.>");
  await nc.flush();
  for (const s of ["wild", "wild.a", "wild.a.x", "wild.a.b.x"]) other.publish(s);
  return [await texts(one, 1), await texts(rest, 3)];
});
await check("order of 20000 messages", async () => {
  const sub = nc.subscribe("order");
  await nc.flush();
  for (let i = 0; i < 20000; i++) other.publish("order", String(i));
  return (await texts(sub, 20000)).every((m, i) => m[2] === String(i));
});
await check("queue group", async () => {
  const counts = [0, 0, 0];
  counts.forEach((_, i) =>
    nc.subscribe("queue.a", { queue: "workers", callback: () => counts[i]++ })
  );
  await nc.flush();
  for (let i = 0; i < 300; i++) other.publish("queue.a");
  await other.flush();
  await nc.flush();
  await sleep(200);
  return [counts[0] + counts[1] + counts[2], Math.min(...counts) > 0];
});
await check("request and reply", async () => {
  nc.subscribe("service", { callback: (_, m) => m.respond("re: " + m.string()) });
  await nc.flush();
  const plain = await other.request("service", "x", { timeout: wait });
  const single = await other.request("service", "y", { timeout: wait, noMux: true });
  return [plain.string(), single.string()];
});
await check("request without responders", () =>
  errorOf(() => other.request("nobody", "", { timeout: wait })));
await check("headers", async () => {
  const sub = nc.subscribe("headers");
  await nc.flush();
  const h = headers();
  h.append("A", "1");
  h.append("A", "2");
  h.set("Long", "x".repeat(3000));
  other.publish("headers", "body", { headers: h });
  for await (const m of sub) {
    return [m.headers.values("A"), m.headers.get("Long").length, m.string()];
  }
});
await check("unsubscribe after 3", async () => {
  const sub = nc.subscribe("max", { max: 3 });
  await nc.flush();
  for (let i = 0; i < 5; i++) other.publish("max");
  return (await texts(sub, 5)).length;
});
await check("no echo", async () => {
  const quiet = await connect("OPEN", { noEcho: true });
  const sub = quiet.subscribe("echo");
  quiet.publish("echo", "own");
  await quiet.flush();
  other.publish("echo", "other");
  const result = await texts(sub, 1);
  await quiet.close();
  return result;
});
await check("largest payload", async () => {
  const sub = nc.subscribe("large");
  await nc.flush();
  const data = randomBytes(nc.info.max_payload);
  other.publish("large", data);
  for await (const m of sub) return Buffer.compare(data, m.data) === 0;
});
await check("drain", async () => {
  const draining = await connect("OPEN");
  let count = 0;
  draining.subscribe("drain", { callback: () => count++ });
  await draining.flush();
  for (let i = 0; i < 1000; i++) other.publish("drain");
  await other.flush();
  await draining.drain();
  return [count, draining.isClosed()];
});
await check("round trip time", async () => (await nc.rtt()) >= 0);
await check("services", async () => {
  const service = await new Svcm(nc).add({ name: "math", version: "1.0.0" });
  service.addEndpoint("double", (_, m) => m.respond(m.string() + m.string()));
  await nc.flush();
  const answer = await other.request("double", "ab", { timeout: wait });
  const ping = await other.request("$SRV.PING.math", "", { timeout: wait });
  return [answer.string(), ping.json().name];
});

async function errorsOf(server, act, options) {
  const c = await connect(server, options);
  const found = [];
  (async () => {
    for await (const s of c.status()) {
      if (s.type === "error") found.push(`${s.error.name} ${s.error.message}`);
    }
  })();
  await act(c);
  await c.flush();
  await sleep(200);
  await c.close();
  return found;
}
await check("invalid publish subject", () =>
  errorsOf("OPEN", (c) => c.publish("a.*")));
await check("subscription limit", () =>
  errorsOf("LIMITS", (c) => {
    for (let i = 0; i < 4; i++) c.subscribe("s" + i, { callback: () => {} });
  }));
await check("payload limit", async () => {
  const c = await connect("LIMITS");
  const result = [
    await errorOf(() => c.publish("a", "x".repeat(1024))),
    await errorOf(() => c.publish("a", "x".repeat(1025))),
  ];
  await c.close();
  return result;
});

const login = (server, options) =>
  errorOf(async () => (await connect(server, options)).close());
await check("login with user", () => login("USER", { user: "bob", pass: "s3cret" }));
await check("login with wrong password", () => login("USER", { user: "bob", pass: "x" }));
await check("login with no user", () => login("USER"));
await check("login with token", () => login("TOKEN", { token: "t0ken" }));
await check("login with wrong token", () => login("TOKEN", { token: "x" }));

const admin = { user: "admin", pass: "s3cret" };
const app = { user: "app", pass: "a" };
await check("login with encrypted password", () => login("USERS", admin));
await check("login with wrong encrypted password", () => login("USERS", { ...admin, pass: "x" }));
await check("login with unknown user", () => login("USERS", { user: "eve", pass: "a" }));
await check("login with default user", () => login("USERS"));
const nkey = (name) => ({ authenticator: nkeyAuthenticator(readFileSync(process.env["NATS_SEED_OF_" + name])) });
await check("login with nkey", () => login("NKEY", nkey("USER")));
await check("login with unknown nkey", () => login("NKEY", nkey("STRANGER")));
await check("login with password next to nkeys", () => login("NKEY", { user: "bob", pass: "b" }));
await check("login with no nkey", () => login("NKEY"));
await check("login with default nkey", () => login("NKEY_DEFAULT"));
await check("permissions with nkey", () =>
  errorsOf("NKEY", (c) => ["public", "private"].forEach((s) => c.publish(s)), nkey("USER")));
const asUser = (user) => connect("SYSTEM", { user, pass: "p" });
const ask = async (c, subject, data) => (await c.request(subject, data, { timeout: wait })).json();
await check("system events", async () => {
  const admin = await asUser("admin");
  const sub = admin.subscribe("$SYS.ACCOUNT.A.>", { max: 4 });
  await admin.flush();
  await (await asUser("a")).close();
  const result = [];
  for await (const m of sub) {
    const event = m.json();
    result.push([m.subject, event.type, event.conns, event.client?.user, event.client?.lang, event.reason]);
  }
  await admin.close();
  return result;
});
await check("user info", async () => {
  const a = await asUser("a");
  const { data } = await ask(a, "$SYS.REQ.USER.INFO");
  await a.close();
  return [data.user, data.account, data.permissions.publish.deny];
});
await check("system requests", async () => {
  const [admin, b] = [await asUser("admin"), await asUser("b")];
  const ping = await ask(admin, "$SYS.REQ.SERVER.PING");
  const connections = await ask(admin, "$SYS.REQ.ACCOUNT.B.CONNZ", JSON.stringify({ auth: true }));
  const page = await fetch(`http://${process.env.NATS_HTTP_SYSTEM}/healthz`);
  const result = [ping.server.name, ping.statsz.connections, connections.data.connections[0].authorized_user];
  result.push(await errorOf(() => ask(b, "$SYS.REQ.SERVER.PING")), page.status, await page.json());
  await admin.close();
  await b.close();
  return result;
});
const webSocket = (options = {}) =>
  wsconnect({ servers: "ws://" + process.env.NATS_WS_WEBSOCKET, reconnect: false, ...options });
const webLogin = (options) => errorOf(async () => (await webSocket(options)).close());
await check("websocket login with user", () => webLogin({ user: "bob", pass: "b" }));
await check("websocket login with wrong password", () => webLogin({ user: "bob", pass: "x" }));
await check("websocket login with user for websocket", () => webLogin({ user: "web", pass: "w" }));
await check("websocket login with user for others", () => webLogin({ user: "tcp", pass: "t" }));
await check("websocket login with default user", () => webLogin());
await check("messages with ws", async () => {
  const web = await webSocket({ user: "bob", pass: "b" });
  const plain = await connect("WEBSOCKET", { user: "bob", pass: "b" });
  const sub = web.subscribe("a");
  plain.subscribe("echo", { callback: (_, m) => m.respond(m.data) });
  await web.flush();
  await plain.flush();
  const data = randomBytes(web.info.max_payload);
  const answer = await web.request("echo", data, { timeout: wait });
  for (let i = 0; i < 5000; i++) plain.publish("a", String(i));
  const inOrder = (await texts(sub, 5000)).every((m, i) => m[2] === String(i));
  const result = [Buffer.compare(data, answer.data) === 0, inOrder];
  await web.close();
  await plain.close();
  return result;
});
await check("publish permissions", () =>
  errorsOf("USERS", (c) => ["app.a", "app", "other", "service"].forEach((s) => c.publish(s)), app));
await check("subscribe permissions", () => {
  const callback = () => {};
  return errorsOf("USERS", (c) => {
    for (const s of ["app.a", "app.*", "app.>", "app.secret", "other"]) c.subscribe(s, { callback });
    for (const queue of ["workers", "others"]) c.subscribe("work", { callback, queue });
  }, app);
});
await check("default permissions", () => errorsOf("USERS", (c) => c.publish("private")));
await check("denied subjects in a wildcard", async () => {
  const [c, sender] = [await connect("USERS", app), await connect("USERS", admin)];
  const sub = c.subscribe("app.*");
  await c.flush();
  sender.publish("app.secret");
  sender.publish("app.a");
  const result = await texts(sub, 1);
  await c.close();
  await sender.close();
  return result;
});
await check("allowed responses", async () => {
  const c = await connect("USERS", app);
  const answers = [];
  await errorsOf("USERS", async (service) => {
    service.subscribe("service", { callback: (_, m) => m.respond("one") });
    await service.flush();
    for (let i = 0; i < 3; i++) answers.push((await c.request("service", "", { timeout: wait })).string());
  }, { user: "service", pass: "s" });
  await c.close();
  return answers;
});

await check("separate accounts", async () => {
  const clients = [];
  for (const user of ["a", "a2", "b"]) clients.push(await connect("ACCOUNTS", { user, pass: "p" }));
  const subs = clients.map((c) => c.subscribe("x"));
  for (const c of clients) await c.flush();
  for (const [i, c] of clients.entries()) {
    c.publish("x", "from " + i);
    await c.flush();
  }
  const result = [];
  for (const [i, count] of [2, 2, 1].entries()) result.push(await texts(subs[i], count));
  for (const c of clients) await c.close();
  return result;
});
await check("sharing between accounts", async () => {
  const a = await connect("SHARING", { user: "a", pass: "p" });
  const b = await connect("SHARING", { user: "b", pass: "p" });
  const news = b.subscribe("a.news.*");
  await b.flush();
  a.publish("news.x", "hello");
  const nobody = await b.request("ask.x", "", { timeout: wait }).then(() => "answered", (e) => e.name + e.message);
  let info;
  a.subscribe("help.*", { queue: "q", callback: (_, m) => {
    info = m.headers.get("Nats-Request-Info").split(",")[0] + m.headers.get("A");
    m.respond(m.subject + " " + m.string());
  } });
  a.subscribe("many", { callback: (_, m) => ["1", "2", "", "3"].forEach((text) => m.respond(text)) });
  await a.flush();
  const withHeader = headers();
  withHeader.set("A", "b");
  const one = await b.request("ask.x", "one", { timeout: wait, headers: withHeader });
  const mapped = await b.request("old", "two", { timeout: wait });
  const inbox = b.subscribe("answers");
  b.publish("many", "", { reply: "answers" });
  const result = [await texts(news, 1), nobody, one.string(), mapped.string(), info, await texts(inbox, 3)];
  await a.close();
  await b.close();
  return result;
});
await check("limits of an account", async () => {
  const small = { user: "small", pass: "p" };
  return errorsOf("ACCOUNTS", async (c) => {
    await c.flush();
    await sleep(100);
    console.log("refused by a full account:", (await login("ACCOUNTS", small)) !== "no error");
    console.log("payload limit of the account:", c.info.max_payload, c.info.remote_account);
    for (const s of ["x", "y"]) c.subscribe(s, { callback: () => {} });
  }, small);
});

const caFile = process.env.NATS_CA_CERT;
const pair = { certFile: process.env.NATS_CLIENT_CERT, keyFile: process.env.NATS_CLIENT_KEY };
async function useTls(server, tls) {
  const c = await connect(server, { tls });
  const sub = c.subscribe("a", { max: 20 });
  const data = randomBytes(c.info.max_payload);
  for (let i = 0; i < 10; i++) {
    c.publish("a", data);
    c.publish("a", "x");
  }
  let count = 0;
  for await (const m of sub) {
    if (Buffer.compare(count % 2 ? Buffer.from("x") : data, m.data) === 0) count++;
  }
  const { tls_required, tls_available, tls_verify } = c.info;
  await c.close();
  return [count, tls_required, tls_available, tls_verify];
}
await check("tls", () => useTls("TLS", { caFile }));
await check("tls with a certificate", () => useTls("TLS_VERIFY", { caFile, ...pair }));
await check("tls before info", () => useTls("TLS_FIRST", { caFile, handshakeFirst: true }));
await check("optional tls", () => useTls("TLS_OPTIONAL", { caFile }));
await check("optional tls, not used", () => useTls("TLS_OPTIONAL", null));
await check("streams", async () => {
  const c = await connect("JETSTREAM");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  const added = await jsm.streams.add({ name: "JS", subjects: ["js.*"], storage: "memory", max_msgs: 4 });
  const result = [added.config.subjects, added.config.max_msgs, added.config.discard, added.state.messages];
  for (let i = 0; i < 5; i++) {
    const h = headers();
    h.set("X", "y");
    const ack = await js.publish(`js.${i % 2}`, `m${i}`, { msgID: String(i >> 1), headers: h });
    result.push([ack.stream, ack.seq, ack.duplicate]);
  }
  const { state } = await jsm.streams.info("JS", { subjects_filter: ">", deleted_details: true });
  result.push([state.messages, state.first_seq, state.last_seq, state.subjects]);
  const first = await jsm.streams.getMessage("JS", { seq: 1 });
  result.push([first.subject, first.seq, first.string(), first.header.get("X")]);
  const last = await jsm.streams.getMessage("JS", { last_by_subj: "js.*" });
  result.push([last.subject, last.seq, last.string()]);
  result.push(await jsm.streams.deleteMessage("JS", 1));
  result.push(await jsm.streams.getMessage("JS", { seq: 1 }));
  const updated = await jsm.streams.update("JS", { subjects: ["js.*", "more.js"], max_msgs: 1 });
  result.push([updated.config.subjects, updated.state.messages]);
  result.push(await jsm.streams.find("more.js"));
  for await (const s of jsm.streams.list()) result.push(s.config.name);
  result.push((await jsm.streams.purge("JS")).purged);
  const account = await jsm.getAccountInfo();
  result.push([account.streams, account.memory, account.limits.max_memory]);
  result.push(await jsm.streams.delete("JS"));
  await c.close();
  return result;
});
await check("consumers", async () => {
  const c = await connect("JETSTREAM");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  await jsm.streams.add({ name: "JSC", subjects: ["jsc.*"], storage: "file" });
  for (let i = 0; i < 10; i++) await js.publish(`jsc.${i % 2}`, `m${i}`);
  const info = await jsm.consumers.add("JSC", {
    durable_name: "D", ack_policy: "explicit", filter_subject: "jsc.0", max_deliver: 3, ack_wait: 30e9, max_batch: 20,
  });
  const { metadata, ...config } = info.config;
  const result = [Object.entries(config).sort(), info.num_pending];
  const describe = (m) => [m.subject, m.string(), m.seq, m.info.deliveryCount, m.info.deliverySequence, m.info.pending];
  const consumer = await js.consumers.get("JSC", "D");
  const read = async (messages, act) => {
    for await (const m of messages) {
      result.push(describe(m));
      await act(m, result);
    }
  };
  let turn = 0;
  await read(await consumer.fetch({ max_messages: 4, expires: 1000 }), async (m) => {
    const ways = [() => m.ackAck(), () => m.nak(), () => m.nak(100), () => m.term("no use")];
    result.push((await ways[turn++]()) ?? null);
  });
  // Two come again, one of them later.
  await sleep(20); // nats-server can handle a request before the confirmation that came first
  await read(await consumer.fetch({ max_messages: 3, expires: 1000 }), (m) => m.ack());
  await c.flush();
  const { delivered, ack_floor, num_ack_pending, num_redelivered, num_pending } = await consumer.info();
  result.push([delivered.consumer_seq, ack_floor.stream_seq, num_ack_pending, num_redelivered, num_pending]);
  result.push(await consumer.next({ expires: 1000 }));

  const all = await js.consumers.get("JSC", { filter_subjects: ["jsc.*"] });
  let count = 0;
  const messages = await all.consume({ max_messages: 3 });
  for await (const m of messages) {
    if (++count === 10) {
      result.push(describe(m));
      break;
    }
  }
  const updated = await jsm.consumers.update("JSC", "D", { max_deliver: 5, filter_subject: "jsc.*" });
  result.push([updated.config.max_deliver, updated.num_pending]);
  for await (const i of jsm.consumers.list("JSC")) if (i.name === "D") result.push(i.name);
  for (const wrong of [
    { durable_name: "D", ack_policy: "all" },
    { ack_policy: "none", filter_subjects: ["a.*", "a.b"] },
    { ack_policy: "none", deliver_policy: "by_start_sequence" },
  ]) {
    result.push(await errorOf(() => jsm.consumers.add("JSC", wrong)));
  }
  result.push(await errorOf(() => jsm.consumers.info("JSC", "nobody")));
  result.push(await jsm.consumers.delete("JSC", "D"));
  await jsm.streams.delete("JSC");

  await jsm.streams.add({ name: "JSQ", subjects: ["jsq"], retention: "workqueue" });
  for (let i = 0; i < 3; i++) await js.publish("jsq", `m${i}`);
  await jsm.consumers.add("JSQ", { durable_name: "Q", ack_policy: "explicit" });
  result.push(await errorOf(() => jsm.consumers.add("JSQ", { durable_name: "R", ack_policy: "explicit" })));
  const queue = await js.consumers.get("JSQ", "Q");
  for (const act of [(m) => m.ackAck(), (m) => m.term()]) {
    await act(await queue.next());
    await c.flush();
    await sleep(20);
    const { messages, first_seq } = (await jsm.streams.info("JSQ")).state;
    result.push([messages, first_seq]);
  }
  await jsm.streams.delete("JSQ");
  await c.close();
  return result;
});
await check("push consumers", async () => {
  const c = await connect("JETSTREAM");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  await jsm.streams.add({ name: "JSP", subjects: ["jsp.*"], storage: "memory" });
  for (let i = 0; i < 6; i++) await js.publish(`jsp.${i % 2}`, `m${i}`);
  const describe = (m) => [m.subject, m.string(), m.seq, m.info.deliveryCount, m.info.deliverySequence, m.info.pending];
  const info = await jsm.consumers.add("JSP", {
    durable_name: "P", ack_policy: "explicit", deliver_subject: "jspushed", filter_subject: "jsp.0", idle_heartbeat: 1e9, flow_control: true,
  });
  const { metadata, ...config } = info.config;
  const result = [Object.entries(config).sort(), info.num_pending];
  const read = async (consumer, count) => {
    const messages = await consumer.consume();
    for await (const m of messages) {
      result.push(describe(m));
      m.ack();
      if (--count === 0) break;
    }
    await c.flush();
  };
  await read(await js.consumers.getPushConsumer("JSP", "P"), 3);
  await sleep(20);
  result.push((await jsm.consumers.info("JSP", "P")).ack_floor.stream_seq);
  await read(await js.consumers.getPushConsumer("JSP", { filter_subjects: ["jsp.1"] }), 3);
  await jsm.consumers.add("JSP", { name: "G", deliver_subject: "jsgroup", deliver_group: "g", ack_policy: "none" });
  await read(await js.consumers.getPushConsumer("JSP", "G"), 6);
  for (const wrong of [
    { ack_policy: "none", deliver_subject: "a.*" },
    { ack_policy: "none", deliver_subject: "jsp.x" },
    { ack_policy: "none", deliver_subject: "a", flow_control: true },
  ]) {
    result.push(await errorOf(() => jsm.consumers.add("JSP", wrong)));
  }
  await jsm.streams.delete("JSP");
  await c.close();
  return result;
});
await check("newer kinds of consumers", async () => {
  const c = await connect("JETSTREAM");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  await jsm.streams.add({ name: "JSN", subjects: ["jsn.*"], storage: "memory" });
  for (let i = 0; i < 6; i++) await js.publish("jsn.a", `m${i}`);
  const result = [];
  const read = async (consumer, options) => {
    const found = [];
    for await (const m of await consumer.fetch({ max_messages: 1, expires: 1000, ...options })) {
      found.push([m.string(), m.seq, m.info.deliverySequence, m.info.pending]);
      await m.ackAck();
    }
    result.push(found);
  };
  const add = async (name, config) => {
    await jsm.consumers.add("JSN", { durable_name: name, ack_policy: "explicit", ...config });
    return await js.consumers.get("JSN", name);
  };

  const paused = await add("P", { pause_until: "2200-01-01T00:00:00Z" });
  result.push((await paused.info()).paused);
  await read(paused);
  const { paused: isPaused, pause_until } = await jsm.consumers.resume("JSN", "P");
  result.push(isPaused, pause_until);
  await read(paused);
  const again = await jsm.consumers.pause("JSN", "P", new Date("2199-01-01T00:00:00Z"));
  result.push(again.paused, again.pause_until, again.pause_remaining > 0);

  const reset = await add("R");
  await read(reset, { max_messages: 3 });
  result.push((await jsm.consumers.reset("JSN", "R")).reset_seq);
  await read(reset);
  const { reset_seq, ack_floor, num_pending } = await jsm.consumers.reset("JSN", "R", 2);
  result.push(reset_seq, ack_floor, num_pending);
  await read(reset);

  const overflow = await add("O", { priority_policy: "overflow", priority_groups: ["g"] });
  await read(overflow, { group: "g", min_pending: 6 });
  await read(overflow, { group: "g", min_pending: 6 });
  await read(overflow, { group: "g", min_ack_pending: 0, min_pending: 5 });
  const sorted = await add("S", { priority_policy: "prioritized", priority_groups: ["g"] });
  await read(sorted, { group: "g", priority: 1 });
  await add("U", { priority_policy: "pinned_client", priority_groups: ["g"], priority_timeout: 60e9 });
  const pinned = await js.consumers.get("JSN", "U");
  await read(pinned, { group: "g" });
  const [state] = (await pinned.info()).priority_groups;
  result.push(state.group, state.pinned_client_id.length);
  result.push((await jsm.consumers.unpin("JSN", "U", "g")) ?? null, (await pinned.info()).priority_groups);
  result.push(await errorOf(() => jsm.consumers.unpin("JSN", "U", "x")));
  result.push(await errorOf(() => jsm.consumers.add("JSN", { priority_policy: "overflow", ack_policy: "none" })));
  await jsm.streams.delete("JSN");
  await c.close();
  return result;
});
await check("read a stream of another account", async () => {
  const a = await connect("SHARED_STREAMS", { user: "a", pass: "p" });
  const b = await connect("SHARED_STREAMS", { user: "b", pass: "p" });
  const own = await jetstreamManager(a);
  await own.streams.add({ name: "JSB", subjects: ["jsb.*"], storage: "memory" });
  for (let i = 0; i < 4; i++) await jetstream(a).publish("jsb.x", `m${i}`);
  const jsm = await jetstreamManager(b, { apiPrefix: "FROM.A", checkAPI: false });
  const js = jetstream(b, { apiPrefix: "FROM.A" });
  await jsm.consumers.add("JSB", { durable_name: "D", ack_policy: "explicit" });
  await jsm.consumers.add("JSB", { name: "P", ack_policy: "explicit", deliver_subject: "to.b.js", flow_control: true, idle_heartbeat: 1e9 });
  const result = [];
  const read = async (messages, count) => {
    for await (const m of messages) {
      result.push([m.subject, m.string(), m.seq, m.info.deliverySequence, await m.ackAck()]);
      if (--count === 0) break;
    }
  };
  await read(await (await js.consumers.get("JSB", "D")).fetch({ max_messages: 2, expires: 1000 }), 2);
  await read(await (await js.consumers.getPushConsumer("JSB", "P")).consume(), 4);
  result.push((await jsm.consumers.reset("JSB", "D")).reset_seq, (await jsm.consumers.info("JSB", "P")).ack_floor.stream_seq);
  await own.streams.delete("JSB");
  await a.close();
  await b.close();
  return result;
});
await check("read directly from streams", async () => {
  const c = await connect("JETSTREAM");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  const copies = c.subscribe("copy.*", { max: 6 });
  const added = await jsm.streams.add({
    name: "JSD", subjects: ["jsd.*"], storage: "memory", allow_direct: true,
    subject_transform: { src: "jsd.*", dest: "direct.$1" },
    republish: { src: "direct.*", dest: "copy.$1", headers_only: true },
  });
  const result = [added.config.subject_transform.dest, added.config.republish.src, added.config.republish.headers_only, added.config.allow_direct];
  for (let i = 0; i < 6; i++) await js.publish(`jsd.${i % 3}`, `m${i}`);
  for await (const m of copies) result.push([m.subject, m.string(), m.headers.get("Nats-Msg-Size"), m.headers.get("Nats-Last-Sequence")]);
  const show = (m) => [m.subject, m.seq, m.string()];
  result.push(show(await jsm.direct.getMessage("JSD", { seq: 2 })));
  result.push(show(await jsm.direct.getMessage("JSD", { last_by_subj: "direct.1" })));
  result.push(await jsm.direct.getMessage("JSD", { seq: 99 }));
  for await (const m of await jsm.direct.getBatch("JSD", { seq: 2, batch: 3 })) result.push(show(m));
  for await (const m of await jsm.direct.getLastMessagesFor("JSD", { multi_last: ["direct.>"], up_to_seq: 5 })) result.push(show(m));
  result.push(await errorOf(() => jsm.direct.getMessage("NONE", { seq: 1 })));
  await jsm.streams.delete("JSD");
  await c.close();
  return result;
});
await check("key-value bucket", async () => {
  const c = await connect("JETSTREAM");
  const kvm = new Kvm(c);
  const kv = await kvm.create("JS", { history: 2, storage: "memory", markerTTL: 1000 });
  const show = (e) => e && [e.key, e.string(), e.revision, e.operation];
  const result = [];
  const updates = await kv.watch();
  for (let i = 0; i < 3; i++) result.push(await kv.put("a", `m${i}`));
  result.push(await kv.create("b.c", "new"), await errorOf(() => kv.create("b.c", "twice")));
  result.push(await errorOf(() => kv.update("a", "x", 1)), await kv.update("a", "updated", 3));
  result.push(show(await kv.get("a")), show(await kv.get("a", { revision: 3 })), await kv.get("x"));
  await kv.delete("b.c");
  result.push(show(await kv.get("b.c")), await kv.create("b.c", "again"));
  for await (const e of await kv.history({ key: "a" })) result.push(show(e));
  await kv.purge("a");
  for await (const e of await kv.history({ key: "a" })) result.push(show(e));
  result.push(await kv.create("short", "x", "1s"));
  for await (const k of await kv.keys()) result.push(k);
  for await (const e of updates) {
    result.push(show(e));
    // The marker of the last one.
    if (e.key === "short" && e.operation !== "PUT") break;
  }
  const status = await kv.status();
  result.push(status.values, status.history, status.markerTTL);
  for await (const s of kvm.list()) result.push(s.bucket);
  result.push(await kv.destroy());
  await c.close();
  return result;
});
await check("mirrors and sources", async () => {
  const c = await connect("JETSTREAM");
  const kvm = new Kvm(c);
  const jsm = await jetstreamManager(c);
  const waitFor = async (stream, count) => {
    let info;
    do info = await jsm.streams.info(stream); while (info.state.messages < count);
    return info;
  };
  const origin = await kvm.create("ORIGIN", { storage: "memory", history: 3 });
  await origin.put("a", "1");
  const mirror = await kvm.create("MIRROR", { storage: "memory", history: 3, mirror: { name: "ORIGIN" } });
  const all = await kvm.create("ALL", { storage: "memory", history: 3, sources: [{ name: "ORIGIN" }] });
  await origin.put("a", "2");
  const result = [];
  for (const name of ["KV_MIRROR", "KV_ALL"]) {
    const { config, state, mirror: m, sources } = await waitFor(name, 2);
    result.push(config.mirror, config.mirror_direct, state.last_seq, m?.name, sources?.[0].name, sources?.[0].seq);
    const { subject, data, seq } = await jsm.direct.getMessage(name, { seq: 2 });
    result.push(subject, new TextDecoder().decode(data), seq);
  }
  // This client looks for the keys of a mirror with the wrong name, unless it is in another account.
  result.push((await all.get("a")).string());
  await jsm.streams.add({
    name: "JSS",
    storage: "memory",
    sources: [{ name: "KV_ORIGIN", subject_transforms: [{ src: "$KV.ORIGIN.>", dest: "copy.>" }] }],
  });
  await waitFor("JSS", 2);
  result.push((await jsm.streams.getMessage("JSS", { seq: 1 })).subject);
  result.push(await errorOf(() => jsm.streams.add({ name: "JSX", subjects: ["x"], mirror: { name: "KV_ORIGIN" } })));
  await jsm.streams.delete("JSS");
  for (const kv of [all, mirror, origin]) result.push(await kv.destroy());
  await c.close();
  return result;
});
await check("object store", async () => {
  const c = await connect("JETSTREAM");
  const objm = new Objm(c);
  const store = await objm.create("JS", { storage: "file" });
  const show = (i) => i && [i.name, i.description, i.size, i.chunks, i.digest, i.deleted];
  const large = new Uint8Array(500000).fill(7);
  const result = [show(await store.putBlob({ name: "large", options: { max_chunk_size: 100000 } }, large))];
  result.push(Buffer.compare(await store.getBlob("large"), large));
  for (const text of ["one", "two"]) await store.putBlob({ name: "text" }, new TextEncoder().encode(text));
  await store.link("link", await store.info("text"));
  result.push(new TextDecoder().decode(await store.getBlob("link")));
  await store.update("text", { name: "renamed", description: "d" });
  result.push((await store.delete("large")).purged, show(await store.info("large")), await store.getBlob("none"));
  for (const i of await store.list()) result.push(show(i));
  const { sealed, size } = await store.seal();
  result.push(sealed, size, await errorOf(() => store.putBlob({ name: "x" }, large)));
  result.push(await store.destroy());
  await c.close();
  return result;
});
for (const storage of ["memory", "file"]) {
  await check("batches and counters in " + storage, async () => {
    const c = await connect("JETSTREAM");
    const jsm = await jetstreamManager(c);
    const js = jetstream(c);
    const { config } = await jsm.streams.add({ name: "JSB", subjects: ["jsb.*"], storage, allow_atomic: true });
    const result = [config.allow_atomic];
    const batch = await js.startBatch("jsb.a", "1");
    batch.add("jsb.b", "2");
    await batch.add("jsb.a", "3", { ack: true });
    result.push((await jsm.streams.info("JSB")).state.messages);
    const { stream, seq, count } = await batch.commit("jsb.c", "4");
    result.push(stream, seq, count);
    for (let i = 1; i <= 4; i++) {
      const m = await jsm.streams.getMessage("JSB", { seq: i });
      result.push(m.subject, m.string(), m.header.get("Nats-Batch-Sequence"), m.header.get("Nats-Batch-Commit"));
    }
    // One wrong message, and none is stored.
    const h = headers();
    h.set("Nats-Expected-Last-Sequence", "1");
    const wrong = await js.startBatch("jsb.a", "5", { headers: h });
    result.push(await errorOf(() => wrong.commit("jsb.a", "6")));
    result.push((await jsm.streams.info("JSB")).state.messages);
    await jsm.streams.add({ name: "JSN", subjects: ["jsn.*"], storage, allow_msg_counter: true });
    await jsm.streams.add({ name: "JSM", storage, allow_msg_counter: true, sources: [{ name: "JSN" }] });
    for (const increment of ["5", "-7", "100000000000000000000", "x"]) {
      const h = headers();
      h.set("Nats-Incr", increment);
      const { error, seq, val } = (await c.request("jsn.a", "", { headers: h })).json();
      result.push(error?.err_code, error?.description, seq, val);
    }
    let last;
    do last = await jsm.streams.info("JSM"); while (last.state.messages < 3);
    const m = await jsm.streams.getMessage("JSM", { last_by_subj: "jsn.a" });
    result.push(last.config.allow_msg_counter, m.string(), m.header.get("Nats-Counter-Sources"));
    result.push(await errorOf(() => js.publish("jsn.a", "1")));
    result.push(await errorOf(() => js.startBatch("jsn.a", "1")));
    for (const name of ["JSB", "JSN", "JSM"]) await jsm.streams.delete(name);
    await c.close();
    return result;
  });
  await check("schedules and fast batches in " + storage, async () => {
    const c = await connect("JETSTREAM");
    const jsm = await jetstreamManager(c);
    const js = jetstream(c);
    const settings = { subjects: ["jsc.*"], allow_msg_schedules: true, allow_batched: true, allow_msg_ttl: true };
    const { config } = await jsm.streams.add({ name: "JSS", storage, ...settings });
    const result = [config.allow_msg_schedules, config.allow_batched, config.allow_rollup_hdrs];
    const last = async (subject) => {
      const until = Date.now() + 5000;
      for (;;) {
        const m = await jsm.streams.getMessage("JSS", { last_by_subj: subject });
        if (m || Date.now() > until) return m;
        await sleep(20);
      }
    };
    const later = new Date(Date.now() + 1000);
    const everyDay = { specification: { cron: "0 0 5 * * *" }, target: "jsc.t", timezone: "Europe/Berlin" };
    await js.publish("jsc.now", "1", { schedule: { specification: { at: later }, target: "jsc.a", ttl: "1h" } });
    await js.publish("jsc.source", "2");
    await js.publish("jsc.often", "", { schedule: { specification: { every: "1s" }, target: "jsc.b", source: "jsc.source" } });
    await js.publish("jsc.daily", "3", { schedule: everyDay });
    await js.publish("jsc.end", "4", { cancelSchedule: { scheduleSubject: "jsc.daily" } });
    for (const subject of ["jsc.a", "jsc.b"]) {
      const m = await last(subject);
      result.push(m.string(), m.header.get("Nats-Scheduler"), m.header.get("Nats-TTL"));
      result.push(m.header.get("Nats-Schedule-Next") === "purge");
    }
    for (const subject of ["jsc.now", "jsc.daily", "jsc.often"]) {
      result.push((await jsm.streams.getMessage("JSS", { last_by_subj: subject })) === null);
    }
    for (const schedule of [{ specification: "x", target: "jsc.t" }, { ...everyDay, target: "other" }, { ...everyDay, timezone: "x" }]) {
      result.push(await errorOf(() => js.publish("jsc.x", "", { schedule })));
    }
    await jsm.streams.purge("JSS");

    await jsm.streams.add({ name: "JSI", subjects: ["jsi.*"], storage, allow_batched: true });
    const batch = await startFastIngest(c, "jsi.a", "0", { allowGaps: false, ackInterval: 20 });
    for (let i = 1; i < 1000; i++) await batch.add("jsi." + (i % 7), String(i));
    result.push((await batch.ping()).batchSeq);
    const { stream, seq, count } = await batch.last("jsi.b", "last");
    result.push(stream, seq, count, (await jsm.streams.info("JSI")).state.messages);
    const short = await startFastIngest(c, "jsi.a", "0", { allowGaps: true });
    await short.add("jsi.a", "1");
    result.push((await short.end()).count);
    const wrong = await startFastIngest(c, "jsi.a", "0", { allowGaps: false });
    result.push(await errorOf(() => wrong.last("jsi.a", "1", { expect: { streamName: "OTHER" } })));
    result.push((await jsm.streams.info("JSI")).state.messages);
    for (const name of ["JSS", "JSI"]) await jsm.streams.delete(name);
    await c.close();
    return result;
  });
}
await check("errors of streams", async () => {
  const c = await connect("JETSTREAM");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  await jsm.streams.add({ name: "JSE", subjects: ["jse"], storage: "memory", max_msgs: 1, discard: "new" });
  await js.publish("jse");
  const result = [
    await errorOf(() => js.publish("jse")),
    await errorOf(() => js.publish("jse", "", { expect: { streamName: "OTHER" } })),
    await errorOf(() => js.publish("jse", "", { expect: { lastSequence: 5 } })),
    await errorOf(() => js.publish("jse", "", { expect: { lastSubjectSequence: 5 } })),
    await errorOf(() => js.publish("nobody.stores.this")),
    await errorOf(() => jsm.streams.info("NONE")),
    await errorOf(() => jsm.streams.add({ name: "JSE", subjects: ["other"], storage: "memory" })),
    await errorOf(() => jsm.streams.add({ name: "JSF", subjects: ["jse"], storage: "memory" })),
    await errorOf(() => jsm.consumers.info("JSE", "none")),
  ];
  await jsm.streams.delete("JSE");
  await c.close();
  return result;
});
await check("user from the certificate", () =>
  errorsOf("TLS_MAP", (c) => ["a", "b"].forEach((s) => c.publish(s)), { tls: { caFile, ...pair } }));
await check("tls with an unknown authority", () => errorOf(() => connect("TLS", { tls: {} })));
// Not the text: it depends on how far the client got.
await check("tls without a certificate", async () =>
  (await errorOf(() => connect("TLS_VERIFY", { tls: { caFile } }))) !== "no error");

// Resolves when the connection reports the given status.
async function status(c, type) {
  for await (const s of c.status()) if (s.type === type) return;
}
await check("lame duck mode", async () => {
  const c = await connect("LAME_DUCK");
  const warned = status(c, "ldm");
  await c.flush();
  await sleep(100);
  console.log("@lame_duck");
  await warned;
  await c.flush();
  await c.closed();
  return "warned, then closed";
});
await check("reconnect", async () => {
  const c = await connect("RESTART", {
    reconnect: true,
    reconnectTimeWait: 50,
    maxReconnectAttempts: -1,
  });
  const back = status(c, "reconnect");
  const sub = c.subscribe("again");
  const jsm = await jetstreamManager(c);
  const js = jetstream(c);
  await jsm.streams.add({ name: "KEPT", subjects: ["kept"], storage: "file" });
  for (let i = 0; i < 3; i++) await js.publish("kept", "m" + i, { msgID: "" + i });
  await jsm.streams.deleteMessage("KEPT", 1);
  await jsm.consumers.add("KEPT", { durable_name: "D", ack_policy: "explicit" });
  await (await (await js.consumers.get("KEPT", "D")).next()).ackAck();
  console.log("@restart");
  await back;
  c.publish("again", "back");
  const result = [await texts(sub, 1)];
  const { state } = await jsm.streams.info("KEPT");
  result.push([state.messages, state.bytes, state.first_seq, state.last_seq]);
  result.push((await jsm.streams.getMessage("KEPT", { seq: 3 })).string());
  const last = await (await js.consumers.get("KEPT", "D")).next();
  result.push([last.string(), last.seq, last.info.deliverySequence, last.info.pending]);
  const ack = await js.publish("kept", "m2", { msgID: "2" });
  result.push([ack.seq, ack.duplicate], await errorOf(() => jsm.streams.deleteMessage("KEPT", 9)));
  await c.close();
  return result;
});

await nc.close();
await other.close();
console.log("done");
