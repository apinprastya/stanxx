"""Checks for the official Python client, see ../run.py."""

import asyncio
import json
import os
import ssl

import nats
import nats.errors
import nats.js.api
import nats.micro

WAIT = 5


def url(server):
    return "nats://" + os.environ["NATS_" + server]


async def connect(server, **options):
    async def ignore(_):
        pass

    options = {"error_cb": ignore, "allow_reconnect": False, **options}
    return await nats.connect(url(server), **options)


async def flush(client):
    # The client sends its PING before the commands that it still holds back. So
    # only the second answer shows that the server has seen them.
    await client.flush()
    await client.flush()


async def check(name, function):
    try:
        print(f"{name}: {await asyncio.wait_for(function(), 30)}", flush=True)
    except Exception as e:
        print(f"{name}: failed: {type(e).__name__} {e}", flush=True)


async def texts(sub, count):
    result = []
    for _ in range(count):
        m = await sub.next_msg(WAIT)
        result.append((m.subject, m.reply, m.data))
    return result


async def error_of(awaitable):
    try:
        return await awaitable
    except Exception as e:
        return f"{type(e).__name__} {e}"


async def main():
    nc = await connect("OPEN")
    other = await connect("OPEN")

    async def server():
        return nc.max_payload, len(nc.connected_server_version.__str__()) > 0

    async def publish_subscribe():
        sub = await nc.subscribe("ps.a")
        await flush(nc)
        await other.publish("ps.a", b"hello")
        await other.publish("ps.a", b"\x00\r\n\xff", reply="reply.to")
        return await texts(sub, 2)

    async def wildcards():
        one = await nc.subscribe("wild.*.x")
        rest = await nc.subscribe("wild.>")
        await flush(nc)
        for subject in "wild", "wild.a", "wild.a.x", "wild.a.b.x":
            await other.publish(subject, b"")
        return await texts(one, 1), await texts(rest, 3)

    async def order():
        sub = await nc.subscribe("order")
        await flush(nc)
        for i in range(5000):
            await other.publish("order", str(i).encode())
        got = [int((await sub.next_msg(WAIT)).data) for _ in range(5000)]
        return got == list(range(5000))

    async def queue_group():
        counts = [0, 0, 0]

        def handler(i):
            async def handle(_):
                counts[i] += 1

            return handle

        for i in range(3):
            await nc.subscribe("queue.a", queue="workers", cb=handler(i))
        await flush(nc)
        for _ in range(300):
            await other.publish("queue.a", b"")
        await flush(other)
        await flush(nc)
        await asyncio.sleep(0.3)
        return sum(counts), min(counts) > 0

    async def request():
        async def answer(m):
            await m.respond(b"re: " + m.data)

        await nc.subscribe("service", cb=answer)
        await flush(nc)
        return (await other.request("service", b"x", WAIT)).data

    async def no_responders():
        return await error_of(other.request("nobody", b"", WAIT))

    async def headers():
        sub = await nc.subscribe("headers")
        await flush(nc)
        await other.publish("headers", b"body", headers={"A": "1", "Long": "x" * 3000})
        m = await sub.next_msg(WAIT)
        return m.headers["A"], len(m.headers["Long"]), m.data

    async def unsubscribe_after():
        sub = await nc.subscribe("max")
        await sub.unsubscribe(limit=3)
        await flush(nc)
        for _ in range(5):
            await other.publish("max", b"")
        return len(await texts(sub, 3)), await error_of(sub.next_msg(0.3))

    async def no_echo():
        quiet = await connect("OPEN", no_echo=True)
        sub = await quiet.subscribe("echo")
        await quiet.publish("echo", b"own")
        await flush(quiet)
        await other.publish("echo", b"other")
        result = await texts(sub, 1)
        await quiet.close()
        return result

    async def largest_payload():
        sub = await nc.subscribe("large")
        await flush(nc)
        data = os.urandom(nc.max_payload)
        await other.publish("large", data)
        return (await sub.next_msg(WAIT)).data == data

    async def drain():
        draining = await connect("OPEN")
        count = 0

        async def handle(_):
            nonlocal count
            count += 1

        await draining.subscribe("drain", cb=handle)
        await flush(draining)
        for _ in range(1000):
            await other.publish("drain", b"")
        await flush(other)
        # The client only waits for messages that have arrived.
        await flush(draining)
        await draining.drain()
        return count, draining.is_closed

    async def services():
        async def double(r):
            await r.respond(r.data * 2)

        service = await nats.micro.add_service(nc, name="math", version="1.0.0")
        await service.add_endpoint(name="double", handler=double)
        await flush(nc)
        answer = (await other.request("double", b"ab", WAIT)).data
        ping = (await other.request("$SRV.PING.math", b"", WAIT)).data
        return answer, b'"math"' in ping

    async def errors_of(server, act, **options):
        found = []

        async def remember(e):
            found.append(f"{type(e).__name__} {e}")

        c = await connect(server, error_cb=remember, **options)
        await act(c)
        await error_of(c.flush(WAIT))
        await asyncio.sleep(0.2)
        await c.close()
        return found

    async def invalid_subject():
        async def act(c):
            await c.publish("a.*", b"")

        return await error_of(errors_of("OPEN", act))

    async def subscription_limit():
        async def act(c):
            for i in range(4):
                await c.subscribe(f"s{i}")

        return await errors_of("LIMITS", act)

    async def payload_limit():
        c = await connect("LIMITS")
        result = (
            await error_of(c.publish("a", b"x" * 1024)),
            await error_of(c.publish("a", b"x" * 1025)),
        )
        await c.close()
        return result

    async def login(server, **options):
        try:
            c = await connect(server, connect_timeout=WAIT, **options)
            await flush(c)
            await c.close()
            return "accepted"
        except Exception as e:
            return f"{type(e).__name__} {e}"

    app = {"user": "app", "password": "a"}
    admin = {"user": "admin", "password": "s3cret"}

    async def publish_permissions():
        async def act(c):
            for subject in ["app.a", "app", "other", "service"]:
                await c.publish(subject, b"")

        return await errors_of("USERS", act, **app)

    async def subscribe_permissions():
        async def act(c):
            for subject in ["app.a", "app.*", "app.>", "app.secret", "other"]:
                await c.subscribe(subject)
            for queue in ["workers", "others"]:
                await c.subscribe("work", queue=queue)

        return await errors_of("USERS", act, **app)

    async def default_permissions():
        return await errors_of("USERS", lambda c: c.publish("private", b""))

    async def denied_in_wildcard():
        c, sender = await connect("USERS", **app), await connect("USERS", **admin)
        sub = await c.subscribe("app.*")
        await flush(c)
        await sender.publish("app.secret", b"")
        await sender.publish("app.a", b"")
        result = await texts(sub, 1)
        await c.close()
        await sender.close()
        return result

    async def separate_accounts():
        clients = [await connect("ACCOUNTS", user=user, password="p") for user in ["a", "a2", "b"]]
        subs = [await c.subscribe("x") for c in clients]
        for c in clients:
            await flush(c)
        for i, c in enumerate(clients):
            await c.publish("x", b"from %d" % i)
            await flush(c)
        result = [await texts(sub, count) for sub, count in zip(subs, [2, 2, 1])]
        for c in clients:
            await c.close()
        return result

    async def sharing():
        a, b = [await connect("SHARING", user=user, password="p") for user in ["a", "b"]]
        news = await b.subscribe("a.news.*")
        await flush(b)
        await a.publish("news.x", b"hello")
        try:
            nobody = await b.request("ask.x", b"", timeout=WAIT)
        except Exception as e:
            nobody = type(e).__name__
        info = []

        async def help(m):
            info[:] = [m.headers["Nats-Request-Info"].split(",")[0], m.headers.get("A")]
            await m.respond(m.subject.encode() + b" " + m.data)

        async def many(m):
            for text in [b"1", b"2", b"", b"3"]:
                await m.respond(text)

        await a.subscribe("help.*", queue="q", cb=help)
        await a.subscribe("many", cb=many)
        await flush(a)
        one = await b.request("ask.x", b"one", timeout=WAIT, headers={"A": "b"})
        header = list(info)
        mapped = await b.request("old", b"two", timeout=WAIT)
        inbox = await b.subscribe("answers")
        await b.publish("many", b"", reply="answers")
        result = [await texts(news, 1), nobody, one.data, header, mapped.data, await texts(inbox, 3)]
        await a.close()
        await b.close()
        return result

    async def account_limits():
        async def act(c):
            await flush(c)
            await asyncio.sleep(0.1)
            answer = await login("ACCOUNTS", user="small", password="p")
            print(f"refused by a full account: {answer != 'accepted'}")
            print(f"payload limit of the account: {c.max_payload}")
            await c.subscribe("x")
            await c.subscribe("y")

        return await errors_of("ACCOUNTS", act, user="small", password="p")

    async def allowed_responses():
        c = await connect("USERS", **app)
        service = await connect("USERS", user="service", password="s")

        async def answer(m):
            await m.respond(b"one")

        await service.subscribe("service", cb=answer)
        await flush(service)
        result = [(await c.request("service", b"", WAIT)).data for _ in range(3)]
        await c.close()
        await service.close()
        return result

    async def streams():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        memory = nats.js.api.StorageType.MEMORY
        settings = dict(name="PY", storage=memory, max_msgs_per_subject=3)
        info = await js.add_stream(subjects=["py.*"], description="text", **settings)
        result = [info.config.subjects, info.config.max_msgs, info.config.num_replicas, info.state.messages]
        for i in range(5):
            ack = await js.publish(f"py.{i % 2}", b"m%d" % i, headers={"Nats-Msg-Id": str(i // 2)})
            result.append([ack.stream, ack.seq, ack.duplicate])
        info = await js.stream_info("PY", subjects_filter=">")
        result.append([info.state.messages, info.state.first_seq, info.state.last_seq, info.state.subjects])
        m = await js.get_msg("PY", 1)
        result.append([m.subject, m.seq, m.data, m.headers])
        m = await js.get_last_msg("PY", "py.0")
        result.append([m.subject, m.seq, m.data, m.headers])
        result.append(await js.delete_msg("PY", 1))
        result.append(await error_of(js.get_msg("PY", 1)))
        info = await js.update_stream(subjects=["py.*", "more"], **settings)
        result.append(info.config.subjects)
        result.append(await js.find_stream_name_by_subject("more"))
        result.append([s.config.name for s in await js.streams_info()])
        result.append(await js.purge_stream("PY", subject="py.1"))
        account = await js.account_info()
        result.append([account.streams, account.memory, account.limits.max_memory])
        result.append(await js.delete_stream("PY"))
        await c.close()
        return result

    async def push_consumers():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        api = nats.js.api
        await js.add_stream(name="PYP", subjects=["pyp.*"], storage=api.StorageType.MEMORY)
        for i in range(6):
            await js.publish(f"pyp.{i % 2}", b"m%d" % i)

        def describe(m):
            i = m.metadata
            return [m.subject, m.data, i.num_delivered, i.sequence.stream, i.sequence.consumer, i.num_pending]

        sub = await js.subscribe("pyp.0", durable="D", manual_ack=True, idle_heartbeat=1, flow_control=True)
        result = []
        for _ in range(3):
            m = await sub.next_msg(timeout=WAIT)
            result.append(describe(m))
            await m.ack_sync()
        info = await sub.consumer_info()
        result += [info.push_bound, info.ack_floor.stream_seq, info.config.idle_heartbeat, info.config.flow_control]
        result.append(await error_of(js.subscribe("pyp.0", durable="D")))
        await sub.unsubscribe()

        first = await js.subscribe("pyp.1", queue="group", durable="group")
        second = await js.subscribe("pyp.1", queue="group", durable="group")
        count = 0
        for _ in range(40):
            for sub in (first, second):
                try:
                    await sub.next_msg(timeout=0.02)
                    count += 1
                except nats.errors.TimeoutError:
                    pass
            if count == 3:
                break
        result.append(count)

        ordered = await js.subscribe("pyp.*", ordered_consumer=True, headers_only=True)
        for _ in range(6):
            m = await ordered.next_msg(timeout=WAIT)
            result.append([m.subject, m.data, m.headers, m.metadata.sequence.stream])
        await ordered.unsubscribe()
        result.append(await error_of(js.add_consumer("PYP", deliver_subject="a.*")))
        result.append(await error_of(js.add_consumer("PYP", deliver_subject="pyp.x")))

        # What watchers of keys do.
        watching = await js.subscribe("pyp.*", ordered_consumer=True, deliver_policy=api.DeliverPolicy.LAST_PER_SUBJECT)
        await js.publish("pyp.2", b"new")
        for _ in range(3):
            result.append(describe(await watching.next_msg(timeout=WAIT))[:5])
        await watching.unsubscribe()
        await js.delete_stream("PYP")
        await c.close()
        return result

    async def newer_consumers():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        api = nats.js.api
        await js.add_stream(name="PYN", subjects=["pyn.*"], storage=api.StorageType.MEMORY)
        for i in range(6):
            await js.publish("pyn.a", b"m%d" % i)
        result = []

        async def add(name, **config):
            await js.add_consumer("PYN", durable_name=name, ack_policy=api.AckPolicy.EXPLICIT, **config)
            group = config.get("priority_groups", [None])[0]
            return await js.pull_subscribe_bind(name, "PYN", priority_group=group)

        async def read(sub, batch=1, timeout=WAIT, **options):
            found = []
            for m in await sub.fetch(batch, timeout=timeout, **options):
                found.append([m.data, m.metadata.sequence.stream, m.metadata.sequence.consumer, m.metadata.num_pending])
                await m.ack_sync()
            return found

        paused = await add("P", pause_until="2200-01-01T00:00:00Z")
        result += [(await paused.consumer_info()).paused, await error_of(read(paused, timeout=0.1))]
        result += [(await js.resume_consumer("PYN", "P")).paused, await read(paused)]
        again = await js.pause_consumer("PYN", "P", "2199-01-01T00:00:00Z")
        result += [again.paused, again.pause_until]

        reset = await add("R")
        result.append(await read(reset, 3))
        for sequence in (None, 2):
            state = await js.reset_consumer("PYN", "R", sequence)
            result += [state.reset_seq, state.info.ack_floor.stream_seq, state.info.num_pending, await read(reset)]

        policy = api.PriorityPolicy
        overflow = await add("O", priority_policy=policy.OVERFLOW, priority_groups=["g"])
        result.append(await read(overflow, min_pending=6))
        result.append(await error_of(read(overflow, timeout=0.1, min_pending=6)))
        ordered = await add("S", priority_policy=policy.PRIORITIZED, priority_groups=["g"])
        result.append(await read(ordered, priority=1))
        pinned = await add("U", priority_policy=policy.PINNED, priority_groups=["g"], priority_timeout=60)
        other = await js.pull_subscribe_bind("U", "PYN", priority_group="g")
        result += [await read(pinned), await error_of(read(other, timeout=0.1)), await read(pinned)]
        await js.unpin_consumer("PYN", "U", "g")
        result += [await read(other), (await other.consumer_info()).priority_groups[0].group]
        result.append(await error_of(js.unpin_consumer("PYN", "U", "x")))
        result.append(await error_of(js.add_consumer("PYN", name="x", priority_policy=policy.OVERFLOW)))
        await js.delete_stream("PYN")
        await c.close()
        return result

    async def shared_streams():
        a = await connect("SHARED_STREAMS", user="a", password="p")
        b = await connect("SHARED_STREAMS", user="b", password="p")
        own = a.jetstream(timeout=WAIT)
        await own.add_stream(name="PYB", subjects=["pyb.*"], storage=nats.js.api.StorageType.MEMORY)
        for i in range(4):
            await own.publish("pyb.x", b"m%d" % i)
        js = b.jetstream(prefix="FROM.A", timeout=WAIT)
        await js.add_consumer("PYB", durable_name="D", ack_policy=nats.js.api.AckPolicy.EXPLICIT)
        sub = await js.pull_subscribe_bind("D", "PYB")
        result = []
        for m in await sub.fetch(3, timeout=WAIT):
            await m.ack_sync()
            result.append([m.subject, m.data, m.metadata.sequence.stream])
        result.append((await js.reset_consumer("PYB", "D")).reset_seq)
        result.append((await js.consumer_info("PYB", "D")).ack_floor.stream_seq)
        await own.delete_stream("PYB")
        await a.close()
        await b.close()
        return result

    async def consumers():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        api = nats.js.api
        await js.add_stream(name="PYC", subjects=["pyc.*"], storage=api.StorageType.FILE)
        for i in range(10):
            await js.publish(f"pyc.{i % 2}", b"m%d" % i)
        settings = dict(durable_name="D", ack_policy=api.AckPolicy.EXPLICIT, filter_subject="pyc.0", max_deliver=3)
        info = await js.add_consumer("PYC", **settings)
        config = info.config.as_dict()
        config.pop("metadata", None)
        result = [sorted((k, v) for k, v in config.items() if v is not None), info.num_pending]

        def describe(m):
            i = m.metadata
            return [m.subject, m.data, i.num_delivered, i.sequence.stream, i.sequence.consumer, i.num_pending]

        sub = await js.pull_subscribe_bind("D", "PYC")
        messages = await sub.fetch(4, timeout=WAIT)
        result += map(describe, messages)
        await messages[0].ack_sync()
        await messages[1].nak()
        await messages[2].nak(delay=0.1)
        await messages[3].term()
        # nats-server can handle a request before the confirmation that came first.
        await asyncio.sleep(0.02)
        for _ in range(3):
            (m,) = await sub.fetch(1, timeout=WAIT)
            result.append(describe(m))
            await m.in_progress()
            await m.ack_sync()
        info = await sub.consumer_info()
        result.append([info.delivered.consumer_seq, info.ack_floor.stream_seq, info.num_ack_pending, info.num_pending])
        result.append(await error_of(sub.fetch(1, timeout=0.1)))
        result.append(await error_of(sub.fetch(5, timeout=0.5, heartbeat=0.1)))
        other = await js.pull_subscribe("pyc.1", stream="PYC", config=api.ConsumerConfig(deliver_policy=api.DeliverPolicy.LAST))
        result += map(describe, await other.fetch(1, timeout=WAIT))
        info = await js.add_consumer("PYC", **{**settings, "max_deliver": 5})
        result.append(info.config.max_deliver)
        result.append("D" in [i.name for i in await js.consumers_info("PYC")])
        result.append(await error_of(js.add_consumer("PYC", **{**settings, "ack_policy": api.AckPolicy.ALL})))
        result.append(await error_of(js.add_consumer("PYC", filter_subjects=["a.*", "a.b"])))
        result.append(await error_of(js.consumer_info("PYC", "nobody")))
        result.append(await js.delete_consumer("PYC", "D"))
        result.append(await js.delete_stream("PYC"))

        await js.add_stream(name="PYQ", subjects=["pyq"], retention=api.RetentionPolicy.WORK_QUEUE)
        for i in range(3):
            await js.publish("pyq", b"m%d" % i)
        sub = await js.pull_subscribe("pyq", "Q")
        result.append(await error_of(js.pull_subscribe("pyq", "R")))
        for _ in range(2):
            (m,) = await sub.fetch(1, timeout=WAIT)
            await m.ack_sync()
            state = (await js.stream_info("PYQ")).state
            result.append([m.data, state.messages, state.first_seq])
        await js.delete_stream("PYQ")
        await c.close()
        return result

    async def direct():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        api = nats.js.api
        copies = await c.subscribe("copy.*")
        info = await js.add_stream(
            name="PYD",
            subjects=["pyd.*"],
            storage=api.StorageType.MEMORY,
            allow_direct=True,
            subject_transform=api.SubjectTransform(src="pyd.*", dest="direct.$1"),
            republish=api.RePublish(src="direct.*", dest="copy.$1"),
        )
        result = [info.config.allow_direct, info.config.subject_transform, info.config.republish]
        for i in range(4):
            await js.publish(f"pyd.{i % 2}", b"m%d" % i)
            m = await copies.next_msg(WAIT)
            result.append([m.subject, m.data, m.headers["Nats-Sequence"], m.headers["Nats-Last-Sequence"]])
        m = await js.get_msg("PYD", 1, direct=True)
        result.append([m.subject, m.seq, m.data])
        m = await js.get_last_msg("PYD", "direct.1", direct=True)
        result.append([m.subject, m.seq, m.data])
        m = await js.get_msg("PYD", 2, subject="direct.0", next=True, direct=True)
        result.append([m.subject, m.seq, m.data])
        result.append(await error_of(js.get_msg("PYD", 99, direct=True)))
        await js.delete_stream("PYD")
        await c.close()
        return result

    async def key_value():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        kv = await js.create_key_value(
            bucket="PY", history=2, storage=nats.js.api.StorageType.MEMORY, limit_marker_ttl=1
        )

        def show(e):
            return (e.key, e.value, e.revision, e.delta, e.operation)

        watcher = await kv.watchall()
        result = [await kv.put("a", b"m%d" % i) for i in range(3)]
        result += [await kv.create("b.c", b"new"), await error_of(kv.create("b.c", b"twice"))]
        result += [await error_of(kv.update("a", b"x", last=1)), await kv.update("a", b"updated", last=3)]
        result += [show(await kv.get("a")), show(await kv.get("a", revision=3))]
        result.append(await error_of(kv.get("x")))
        await kv.delete("b.c")
        result += [await error_of(kv.get("b.c")), await kv.create("b.c", b"again")]
        result += [show(e) for e in await kv.history("a")]
        await kv.purge("a")
        result += [show(e) for e in await kv.history("a")]
        result += [await kv.create("short", b"x", msg_ttl=1), sorted(await kv.keys())]
        while True:
            e = await watcher.updates(timeout=WAIT)
            if e:
                result.append(show(e))
                # The marker of the last one.
                if e.key == "short" and e.operation:
                    break
        status = await kv.status()
        result += [status.values, status.history, status.marker_ttl]
        result += [await js.delete_key_value("PY"), await error_of(js.key_value("PY"))]
        await c.close()
        return result

    async def mirrors():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        memory = nats.js.api.StorageType.MEMORY
        source = nats.js.api.StreamSource

        async def wait_for(stream, count):
            while (info := await js.stream_info(stream)).state.messages < count:
                await asyncio.sleep(0.01)
            return info

        await js.add_stream(name="ORIGIN", subjects=["origin.*"], storage=memory)
        for i in range(5):
            await js.publish(f"origin.{i}", b"%d" % i, headers={"Nats-Msg-Id": str(i)})
        await js.delete_msg("ORIGIN", 2)
        await js.add_stream(name="MIRROR", mirror=source(name="ORIGIN"), storage=memory, allow_direct=True)
        await js.add_stream(name="ALL", sources=[source(name="MIRROR", filter_subject="origin.3")], storage=memory)
        info = await wait_for("MIRROR", 4)
        result = [info.mirror.name, info.config.mirror_direct, info.state.first_seq, info.state.last_seq]
        info = await wait_for("ALL", 1)
        result += [info.sources[0].name, info.state.last_seq]
        m = await js.get_msg("MIRROR", 3, direct=True)
        result += [m.subject, m.seq, m.data, await error_of(js.get_msg("MIRROR", 2, direct=True))]
        m = await js.get_msg("ALL", 1)
        result += [m.subject, m.data, m.headers["Nats-Stream-Source"].split(" ")[:5]]
        sub = await js.pull_subscribe("origin.*", stream="MIRROR")
        result += [(m.subject, m.metadata.sequence.stream) for m in await sub.fetch(4)]
        # It becomes a stream of its own.
        await js.update_stream(name="MIRROR", subjects=["mirror"], storage=memory)
        result.append((await js.publish("mirror", b"")).seq)
        for name in ("ALL", "MIRROR", "ORIGIN"):
            await js.delete_stream(name)
        await c.close()
        return result

    # This client has only the settings, so the rest are plain requests.
    async def batches():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        memory = nats.js.api.StorageType.MEMORY
        info = await js.add_stream(name="PYB", subjects=["pyb.*"], storage=memory, allow_atomic=True)
        result = [info.config.allow_atomic]
        info = await js.add_stream(name="PYN", subjects=["pyn.*"], storage=memory, allow_msg_counter=True)
        result.append(info.config.allow_msg_counter)

        async def send(subject, data, **headers):
            names = {"Nats-" + name.replace("_", "-"): value for name, value in headers.items()}
            answer = (await c.request(subject, data, timeout=WAIT, headers=names)).data
            result.append(json.dumps(json.loads(answer or b"{}"), sort_keys=True))

        await send("pyb.a", b"1", Batch_Id="x", Batch_Sequence="1", Msg_Id="1")
        await send("pyb.b", b"2", Batch_Id="x", Batch_Sequence="2", Batch_Commit="1")
        await send("pyb.b", b"3", Batch_Id="y", Batch_Sequence="1", Batch_Commit="1", Msg_Id="1")
        await send("pyb.b", b"4", Batch_Id="y", Batch_Sequence="2")
        m = await js.get_last_msg("PYB", "pyb.b")
        result += [m.seq, m.data, m.headers]
        for increment in ("3", "-4", "x"):
            await send("pyn.a", b"", Incr=increment)
        result.append((await js.get_last_msg("PYN", "pyn.a")).data)
        for name in ("PYB", "PYN"):
            await js.delete_stream(name)
        await c.close()
        return result

    # Also only the settings.
    async def schedules():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        memory = nats.js.api.StorageType.MEMORY
        info = await js.add_stream(
            name="PYS", subjects=["pys.*"], storage=memory, allow_msg_schedules=True, allow_batched=True
        )
        result = [info.config.allow_msg_schedules, info.config.allow_batched]
        target = {"Nats-Schedule-Target": "pys.target"}
        for schedule in ("@every 1s", "@every 1ms", "x"):
            try:
                ack = await js.publish("pys.a", b"x", headers={"Nats-Schedule": schedule, **target})
                result.append(ack.seq)
            except nats.js.errors.APIError as e:
                result += [e.err_code, e.description]
        sub = await js.subscribe("pys.target", ordered_consumer=True)
        m = await sub.next_msg(timeout=WAIT)
        result += [m.data, sorted(m.headers), m.headers["Nats-Scheduler"]]
        await js.delete_stream("PYS")
        await c.close()
        return result

    async def object_store():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        store = await js.create_object_store("PY")
        large = bytes(range(256)) * 2000

        def show(i):
            return (i.name, i.description, i.size, i.chunks, i.digest, i.deleted)

        result = [show(await store.put("large", large)), (await store.get("large")).data == large]
        for text in [b"one", b"two"]:
            await store.put("text", text)
        result.append((await store.get("text")).data)
        # This client can not rename.
        await store.update_meta("text", nats.js.api.ObjectMeta(name="text", description="d"))
        await store.delete("large")
        result += [await error_of(store.get("large")), await error_of(store.get("none"))]
        result += [show(i) for i in await store.list()]
        await store.seal()
        result += [(await store.status()).sealed, await error_of(store.put("x", b"x"))]
        result.append(await js.delete_object_store("PY"))
        await c.close()
        return result

    async def stream_errors():
        c = await connect("JETSTREAM")
        js = c.jetstream(timeout=WAIT)
        memory = nats.js.api.StorageType.MEMORY
        full = nats.js.api.DiscardPolicy.NEW
        await js.add_stream(name="PYE", subjects=["pye"], storage=memory, max_msgs=1, discard=full)
        await js.publish("pye", b"x")
        result = [
            await error_of(js.publish("pye", b"x")),
            await error_of(js.publish("pye", b"x", stream="OTHER")),
            await error_of(js.publish("pye", b"x", headers={"Nats-Expected-Last-Sequence": "5"})),
            await error_of(js.publish("nobody.stores.this", b"x")),
            await error_of(js.stream_info("NONE")),
            await error_of(js.add_stream(name="PYE", subjects=["other"], storage=memory)),
            await error_of(js.add_stream(name="PYF", subjects=["pye"], storage=memory)),
            await error_of(js.add_stream(name="a.b", subjects=["x"], storage=memory)),
            await error_of(js.consumer_info("PYE", "none")),
        ]
        await js.delete_stream("PYE")
        await c.close()
        return result

    async def certificate_user():
        context = ssl.create_default_context(cafile=os.environ["NATS_CA_CERT"])
        context.load_cert_chain(os.environ["NATS_CLIENT_CERT"], os.environ["NATS_CLIENT_KEY"])

        async def act(c):
            await c.publish("a", b"")
            await c.publish("b", b"")

        return await errors_of("TLS_MAP", act, tls=context)

    async def tls(server, with_authority=True, with_certificate=False, **options):
        context = ssl.create_default_context()
        if with_authority:
            context.load_verify_locations(os.environ["NATS_CA_CERT"])
        if with_certificate:
            context.load_cert_chain(os.environ["NATS_CLIENT_CERT"], os.environ["NATS_CLIENT_KEY"])
        c = await connect(server, tls=context, connect_timeout=WAIT, **options)
        sub = await c.subscribe("a")
        data = os.urandom(c.max_payload)
        for _ in range(10):
            await c.publish("a", data)
            await c.publish("a", b"x")
        same = True
        for _ in range(10):
            same = same and (await sub.next_msg(WAIT)).data == data
            same = same and (await sub.next_msg(WAIT)).data == b"x"
        await c.close()
        return same

    async def refused(awaitable):
        # Not the text: it depends on how far the client got.
        try:
            await awaitable
            return False
        except Exception:
            return True

    async def reconnect():
        reconnected = asyncio.Event()

        async def notify():
            reconnected.set()

        c = await connect(
            "RESTART",
            allow_reconnect=True,
            reconnect_time_wait=0.05,
            max_reconnect_attempts=-1,
            reconnected_cb=notify,
        )
        sub = await c.subscribe("again")
        js = c.jetstream(timeout=WAIT)
        await js.add_stream(name="KEPT", subjects=["kept"], storage=nats.js.api.StorageType.FILE)
        for i in range(3):
            await js.publish("kept", b"m%d" % i, headers={"Nats-Msg-Id": str(i)})
        await js.delete_msg("KEPT", 1)
        worker = await js.pull_subscribe("kept", "D")
        await (await worker.fetch(1, timeout=WAIT))[0].ack_sync()
        print("@restart", flush=True)
        await reconnected.wait()
        await c.publish("again", b"back")
        state = (await js.stream_info("KEPT")).state
        (last,) = await worker.fetch(1, timeout=WAIT)
        sequence = last.metadata.sequence
        ack = await js.publish("kept", b"m2", headers={"Nats-Msg-Id": "2"})
        message = await js.get_msg("KEPT", 3)
        result = [await texts(sub, 1), state.messages, state.bytes, state.first_seq, state.last_seq]
        result += [ack.seq, ack.duplicate, message.data, message.headers]
        result += [last.data, sequence.stream, sequence.consumer, last.metadata.num_pending]
        await c.close()
        return result

    async def as_user(user):
        return await connect("SYSTEM", user=user, password="p")

    async def ask(client, subject, data=b""):
        return json.loads((await client.request(subject, data, timeout=WAIT)).data)

    async def system_events():
        admin = await as_user("admin")
        sub = await admin.subscribe("$SYS.ACCOUNT.A.>")
        await flush(admin)
        a = await as_user("a")
        await a.close()
        result = []
        for _ in range(4):
            m = await sub.next_msg(WAIT)
            event = json.loads(m.data)
            client = event.get("client", {})
            result.append((m.subject, event["type"], event.get("conns"), client.get("user"), event.get("reason")))
        await admin.close()
        return result

    async def system_requests():
        admin, a = await as_user("admin"), await as_user("a")
        user = (await ask(a, "$SYS.REQ.USER.INFO"))["data"]
        ping = await ask(admin, "$SYS.REQ.SERVER.PING")
        connections = await ask(admin, "$SYS.REQ.ACCOUNT.A.CONNZ", b'{"auth":true}')
        result = [user["user"], user["account"], user["permissions"]["publish"]]
        result += [ping["server"]["name"], ping["statsz"]["connections"]]
        result += [connections["data"]["connections"][0]["authorized_user"]]
        result += [await error_of(ask(a, "$SYS.REQ.SERVER.PING"))]
        await admin.close()
        await a.close()
        return result

    async def web_connect(scheme, server, **options):
        address = f"{scheme}://{os.environ['NATS_WS_' + server]}"
        return await nats.connect(address, allow_reconnect=False, **options)

    async def web_login(**options):
        async def run():
            c = await web_connect("ws", "WEBSOCKET", **options)
            await c.flush()
            await c.close()
            return "no error"

        return await error_of(run())

    async def web_messages(scheme, server, **options):
        web = await web_connect(scheme, server, **options)
        plain = await connect(server, **{k: v for k, v in options.items() if k != "tls"})
        sub = await web.subscribe("a")

        async def echo(m):
            await m.respond(m.data)

        await plain.subscribe("echo", cb=echo)
        await flush(web)
        await flush(plain)
        data = bytes(range(256)) * 2000
        answer = await web.request("echo", data, timeout=WAIT)
        for i in range(2000):
            await plain.publish("a", str(i).encode())
        got = [int((await sub.next_msg(WAIT)).data) for _ in range(2000)]
        await web.close()
        await plain.close()
        return answer.data == data, got == list(range(2000))

    async def lame_duck():
        warned, closed = asyncio.Event(), asyncio.Event()

        async def warn():
            warned.set()

        async def close():
            closed.set()

        c = await connect("LAME_DUCK", lame_duck_mode_cb=warn, closed_cb=close)
        await flush(c)
        await asyncio.sleep(0.1)
        print("@lame_duck", flush=True)
        await warned.wait()
        await flush(c)
        await closed.wait()
        return "warned, then closed"

    await check("server", server)
    await check("publish and subscribe", publish_subscribe)
    await check("wildcards", wildcards)
    await check("order of 5000 messages", order)
    await check("queue group", queue_group)
    await check("request and reply", request)
    await check("request without responders", no_responders)
    await check("headers", headers)
    await check("unsubscribe after 3", unsubscribe_after)
    await check("no echo", no_echo)
    await check("largest payload", largest_payload)
    await check("drain", drain)
    await check("services", services)
    await check("invalid publish subject", invalid_subject)
    await check("subscription limit", subscription_limit)
    await check("payload limit", payload_limit)
    await check("login with user", lambda: login("USER", user="bob", password="s3cret"))
    await check("login with wrong password", lambda: login("USER", user="bob", password="x"))
    await check("login with no user", lambda: login("USER"))
    await check("login with token", lambda: login("TOKEN", token="t0ken"))
    await check("login with wrong token", lambda: login("TOKEN", token="x"))
    await check("login with encrypted password", lambda: login("USERS", **admin))
    await check("login with wrong encrypted password", lambda: login("USERS", user="admin", password="x"))
    await check("login with unknown user", lambda: login("USERS", user="eve", password="a"))
    await check("login with default user", lambda: login("USERS"))
    for name, server, seed in [
        ("nkey", "NKEY", "USER"),
        ("unknown nkey", "NKEY", "STRANGER"),
    ]:
        file = os.environ["NATS_SEED_OF_" + seed]
        await check(f"login with {name}", lambda: login(server, nkeys_seed=file))
    await check("login with password next to nkeys", lambda: login("NKEY", user="bob", password="b"))
    await check("login with no nkey", lambda: login("NKEY"))
    await check("login with default nkey", lambda: login("NKEY_DEFAULT"))
    for name, options in [
        ("user", {"user": "bob", "password": "b"}),
        ("wrong password", {"user": "bob", "password": "x"}),
        ("user for websocket", {"user": "web", "password": "w"}),
        ("user for others", {"user": "tcp", "password": "t"}),
        ("default user", {}),
        ("cookies", {"ws_connection_headers": {"Cookie": ["user=web; pass=w"]}}),
    ]:
        await check(f"websocket login with {name}", lambda: web_login(**options))
    await check("messages with ws", lambda: web_messages("ws", "WEBSOCKET", user="bob", password="b"))
    context = ssl.create_default_context(cafile=os.environ["NATS_CA_CERT"])
    await check("messages with wss", lambda: web_messages("wss", "WEBSOCKET_TLS", tls=context))
    await check("system events", system_events)
    await check("system requests", system_requests)
    await check("publish permissions", publish_permissions)
    await check("subscribe permissions", subscribe_permissions)
    await check("default permissions", default_permissions)
    await check("denied subjects in a wildcard", denied_in_wildcard)
    await check("allowed responses", allowed_responses)
    await check("separate accounts", separate_accounts)
    await check("sharing between accounts", sharing)
    await check("limits of an account", account_limits)
    await check("streams", streams)
    await check("read directly from streams", direct)
    await check("consumers", consumers)
    await check("push consumers", push_consumers)
    await check("newer kinds of consumers", newer_consumers)
    await check("read a stream of another account", shared_streams)
    await check("key-value bucket", key_value)
    await check("mirrors and sources", mirrors)
    await check("batches and counters", batches)
    await check("schedules", schedules)
    await check("object store", object_store)
    await check("errors of streams", stream_errors)
    await check("user from the certificate", certificate_user)
    await check("tls", lambda: tls("TLS"))
    await check("tls with a certificate", lambda: tls("TLS_VERIFY", with_certificate=True))
    await check("tls before info", lambda: tls("TLS_FIRST", tls_handshake_first=True))
    await check("optional tls, not used", lambda: login("TLS_OPTIONAL"))
    await check("tls with an unknown authority", lambda: refused(tls("TLS", with_authority=False)))
    await check("tls without a certificate", lambda: refused(tls("TLS_VERIFY")))
    await check("lame duck mode", lame_duck)
    await check("reconnect", reconnect)
    await nc.close()
    await other.close()
    print("done", flush=True)


asyncio.run(main())
