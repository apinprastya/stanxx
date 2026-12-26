"""Checks for the official Python client, see ../run.py."""

import asyncio
import os
import ssl

import nats
import nats.errors
import nats.micro

WAIT = 5


def url(server):
    return "nats://" + os.environ["NATS_" + server]


async def connect(server, **options):
    async def ignore(_):
        pass

    options = {"error_cb": ignore, "allow_reconnect": False, **options}
    return await nats.connect(url(server), **options)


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
        await nc.flush()
        await other.publish("ps.a", b"hello")
        await other.publish("ps.a", b"\x00\r\n\xff", reply="reply.to")
        return await texts(sub, 2)

    async def wildcards():
        one = await nc.subscribe("wild.*.x")
        rest = await nc.subscribe("wild.>")
        await nc.flush()
        for subject in "wild", "wild.a", "wild.a.x", "wild.a.b.x":
            await other.publish(subject, b"")
        return await texts(one, 1), await texts(rest, 3)

    async def order():
        sub = await nc.subscribe("order")
        await nc.flush()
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
        await nc.flush()
        for _ in range(300):
            await other.publish("queue.a", b"")
        await other.flush()
        await nc.flush()
        await asyncio.sleep(0.3)
        return sum(counts), min(counts) > 0

    async def request():
        async def answer(m):
            await m.respond(b"re: " + m.data)

        await nc.subscribe("service", cb=answer)
        await nc.flush()
        return (await other.request("service", b"x", WAIT)).data

    async def no_responders():
        return await error_of(other.request("nobody", b"", WAIT))

    async def headers():
        sub = await nc.subscribe("headers")
        await nc.flush()
        await other.publish("headers", b"body", headers={"A": "1", "Long": "x" * 3000})
        m = await sub.next_msg(WAIT)
        return m.headers["A"], len(m.headers["Long"]), m.data

    async def unsubscribe_after():
        sub = await nc.subscribe("max")
        await sub.unsubscribe(limit=3)
        await nc.flush()
        for _ in range(5):
            await other.publish("max", b"")
        return len(await texts(sub, 3)), await error_of(sub.next_msg(0.3))

    async def no_echo():
        quiet = await connect("OPEN", no_echo=True)
        sub = await quiet.subscribe("echo")
        await quiet.publish("echo", b"own")
        await quiet.flush()
        await other.publish("echo", b"other")
        result = await texts(sub, 1)
        await quiet.close()
        return result

    async def largest_payload():
        sub = await nc.subscribe("large")
        await nc.flush()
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
        await draining.flush()
        for _ in range(1000):
            await other.publish("drain", b"")
        await other.flush()
        # The client only waits for messages that have arrived.
        await draining.flush()
        await draining.drain()
        return count, draining.is_closed

    async def services():
        async def double(r):
            await r.respond(r.data * 2)

        service = await nats.micro.add_service(nc, name="math", version="1.0.0")
        await service.add_endpoint(name="double", handler=double)
        await nc.flush()
        answer = (await other.request("double", b"ab", WAIT)).data
        ping = (await other.request("$SRV.PING.math", b"", WAIT)).data
        return answer, b'"math"' in ping

    async def errors_of(server, act):
        found = []

        async def remember(e):
            found.append(f"{type(e).__name__} {e}")

        c = await connect(server, error_cb=remember)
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
            await c.flush()
            await c.close()
            return "accepted"
        except Exception as e:
            return f"{type(e).__name__} {e}"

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
        await c.flush()
        print("@restart", flush=True)
        await reconnected.wait()
        await c.publish("again", b"back")
        result = await texts(sub, 1)
        await c.close()
        return result

    async def lame_duck():
        warned, closed = asyncio.Event(), asyncio.Event()

        async def warn():
            warned.set()

        async def close():
            closed.set()

        c = await connect("LAME_DUCK", lame_duck_mode_cb=warn, closed_cb=close)
        await c.flush()
        await asyncio.sleep(0.1)
        print("@lame_duck", flush=True)
        await warned.wait()
        await c.flush()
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
