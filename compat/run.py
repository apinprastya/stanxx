#!/usr/bin/env python3
"""Runs the official NATS clients against nats-server and stanxx.

Every client goes through the same kind of checks and prints one line for each.
A client that prints something else with stanxx has found a difference.

usage: run.py --nats <nats-server> --stanxx <stanxx-server> <name>=<command> ...
"""

import argparse
import difflib
import os
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

TIMEOUT = 120

# "secret" is "s3cret". Nothing but the app may be answered by the service.
USERS = """
no_auth_user: guest
authorization {
    default_permissions: { publish: { deny: "private" } }
    users = [
        { user: admin, password: "%(secret)s", permissions: {} }
        { user: guest }
        { user: service, password: s, permissions: { subscribe: "service", allow_responses: true } }
        { user: app, password: a, permissions: {
            publish: ["app.>", "service"]
            subscribe: { allow: ["app.*", "_INBOX.>", "work workers"], deny: "app.secret" }
        } }
    ]
}
""" % {"secret": "$2b$04$abcdefghijklmnopqrstuuLZYjhNQAOdpbzt4WxWlUHjv1wsyH5DG"}

# The names of the users say which account they are in. nats-server turns clients
# away from a full account so fast that the reason often gets lost, so the checks
# must not print that.
ACCOUNTS = """
accounts {
    A { users: [ { user: a, password: p }, { user: a2, password: p } ] }
    B { users: [ { user: b, password: p } ] }
    SMALL {
        users: [ { user: small, password: p } ]
        limits { max_connections: 1, max_subscriptions: 1, max_payload: 10 }
    }
}
"""

SHARING = """
accounts {
    A {
        users: [ { user: a, password: p } ]
        exports: [ { stream: "news.>" }, { service: "help.*" }, { service: many, response: stream } ]
    }
    B {
        users: [ { user: b, password: p } ]
        imports: [
            { stream: { account: A, subject: "news.>" }, prefix: a }
            { service: { account: A, subject: "help.*" }, to: "ask.*" }
            { service: { account: A, subject: many } }
        ]
        mappings { old: ask.new }
    }
}
"""

# Clients of B read the streams of A, with "FROM.A" instead of "$JS.API". A request
# for messages can have many answers.
SHARED_STREAMS = """
jetstream { store_dir: '%(store)s-shared' }
accounts {
    A {
        jetstream: enabled
        users: [ { user: a, password: p } ]
        exports: [ { service: "$JS.API.>", response: stream }, { service: "$JS.ACK.>" }, { service: "$JS.FC.>" }, { stream: "to.b.>" } ]
    }
    B {
        users: [ { user: b, password: p } ]
        imports: [
            { service: { account: A, subject: "$JS.API.>" }, to: "FROM.A.>" }
            { service: { account: A, subject: "$JS.ACK.>" } }
            { service: { account: A, subject: "$JS.FC.>" } }
            { stream: { account: A, subject: "to.b.>" } }
        ]
    }
}
"""

# Public and private keys, only for these checks. The server knows the first one.
NKEYS = {
    "user": ("UCFIRY65OQE7DFP5KLNS2PF2LVZMUZYJX4OZIEQ36N2IQANUB5XVZ45L", "SUAACAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAN7EY"),
    "stranger": ("UCATS5YOVB6ROX2WUNKGNQ2MP3GMXDMKSG2O4N5CLX3A6W4PZGZZJPJO", "SUAAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAT6EE"),
}

KEY_USER = '{ nkey: %s, permissions: { publish: { deny: "private" } } }' % NKEYS["user"][0]

# Clients with WebSocket have another default user. The cookies are only for them.
WEBSOCKET = """
websocket {
    %(websocket)s
    no_tls: true
    same_origin: true
    no_auth_user: guest
    user_cookie: user
    pass_cookie: pass
}
authorization {
    users: [
        { user: bob, password: b }
        { user: web, password: w, allowed_connection_types: [WEBSOCKET] }
        { user: tcp, password: t, allowed_connection_types: [STANDARD] }
        { user: guest, password: g, permissions: { publish: { deny: private } } }
    ]
}
"""

# The pages need no login.
SYSTEM = """
server_name: watched
http: '%(http)s'
jetstream { store_dir: '%(store)s-system' }
accounts {
    A { jetstream: enabled, users: [ { user: a, password: p, permissions: { publish: { deny: private } } } ] }
    B { users: [ { user: b, password: p } ] }
    $SYS { users: [ { user: admin, password: p } ] }
}
"""

# One server is started for each of these.
CONFIGS = {
    "OPEN": "",
    "USERS": USERS,
    "ACCOUNTS": ACCOUNTS,
    "SHARING": SHARING,
    "SHARED_STREAMS": SHARED_STREAMS,
    "USER": 'authorization { user: bob, password: "s3cret" }',
    "TOKEN": 'authorization { token: "t0ken" }',
    "NKEY": "accounts { A { users: [ %s, { user: bob, password: b } ] } }" % KEY_USER,
    "NKEY_DEFAULT": "no_auth_user: %s\nauthorization { users: [ %s ] }" % (NKEYS["user"][0], KEY_USER),
    "LIMITS": "max_payload: 1KB\nmax_subscriptions: 3\nmax_connections: 3",
    "JETSTREAM": "jetstream { store_dir: '%(store)s', max_mem: 100MB }",
    "LAME_DUCK": 'lame_duck_duration: "30s"\nlame_duck_grace_period: "1s"',
    # This one is killed, and must still know its streams.
    "RESTART": "jetstream { store_dir: '%(store)s-restart' }",
    "TLS": "tls { %(pair)s }",
    "TLS_VERIFY": "tls { %(pair)s, ca_file: '%(ca)s', verify: true }",
    "TLS_MAP": "tls { %(pair)s, ca_file: '%(ca)s', verify_and_map: true }\n"
    'authorization { users = [ { user: "CN=client", permissions: { publish: "a" } } ] }',
    "TLS_FIRST": "tls { %(pair)s, handshake_first: true }",
    "SYSTEM": SYSTEM,
    "WEBSOCKET": WEBSOCKET,
    "WEBSOCKET_TLS": "websocket { %(websocket)s, tls { %(pair)s } }",
    "TLS_OPTIONAL": "allow_non_tls: true\ntls { %(pair)s }",
}

CERTIFICATES = {
    "ca": ["basicConstraints=critical,CA:TRUE", "keyUsage=critical,keyCertSign,cRLSign"],
    "server": ["basicConstraints=critical,CA:FALSE", "extendedKeyUsage=serverAuth", "subjectAltName=IP:127.0.0.1"],
    "client": ["basicConstraints=critical,CA:FALSE", "extendedKeyUsage=clientAuth"],
}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def make_certificates(directory):
    """Returns the environment variables that tell clients where they are."""
    environment = {}
    for name, extensions in CERTIFICATES.items():
        file = os.path.join(directory, name)
        command = ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256"]
        command += ["-nodes", "-days", "2", "-subj", "/CN=" + name]
        command += ["-keyout", file + ".key", "-out", file + ".pem"]
        if name != "ca":
            command += ["-CA", os.path.join(directory, "ca.pem"), "-CAkey", os.path.join(directory, "ca.key")]
        for extension in extensions:
            command += ["-addext", extension]
        subprocess.run(command, check=True, stderr=subprocess.DEVNULL)
        environment[f"NATS_{name.upper()}_CERT"] = file + ".pem"
        environment[f"NATS_{name.upper()}_KEY"] = file + ".key"
    return environment


def write_nkeys(directory):
    """The same for private keys, and the public keys that belong to them."""
    environment = {}
    for name, (public, seed) in NKEYS.items():
        file = os.path.join(directory, name + ".nk")
        with open(file, "w") as f:
            f.write(seed)
        environment[f"NATS_KEY_OF_{name.upper()}"] = public
        environment[f"NATS_SEED_OF_{name.upper()}"] = file
    return environment


class Server:
    def __init__(self, program, directory, name, config, files):
        self.port = free_port()
        self.websocket_port = free_port() if "%(websocket)s" in config else None
        self.http_port = free_port() if "%(http)s" in config else None
        config %= {
            **files,
            "websocket": f"listen: '127.0.0.1:{self.websocket_port}'",
            "http": f"127.0.0.1:{self.http_port}",
        }
        self.command = [program, "-c", os.path.join(directory, name + ".conf")]
        self.log = os.path.join(directory, name + ".log")
        with open(self.command[2], "w") as f:
            f.write(f"listen: 127.0.0.1:{self.port}\n{config}\n")
        self.start()

    def start(self):
        with open(self.log, "a") as log:
            self.process = subprocess.Popen(self.command, stdout=log, stderr=log)
        deadline = time.time() + 10
        while time.time() < deadline and self.process.poll() is None:
            try:
                for port in filter(None, (self.port, self.websocket_port, self.http_port)):
                    socket.create_connection(("127.0.0.1", port), 1).close()
                return
            except OSError:
                time.sleep(0.02)
        with open(self.log) as log:
            sys.exit(f"{shlex.join(self.command)} does not start:\n{log.read()}")

    def stop(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()

    def restart(self):
        # nats-server writes some things a bit later.
        time.sleep(0.3)
        self.stop()
        time.sleep(0.3)
        self.start()


def run_client(command, program):
    """Returns the lines a client prints while it uses servers of a program."""
    with tempfile.TemporaryDirectory() as directory:
        servers = {}
        client = None
        try:
            environment = {**os.environ, **make_certificates(directory), **write_nkeys(directory)}
            files = {
                "pair": "cert_file: '{NATS_SERVER_CERT}', key_file: '{NATS_SERVER_KEY}'".format(**environment),
                "ca": environment["NATS_CA_CERT"],
                "store": os.path.join(directory, "store"),
            }
            for name, config in CONFIGS.items():
                servers[name] = Server(program, directory, name, config, files)
            for name, server in servers.items():
                environment["NATS_" + name] = f"127.0.0.1:{server.port}"
                if server.websocket_port:
                    environment["NATS_WS_" + name] = f"127.0.0.1:{server.websocket_port}"
                if server.http_port:
                    environment["NATS_HTTP_" + name] = f"127.0.0.1:{server.http_port}"
            client = subprocess.Popen(
                shlex.split(command), stdout=subprocess.PIPE, text=True, env=environment
            )
            timer = threading.Timer(TIMEOUT, client.kill)
            timer.start()
            lines = []
            for line in client.stdout:
                # Clients ask for these when they are prepared.
                if line == "@lame_duck\n":
                    servers["LAME_DUCK"].process.send_signal(signal.SIGUSR2)
                elif line == "@restart\n":
                    servers["RESTART"].restart()
                else:
                    lines.append(line)
            code = client.wait()
            timer.cancel()
            if code != 0:
                lines.append(f"the client ended with code {code}\n")
            for name, server in servers.items():
                # Only lame duck mode ends a server, and that successfully.
                if server.process.poll() not in (None, 0):
                    lines.append(f"server {name} ended with {server.process.poll()}\n")
            return lines
        finally:
            if client and client.poll() is None:
                client.kill()
            for server in servers.values():
                server.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats", required=True)
    parser.add_argument("--stanxx", required=True)
    parser.add_argument("clients", nargs="+", metavar="name=command")
    arguments = parser.parse_args()

    failed = False
    for client in arguments.clients:
        name, command = client.split("=", 1)
        expected = run_client(command, arguments.nats)
        # Otherwise two empty results, or two with the same failure, would count as a success.
        if not expected or expected[-1] != "done\n" or any(": failed:" in line for line in expected):
            print(f"{name}: BROKEN, does not even work with nats-server")
            print("".join(expected))
            failed = True
            continue
        actual = run_client(command, arguments.stanxx)
        if actual == expected:
            print(f"{name}: OK, {len(expected) - 1} checks")
        else:
            failed = True
            print(f"{name}: DIFFERENT")
            print("".join(difflib.unified_diff(expected, actual, "nats-server", "stanxx")))
        sys.stdout.flush()
    sys.exit(failed)


if __name__ == "__main__":
    main()
