"""A pair of `zoe serve` processes on this machine, a leader and its
standby (ADR 0075), for the benchmark of a failover.

The ports of a server stay the same over its restarts, so its peer and the
clients find it again.

**A host that is gone** (`Node.vanish`) closes no connection and answers no
packet. The stop of the process with SIGSTOP is not enough: its kernel still
answers the TCP keepalive and acknowledges bytes. So each port of such a
server has a relay in front of it, and the relay drops each packet that
arrives, with a socket option that needs no rights. Only Linux has it.
"""

import contextlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

from benchcommon import servers

# The longest time that a step of a pair takes, in seconds.
TIMEOUT = 60.0
# The time between two looks at a server, in seconds.
POLL = 0.02
# The time between two tries of a promotion, in seconds.
AGAIN = 0.1
# The refusals after which the guide tells a person to run the command again.
RETRIED = ("leader_answers", "no_answer", "busy")
# The time for the packets on their way when a host goes, in seconds. A
# packet that nothing acknowledges makes the relay send it again, and the
# client then takes the relay for a host that lives.
ON_THEIR_WAY = 0.2
# A socket with this option drops each packet whose time to live is lower
# than its value. `socket` has no name for it.
IP_MINTTL = 21
# Tells if this platform can take a host away.
CAN_VANISH = sys.platform == "linux"

IN_SYNC = 'zoe_replication_in_sync{storage="1"} 1\n'
STOPPED = "1: stopped: "

Address = tuple[str, int]


def text(address: Address) -> str:
    return f"{address[0]}:{address[1]}"


def free_addresses(count: int) -> list[Address]:
    """Return `count` addresses of 127.0.0.1 where nothing listens."""
    with contextlib.ExitStack() as held:
        probes = [held.enter_context(socket.socket()) for _ in range(count)]
        for probe in probes:
            probe.bind(("127.0.0.1", 0))
        return [probe.getsockname() for probe in probes]


class Relay:
    """A TCP relay to `target` on an address of its own, which stays the
    same."""

    def __init__(self, target: Address):
        self.target = target
        self.address: Address = ("127.0.0.1", 0)
        self.open()

    def open(self) -> None:
        listener = socket.create_server(self.address)
        self.address = listener.getsockname()
        self._silent = False
        # The sockets of the host: the listener, and one for each connection.
        self._near = [listener]
        self._far: list[socket.socket] = []
        threading.Thread(target=self._accept, args=(listener,), daemon=True).start()

    def _accept(self, listener: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while True:
                near, _ = listener.accept()
                try:
                    far = socket.create_connection(self.target)
                except OSError:
                    near.close()
                    continue
                self._near.append(near)
                self._far.append(far)
                for ends in ((near, far), (far, near)):
                    threading.Thread(target=self._copy, args=ends, daemon=True).start()

    def _copy(self, source: socket.socket, sink: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while data := source.recv(1 << 16):
                sink.sendall(data)
        # A host that is gone does not tell the end of its process.
        if not self._silent:
            with contextlib.suppress(OSError):
                sink.shutdown(socket.SHUT_WR)

    def silence(self) -> None:
        """Drop each packet that arrives from now on: no answer goes out,
        and no reset. A new connection gets no answer."""
        self._silent = True
        self._set_ttl(255)

    def close(self) -> None:
        """Close each connection, as the return of the host does."""
        self._set_ttl(0)
        for each in self._near + self._far:
            # The shutdown ends the wait of the thread of the socket.
            with contextlib.suppress(OSError):
                each.shutdown(socket.SHUT_RDWR)
            each.close()

    def _set_ttl(self, least: int) -> None:
        for each in self._near:
            with contextlib.suppress(OSError):
                each.setsockopt(socket.IPPROTO_IP, IP_MINTTL, least)


class Refused(RuntimeError):
    """A promotion that did not succeed."""


class Node:
    """One server of a pair: its store, its ports and its process.

    `address` is where the clients connect, and `replication` where its peer
    does. With `relayed`, both are relays, and the server can vanish."""

    def __init__(self, directory: Path, name: str, relayed: bool):
        self.path = directory / name
        self.log = directory / f"{name}.serve.log"
        self._listen, self._replication, self.admin = free_addresses(3)
        self._relays: list[Relay] = []
        self.address, self.replication = self._listen, self._replication
        if relayed:
            self._relays = [Relay(self._listen), Relay(self._replication)]
            self.address, self.replication = (relay.address for relay in self._relays)
        self._process: subprocess.Popen | None = None

    def start(self, peer: "Node") -> None:
        """Start the server. It has the default options of a server with a
        peer."""
        command = [str(servers.zoe_binary()), "serve", "--path", str(self.path)]
        command += ["--listen", text(self._listen)]
        command += ["--admin-listen", text(self.admin)]
        command += ["--replication-listen", text(self._replication)]
        command += ["--peer", text(peer.replication)]
        with self.log.open("ab") as log:
            self._process = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=log,
                env=servers.scrubbed(),
            )

    def kill(self) -> None:
        """End the process with SIGKILL. The kernel closes its
        connections."""
        process, self._process = self._process, None
        if process is not None:
            process.kill()
            process.wait()

    def vanish(self) -> None:
        """Take the host of the server away. The process stops, and never
        goes on."""
        os.kill(self._process.pid, signal.SIGSTOP)
        time.sleep(ON_THEIR_WAY)
        for relay in self._relays:
            relay.silence()

    def come_back(self, peer: "Node") -> None:
        """Start the server again after `kill` or `vanish`."""
        self.kill()
        for relay in self._relays:
            relay.close()
            relay.open()
        self.start(peer)

    def close(self) -> None:
        self.kill()
        for relay in self._relays:
            relay.close()

    def get(self, path: str) -> str:
        """Return the text of `path` of the admin port, or the empty text
        when the port gives none."""
        try:
            url = f"http://{text(self.admin)}{path}"
            with urllib.request.urlopen(url, timeout=TIMEOUT) as reply:
                return reply.read().decode()
        except OSError:
            return ""

    def leads_in_sync(self) -> bool:
        """Tell if the server leads, and its standby is in sync."""
        return IN_SYNC in self.get("/metrics")

    def stopped(self) -> str | None:
        """Return why the server serves nobody until a person decides, or
        None when it does not say so."""
        for line in self.get("/healthz").splitlines():
            if line.startswith(STOPPED):
                return line.removeprefix(STOPPED)
        return None

    def promote(self, leader_is_stopped: bool) -> tuple[dict, list[str]]:
        """Run `zoe admin promote` against the server, and run it again as a
        person does after a refusal that asks for it. Return the reply, and
        the code of each refusal."""
        command = [str(servers.zoe_binary()), "admin", "promote"]
        command += ["--admin", text(self.admin)]
        if leader_is_stopped:
            command.append("--leader-is-stopped")
        refusals: list[str] = []
        deadline = time.monotonic() + TIMEOUT
        while True:
            try:
                done = subprocess.run(
                    command,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    env=servers.scrubbed(),
                    timeout=TIMEOUT,
                )
            except subprocess.TimeoutExpired:
                raise Refused(
                    f"the promotion gave no reply in {TIMEOUT:.0f} s"
                ) from None
            if done.returncode == 0:
                return json.loads(done.stdout), refusals
            code = refusal(done.stderr)
            refusals.append(code)
            if code not in RETRIED or time.monotonic() > deadline:
                raise Refused(
                    f"the promotion failed after {len(refusals)} tries: "
                    f"{done.stderr.strip()}"
                )
            time.sleep(AGAIN)


def refusal(message: str) -> str:
    """Return the code of a refusal of the admin port in `message`, or the
    empty text when it holds none."""
    found = re.search(r"refused the call with \d+ (\w+):", message)
    return found.group(1) if found else ""


class Pair:
    """A leader and its standby. `first` holds the store at the start, so
    it leads first."""

    def __init__(self, directory: Path, relayed: bool):
        self.leader = Node(directory, "first", relayed)
        self.standby = Node(directory, "second", relayed)
        self._moved = 0

    @property
    def addresses(self) -> list[Address]:
        """The addresses that each client of the pair knows."""
        return [self.leader.address, self.standby.address]

    def start(self) -> None:
        """Start both servers, and wait until the standby is in sync."""
        self.leader.start(self.standby)
        self.standby.start(self.leader)
        if why := self.settle():
            raise RuntimeError(f"the standby stopped at its start: {why}")

    def swap(self) -> None:
        """Take the standby as the leader, after its promotion."""
        self.leader, self.standby = self.standby, self.leader

    def settle(self) -> str | None:
        """Wait until the standby is in sync. Return None then, or the
        reason that the standby gives when it stopped."""
        deadline = time.monotonic() + TIMEOUT
        while not self.leader.leads_in_sync():
            if why := self.standby.stopped():
                return why
            if time.monotonic() > deadline:
                health = [node.get("/healthz") for node in (self.leader, self.standby)]
                raise RuntimeError(
                    f"no standby in sync after {TIMEOUT:.0f} s: the leader says "
                    f"{health[0]!r}, and the standby says {health[1]!r}"
                )
            time.sleep(POLL)
        return None

    def replace_standby(self) -> None:
        """Give a standby that stopped an empty store, as the guide tells a
        person who keeps the commits of the new leader."""
        self.standby.kill()
        self._moved += 1
        path = self.standby.path
        path.rename(path.with_name(f"{path.name}.stopped-{self._moved}"))
        self.standby.start(self.leader)
        if why := self.settle():
            raise RuntimeError(f"the standby stopped with an empty store: {why}")

    def close(self) -> None:
        self.leader.close()
        self.standby.close()
