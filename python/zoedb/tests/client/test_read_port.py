"""Acceptance test of the reads through a failover (ADR 0075, section 7;
requirement F27).

`just test` runs it. Two `zoe serve` processes name each other with `--peer`,
and each has the port of `--read-listen`. A client opens with
`read_only_fallback` and the four addresses. The test runs with the native
client and with the stock client of ZEO.

- A kill stops the leader. The client then reads from the standby, and a
  commit raises `ReadOnlyError`.
- A person promotes the standby. The client moves to it by itself, and
  commits again. A client that only reads goes on without a new connection.
- No client goes back in time.
"""

import contextlib
import json
import os
import subprocess
import threading

import pytest
from support import (
    TIMEOUT,
    ZERO,
    client,
    commit,
    free_address,
    metrics,
    native,
    wait_for,
)
from ZODB.POSException import POSError, ReadOnlyError
from ZODB.utils import p64, u64

import zoe
from zoe.testing import ZoeServer, _spawn

# The counter that the commits change, and the objects that no client loads
# before the failover.
OID = p64(1)
FRESH = [p64(n) for n in range(2, 6)]

IN_SYNC = 'zoe_replication_in_sync{storage="1"} 1\n'


def text(address):
    return f"{address[0]}:{address[1]}"


def environment():
    """Return the environment of a `zoe` process, without a setting."""
    return {k: v for k, v in os.environ.items() if not k.startswith("ZOE_")}


class Node:
    """One server of a pair. Its ports stay the same."""

    def __init__(self, path):
        self.path = path
        self.address = free_address()
        self.read = free_address()
        self.replication = free_address()
        self.admin = text(free_address())
        self._process = None

    def start(self, peer):
        command = [
            ZoeServer.binary(), "serve",
            "--path", str(self.path),
            "--listen", text(self.address),
            "--read-listen", text(self.read),
            "--admin-listen", self.admin,
            "--replication-listen", text(self.replication),
            "--peer", text(peer.replication),
            "--replication-timeout", "10m",
            "--shutdown-timeout", "5",
        ]  # fmt: skip
        self._process = _spawn(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            env=environment(),
        )

    def kill(self):
        process, self._process = self._process, None
        if process is not None:
            process.kill()
            process.wait()

    def leads_in_sync(self):
        """Tell if the server leads, and its standby is in sync."""
        try:
            return IN_SYNC in metrics(self)
        except OSError:
            # The admin port is not open yet.
            return False

    def promote(self):
        """Run `zoe admin promote` after the stop of the peer."""
        done = subprocess.run(
            [ZoeServer.binary(), "admin", "promote", "--admin", self.admin,
             "--leader-is-stopped"],
            env=environment(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=TIMEOUT,
        )  # fmt: skip
        assert done.returncode == 0, done.stderr
        return json.loads(done.stdout)["term"]


class Reader(threading.Thread):
    """An application that reads the counter again and again.

    It takes a new snapshot for each read, as a `Connection` does. `seen`
    holds each value, and `back` the first two that came in the wrong order.
    """

    def __init__(self, storage):
        super().__init__(daemon=True)
        self.storage = storage
        self.seen = [0]
        self.last = 0
        self.back = None
        self.stopping = threading.Event()

    def run(self):
        while not self.stopping.is_set():
            try:
                last = u64(self.storage.lastTransaction())
                data, serial, end = self.storage.loadBefore(OID, p64(last + 1))
            except POSError:
                self.stopping.wait(0.02)
                continue
            value = int(data)
            if value < self.seen[-1] or last < self.last:
                self.back = (self.seen[-1], self.last), (value, last)
                return
            self.last = last
            if value > self.seen[-1]:
                self.seen.append(value)

    def sees(self, value):
        wait_for(lambda: self.back or self.seen[-1] >= value, f"the value {value}")
        assert self.back is None

    def stop(self):
        self.stopping.set()
        self.join(TIMEOUT)
        assert not self.is_alive(), "the client hangs"
        assert self.back is None


def step(storage, value):
    """Set the counter to `value`. Return the tid."""
    _, serial, _ = storage.loadBefore(OID, p64(u64(storage.lastTransaction()) + 1))
    return commit(storage, [(OID, serial, str(value).encode())])


def goes_through(storage, value):
    """Commit until the server takes the counter `value`. Return the tid."""
    tids = []

    def committed():
        try:
            tids.append(step(storage, value))
        except POSError:
            return False
        return True

    wait_for(committed, "a commit of the client")
    return tids[0]


@pytest.fixture
def pair(tmp_path):
    """Two servers in sync. The first one leads."""
    first, second = Node(tmp_path / "first"), Node(tmp_path / "second")
    with contextlib.closing(zoe.Storage(str(first.path))) as storage:
        commit(storage, [(oid, ZERO, b"0") for oid in [OID, *FRESH]])
    try:
        first.start(second)
        second.start(first)
        wait_for(first.leads_in_sync, "the copy")
        yield first, second
    finally:
        first.kill()
        second.kill()


@pytest.mark.parametrize("open_client", [client, native], ids=["zeo", "native"])
def test_reads_go_on_through_a_failover(pair, open_client):
    first, second = pair
    addresses = [first.address, second.address, first.read, second.read]
    with (
        contextlib.closing(
            open_client(addresses, read_only_fallback=True, wait_timeout=5)
        ) as storage,
        contextlib.closing(
            open_client(second.read, read_only=True, wait_timeout=TIMEOUT)
        ) as stays,
    ):
        # A client can start on a read port, and moves to the leader.
        wait_for(lambda: not storage.isReadOnly(), "the writable server")
        readers = [Reader(storage), Reader(stays)]
        for reader in readers:
            reader.start()
        try:
            for value in range(1, 6):
                tid = goes_through(storage, value)
            for reader in readers:
                reader.sees(5)
            assert stays.lastTransaction() >= tid

            first.kill()
            wait_for(
                lambda: storage.is_connected() and storage.isReadOnly(),
                "the read port of the standby",
            )
            # The server answers, and not the cache.
            for oid in FRESH:
                assert storage.loadBefore(oid, p64(u64(tid) + 1))[0] == b"0"
            assert storage.history(OID)[0]["tid"] == tid
            with pytest.raises(ReadOnlyError):
                step(storage, 6)

            assert second.promote() == 2
            wait_for(
                lambda: storage.is_connected() and not storage.isReadOnly(),
                "the new leader",
            )
            last = goes_through(storage, 6)
            assert last > tid
            for reader in readers:
                reader.sees(6)
        finally:
            for reader in readers:
                reader.stop()


@pytest.mark.parametrize("open_client", [client, native], ids=["zeo", "native"])
def test_a_client_of_the_read_port_does_not_write(pair, open_client):
    first, second = pair
    for node in (first, second):
        with contextlib.closing(
            open_client(node.read, read_only_fallback=True, wait_timeout=TIMEOUT)
        ) as storage:
            assert storage.isReadOnly()
            assert storage.loadBefore(OID, p64(u64(storage.lastTransaction()) + 1))
            with pytest.raises(ReadOnlyError):
                step(storage, 1)
