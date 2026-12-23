"""Acceptance test of a client of a pair of servers (ADR 0075, section 6).

`just test` runs it. Two `zoe serve` processes name each other with `--peer`.
A client knows the addresses of both and commits in a loop. The test runs
with the native client and with the stock client of ZEO.

- A switchover moves the lead to the standby.
- A kill then stops the new leader. A person promotes the other server with
  `zoe admin promote --leader-is-stopped`.

After each change, the client commits again without a new open. At the end,
the last leader holds each commit that the client got a reply for.
"""

import contextlib
import json
import os
import subprocess
import threading
import urllib.error
import urllib.request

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
from ZODB.POSException import POSError
from ZODB.utils import p64

import zoe
from zoe.testing import ZoeServer, _spawn

# The counter of the client.
OID = p64(1)

# The commits after which the client goes on.
SOME = 10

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
        self.replication = free_address()
        self.admin = text(free_address())
        self._process = None

    def start(self, peer):
        command = [
            ZoeServer.binary(), "serve",
            "--path", str(self.path),
            "--listen", text(self.address),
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
        except (urllib.error.URLError, ConnectionError):
            # The admin port is not open yet.
            return False

    def promote(self, *args):
        """Run `zoe admin promote`. Return the new term."""
        done = subprocess.run(
            [ZoeServer.binary(), "admin", "promote", "--admin", self.admin, *args],
            env=environment(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=TIMEOUT,
        )
        assert done.returncode == 0, done.stderr
        return json.loads(done.stdout)["term"]


class Writer(threading.Thread):
    """An application that adds 1 to the counter `OID`, again and again.

    After an error, it takes the next step as an application does: it loads
    the counter again. `acknowledged` holds the tid and the data of each
    commit that got a reply.
    """

    def __init__(self, storage):
        super().__init__(daemon=True)
        self.storage = storage
        self.acknowledged = []
        self.stopping = threading.Event()

    def run(self):
        while not self.stopping.is_set():
            try:
                data, serial = self.storage.load(OID)
                data = str(int(data) + 1).encode()
                tid = commit(self.storage, [(OID, serial, data)])
            except POSError:
                self.stopping.wait(0.05)
            else:
                self.acknowledged.append((tid, data))

    def goes_on(self):
        """Wait until the server acknowledged more commits."""
        enough = len(self.acknowledged) + SOME
        wait_for(lambda: len(self.acknowledged) >= enough, "a commit of the client")

    def stop(self):
        self.stopping.set()
        self.join(TIMEOUT)
        assert not self.is_alive(), "the client hangs"


@pytest.fixture
def pair(tmp_path):
    """Two servers in sync. The first one leads."""
    first, second = Node(tmp_path / "first"), Node(tmp_path / "second")
    with contextlib.closing(zoe.Storage(str(first.path))) as storage:
        commit(storage, [(OID, ZERO, b"0")])
    try:
        first.start(second)
        second.start(first)
        wait_for(first.leads_in_sync, "the copy")
        yield first, second
    finally:
        first.kill()
        second.kill()


@pytest.mark.parametrize("open_client", [client, native], ids=["zeo", "native"])
def test_a_client_goes_on_after_a_switchover_and_after_a_kill(pair, open_client):
    first, second = pair
    addresses = [first.address, second.address]
    with contextlib.closing(open_client(addresses, wait_timeout=5)) as storage:
        writer = Writer(storage)
        writer.start()
        try:
            writer.goes_on()
            assert second.promote() == 2
            writer.goes_on()
            wait_for(second.leads_in_sync, "the return of the first server")
            writer.goes_on()

            second.kill()
            assert first.promote("--leader-is-stopped") == 3
            writer.goes_on()
        finally:
            writer.stop()

    with contextlib.closing(client(first)) as reader:
        for tid, data in writer.acknowledged:
            assert reader.loadSerial(OID, tid) == data
