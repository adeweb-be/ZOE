"""Acceptance test of the native client when the host of its server dies.

A host that loses its power closes no connection. The native client then
ends its connection within 5 seconds, idle or with a call that waits:

- The call that waits raises `ClientDisconnected`, and so does the next step
  of an open transaction.
- The client connects to its other address, and verifies its cache there. The
  address of the dead host never answers, and does not delay that.
- The server of the same store sees the dead client too, and releases the
  locks of its transaction.

A relay stands for the dead host. The test stops the packets that arrive at
its sockets, with an option that needs no rights. Only Linux has this option.
"""

import contextlib
import socket
import sys
import threading
import time

import pytest
from support import ZERO, commit, native, serving, wait_for
from ZEO.Exceptions import ClientDisconnected
from ZODB.Connection import TransactionMetaData

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux only: IP_MINTTL stops the packets"
)

# The longest wait for the end of a dead connection. The bound is 5 seconds.
# The rest is for a slow machine.
LIMIT = 8

# A socket with this option drops each packet whose time to live is lower
# than its value. `socket` has no name for it.
IP_MINTTL = 21


class Relay:
    """A TCP relay to the server at `target`, on an address of its own."""

    def __init__(self, target):
        self.target = target
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.address = self.listener.getsockname()
        self.sockets = [self.listener]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        with contextlib.suppress(OSError):
            while True:
                near, _ = self.listener.accept()
                far = socket.create_connection(self.target)
                self.sockets += [near, far]
                for ends in ((near, far), (far, near)):
                    threading.Thread(target=self._copy, args=ends, daemon=True).start()

    def _copy(self, source, sink):
        with contextlib.suppress(OSError):
            while data := source.recv(1 << 16):
                sink.sendall(data)
            sink.shutdown(socket.SHUT_WR)

    def stop_packets(self):
        """Stop the packets that arrive, as the loss of the host does: no
        answer goes out, and no reset. A new connection gets no answer."""
        # The packets on their way pass.
        time.sleep(0.2)
        for each in self.sockets:
            each.setsockopt(socket.IPPROTO_IP, IP_MINTTL, 255)

    def close(self):
        for each in self.sockets:
            # The shutdown ends the wait of the thread of the socket.
            with contextlib.suppress(OSError):
                each.shutdown(socket.SHUT_RDWR)
            each.close()


@pytest.fixture
def server(tmp_path):
    with serving(tmp_path / "store") as address:
        yield address


@pytest.fixture
def relay(server):
    relay = Relay(server)
    yield relay
    relay.close()


@pytest.fixture
def storage(server, relay):
    """A client on the relay, with the server as its other address."""
    storage = native(relay.address)
    storage.new_addr([relay.address, server])
    yield storage
    storage.close()


def test_a_call_raises_and_the_client_takes_its_other_address(server, relay, storage):
    oid = storage.new_oid()
    base = commit(storage, [(oid, ZERO, b"base")])
    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    storage.store(oid, base, b"lost", "", txn)
    storage.tpc_vote(txn)

    relay.stop_packets()
    died = time.monotonic()
    with pytest.raises(ClientDisconnected):
        storage.history(oid)
    with pytest.raises(ClientDisconnected):
        storage.tpc_finish(txn)
    storage.tpc_abort(txn)

    # The first commit after the loss can still find no server. The server
    # released the lock, so a commit of the same object passes.
    tids = []

    def commits():
        with contextlib.suppress(ClientDisconnected):
            tids.append(commit(storage, [(oid, base, b"after")]))
        return tids

    wait_for(commits, timeout=LIMIT)
    assert time.monotonic() - died < LIMIT
    assert storage.load(oid) == (b"after", tids[0])


def test_an_idle_client_takes_its_other_address(server, relay, storage):
    oid = storage.new_oid()
    base = commit(storage, [(oid, ZERO, b"base")])

    relay.stop_packets()
    died = time.monotonic()
    other = native(server)
    try:
        tid = commit(other, [(oid, base, b"other")])
    finally:
        other.close()
    wait_for(lambda: storage.lastTransaction() == tid)
    assert time.monotonic() - died < LIMIT
    assert storage.load(oid) == (b"other", tid)
