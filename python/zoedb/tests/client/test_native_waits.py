"""Acceptance test of the calls of the native client that wait for a server.

`just test` runs it.

- `sync()` with `server_sync` and `next()` of a sequence that begin while no
  server runs wait for one, and return after its start.
- Without a server, they raise `ClientDisconnected` after `wait_timeout`. A
  closed client raises at once. `next()` raises `Unsupported` at once when
  the server does not serve `sequences`.
- When the client already has a new server after the failure of the call,
  `sync()`, `next()`, `text_query` and `text_info` run once more.
- `sync()` on a thread that gives a tid to the DB waits for nothing: that
  thread must end before the client takes a server.

The unit tests give the native client of the test to the storage. The other
tests run against `zoe serve`.
"""

import os
import threading
import time

import pytest
from support import TIMEOUT, native, wait_for
from ZEO.Exceptions import ClientDisconnected
from ZODB.POSException import Unsupported
from ZODB.utils import maxtid, p64

import zoe.zeo

OID = p64(7)

# The calls that wait, by the name of their method of the native client.
WAITS = {
    "sync": lambda s: s.sync(),
    "sequence_next": lambda s: s.sequence("a").next(),
}
# The calls that run once more on a new server.
AGAIN = WAITS | {
    "text_query": lambda s: s.text_query(OID, maxtid, {"i": "Title"}),
    "text_info": lambda s: s.text_info(OID, "Title", maxtid),
}


# The unit tests.


class Native:
    """A native client of the test. Each call of a method of `AGAIN` takes
    the next answer: an exception raises, another value returns."""

    def __init__(self, *answers, connected=True):
        self.answers = list(answers)
        self.connected = connected
        self.calls = []

    def is_connected(self):
        return self.connected

    def _answer(self, name, *args):
        self.calls.append((name, *args))
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def sync(self, wait):
        return self._answer("sync", wait)

    def sequence_next(self, name):
        return self._answer("sequence_next", name)

    def text_query(self, *args):
        return self._answer("text_query", *args)

    def text_info(self, *args):
        return self._answer("text_info", *args)


def storage(native, timeout=TIMEOUT):
    """Return a native storage with `server_sync` around `native`, without
    an open. Its longest wait for a server is `timeout`."""
    result = object.__new__(zoe.zeo._NativeClientStorage)
    result.__name__ = "test"
    result.server_sync = True
    result._native = native
    result._closed = False
    result._local = threading.local()
    result._operational = threading.Event()
    result._pid = os.getpid()
    result._server = zoe.zeo._NativeServer(result, timeout)
    return result


@pytest.mark.parametrize("name", WAITS)
def test_a_call_without_a_server_raises_after_the_wait(name):
    native = Native(ClientDisconnected("lost"), connected=False)
    s = storage(native, timeout=0.2)
    start = time.monotonic()
    with pytest.raises(ClientDisconnected, match="^the client has no server$"):
        WAITS[name](s)
    assert time.monotonic() - start >= 0.2
    assert len(native.calls) == 1


@pytest.mark.parametrize("name", AGAIN)
def test_a_call_of_a_closed_client_raises_its_error_at_once(name):
    error = ClientDisconnected("the client is closed")
    native = Native(error, connected=False)
    s = storage(native)
    s._closed = True
    start = time.monotonic()
    with pytest.raises(ClientDisconnected) as raised:
        AGAIN[name](s)
    assert raised.value is error
    assert time.monotonic() - start < 1
    assert len(native.calls) == 1


@pytest.mark.parametrize("name", AGAIN)
def test_a_call_that_lost_its_server_runs_once_more_on_the_new_one(name):
    # The client is connected again when the error comes back.
    native = Native(ClientDisconnected("lost"), 5)
    AGAIN[name](storage(native))
    first, second = native.calls
    assert first[0] == name
    assert second == first


@pytest.mark.parametrize("name", AGAIN)
def test_a_call_runs_at_most_twice(name):
    error = ClientDisconnected("lost again")
    native = Native(ClientDisconnected("lost"), error)
    with pytest.raises(ClientDisconnected) as raised:
        AGAIN[name](storage(native))
    assert raised.value is error
    assert len(native.calls) == 2


def test_a_server_without_sequences_raises_unsupported_at_once():
    error = Unsupported("the server does not serve the extension sequences")
    native = Native(error)
    with pytest.raises(Unsupported) as raised:
        storage(native).sequence("a").next()
    assert raised.value is error
    assert len(native.calls) == 1


def test_sync_on_the_thread_of_a_delivery_waits_for_nothing():
    error = ClientDisconnected("lost")
    native = Native(None, error, connected=False)
    s = storage(native)
    s._local.delivering = True
    s.sync()
    start = time.monotonic()
    with pytest.raises(ClientDisconnected) as raised:
        s.sync()
    assert raised.value is error
    assert time.monotonic() - start < 1
    # The native client does not wait for the last tid either.
    assert native.calls == [("sync", False)] * 2


# The tests against `zoe serve`.


@pytest.mark.parametrize("name", WAITS)
def test_a_call_waits_for_a_server_that_comes_back(server, name):
    storage = native(server, server_sync=True, disconnect_poll=0.1)
    try:
        before = storage.sequence("a").next()
        assert server.stop(TIMEOUT) == 0
        wait_for(lambda: not storage.is_connected())
        results = []
        thread = threading.Thread(target=lambda: results.append(WAITS[name](storage)))
        thread.start()
        # The call waits for a server. The server starts on the same
        # address in this thread, which it outlives.
        time.sleep(0.3)
        assert thread.is_alive()
        assert results == []
        server.start(TIMEOUT)
        thread.join(TIMEOUT)
        assert len(results) == 1
        # The sequence goes on after the last value.
        assert storage.sequence("a").next() > (results[0] or before)
    finally:
        storage.close()
