"""The process kill loop against `zoe serve` (harness C2 and C4, N1).

Each round starts the server on the same store, runs several writers that
commit objects and blobs through unmodified `ZEO.ClientStorage` clients,
and kills the server with SIGKILL at a random point: inside `tpc_finish`
too, since the writers spend most of their time there. Then it restarts
the server, stops it with SIGTERM, runs `zoe verify` on the store, and
checks that every commit that a writer saw acknowledged loads with its
data, and that every acknowledged blob has its bytes. A blob file without
its record, or a record without its file, fails `zoe verify`.

A consumer of the feed reads `GET /feed` on the admin port through all the
rounds. When its stream ends, as at a kill, it connects again with the tid
of the last message that it got. At the end, its tids equal the tids of
the transaction rows of the store: none missing, none twice, in order
(gate item G2).

`just crash` runs this module with `ZOE_KILL_LOOP_RUNS` rounds, 10,000 in
the nightly job, and the seed `ZOE_KILL_LOOP_SEED`. `just test` does not
collect it. The phase 2 gate asks for 0 losses.
"""

import json
import os
import pickle
import random
import socket
import subprocess
import sysconfig
import threading
import time
from pathlib import Path

import support
from support import TIMEOUT, ZERO, record

from zoe.testing import ZoeServer

RUNS = int(os.environ.get("ZOE_KILL_LOOP_RUNS", "20"))
SEED = int(os.environ.get("ZOE_KILL_LOOP_SEED", "1"))
WRITERS = 4


BLOB_RECORD = pickle.dumps((("ZODB.blob", "Blob"), None), 3) + pickle.dumps(None, 3)


def client(server, cache, **kw):
    """Open a stock client with a blob cache in `cache`."""
    return support.client(server, blob_dir=str(cache), **kw)


def writer(server, cache, rng_seed, done, out):
    """Commit until done is set or the server dies. Append each
    acknowledged commit to out as (oid, tid, data, blob bytes or None)."""
    from ZEO.Exceptions import ClientDisconnected
    from ZODB.Connection import TransactionMetaData

    rng = random.Random(rng_seed)
    storage = client(server, cache, wait_timeout=1)
    try:
        n = 0
        while not done.is_set():
            n += 1
            oid = storage.new_oid()
            txn = TransactionMetaData()
            storage.tpc_begin(txn)
            if n % 3 == 0:
                blob = rng.randbytes(rng.randrange(1, 300_000))
                path = Path(cache) / f"upload-{rng_seed}-{n}"
                path.write_bytes(blob)
                storage.storeBlob(oid, ZERO, BLOB_RECORD, str(path), "", txn)
                data = BLOB_RECORD
            else:
                blob = None
                data = record(f"{rng_seed}-{n}")
                storage.store(oid, ZERO, data, "", txn)
            storage.tpc_vote(txn)
            tid = storage.tpc_finish(txn)
            out.append((oid, tid, data, blob))
    except (ClientDisconnected, OSError):
        pass
    except Exception as error:
        if not done.is_set():
            out.append(error)
    finally:
        try:
            storage.close()
        except Exception:
            pass


class FeedConsumer:
    """A consumer of the feed of the storage `1` of `server`, on a thread.

    It reads `GET /feed` on the admin port, from tid 0, and keeps the tid of
    each message in `tids`. When its stream ends, it connects again with
    the tid of the last message that it got, on the admin address of the
    current start of the server. A refusal other than 503, or a message
    that does not come after the one before, goes to `errors`.
    """

    def __init__(self, server):
        self.server = server
        self.tids = []
        self.streams = 0
        self.errors = []
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stopping.set()
        self._thread.join(TIMEOUT)

    def _run(self):
        while not self._stopping.is_set():
            admin = self.server.admin
            if admin is not None:
                try:
                    self._stream(admin)
                except OSError:
                    pass
                except Exception as error:
                    self.errors.append(error)
                    return
            self._stopping.wait(0.05)

    def _stream(self, admin):
        host, port = admin.rsplit(":", 1)
        after = self.tids[-1] if self.tids else 0
        request = (
            f"GET /feed?storage=1&from=0x{after:016x} HTTP/1.1\r\nHost: zoe\r\n\r\n"
        )
        with socket.create_connection((host, int(port)), timeout=TIMEOUT) as sock:
            sock.sendall(request.encode())
            # A short timeout lets the thread see its stop.
            sock.settimeout(0.2)
            pending = b""
            started = False
            while not self._stopping.is_set():
                try:
                    chunk = sock.recv(1 << 16)
                except TimeoutError:
                    continue
                if not chunk:
                    return
                pending += chunk
                if not started:
                    end = pending.find(b"\r\n\r\n")
                    if end < 0:
                        continue
                    status = int(pending.split(b" ", 2)[1])
                    if status == 503:
                        return
                    if status != 200:
                        raise AssertionError(f"the feed refused: {pending!r}")
                    started = True
                    self.streams += 1
                    pending = pending[end + 4 :]
                *lines, pending = pending.split(b"\n")
                for line in lines:
                    if not line:
                        continue
                    tid = int(json.loads(line)["tid"], 16)
                    if self.tids and tid <= self.tids[-1]:
                        raise AssertionError(
                            f"the feed gave 0x{tid:016x} after 0x{self.tids[-1]:016x}"
                        )
                    self.tids.append(tid)


def verify(path):
    script = Path(sysconfig.get_path("scripts")) / "zoe"
    return subprocess.run(
        [str(script), "verify", "--path", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )


def test_no_acknowledged_commit_is_lost_through_kills(tmp_path):
    rng = random.Random(SEED)
    path = tmp_path / "store"
    acknowledged = []
    with ZoeServer(str(path), args=["--admin-listen", "127.0.0.1:0"]) as server:
        consumer = FeedConsumer(server).start()
        for run in range(RUNS):
            done = threading.Event()
            outs = [[] for _ in range(WRITERS)]
            threads = [
                threading.Thread(
                    target=writer,
                    args=(server, tmp_path / f"cache-{w}", f"{run}-{w}", done, outs[w]),
                    daemon=True,
                )
                for w in range(WRITERS)
            ]
            for thread in threads:
                thread.start()
            time.sleep(rng.uniform(0.05, 0.5))
            server.kill()
            done.set()
            for thread in threads:
                thread.join(TIMEOUT)
            for out in outs:
                errors = [item for item in out if isinstance(item, Exception)]
                assert not errors, errors
                acknowledged.extend(out)

            # Restart, stop cleanly, and verify the store offline.
            server.start()
            assert server.stop() == 0
            result = verify(path)
            assert result.returncode == 0, (
                f"round {run}:\n{result.stdout}{result.stderr}"
            )
            server.start()

            storage = client(server, tmp_path / "cache-check")
            try:
                lost = []
                for oid, tid, data, blob in acknowledged:
                    if storage.load(oid) != (data, tid):
                        lost.append(oid)
                    elif blob is not None:
                        with open(storage.loadBlob(oid, tid), "rb") as f:
                            if f.read() != blob:
                                lost.append(oid)
            finally:
                storage.close()
            assert lost == [], f"round {run} lost {len(lost)} acknowledged commits"
            assert not consumer.errors, f"round {run}: {consumer.errors}"

        # The consumer catches up with the last tid of the store, then its
        # tids are the tids of the transaction rows.
        storage = client(server, tmp_path / "cache-feed")
        try:
            last = int.from_bytes(storage.lastTransaction(), "big")
            deadline = time.monotonic() + TIMEOUT
            while (consumer.tids[-1:] or [0])[0] != last:
                assert not consumer.errors, consumer.errors
                assert time.monotonic() < deadline, "the consumer does not catch up"
                time.sleep(0.05)
            consumer.stop()
            rows = [
                int.from_bytes(transaction.tid, "big")
                for transaction in storage.iterator()
            ]
        finally:
            consumer.stop()
            storage.close()
        assert not consumer.errors, consumer.errors
        assert consumer.streams > 1, "the consumer did not connect again"
        assert consumer.tids == rows, (
            f"{len(consumer.tids)} tids from the feed, {len(rows)} rows in the store"
        )
    assert acknowledged, "no commit was acknowledged"
