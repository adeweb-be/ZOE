"""Acceptance test of the follower of the vectors in the process (ADR 0071,
sections 6, 7 and 11).

A `zoe.Storage` with the stub provider holds a catalog key in
`zoe.catalog`, the policy of the catalog in `zoe.vectors` and texts in
`SearchableText`. The follower starts with the catalog mirrors, never at
import, and `_catalog_counts()["vectors"]` gives its counts:

- a commit gets its vectors: the count of puts grows and the consumer of
  the follower reaches the tid; an edit of the head of a text embeds the
  changed passages only, and copies the others;
- an unindex puts nothing;
- a restart steps from the position of the consumer, and puts the texts
  that the commits wrote while no follower ran;
- a change of the policy runs a pass with a new consumer;
- `zoe_vectors_lag_tids` and `zoe_vectors_lag_seconds` rise while the
  provider holds its answer, and come back to 0;
- a pack during the follow: a delta that the pack removed before its put
  counts as a miss, the live text gets its put, and no vector of a
  removed delta stays;
- an invalid policy logs one WARN line under `zoe.vectors`;
- an encrypted store and a read-only storage start no follower;
- the thread of the follower starts with a registered catalog, and stops
  at the close;
- `zoe.Storage` refuses the backend `qdrant` at its open, and the message
  names `zoe serve`;
- the console script runs `zoe catalog rebuild-vectors` with the backend
  `builtin`, and refuses the backend `qdrant` with 1: it has no client of
  Qdrant.

A provider whose answer the test holds is an endpoint on the loopback: a
small server of the embeddings API in a thread of the test.
"""

import contextlib
import hashlib
import http.server
import json
import logging
import os
import struct
import subprocess
import sys
import threading
import time

import pytest
from support import TIMEOUT, _begin, commit_kv

import zoe

OID = (0x10).to_bytes(8, "big")
INDEX = "SearchableText"
MODEL = "stub-8"
STUB = {"embed_provider": "stub", "embed_dimension": 8}
GATE = "gate-8"


def policy(model=MODEL, **keys):
    """The JSON text of a policy of `model`, the model of the stub by
    default."""
    return json.dumps({"models": [model], **keys}).encode()


def text(rid, version=0):
    """The text of `rid` in its version `version`: three sentences."""
    return (
        f"Item {rid} in version {version} holds a first line of words. It "
        "holds a second line of words too. The third line ends the text of "
        f"item {rid}."
    )


def after(tid):
    """The exclusive tid of the snapshot that holds `tid`."""
    return (int.from_bytes(tid, "big") + 1).to_bytes(8, "big")


def setup(storage, value):
    """Register the catalog and give it the policy `value`."""
    return commit_kv(
        storage,
        ("durable", "zoe.catalog", OID, b"", None),
        ("durable", "zoe.vectors", OID, value, None),
    )


def commit_texts(storage, texts=(), unindex=()):
    """Commit the texts `texts`, pairs of a rid and a text, and the unindex
    of each rid of `unindex`. Return the tid."""
    before = after(storage.lastTransaction())
    txn = _begin(storage, "", "", None, None)
    for rid, value in texts:
        storage.text_set(OID, INDEX, rid, "en", value, before, txn)
    for rid in unindex:
        storage.text_unindex(OID, INDEX, rid, before, txn)
    storage.tpc_vote(txn)
    return storage.tpc_finish(txn)


def counts(storage):
    return storage._catalog_counts()["vectors"]


def lane(storage, model=MODEL):
    """The counts of `model` for the catalog, or None."""
    catalog = counts(storage)["catalogs"].get(OID)
    return None if catalog is None else catalog["models"].get(model)


def followed(storage, tid, other=None, model=MODEL):
    """Wait until the consumer of the follower for `model`, other than
    `other`, is at `tid` with nothing behind it. Return the counts of the
    model."""
    deadline = time.monotonic() + TIMEOUT
    while True:
        found = lane(storage, model)
        if (
            found is not None
            and found["position"] is not None
            and found["position"] >= tid
            and found["zoe_vectors_lag_tids"] == 0
            and found["consumer"] != other
        ):
            return found
        assert time.monotonic() < deadline, counts(storage)
        time.sleep(0.02)


class Gate:
    """An endpoint of the embeddings API on the loopback, whose answers
    wait while the gate is closed, at most twice the timeout of the tests.
    A vector comes from the hash of its text."""

    def __init__(self):
        self.changed = threading.Condition()
        self.closed = False
        self.waiting = 0
        gate = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                length = int(self.headers["content-length"])
                request = json.loads(self.rfile.read(length))
                with gate.changed:
                    gate.waiting += 1
                    gate.changed.notify_all()
                    gate.changed.wait_for(lambda: not gate.closed, timeout=2 * TIMEOUT)
                    gate.waiting -= 1
                data = [
                    {"index": i, "embedding": vector(text)}
                    for i, text in enumerate(request["input"])
                ]
                body = json.dumps({"data": data}).encode()
                self.send_response(200)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def options(self):
        """The `embed_*` arguments of a provider on this endpoint."""
        host, port = self.server.server_address
        return {
            "embed_provider": "endpoint",
            "embed_model": GATE,
            "embed_endpoint": f"http://{host}:{port}/v1/embeddings",
            "embed_timeout": 120,
        }

    def set(self, closed):
        """Close or open the gate."""
        with self.changed:
            self.closed = closed
            self.changed.notify_all()

    def holds(self):
        """Wait until a request waits at the closed gate."""
        with self.changed:
            came = self.changed.wait_for(lambda: self.waiting > 0, timeout=TIMEOUT)
        assert came, "no request reached the gate"

    def close(self):
        self.set(False)
        self.server.shutdown()
        self.server.server_close()


def vector(text):
    """A vector of 8 components from the hash of `text`."""
    digest = hashlib.sha256(text.encode()).digest()
    return [1.0 + b / 255 for b in struct.unpack("8B", digest[:8])]


@contextlib.contextmanager
def gated(path, **options):
    """A storage in `path` whose provider is a `Gate`, with the other
    arguments `options`, and the gate."""
    gate = Gate()
    try:
        storage = zoe.Storage(path, **gate.options(), **options)
        try:
            yield storage, gate
        finally:
            # An open gate lets a call in flight end before the close.
            gate.set(False)
            storage.close()
    finally:
        gate.close()


def test_a_commit_gets_vectors_and_an_edit_copies_the_passages_that_stay(
    tmp_path,
):
    storage = zoe.Storage(str(tmp_path / "store"), **STUB)
    try:
        setup(storage, policy(size=60, overlap=10))
        tid = commit_texts(storage, [(rid, text(rid)) for rid in (1, 2, 3)])
        found = followed(storage, tid)
        assert found["state"] == "following"
        assert found["put"] == 3
        assert found["consumer"].startswith(f"zoe.vectors/{OID.hex()}/{MODEL}/")
        assert found["zoe_vectors_lag_seconds"] == 0
        # Each text is cut in 3 passages.
        assert found["embedded"] == 9
        assert counts(storage)["zoe_vectors_puts_total"][MODEL]["put"] == 3

        # An edit of the head changes the first passage only.
        tid = commit_texts(storage, [(2, text(2, version=1))])
        found = followed(storage, tid)
        assert found["put"] == 4
        assert found["embedded"] == 10
        assert found["copied"] == 2

        # An unindex puts nothing.
        tid = commit_texts(storage, unindex=[3])
        found = followed(storage, tid)
        assert found["put"] == 4
        assert found["miss"] == 0
        assert found["refused"] == 0
    finally:
        storage.close()


def test_a_restart_steps_from_the_position_of_the_consumer(tmp_path):
    path = str(tmp_path / "store")
    storage = zoe.Storage(path, **STUB)
    try:
        setup(storage, policy())
        tid = commit_texts(storage, [(1, text(1))])
        name = followed(storage, tid)["consumer"]
    finally:
        storage.close()

    # A storage with no provider runs no follower.
    storage = zoe.Storage(path)
    try:
        assert counts(storage)["off"] == "no embedding provider"
        commit_texts(storage, [(2, text(2)), (3, text(3))])
        tid = commit_texts(storage, [(4, text(4))])
    finally:
        storage.close()

    storage = zoe.Storage(path, **STUB)
    try:
        found = followed(storage, tid)
        assert found["consumer"] == name
        assert found["put"] == 3
        assert found["copied"] == 0
    finally:
        storage.close()


def test_a_change_of_the_policy_runs_a_pass_with_a_new_consumer(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"), **STUB)
    try:
        setup(storage, policy(size=60, overlap=10))
        tid = commit_texts(storage, [(rid, text(rid)) for rid in (1, 2)])
        old = followed(storage, tid)["consumer"]
        tid = commit_kv(storage, ("durable", "zoe.vectors", OID, policy(size=40), None))
        found = followed(storage, tid, other=old)
        assert found["consumer"] != old
        assert found["state"] == "following"
        # The pass put each live text again, with the new cut.
        assert found["put"] == 4
    finally:
        storage.close()


def test_the_lag_rises_under_the_commits_and_returns_to_0(tmp_path):
    with gated(str(tmp_path / "store")) as (storage, gate):
        tid = setup(storage, policy(GATE, size=60, overlap=10))
        found = followed(storage, tid, model=GATE)
        assert found["zoe_vectors_lag_tids"] == 0
        assert found["zoe_vectors_lag_seconds"] == 0

        # The provider holds its answer: the follower stays in its step.
        gate.set(True)
        commit_texts(storage, [(1, text(1))])
        gate.holds()
        for rid in (2, 3, 4):
            last = commit_texts(storage, [(rid, text(rid))])
        deadline = time.monotonic() + TIMEOUT
        while lane(storage, GATE)["zoe_vectors_lag_tids"] != 4:
            assert time.monotonic() < deadline, counts(storage)
            time.sleep(0.02)
        time.sleep(0.05)
        assert lane(storage, GATE)["zoe_vectors_lag_seconds"] > 0

        gate.set(False)
        found = followed(storage, last, model=GATE)
        assert found["zoe_vectors_lag_tids"] == 0
        assert found["zoe_vectors_lag_seconds"] == 0
        assert found["put"] == 4


def test_a_pack_during_the_follow_removes_no_delta_that_the_follower_did_not_pass(
    tmp_path,
):
    # No object refers to the catalog of the test: a pack with garbage
    # collection would remove its deltas. So the pack collects no garbage,
    # and removes only the deltas that later deltas replace.
    path = str(tmp_path / "store")
    with gated(path, pack_gc=False) as (storage, gate):
        setup(storage, policy(GATE, size=60, overlap=10))
        tid = commit_texts(storage, [(rid, text(rid)) for rid in (1, 2)])
        assert followed(storage, tid, model=GATE)["put"] == 2

        # The follower holds the text of the first edit in its step. A
        # second edit replaces it, and a pack removes its delta.
        gate.set(True)
        commit_texts(storage, [(1, text(1, version=1))])
        gate.holds()
        last = commit_texts(storage, [(1, text(1, version=2))])
        storage.pack(time.time() + 3600, None)
        gate.set(False)

        found = followed(storage, last, model=GATE)
        # The index holder can cap the pack at the tid of its index, and
        # then the pack keeps the replaced delta. The Rust test checks the
        # exact miss.
        assert found["miss"] <= 1
        # Each edit gives one put or one miss: the live text of rid 1 at
        # the last tid gets its put.
        assert found["put"] + found["miss"] == 4
        totals = counts(storage)["zoe_vectors_puts_total"][GATE]
        assert totals["put"] + totals["miss"] == 4
        assert totals["refused"] == 0

    # No vector of a removed delta reads back: `zoe verify` finds no vector
    # without its delta.
    verify = zoe_command("verify", "--path", path)
    assert verify.returncode == 0, verify.stdout + verify.stderr


def zoe_command(*args):
    """Run the `zoe` command of the extension without the `ZOE_*`
    variables of the test process."""
    env = {
        name: value for name, value in os.environ.items() if not name.startswith("ZOE_")
    }
    return subprocess.run(
        [sys.executable, "-m", "zoe", *args],
        capture_output=True,
        text=True,
        env=env,
        timeout=TIMEOUT,
    )


def test_an_invalid_policy_logs_one_warning(tmp_path, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.vectors")
    storage = zoe.Storage(str(tmp_path / "store"), **STUB)
    try:
        setup(storage, b'{"models": ["stub-8"], "size": 0}')
        commit_texts(storage, [(1, text(1))])
        deadline = time.monotonic() + TIMEOUT
        while True:
            catalog = counts(storage)["catalogs"].get(OID)
            if catalog is not None and catalog["invalid"] is not None:
                break
            assert time.monotonic() < deadline, counts(storage)
            time.sleep(0.02)
        commit_texts(storage, [(2, text(2))])
        time.sleep(0.2)
        counts(storage)
        assert catalog["models"] == {}
        warnings = [r for r in caplog.records if r.name == "zoe.vectors"]
        assert len(warnings) == 1, [r.getMessage() for r in warnings]
        assert warnings[0].levelno == logging.WARNING
        assert "invalid" in warnings[0].getMessage()
    finally:
        storage.close()


def test_an_encrypted_store_starts_no_follower(tmp_path):
    key_file = tmp_path / "key"
    key_file.write_text(os.urandom(32).hex() + "\n")
    storage = zoe.Storage(
        str(tmp_path / "store"), encryption_key_file=str(key_file), **STUB
    )
    try:
        setup(storage, policy())
        commit_texts(storage, [(1, text(1))])
        found = counts(storage)
        assert found["off"] == "an encrypted store has no vector"
        assert found["catalogs"] == {}
    finally:
        storage.close()


def test_a_read_only_storage_starts_no_follower(tmp_path):
    path = str(tmp_path / "store")
    storage = zoe.Storage(path)
    try:
        setup(storage, policy())
        commit_texts(storage, [(1, text(1))])
    finally:
        storage.close()
    storage = zoe.Storage(path, read_only=True, **STUB)
    try:
        assert counts(storage)["off"] == "a read-only store puts no vector"
    finally:
        storage.close()


def threads():
    """The names of the threads of this process."""
    names = []
    for task in os.listdir("/proc/self/task"):
        # A thread can end after the listing.
        with (
            contextlib.suppress(FileNotFoundError, ProcessLookupError),
            open(f"/proc/self/task/{task}/comm") as comm,
        ):
            names.append(comm.read().strip())
    return names


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")
def test_the_thread_starts_with_a_registered_catalog_and_stops_at_the_close(
    tmp_path,
):
    before = threads().count("zoe-embed")
    storage = zoe.Storage(str(tmp_path / "store"), **STUB)
    try:
        # No catalog is registered: no mirror and no follower.
        assert threads().count("zoe-embed") == before
        assert counts(storage)["off"] == "no catalog is registered in zoe.catalog"
        tid = setup(storage, policy())
        followed(storage, tid)
        assert threads().count("zoe-embed") == before + 1
    finally:
        storage.close()
    assert threads().count("zoe-embed") == before


def test_the_storage_refuses_the_backend_qdrant_and_names_zoe_serve(tmp_path):
    with pytest.raises(ValueError, match="zoe serve"):
        zoe.Storage(str(tmp_path / "store"), vector_backend="qdrant")
    assert not (tmp_path / "store").exists()


def test_the_console_script_rebuilds_the_vectors_and_refuses_the_backend_qdrant(
    tmp_path,
):
    path = str(tmp_path / "store")
    # A storage with no provider runs no follower.
    storage = zoe.Storage(path)
    try:
        setup(storage, policy())
        tid = commit_texts(storage, [(rid, text(rid)) for rid in (1, 2, 3)])
    finally:
        storage.close()

    stub = ("--embed-provider", "stub", "--embed-dimension", "8")
    done = zoe_command("catalog", "rebuild-vectors", path, *stub)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "3 documents" in done.stdout, done.stdout
    assert "line of words" not in done.stdout + done.stderr

    # The follower of the storage finds its consumer at the last tid, so
    # it embeds nothing.
    storage = zoe.Storage(path, **STUB)
    try:
        found = followed(storage, tid)
        assert found["put"] == 0
        assert found["embedded"] == 0
    finally:
        storage.close()

    done = zoe_command("catalog", "rebuild-vectors", path, "--index-only")
    assert done.returncode == 0, done.stdout + done.stderr
    assert "in the backend builtin" in done.stdout, done.stdout
    folder = tmp_path / "store" / "vectors" / OID.hex()
    assert len(list(folder.iterdir())) == 1

    refused = zoe_command(
        "catalog",
        "rebuild-vectors",
        path,
        "--index-only",
        "--vector-backend",
        "qdrant",
        "--qdrant-url",
        "http://127.0.0.1:6334",
        "--qdrant-prefix",
        "test",
    )
    assert refused.returncode == 1, refused.stdout + refused.stderr
    assert "zoe binary" in refused.stderr, refused.stderr
