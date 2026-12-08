"""Acceptance test of the retention window through `zoe.Storage`
(ADR 0066, sections 1, 2, 3 and 6).

`zoe.Storage(path, pack_retention=DAYS)`, the key `pack-retention` of the
`<zoe>` section and its twin `ZOE_PACK_RETENTION` set the retention of the
packs that the open storage runs. With a retention above 0, a pack moves
each row that it removes into the window of its pack tid. No read sees the
window: after the pack, `load`, `loadSerial`, `loadBlob`, `history`, the
iterator and the undo log read the store as packed. `zoe pack --revert`,
with the store closed, gives the rows back, and each read gives what it gave
before the pack. A retention of 0, the default, opens no window, so the
revert fails with 1. A negative retention raises `ValueError`. The store
does not record the retention.
"""

import os
import pickle
import subprocess
import sys
import tempfile
import time

import pytest
import ZODB.config
from support import TIMEOUT, ZERO, commit_one, record
from ZODB.Connection import TransactionMetaData
from ZODB.POSException import POSKeyError

import zoe


def stanza(path, *lines):
    body = "".join(f"  {line}\n" for line in (f"path {path}", *lines))
    return f"%import zoe\n<zoe>\n{body}</zoe>\n"


def blob_record():
    """Return the record that ZODB writes for a blob."""
    return pickle.dumps((("ZODB.blob", "Blob"), None), 3) + pickle.dumps(None, 3)


def store_blob(storage, oid, serial, data):
    """Commit a blob of `data` for `oid` over `serial`. Return the tid."""
    fd, path = tempfile.mkstemp(dir=storage.temporaryDirectory(), suffix=".tmp")
    with os.fdopen(fd, "wb") as file:
        file.write(data)
    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    try:
        storage.storeBlob(oid, serial, blob_record(), path, "", txn)
        storage.tpc_vote(txn)
        return storage.tpc_finish(txn)
    except BaseException:
        storage.tpc_abort(txn)
        raise


def pack(storage):
    """Pack `storage` at its last tid."""
    storage.pack(time.time() + 3600, None)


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


def history(storage):
    """Commit two revisions of the root and one blob that no object
    reaches. Return the oids and the tids."""
    root = ZERO
    first = commit_one(storage, root, ZERO, record(1))
    second = commit_one(storage, root, first, record(2))
    blob = storage.new_oid()
    blob_tid = store_blob(storage, blob, ZERO, b"blob")
    return root, first, second, blob, blob_tid


def reads(storage, root, first, blob, blob_tid):
    """Return what the reads of `storage` give, an error as its class."""

    def read(call, *args):
        try:
            return call(*args)
        except POSKeyError:
            return POSKeyError

    def blob_bytes():
        with open(storage.loadBlob(blob, blob_tid), "rb") as file:
            return file.read()

    return {
        "load": read(storage.load, root),
        "loadSerial": read(storage.loadSerial, root, first),
        "history": [entry["tid"] for entry in storage.history(root, 10)],
        "blob": read(storage.load, blob),
        "blob file": read(blob_bytes),
        "iterator": [txn.tid for txn in storage.iterator()],
        "undoLog": [entry["id"] for entry in storage.undoLog(0, 10)],
        "lastTransaction": storage.lastTransaction(),
    }


def test_a_revert_gives_back_what_the_pack_moved_into_its_window(tmp_path):
    path = str(tmp_path / "store")
    storage = zoe.Storage(path, pack_retention=7)
    try:
        root, first, second, blob, blob_tid = history(storage)
        before = reads(storage, root, first, blob, blob_tid)
        assert before["loadSerial"] == record(1)
        assert before["blob file"] == b"blob"

        # The pack removes the first revision of the root and, with its
        # garbage collection, the blob that no object reaches. No read sees
        # the window.
        pack(storage)
        after = reads(storage, root, first, blob, blob_tid)
        assert after["load"] == (record(2), second)
        assert after["loadSerial"] is POSKeyError
        assert after["history"] == [second]
        assert after["blob"] is POSKeyError
        assert after["blob file"] is POSKeyError
        assert after["lastTransaction"] == before["lastTransaction"]
    finally:
        storage.close()

    # The report of `zoe verify` gives the open window.
    verify = zoe_command("verify", "--path", path)
    assert verify.returncode == 0, verify.stderr
    assert "window of " in verify.stdout
    assert ", open, " in verify.stdout

    revert = zoe_command("pack", "--revert", "--path", path)
    assert revert.returncode == 0, revert.stderr
    assert "Reverted the pack" in revert.stdout

    # The store gives each read of before the pack.
    storage = zoe.Storage(path)
    try:
        assert reads(storage, root, first, blob, blob_tid) == before
    finally:
        storage.close()

    # The revert gave back the only window: a second one has nothing.
    again = zoe_command("pack", "--revert", "--path", path)
    assert again.returncode == 1
    assert again.stderr.startswith("zoe pack:")


def test_a_pack_without_retention_opens_no_window(tmp_path):
    path = str(tmp_path / "store")
    storage = zoe.Storage(path)
    try:
        root, first, _, blob, blob_tid = history(storage)
        pack(storage)
        packed = reads(storage, root, first, blob, blob_tid)
        assert packed["loadSerial"] is POSKeyError
        assert packed["blob"] is POSKeyError
    finally:
        storage.close()

    revert = zoe_command("pack", "--revert", "--path", path)
    assert revert.returncode == 1
    assert revert.stderr.startswith("zoe pack:")

    # The reads of the store do not change.
    storage = zoe.Storage(path)
    try:
        assert reads(storage, root, first, blob, blob_tid) == packed
    finally:
        storage.close()


@pytest.mark.parametrize("source", ["key", "twin"])
def test_the_key_pack_retention_and_its_twin(tmp_path, monkeypatch, source):
    path = tmp_path / "store"
    if source == "key":
        config = stanza(path, "pack-retention 7")
    else:
        monkeypatch.setenv("ZOE_PACK_RETENTION", "7")
        config = stanza(path)
    storage = ZODB.config.storageFromString(config)
    try:
        root, first, _, _, _ = history(storage)
        pack(storage)
        with pytest.raises(POSKeyError):
            storage.loadSerial(root, first)
    finally:
        storage.close()

    revert = zoe_command("pack", "--revert", "--path", str(path))
    assert revert.returncode == 0, revert.stderr
    storage = zoe.Storage(str(path))
    try:
        assert storage.loadSerial(root, first) == record(1)
    finally:
        storage.close()


def test_a_negative_retention_raises_value_error(tmp_path):
    with pytest.raises(ValueError, match="pack_retention"):
        zoe.Storage(str(tmp_path / "store"), pack_retention=-1)
    with pytest.raises(ValueError):
        ZODB.config.storageFromString(stanza(tmp_path / "other", "pack-retention -1"))
