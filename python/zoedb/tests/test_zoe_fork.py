"""Acceptance test of forks in-process (ADR 0063).

A `ZODB.DB` opens on a fork of a store with objects and blobs. The fork
reads the base as of the fork tid and writes into its own folder only:

- the loads give the objects of the base, and a commit of the fork reads
  back while the base keeps its own state;
- `history` of an object gives the revisions of the fork, then those of
  the base up to the fork tid;
- `undo` of a transaction of the fork gives the object of the base back;
- a blob of the base reads through the fork, and a new blob lands in the
  fork;
- `pack` of a fork removes an older revision of the fork, and keeps the
  revisions of the base (`test_zoe_fork_pack.py` tests the pack of a fork
  in full).

`zoe.fork` makes a fork from the folder of a closed base, at a tid, and
`zoe.Storage.fork` makes one from an open storage at its last tid. A fork
folder opens as a fork through `zoe.Storage(path)`, read-only too, and
through `<zoe>`.
"""

import hashlib
import os

import pytest
import transaction
import ZODB.config
from persistent.mapping import PersistentMapping
from ZODB import DB
from ZODB.blob import Blob
from ZODB.POSException import POSKeyError, ReadOnlyError, StorageError

import zoe

BASE_BLOB = b"the bytes of a blob of the base" * 100
NEW_BLOB = b"the bytes of a blob of the fork" * 100


def files(folder):
    """Return the hash of each file under `folder`, by path."""
    found = {}
    for top, _, names in os.walk(folder):
        for name in names:
            path = os.path.join(top, name)
            with open(path, "rb") as file:
                found[path] = hashlib.sha256(file.read()).hexdigest()
    return found


def blob_bytes(blob):
    with blob.open("r") as file:
        return file.read()


@pytest.fixture
def base(tmp_path):
    """A closed base with a root, two documents and a blob, in three
    transactions. Return its folder and the tid of each transaction."""
    folder = str(tmp_path / "base")
    storage = zoe.Storage(folder)
    db = DB(storage)
    tids = []
    with db.transaction() as conn:
        conn.root()["first"] = PersistentMapping(title="first")
    tids.append(storage.lastTransaction())
    with db.transaction() as conn:
        conn.root()["second"] = PersistentMapping(title="second")
        blob = Blob()
        with blob.open("w") as file:
            file.write(BASE_BLOB)
        conn.root()["blob"] = blob
    tids.append(storage.lastTransaction())
    with db.transaction() as conn:
        conn.root()["first"]["title"] = "changed in the base"
    tids.append(storage.lastTransaction())
    db.close()
    return folder, tids


@pytest.fixture
def fork(base, tmp_path):
    """A fork of the base at its last tid. Return the folder of the fork,
    the folder of the base and the tids of the base."""
    folder, tids = base
    path = str(tmp_path / "fork")
    assert zoe.fork(folder, path) == tids[-1]
    return path, folder, tids


def test_a_db_on_a_fork_loads_commits_and_leaves_the_base(fork):
    path, base, tids = fork
    before = files(base)
    storage = zoe.Storage(path)
    db = DB(storage)
    with db.transaction() as conn:
        root = conn.root()
        assert root["first"]["title"] == "changed in the base"
        assert root["second"]["title"] == "second"
        root["second"]["title"] = "changed in the fork"
        root["third"] = PersistentMapping(title="third")
    tid = storage.lastTransaction()
    assert tid > tids[-1]
    with db.transaction() as conn:
        root = conn.root()
        assert root["second"]["title"] == "changed in the fork"
        assert root["third"]["title"] == "third"
    # The object count holds the objects of the base and the new one.
    assert len(storage) == 5
    db.close()
    assert files(base) == before

    storage = zoe.Storage(base)
    db = DB(storage)
    with db.transaction() as conn:
        assert conn.root()["second"]["title"] == "second"
        assert "third" not in conn.root()
    assert storage.lastTransaction() == tids[-1]
    db.close()


def test_history_gives_the_fork_then_the_base(fork):
    path, _, tids = fork
    storage = zoe.Storage(path)
    db = DB(storage)
    with db.transaction() as conn:
        oid = conn.root()["first"]._p_oid
        conn.root()["first"]["title"] = "changed in the fork"
    tid = storage.lastTransaction()
    history = storage.history(oid, size=10)
    assert [entry["tid"] for entry in history] == [tid, tids[2], tids[0]]
    db.close()


def test_undo_of_a_transaction_of_the_fork_gives_the_base_back(fork):
    path, _, _ = fork
    storage = zoe.Storage(path)
    db = DB(storage)
    with db.transaction() as conn:
        conn.root()["second"]["title"] = "changed in the fork"
    undo_id = db.undoLog(0, 1)[0]["id"]
    db.undo(undo_id)
    transaction.commit()
    with db.transaction() as conn:
        assert conn.root()["second"]["title"] == "second"
    db.close()


def test_a_blob_of_the_base_reads_and_a_new_blob_lands_in_the_fork(fork):
    path, base, _ = fork
    before = files(base)
    storage = zoe.Storage(path)
    db = DB(storage)
    with db.transaction() as conn:
        assert blob_bytes(conn.root()["blob"]) == BASE_BLOB
        blob = Blob()
        with blob.open("w") as file:
            file.write(NEW_BLOB)
        conn.root()["new blob"] = blob
    with db.transaction() as conn:
        assert blob_bytes(conn.root()["new blob"]) == NEW_BLOB
        new_oid = conn.root()["new blob"]._p_oid
        serial = conn.root()["new blob"]._p_serial
    # The new blob file is in the folder of the fork.
    assert storage.loadBlob(new_oid, serial).startswith(os.path.realpath(path))
    db.close()
    assert files(base) == before


def test_pack_of_a_fork_packs_the_overlay_only(fork):
    path, base, tids = fork
    before = files(base)
    storage = zoe.Storage(path)
    db = DB(storage)
    with db.transaction() as conn:
        conn.root()["second"]["title"] = "changed in the fork"
        oid = conn.root()["second"]._p_oid
    with db.transaction() as conn:
        conn.root()["second"]["title"] = "changed again in the fork"
    tid = storage.lastTransaction()
    assert len(storage.history(oid, size=10)) == 3
    db.pack()
    history = storage.history(oid, size=10)
    assert [entry["tid"] for entry in history] == [tid, tids[1]]
    db.close()
    assert files(base) == before


def test_zoe_fork_takes_a_tid_and_refuses_a_folder_that_holds_a_file(base, tmp_path):
    folder, tids = base
    old = str(tmp_path / "old")
    assert zoe.fork(folder, old, at=tids[1]) == tids[1]
    db = DB(zoe.Storage(old))
    with db.transaction() as conn:
        assert conn.root()["first"]["title"] == "first"
        assert "blob" in conn.root()
    db.close()

    full = tmp_path / "full"
    full.mkdir()
    (full / "note").write_bytes(b"a file")
    with pytest.raises(OSError):
        zoe.fork(folder, str(full))
    with pytest.raises(StorageError, match="missing"):
        zoe.fork(str(tmp_path / "nothing"), str(tmp_path / "none"))
    with pytest.raises(ValueError):
        zoe.fork(folder, str(tmp_path / "short"), at=b"short")


def test_a_fork_folder_opens_through_every_open_path(fork):
    path, base, _ = fork
    storage = zoe.Storage(path, read_only=True)
    db = DB(storage)
    with db.transaction() as conn:
        assert conn.root()["second"]["title"] == "second"
    with pytest.raises(ReadOnlyError):
        storage.new_oid()
    db.close()

    storage = ZODB.config.storageFromString(
        f"%import zoe\n<zoe>\n  path {path}\n</zoe>\n"
    )
    db = DB(storage)
    with db.transaction() as conn:
        assert conn.root()["first"]["title"] == "changed in the base"
    db.close()

    # A fork whose base is gone does not open.
    os.rename(base, base + ".moved")
    with pytest.raises(StorageError, match="missing"):
        zoe.Storage(path)


def test_storage_fork_forks_an_open_storage_at_its_last_tid(base, tmp_path):
    folder, tids = base
    storage = zoe.Storage(folder)
    path = str(tmp_path / "in-process")
    forked = storage.fork(path, durable=False)
    assert type(forked) is type(storage)
    fork_db = DB(forked)
    db = DB(storage)
    # The base goes on committing; its commits stay out of the fork.
    with db.transaction() as conn:
        conn.root()["first"]["title"] = "after the fork"
    with fork_db.transaction() as conn:
        assert conn.root()["first"]["title"] == "changed in the base"
        conn.root()["first"]["title"] = "in the fork"
    with db.transaction() as conn:
        assert conn.root()["first"]["title"] == "after the fork"
    with fork_db.transaction() as conn:
        assert conn.root()["first"]["title"] == "in the fork"
        oid = conn.root()["first"]._p_oid
    history = forked.history(oid, size=10)
    assert [entry["tid"] for entry in history][1:] == [tids[2], tids[0]]
    with pytest.raises(POSKeyError):
        forked.load(b"\xff" * 8)
    fork_db.close()
    db.close()
