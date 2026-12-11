"""Acceptance test of the pack of a fork in-process (ADR 0063, section 7).

A `ZODB.DB` packs a fork of a store with objects and a blob. The pack
removes rows of the overlay only:

- an older revision that the fork wrote goes, and the newest revision of
  each object stays;
- a new object of the fork that no reader can reach goes, with its blob
  file;
- every revision of the base stays, in the history of the fork and in the
  base, also of an object that the fork unlinks, and no file of the base
  changes;
- a pack at a time at or before the fork tid removes nothing;
- with `pack_gc=False`, an object of the fork that no reader can reach
  keeps its newest revision;
- the pack of a fork from `zoe.Storage.fork` leaves the open base as it
  is.
"""

import hashlib
import os
import time

import pytest
from persistent.mapping import PersistentMapping
from ZODB import DB
from ZODB.blob import Blob
from ZODB.POSException import POSKeyError

import zoe

NEW_BLOB = b"the bytes of a blob of the fork" * 100
ROOT = b"\0" * 8


def files(folder):
    """Return the hash of each file under `folder`, by path."""
    found = {}
    for top, _, names in os.walk(folder):
        for name in names:
            path = os.path.join(top, name)
            with open(path, "rb") as file:
                found[path] = hashlib.sha256(file.read()).hexdigest()
    return found


def tids_of(storage, oid):
    """Return the tid of each revision of `oid`, newest first."""
    return [entry["tid"] for entry in storage.history(oid, size=100)]


@pytest.fixture
def base(tmp_path):
    """A closed base with a root and two documents, in three transactions.
    Return its folder and the tid of each transaction."""
    folder = str(tmp_path / "base")
    storage = zoe.Storage(folder)
    db = DB(storage)
    tids = []
    with db.transaction() as conn:
        conn.root()["first"] = PersistentMapping(title="first")
    tids.append(storage.lastTransaction())
    with db.transaction() as conn:
        conn.root()["second"] = PersistentMapping(title="second")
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


def test_a_pack_of_a_db_on_a_fork_removes_rows_of_the_fork_only(fork):
    path, base, tids = fork
    before = files(base)
    storage = zoe.Storage(path)
    db = DB(storage)
    # The base holds the root from the open of its first database.
    base_root = tids_of(storage, ROOT)
    with db.transaction() as conn:
        root = conn.root()
        first, second = root["first"]._p_oid, root["second"]._p_oid
        root["first"]["title"] = "one"
    with db.transaction() as conn:
        conn.root()["first"]["title"] = "two"
        blob = Blob()
        with blob.open("w") as file:
            file.write(NEW_BLOB)
        conn.root()["gone"] = blob
    two = storage.lastTransaction()
    with db.transaction() as conn:
        gone_oid = conn.root()["gone"]._p_oid
        del conn.root()["gone"]
        del conn.root()["second"]
    last = storage.lastTransaction()
    blob_file = storage.loadBlob(gone_oid, two)
    count = len(storage)
    assert len(tids_of(storage, first)) == 4
    assert len(tids_of(storage, ROOT)) == len(base_root) + 2

    db.pack()

    # The newest revision of the fork stays, then the revisions of the base.
    assert tids_of(storage, first) == [two, tids[2], tids[0]]
    assert tids_of(storage, ROOT) == [last, *base_root]
    # The new object that no reader reaches goes, with its blob file.
    with pytest.raises(POSKeyError):
        storage.load(gone_oid)
    assert not os.path.exists(blob_file)
    assert len(storage) == count - 1
    # An object of the base that the fork unlinks keeps its revision.
    assert tids_of(storage, second) == [tids[1]]
    with db.transaction() as conn:
        assert conn.root()["first"]["title"] == "two"
        assert "second" not in conn.root()
    # A second pack removes nothing more.
    db.pack()
    assert tids_of(storage, first) == [two, tids[2], tids[0]]
    db.close()
    assert files(base) == before

    storage = zoe.Storage(base, read_only=True)
    assert tids_of(storage, first) == [tids[2], tids[0]]
    assert storage.lastTransaction() == tids[-1]
    storage.close()


def test_a_pack_at_a_time_before_the_fork_tid_removes_nothing(fork):
    path, base, _ = fork
    before = files(base)
    storage = zoe.Storage(path)
    db = DB(storage)
    with db.transaction() as conn:
        oid = conn.root()["first"]._p_oid
        conn.root()["first"]["title"] = "one"
    with db.transaction() as conn:
        conn.root()["first"]["title"] = "two"
    history = tids_of(storage, oid)
    assert len(history) == 4
    storage.pack(time.time() - 3600, None)
    assert tids_of(storage, oid) == history
    # A later pack still packs: the early pack wrote no watermark.
    db.pack()
    assert len(tids_of(storage, oid)) == 3
    db.close()
    assert files(base) == before


def test_a_pack_of_a_fork_without_garbage_collection_keeps_each_newest_revision(
    fork,
):
    path, base, tids = fork
    before = files(base)
    storage = zoe.Storage(path, pack_gc=False)
    db = DB(storage)
    with db.transaction() as conn:
        oid = conn.root()["first"]._p_oid
        conn.root()["first"]["title"] = "one"
        conn.root()["new"] = PersistentMapping(title="new")
    with db.transaction() as conn:
        new = conn.root()["new"]._p_oid
        conn.root()["first"]["title"] = "two"
        del conn.root()["new"]
    two = storage.lastTransaction()
    db.pack()
    assert tids_of(storage, oid) == [two, tids[2], tids[0]]
    # No reader reaches the new object, and it keeps its revision.
    assert len(tids_of(storage, new)) == 1
    assert storage.load(new)[0]
    db.close()
    assert files(base) == before


def test_a_pack_of_a_fork_of_an_open_storage_leaves_the_base(base, tmp_path):
    folder, tids = base
    storage = zoe.Storage(folder)
    forked = storage.fork(str(tmp_path / "in-process"), durable=False)
    db = DB(storage)
    fork_db = DB(forked)
    with db.transaction() as conn:
        oid = conn.root()["first"]._p_oid
        conn.root()["first"]["title"] = "after the fork"
    after = storage.lastTransaction()
    with fork_db.transaction() as conn:
        conn.root()["first"]["title"] = "one"
    with fork_db.transaction() as conn:
        conn.root()["first"]["title"] = "two"
    two = forked.lastTransaction()
    fork_db.pack()
    assert tids_of(forked, oid) == [two, tids[2], tids[0]]
    assert tids_of(storage, oid) == [after, tids[2], tids[0]]
    with db.transaction() as conn:
        assert conn.root()["first"]["title"] == "after the fork"
    with fork_db.transaction() as conn:
        assert conn.root()["first"]["title"] == "two"
    fork_db.close()
    db.close()
