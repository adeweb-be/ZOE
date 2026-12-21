"""Acceptance test: `zoe convert` keeps the last pack, in both directions.

Nothing is undoable at or before the last pack (F11). FileStorage gives the
status `p` to each transaction that a pack kept, and stops its undo log and
its undo there. ZOE holds the tid of the last pack in the store.

FileStorage packs a `Data.fs`, and `zoe convert` makes a store of it. ZOE
packs a store, and `zoe convert` makes a `Data.fs` of it. The target then
refuses the undo of each transaction that the source refuses, its undo log
gives the same transactions, and each object loads.
"""

import base64
import contextlib
import os
import subprocess
import sysconfig
import time
from pathlib import Path

import pytest
import transaction
import ZODB
from persistent.mapping import PersistentMapping
from ZODB.FileStorage import FileStorage
from ZODB.POSException import UndoError

import zoe


def convert(*args):
    """Run the console script `zoe convert` with `args`."""
    script = Path(sysconfig.get_path("scripts")) / "zoe"
    environ = {k: v for k, v in os.environ.items() if not k.startswith("ZOE_")}
    result = subprocess.run(
        [str(script), "convert", *map(str, args)],
        env=environ,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def write(db, packs):
    """Make two objects, change one of them, and pack `packs` times.

    Each pack is between two changes. So one transaction, the last change,
    is after the last pack, and no transaction changes the object `kept`
    after its creation.
    """
    with db.transaction("create") as conn:
        conn.root()["kept"] = PersistentMapping(value=0)
        conn.root()["changed"] = PersistentMapping(value=0)
    for number in range(packs):
        with db.transaction("change before the pack") as conn:
            conn.root()["changed"]["value"] = 2 * number + 1
        time.sleep(0.2)
        pack_time = time.time()
        time.sleep(0.2)
        with db.transaction("change after the pack") as conn:
            conn.root()["changed"]["value"] = 2 * number + 2
        db.pack(pack_time)


def undo_ids(db):
    """Return the ids that the undo log of `db` gives, newest first."""
    return [entry["id"] for entry in db.undoLog(0, 100)]


def transactions(db):
    """Return the undo id and the status of each transaction of `db`,
    oldest first."""
    with contextlib.closing(db.storage.iterator()) as iterator:
        return [(base64.encodebytes(txn.tid).rstrip(), txn.status) for txn in iterator]


def check_statuses(db, source_ids):
    """Check that the `Data.fs` of `db` marks each transaction as packed,
    but for those of `source_ids`."""
    for undo_id, status in transactions(db):
        assert status == (" " if undo_id in source_ids else "p")


def undo(db, undo_id):
    """Undo a transaction in a transaction of its own."""
    manager = transaction.TransactionManager()
    manager.begin()
    db.undo(undo_id, manager.get())
    try:
        manager.commit()
    except BaseException:
        manager.abort()
        raise


def values(db):
    """Return the value of each object."""
    with db.transaction() as conn:
        return {name: item["value"] for name, item in conn.root().items()}


def check_target(db, source_ids, packs):
    """Check the undo of `db`, the target of a conversion of a source whose
    undo log gave `source_ids`."""
    last = 2 * packs
    assert values(db) == {"kept": 0, "changed": last}
    assert undo_ids(db) == source_ids

    packed = [uid for uid, _ in transactions(db) if uid not in source_ids]
    assert packed
    for undo_id in packed:
        with pytest.raises(UndoError):
            undo(db, undo_id)
    assert values(db) == {"kept": 0, "changed": last}

    # The transaction after the pack stays undoable.
    undo(db, source_ids[0])
    assert values(db) == {"kept": 0, "changed": last - 1}


@pytest.mark.parametrize("packs", [1, 2])
@pytest.mark.parametrize("gc", [True, False])
def test_a_store_keeps_the_pack_of_filestorage(gc, packs, tmp_path):
    data_fs = tmp_path / "Data.fs"
    db = ZODB.DB(FileStorage(str(data_fs), pack_gc=gc))
    try:
        write(db, packs)
        source_ids = undo_ids(db)
        check_statuses(db, source_ids)
    finally:
        db.close()
    assert len(source_ids) == 1

    convert("--from-data-fs", data_fs, "--path", tmp_path / "store")
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        check_target(db, source_ids, packs)
    finally:
        db.close()


@pytest.mark.parametrize("packs", [1, 2])
def test_filestorage_keeps_the_pack_of_a_store(packs, tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        write(db, packs)
        source_ids = undo_ids(db)
    finally:
        db.close()
    assert len(source_ids) == 1

    data_fs, blobs = tmp_path / "Data.fs", tmp_path / "blobs"
    convert(
        "--to-data-fs",
        data_fs,
        "--data-fs-blob-dir",
        blobs,
        "--path",
        tmp_path / "store",
    )
    db = ZODB.DB(FileStorage(str(data_fs), blob_dir=str(blobs)))
    try:
        check_statuses(db, source_ids)
        check_target(db, source_ids, packs)
    finally:
        db.close()
