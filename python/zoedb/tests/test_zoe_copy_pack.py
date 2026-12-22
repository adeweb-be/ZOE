"""Acceptance test: a copy through the storage API keeps the last pack.

Nothing is undoable at or before the last pack (F11). A pack of FileStorage
gives the status `p` to each transaction that it keeps, and FileStorage
stops its undo log and its undo there. ZOE holds the tid of the last pack.

`copyTransactionsFrom` gives each transaction and its status to
`tpc_begin` of the target, and the iterator of the source gives the status.
So a copy of a packed FileStorage into `zoe.Storage`, or through a ZEO
client into `zoe serve`, and a copy of a packed store into a FileStorage,
refuse the undos that the source refuses. A copy that fails halfway does so
too.
"""

import contextlib
import functools

import pytest
import support
import ZODB
import ZODB.BaseStorage
from test_zoe_convert_pack import undo, undo_ids, values, write
from ZODB.Connection import TransactionMetaData
from ZODB.FileStorage import FileStorage
from ZODB.POSException import UndoError

import zoe
from zoe.storage import undo_id

# A `zoe.Storage`, and the two clients of `zoe serve`.
KINDS = ["in-process", "client", "native"]


@contextlib.contextmanager
def opener(kind, tmp_path):
    """Yield a function that opens the storage `kind` of one new store."""
    path = str(tmp_path / "store")
    if kind == "in-process":
        yield functools.partial(zoe.Storage, path)
        return
    with support.serving(path) as address:
        yield functools.partial(getattr(support, kind), address)


@contextlib.contextmanager
def database(storage):
    """Open a DB on `storage`, and close both at the end."""
    db = ZODB.DB(storage)
    try:
        yield db
    finally:
        db.close()


def transactions(storage):
    """Return the undo id and the status of each transaction of `storage`,
    oldest first."""
    return [(undo_id(txn.tid), txn.status) for txn in storage.iterator()]


def packed_file(tmp_path):
    """Make a FileStorage with one transaction after its last pack. Return
    its path and the ids of its undo log."""
    path = str(tmp_path / "source.fs")
    with database(FileStorage(path)) as db:
        write(db, 1)
        source_ids = undo_ids(db)
    assert len(source_ids) == 1
    return path, source_ids


def check_packed(db, source_ids):
    """Check that `db` refuses the undo of each transaction that is not in
    `source_ids`, and gives it the status `p`."""
    assert undo_ids(db) == source_ids
    before = values(db)
    packed = []
    for uid, status in transactions(db.storage):
        assert status == (" " if uid in source_ids else "p")
        if uid not in source_ids:
            packed.append(uid)
    assert len(packed) >= 2
    for uid in packed:
        with pytest.raises(UndoError):
            undo(db, uid)
    assert values(db) == before


def check_copy(db, source_ids):
    """Check the copy `db` of a source whose undo log gave `source_ids`."""
    assert values(db) == {"kept": 0, "changed": 2}
    check_packed(db, source_ids)
    # The transaction after the pack stays undoable.
    undo(db, source_ids[0])
    assert values(db) == {"kept": 0, "changed": 1}


@pytest.mark.parametrize("kind", KINDS)
def test_a_store_keeps_the_pack_of_a_copied_filestorage(kind, tmp_path):
    path, source_ids = packed_file(tmp_path)
    with opener(kind, tmp_path) as open_store:
        with (
            contextlib.closing(FileStorage(path, read_only=True)) as source,
            contextlib.closing(open_store()) as target,
        ):
            target.copyTransactionsFrom(source)
            assert target.lastTransaction() == source.lastTransaction()
        with database(open_store()) as db:
            check_copy(db, source_ids)


def test_the_copy_function_of_zodb_keeps_the_pack(tmp_path):
    """The status of `tpc_begin` is enough, without `copyTransactionsFrom`
    of the target."""
    path, source_ids = packed_file(tmp_path)
    store = str(tmp_path / "store")
    with (
        contextlib.closing(FileStorage(path, read_only=True)) as source,
        contextlib.closing(zoe.Storage(store)) as target,
    ):
        ZODB.BaseStorage.copy(source, target)
    with database(zoe.Storage(store)) as db:
        check_copy(db, source_ids)


class Stopping:
    """A source whose iterator fails at the first transaction after the
    pack."""

    def __init__(self, storage):
        self.storage = storage

    def iterator(self):
        for txn in self.storage.iterator():
            if txn.status != "p":
                raise RuntimeError("the source stopped")
            yield txn


@pytest.mark.parametrize("kind", KINDS)
def test_a_copy_that_fails_halfway_keeps_the_pack(kind, tmp_path):
    path, _ = packed_file(tmp_path)
    with opener(kind, tmp_path) as open_store:
        with (
            contextlib.closing(FileStorage(path, read_only=True)) as source,
            contextlib.closing(open_store()) as target,
            pytest.raises(RuntimeError, match="the source stopped"),
        ):
            target.copyTransactionsFrom(Stopping(source))
        with database(open_store()) as db:
            assert values(db) == {"kept": 0, "changed": 1}
            check_packed(db, [])


@pytest.mark.parametrize("kind", KINDS)
def test_a_filestorage_keeps_the_pack_of_a_copied_store(kind, tmp_path):
    path = str(tmp_path / "target.fs")
    with opener(kind, tmp_path) as open_store:
        with database(open_store()) as db:
            write(db, 1)
            source_ids = undo_ids(db)
        assert len(source_ids) == 1
        with (
            contextlib.closing(open_store()) as source,
            contextlib.closing(FileStorage(path)) as target,
        ):
            target.copyTransactionsFrom(source)
    with database(FileStorage(path)) as db:
        check_copy(db, source_ids)


def test_a_status_without_a_tid_copies_nothing(tmp_path):
    """Only a restore transaction raises the time of the last pack."""
    with contextlib.closing(zoe.Storage(str(tmp_path / "store"))) as storage:
        txn = TransactionMetaData()
        storage.tpc_begin(txn, None, "p")
        storage.store(storage.new_oid(), support.ZERO, support.record(1), "", txn)
        storage.tpc_vote(txn)
        tid = storage.tpc_finish(txn)
        assert transactions(storage) == [(undo_id(tid), " ")]
        assert [entry["id"] for entry in storage.undoLog(0, 9)] == [undo_id(tid)]


def test_a_pack_during_an_iteration_gives_the_status_p(tmp_path):
    """A pack can remove records of the transactions that an open iterator
    did not read yet, so they have the status `p`."""
    storage = zoe.Storage(str(tmp_path / "store"), pack_gc=False)
    with contextlib.closing(storage):
        for value in range(3):
            support.commit_one(
                storage, storage.new_oid(), support.ZERO, support.record(value)
            )
        iterator = storage.iterator()
        assert next(iterator).status == " "
        storage._pack(storage.lastTransaction())
        assert [txn.status for txn in iterator] == ["p", "p"]
