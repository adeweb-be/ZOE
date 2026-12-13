"""The commit of a connection reads the states that its transaction wrote
(ADR 0070).

A transaction with a savepoint commits its changes from the savepoint
storage. A data manager of the same transaction can read a persistent object
of the connection in its `commit`, `tpc_vote` or `tpc_finish`. When the
cache made a ghost of an object that the transaction wrote, the stock
`Connection` of ZODB loads it at the snapshot from before the transaction.
A new object then raises `ReadConflictError` after the commit is durable. A
changed object gives its old state, and the next commit can lose the
change. A ZOE storage puts the methods of `zoe.zodb` on `Connection` when it
opens. Each test of a read fails without them.
"""

import logging

import pytest
import transaction
import ZODB
from BTrees.Length import Length
from persistent.mapping import PersistentMapping
from support import TIMEOUT, serving
from ZODB.blob import Blob
from ZODB.Connection import Connection
from ZODB.MappingStorage import MappingStorage

import zoe
import zoe.zeo
from zoe import zodb

pytestmark = pytest.mark.usefixtures("no_zoe_environment")

# A sort key before the sort key of each connection, and one after it.
BEFORE = "!"
AFTER = "~"

# The steps of the two-phase commit in which a data manager reads, each with
# its place before or after the connection. A read in the `commit` of a data
# manager before the connection comes before the commit of the savepoints,
# so ZODB gives the state of the savepoint.
STEPS = [
    ("commit", AFTER),
    ("tpc_vote", BEFORE),
    ("tpc_vote", AFTER),
    ("tpc_finish", BEFORE),
    ("tpc_finish", AFTER),
]

HOT = "persistent.mapping.PersistentMapping"


class Reader:
    """A data manager that reads a persistent object in one step of the
    two-phase commit, and keeps what it read."""

    def __init__(self, read, step, key):
        self.read = read
        self.step = step
        self.key = key
        self.seen = []

    def sortKey(self):
        return self.key

    def _run(self, step):
        if step == self.step:
            self.seen.append(self.read())

    def commit(self, txn):
        self._run("commit")

    def tpc_vote(self, txn):
        self._run("tpc_vote")

    def tpc_finish(self, txn):
        self._run("tpc_finish")

    def tpc_begin(self, txn):
        pass

    def tpc_abort(self, txn):
        pass

    def abort(self, txn):
        pass


class Failing(Reader):
    """A data manager that raises in its `tpc_vote`."""

    def tpc_vote(self, txn):
        raise RuntimeError("the vote fails")


def contents(blob):
    """Return the bytes of blob."""
    with blob.open() as file:
        return file.read()


@pytest.fixture(params=["process", "native", "asyncio"])
def db(request, tmp_path):
    """A database on `zoe.Storage` in the process, or on
    `zoe.zeo.ClientStorage` through `zoe serve`, with the native client or
    with the client of ZEO inside."""
    path = tmp_path / "store"
    if request.param == "process":
        database = ZODB.DB(zoe.Storage(str(path)))
        yield database
        database.close()
        return
    with serving(path) as address:
        storage = zoe.zeo.ClientStorage(
            address, native=request.param == "native", wait_timeout=TIMEOUT
        )
        database = ZODB.DB(storage)
        try:
            yield database
        finally:
            database.close()


def opened(db):
    """Commit an object `x` under the root, then open a connection with a
    transaction manager of its own. Return the manager, the connection and
    `x` in it."""
    with db.transaction() as conn:
        conn.root()["x"] = PersistentMapping(a=1)
    manager = transaction.TransactionManager()
    conn = db.open(transaction_manager=manager)
    manager.begin()
    x = conn.root()["x"]
    assert BEFORE < conn.sortKey() < AFTER
    return manager, conn, x


def committed(db):
    """Return the state of `x` in a new connection."""
    with db.transaction() as conn:
        return dict(conn.root()["x"])


@pytest.mark.parametrize(("step", "key"), STEPS)
def test_a_new_object_loads_in_the_commit_of_its_connection(db, step, key):
    manager, conn, x = opened(db)
    x["child"] = new = PersistentMapping(a=1)
    manager.savepoint()
    # The garbage collection of the cache can do this after a savepoint.
    new._p_deactivate()
    reader = Reader(lambda: new["a"], step, key)
    manager.get().join(reader)
    manager.commit()
    assert reader.seen == [1]
    conn.close()
    with db.transaction() as other:
        assert other.root()["x"]["child"]["a"] == 1


@pytest.mark.parametrize(("step", "key"), STEPS)
def test_a_changed_object_loads_its_change_and_keeps_it(db, step, key):
    manager, conn, x = opened(db)
    x["a"] = 2
    manager.savepoint()
    x._p_deactivate()
    reader = Reader(lambda: x["a"], step, key)
    manager.get().join(reader)
    manager.commit()
    assert reader.seen == [2]
    # The next transaction of the connection sees the change, and its commit
    # keeps it.
    manager.begin()
    assert x["a"] == 2
    x["b"] = 2
    manager.commit()
    conn.close()
    assert committed(db) == {"a": 2, "b": 2}


def test_the_garbage_collection_of_the_commit_makes_no_stale_read(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")), cache_size=1)
    try:
        manager, conn, x = opened(db)
        conn.root()["y"] = y = PersistentMapping(a=1)
        x["a"] = 2
        manager.savepoint()
        # The savepoint of the commit stores y, which becomes the newest
        # object of the cache. Its garbage collection makes a ghost of x.
        y["a"] = 2
        reader = Reader(lambda: x["a"], "tpc_finish", BEFORE)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [2]
        manager.begin()
        x["b"] = 2
        manager.commit()
        conn.close()
        assert committed(db) == {"a": 2, "b": 2}
    finally:
        db.close()


def test_a_connection_of_another_storage_gets_the_fix(tmp_path):
    # The fix applies to each connection of the process once a ZOE storage
    # opened.
    zoe.Storage(str(tmp_path / "store")).close()
    db = ZODB.DB(MappingStorage())
    try:
        manager, conn, x = opened(db)
        x["child"] = new = PersistentMapping(a=1)
        x["a"] = 2
        manager.savepoint()
        new._p_deactivate()
        x._p_deactivate()
        reader = Reader(lambda: (new["a"], x["a"]), "tpc_finish", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [(1, 2)]
        conn.close()
    finally:
        db.close()


def test_a_blob_loads_its_commit_after_the_commit_of_its_connection(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"), blob_dir=str(tmp_path / "blobs"))
    db = ZODB.DB(storage)
    try:
        manager, conn, x = opened(db)
        x["blob"] = blob = Blob(b"one")
        manager.savepoint()
        # The commit of the savepoints gives the file of the blob to the
        # storage, and makes a ghost of the blob.
        reader = Reader(lambda: contents(blob), "tpc_finish", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [b"one"]
        with blob.open("w") as file:
            file.write(b"two")
        manager.savepoint()
        reader = Reader(lambda: contents(blob), "tpc_finish", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [b"two"]
        manager.begin()
        assert contents(blob) == b"two"
        manager.abort()
        conn.close()
    finally:
        db.close()


def test_a_hot_object_loads_its_change_in_the_commit(tmp_path):
    storage = zoe.Storage(
        str(tmp_path / "store"), early_locks=True, early_lock_classes=[HOT]
    )
    db = ZODB.DB(storage)
    try:
        manager, conn, x = opened(db)
        x["a"] = 2
        manager.savepoint()
        x._p_deactivate()
        reader = Reader(lambda: x["a"], "tpc_vote", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [2]
        conn.close()
        assert committed(db) == {"a": 2}
    finally:
        db.close()


def test_an_object_that_the_vote_resolved_loads_its_commit_after_it(db):
    with db.transaction() as conn:
        conn.root()["length"] = Length(0)
    manager = transaction.TransactionManager()
    conn = db.open(transaction_manager=manager)
    manager.begin()
    length = conn.root()["length"]
    length.change(1)
    manager.savepoint()
    length._p_deactivate()
    # Another transaction commits first, so the vote resolves the conflict.
    with db.transaction() as other:
        other.root()["length"].change(10)
    reader = Reader(lambda: length(), "tpc_vote", AFTER)
    manager.get().join(reader)
    manager.commit()
    # Before the end of the commit, a read gives the state that the
    # transaction wrote. After it, a read gives the resolved state.
    assert reader.seen == [1]
    manager.begin()
    assert length() == 11
    length.change(1)
    manager.commit()
    conn.close()
    with db.transaction() as other:
        assert other.root()["length"]() == 12


def test_the_end_of_a_commit_closes_the_savepoint_storage(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        manager, conn, x = opened(db)
        stores = []

        def kept():
            store = conn.__dict__.get(zodb._SAVEPOINT)
            stores.append(store)
            return x["a"]

        # A commit that passes.
        x["a"] = 2
        manager.savepoint()
        x._p_deactivate()
        manager.get().join(Reader(kept, "tpc_vote", AFTER))
        manager.commit()
        # A commit that fails in the vote.
        manager.begin()
        x["a"] = 3
        manager.savepoint()
        x._p_deactivate()
        manager.get().join(Reader(kept, "tpc_vote", BEFORE))
        manager.get().join(Failing(None, None, AFTER))
        with pytest.raises(RuntimeError, match="the vote fails"):
            manager.commit()
        manager.abort()
        assert len(stores) == 2
        assert all(store is not None and store._file.closed for store in stores)
        assert zodb._SAVEPOINT not in conn.__dict__
        # The failed transaction left nothing in the cache.
        manager.begin()
        assert x["a"] == 2
        manager.abort()
        conn.close()
        assert committed(db) == {"a": 2}
    finally:
        db.close()


def test_only_a_commit_with_a_savepoint_moves_the_snapshot(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        # An explicit transaction manager calls `newTransaction` at `begin`
        # only, not at the end of a transaction.
        manager = transaction.TransactionManager(explicit=True)
        conn = db.open(transaction_manager=manager)
        calls = []
        stock = conn.newTransaction

        def counted(txn, sync=True):
            calls.append(sync)
            return stock(txn, sync)

        conn.newTransaction = counted
        manager.begin()
        conn.root()["x"] = x = PersistentMapping(a=1)
        manager.commit()
        assert calls == [True]
        manager.begin()
        x["a"] = 2
        manager.savepoint()
        manager.commit()
        assert calls == [True, True, False]
        conn.close()
    finally:
        db.close()


@pytest.fixture
def stock_connection(monkeypatch):
    """Put the methods that the first install found back on `Connection`,
    and mark the fix as not installed. The monkeypatch restores both at the
    end of the test."""
    for name in zodb._COMMIT_NAMES:
        found = (
            zodb._commit_replaced[name]
            if zodb._commit_installed
            else getattr(Connection, name)
        )
        monkeypatch.setattr(Connection, name, found)
    monkeypatch.setattr(zodb, "_commit_installed", False)
    monkeypatch.setattr(zodb, "_commit_replaced", dict(zodb._commit_replaced))
    return {name: getattr(Connection, name) for name in zodb._COMMIT_NAMES}


def patched():
    """Return the methods of the fix."""
    return {name: zodb._CommitConnection.__dict__[name] for name in zodb._COMMIT_NAMES}


@pytest.mark.parametrize("kind", ["process", "native", "asyncio"])
def test_a_zoe_storage_installs_the_fix_once_when_it_opens(
    tmp_path, stock_connection, kind
):
    path = tmp_path / "store"
    if kind == "process":
        zoe.Storage(str(path)).close()
        zoe.Storage(str(path)).close()
    else:
        with serving(path) as address:
            for _ in range(2):
                zoe.zeo.ClientStorage(
                    address, native=kind == "native", wait_timeout=TIMEOUT
                ).close()
    assert {n: getattr(Connection, n) for n in zodb._COMMIT_NAMES} == patched()
    # The second open does not wrap the methods again.
    assert zodb._commit_replaced == stock_connection


def test_an_unknown_zodb_keeps_the_stock_connection_and_logs_one_warning(
    tmp_path, stock_connection, monkeypatch, caplog
):
    monkeypatch.setattr(zodb, "_zodb_version", lambda: "7.0")
    with caplog.at_level(logging.WARNING, logger="zoe.zodb"):
        zoe.Storage(str(tmp_path / "store")).close()
        zoe.Storage(str(tmp_path / "store")).close()
    assert {n: getattr(Connection, n) for n in zodb._COMMIT_NAMES} == stock_connection
    warnings = [r for r in caplog.records if "ADR 0070" in r.getMessage()]
    assert len(warnings) == 1
    assert "ZODB 7.0" in warnings[0].getMessage()


@pytest.mark.parametrize(
    ("version", "known"),
    [
        ("5.8.1", False),
        ("6.0", True),
        ("6.0.1", True),
        ("6.4", True),
        ("6.4.dev0", True),
        ("6.5", False),
        ("7.0", False),
        (None, False),
        ("unknown", False),
    ],
)
def test_the_fix_knows_the_releases_from_6_0_to_6_4(version, known):
    assert zodb._known_zodb(version) is known


def test_the_installed_zodb_is_a_release_that_the_fix_knows():
    # A new release of ZODB in a lock file fails this test. Read its
    # `Connection` first: when it holds the fix, remove the fix, else add
    # the release to the fix (ADR 0070).
    assert zodb._known_zodb(zodb._zodb_version())
