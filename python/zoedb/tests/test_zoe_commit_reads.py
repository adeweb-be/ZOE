"""The commit of a connection reads the states that its transaction wrote
(ADR 0070).

A transaction with a savepoint commits its changes from the savepoint
storage. A data manager of the same transaction can read a persistent object
of the connection in its `commit`, `tpc_vote` or `tpc_finish`. When the
cache made a ghost of an object that the transaction wrote, the stock
`Connection` of ZODB loads it at the snapshot from before the transaction.
A new object then raises `ReadConflictError` after the commit is durable. A
changed object gives its old state, and the next commit can lose the
change. A commit makes a ghost of each blob that it stores, also without a
savepoint, so a blob that loads in the commit gives its old file. A ZOE
storage puts the methods of `zoe.zodb` on `Connection` when it opens. Each
test of a read fails without them.
"""

import builtins
import gc
import logging

import pytest
import transaction
import ZODB
from BTrees.Length import Length
from persistent.mapping import PersistentMapping
from support import TIMEOUT, serving
from ZODB.blob import Blob
from ZODB.Connection import Connection
from ZODB.FileStorage import FileStorage
from ZODB.MappingStorage import MappingStorage
from ZODB.POSException import ConflictError

import zoe
import zoe.reader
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
    """A data manager that raises in one step of the two-phase commit. Its
    `abort` and its `tpc_abort` call `read`, and keep the step and the
    result."""

    def _run(self, step):
        if step == self.step:
            raise RuntimeError(f"the {step} fails")

    def abort(self, txn):
        self.seen.append(("abort", self.read()))

    def tpc_abort(self, txn):
        self.seen.append(("tpc_abort", self.read()))


class LockingDB(ZODB.DB):
    """A database whose connections are `zoe.zodb.LockingConnection`."""

    klass = zodb.LockingConnection


def counted(storage):
    """Count the requests of intent locks of storage. Return the list of the
    oids of each request."""
    calls = []
    lock_intent = storage.lock_intent

    def counting(oids, owner=None):
        calls.append(list(oids))
        return lock_intent(oids, owner)

    storage.lock_intent = counting
    return calls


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


@pytest.mark.parametrize(
    "get",
    [lambda conn, oid: conn.get(oid), lambda conn, oid: conn[oid]],
    ids=["get", "item"],
)
def test_a_new_object_that_left_the_cache_loads_by_its_oid_in_the_commit(db, get):
    manager, conn, x = opened(db)
    x["child"] = PersistentMapping(a=1)
    manager.savepoint()
    oid = x["child"]._p_oid
    # The cache keeps a ghost only while another object refers to it.
    x._p_deactivate()
    conn.cacheMinimize()
    gc.collect()
    assert conn._cache.get(oid) is None
    reader = Reader(lambda: get(conn, oid)["a"], "tpc_vote", AFTER)
    manager.get().join(reader)
    manager.commit()
    assert reader.seen == [1]
    conn.close()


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


def test_a_connection_with_the_reader_of_zoe_gets_the_fix(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    zoe.reader.install(db)
    # The pool holds the connection of the open of the database, of the
    # class of ZODB. The next open makes a connection of the reader.
    first = db.open()
    try:
        manager, conn, x = opened(db)
        assert type(conn) is zoe.reader.Connection
        x["child"] = new = PersistentMapping(a=1)
        x["a"] = 2
        manager.savepoint()
        new._p_deactivate()
        x._p_deactivate()
        reader = Reader(lambda: (new["a"], x["a"]), "tpc_vote", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [(1, 2)]
        conn.close()
        first.close()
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


def test_a_blob_that_loads_in_the_vote_loads_the_commit_after_it(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"), blob_dir=str(tmp_path / "blobs"))
    db = ZODB.DB(storage)
    try:
        manager, conn, x = opened(db)
        x["blob"] = blob = Blob(b"one")
        manager.commit()
        manager.begin()
        with blob.open("w") as file:
            file.write(b"two")
        manager.savepoint()
        # The commit of the savepoints gives the new file of the blob to the
        # storage. So the vote loads the blob at the snapshot from before the
        # transaction.
        vote = Reader(lambda: contents(blob), "tpc_vote", AFTER)
        finish = Reader(lambda: contents(blob), "tpc_finish", AFTER)
        manager.get().join(vote)
        manager.get().join(finish)
        manager.commit()
        assert finish.seen == [b"two"]
        # The next transaction of the connection appends to the file of the
        # commit.
        manager.begin()
        with blob.open("a") as file:
            file.write(b"+three")
        manager.commit()
        conn.close()
        with db.transaction() as other:
            assert contents(other.root()["x"]["blob"]) == b"two+three"
    finally:
        db.close()


@pytest.fixture(params=["process", "native", "filestorage"])
def blob_db(request, tmp_path):
    """A database with blobs on `zoe.Storage` in the process, on
    `zoe.zeo.ClientStorage` through `zoe serve` with the native client, or
    on FileStorage after a ZOE storage installed the fix."""
    path, blobs = tmp_path / "store", str(tmp_path / "blobs")
    if request.param == "native":
        with serving(path) as address:
            storage = zoe.zeo.ClientStorage(
                address, native=True, wait_timeout=TIMEOUT, blob_dir=blobs
            )
            database = ZODB.DB(storage)
            try:
                yield database
            finally:
                database.close()
        return
    if request.param == "process":
        storage = zoe.Storage(str(path), blob_dir=blobs)
    else:
        zoe.Storage(str(path)).close()
        storage = FileStorage(str(tmp_path / "Data.fs"), blob_dir=blobs)
    database = ZODB.DB(storage)
    yield database
    database.close()


@pytest.mark.parametrize("step", ["commit", "tpc_vote", "tpc_finish"])
def test_a_blob_that_a_commit_without_a_savepoint_stored_keeps_its_change(
    blob_db, step
):
    manager, conn, x = opened(blob_db)
    x["blob"] = blob = Blob(b"one")
    manager.commit()
    manager.begin()
    with blob.open("w") as file:
        file.write(b"two")
    # The commit stores the blob with no savepoint and makes a ghost of it.
    # A data manager after the connection loads it at the snapshot from
    # before the transaction.
    reader = Reader(lambda: contents(blob), step, AFTER)
    manager.get().join(reader)
    manager.commit()
    assert reader.seen == [b"one"]
    # The next transaction appends to the file of the commit, or its commit
    # raises ConflictError: the read gave the old file with its old serial.
    manager.begin()
    with blob.open("a") as file:
        file.write(b"+three")
    try:
        manager.commit()
    except ConflictError:
        manager.abort()
        appended = False
    else:
        appended = True
    conn.close()
    with blob_db.transaction() as other:
        stored = contents(other.root()["x"]["blob"])
    assert stored == (b"two+three" if appended else b"two")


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


@pytest.mark.parametrize("ghost", [False, True], ids=["loaded", "ghost"])
def test_a_hot_object_that_the_commit_wrote_loads_without_a_lock_after_it(
    tmp_path, ghost
):
    storage = zoe.Storage(
        str(tmp_path / "store"), early_locks=True, early_lock_classes=[HOT]
    )
    db = ZODB.DB(storage)
    try:
        manager, conn, x = opened(db)
        x["a"] = 2
        manager.savepoint()
        if ghost:
            x._p_deactivate()
        calls = counted(storage)
        # The commit releases the lock of x. Another transaction can then
        # hold it, so a request of a data manager after the connection can
        # wait.
        reader = Reader(lambda: (x["a"], len(calls)), "tpc_finish", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [(2, 0)]
        # The next transaction loads x again, with its lock.
        manager.begin()
        assert x["a"] == 2
        assert calls == [[x._p_oid]]
        manager.abort()
        conn.close()
    finally:
        db.close()


def test_a_new_hot_object_that_loads_after_the_commit_loads_again_with_a_lock(
    tmp_path,
):
    storage = zoe.Storage(
        str(tmp_path / "store"), early_locks=True, early_lock_classes=[HOT]
    )
    db = ZODB.DB(storage)
    try:
        manager, conn, x = opened(db)
        x["child"] = PersistentMapping(a=1)
        manager.savepoint()
        oid = x["child"]._p_oid
        # The cache keeps a ghost only while another object refers to it.
        x._p_deactivate()
        conn.cacheMinimize()
        gc.collect()
        assert conn._cache.get(oid) is None
        reader = Reader(lambda: conn.get(oid)["a"], "tpc_finish", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [1]
        # The end of the transaction makes a ghost of the child, so the next
        # transaction loads it again, with its lock.
        calls = counted(storage)
        manager.begin()
        assert conn.get(oid)["a"] == 1
        assert calls == [[oid]]
        manager.abort()
        conn.close()
    finally:
        db.close()


def test_a_database_with_the_locking_connection_class_gets_the_fix(tmp_path, unpatched):
    # A ZOE storage puts the fix on `Connection` before the early locks. So
    # the methods of `LockingConnection` run the fix.
    storage = zoe.Storage(
        str(tmp_path / "store"), early_locks=True, early_lock_classes=[HOT]
    )
    db = LockingDB(storage)
    try:
        manager, conn, x = opened(db)
        assert type(conn) is zodb.LockingConnection
        x["child"] = new = PersistentMapping(a=1)
        x["a"] = 2
        manager.savepoint()
        new._p_deactivate()
        x._p_deactivate()
        reader = Reader(lambda: (new["a"], x["a"]), "tpc_vote", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [(1, 2)]
        assert zodb._SAVEPOINT not in conn.__dict__
        conn.close()
        assert committed(db)["a"] == 2
    finally:
        db.close()


def test_a_connection_class_that_skips_the_fix_keeps_no_savepoint_storage(
    tmp_path, unpatched
):
    # A call of `install` before a ZOE storage opens puts the early locks on
    # `Connection` first. The methods of `LockingConnection` then skip the
    # fix, so its commit keeps the stock reads.
    zodb.install()
    storage = zoe.Storage(
        str(tmp_path / "store"), early_locks=True, early_lock_classes=[HOT]
    )
    db = LockingDB(storage)
    try:
        manager, conn, x = opened(db)
        x["a"] = 2
        manager.savepoint()
        reader = Reader(lambda: zodb._SAVEPOINT in conn.__dict__, "tpc_vote", AFTER)
        manager.get().join(reader)
        manager.commit()
        assert reader.seen == [False]
        # The next transaction loads x from the storage, with its lock.
        calls = counted(storage)
        manager.begin()
        assert x["a"] == 2
        assert calls == [[x._p_oid]]
        manager.abort()
        conn.close()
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


# The end of a commit, and the step in which a data manager after the
# connection fails to give it, or None. A failed `commit` makes the
# transaction call `abort` of each data manager that did not vote, the
# connection too, and then `tpc_abort` of each. A failed vote makes it call
# `abort` of the failing data manager only, and then `tpc_abort` of each.
ENDS = [("tpc_finish", None), ("abort", "commit"), ("tpc_abort", "tpc_vote")]

# For a failed commit, the steps of the failing data manager after the
# connection, each with True when the connection still keeps its savepoint
# storage then.
KEPT = {
    "abort": [("abort", False), ("tpc_abort", False)],
    "tpc_abort": [("abort", True), ("tpc_abort", False)],
}


@pytest.mark.parametrize(("end", "failing"), ENDS, ids=[end for end, _ in ENDS])
def test_each_end_of_a_commit_closes_the_savepoint_storage(tmp_path, end, failing):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        manager, conn, x = opened(db)
        stores = []
        x["a"] = 2
        manager.savepoint()
        reader = Reader(
            lambda: stores.append(conn.__dict__.get(zodb._SAVEPOINT)), "commit", AFTER
        )
        manager.get().join(reader)
        if failing is None:
            manager.commit()
        else:
            failer = Failing(
                lambda: zodb._SAVEPOINT in conn.__dict__, failing, AFTER + AFTER
            )
            manager.get().join(failer)
            with pytest.raises(RuntimeError, match=f"the {failing} fails"):
                manager.commit()
            assert failer.seen == KEPT[end]
            manager.abort()
        [store] = stores
        assert store is not None
        assert store._file.closed
        assert zodb._SAVEPOINT not in conn.__dict__
        # A failed transaction leaves nothing in the cache.
        state = {"a": 2} if failing is None else {"a": 1}
        manager.begin()
        assert dict(x) == state
        manager.abort()
        conn.close()
        assert committed(db) == state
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
        new_transaction = conn.newTransaction
        poll = conn._normal_storage.poll_invalidations

        def counted_new_transaction(txn, sync=True):
            calls.append("newTransaction")
            return new_transaction(txn, sync)

        def counted_poll():
            calls.append("poll")
            return poll()

        conn.newTransaction = counted_new_transaction
        conn._normal_storage.poll_invalidations = counted_poll
        manager.begin()
        conn.root()["x"] = x = PersistentMapping(a=1)
        manager.commit()
        assert calls == ["newTransaction", "poll"]
        # The commit with a savepoint polls the storage once more. It calls
        # no `newTransaction`, so the early locks and the read sets do not
        # end the transaction in its commit.
        manager.begin()
        x["a"] = 2
        manager.savepoint()
        manager.commit()
        assert calls == ["newTransaction", "poll"] * 2 + ["poll"]
        conn.close()
    finally:
        db.close()


# Each patch of `Connection` in `zoe.zodb`: its class, its names, the name of
# the dictionary of the methods that it replaced and the name of its flag.
PATCHES = [
    (
        zodb._CommitConnection,
        zodb._COMMIT_NAMES,
        "_commit_replaced",
        "_commit_installed",
    ),
    (zodb.LockingConnection, zodb._NAMES, "_replaced", "_installed"),
    (zodb.ReadSetConnection, zodb._READ_NAMES, "_read_replaced", "_read_installed"),
]


@pytest.fixture
def unpatched(monkeypatch):
    """Put the methods of ZODB back on `Connection`, and mark each patch of
    `zoe.zodb` as not installed. Return the methods of ZODB that the fix
    replaces. The monkeypatch restores all at the end of the test."""
    replaced = {}
    for klass, names, saved, _ in PATCHES:
        for name in names:
            replaced[klass.__dict__[name]] = getattr(zodb, saved)[name]
    for name in {name for _, names, _, _ in PATCHES for name in names}:
        method = getattr(Connection, name)
        while method in replaced:
            method = replaced[method]
        monkeypatch.setattr(Connection, name, method)
    for _, _, saved, flag in PATCHES:
        monkeypatch.setattr(zodb, saved, dict(getattr(zodb, saved)))
        monkeypatch.setattr(zodb, flag, False)
    return {name: getattr(Connection, name) for name in zodb._COMMIT_NAMES}


def patched():
    """Return the methods of the fix."""
    return {name: zodb._CommitConnection.__dict__[name] for name in zodb._COMMIT_NAMES}


@pytest.mark.parametrize("kind", ["process", "native", "asyncio"])
def test_a_zoe_storage_installs_the_fix_once_when_it_opens(tmp_path, unpatched, kind):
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
    assert zodb._commit_replaced == unpatched


def test_an_unknown_zodb_keeps_the_stock_connection_and_logs_one_warning(
    tmp_path, unpatched, monkeypatch, caplog
):
    monkeypatch.setattr(zodb, "_zodb_version", lambda: "7.0")
    with caplog.at_level(logging.WARNING, logger="zoe.zodb"):
        zoe.Storage(str(tmp_path / "store")).close()
        zoe.Storage(str(tmp_path / "store")).close()
    assert {n: getattr(Connection, n) for n in zodb._COMMIT_NAMES} == unpatched
    warnings = [r for r in caplog.records if "ADR 0070" in r.getMessage()]
    assert len(warnings) == 1
    assert "ZODB 7.0" in warnings[0].getMessage()


def test_the_install_puts_the_keep_of_the_savepoint_storage_last(
    unpatched, monkeypatch
):
    # A commit on another thread can run while the install changes
    # `Connection`. When it keeps its savepoint storage, it runs the methods
    # that release it.
    names = []

    def recorded(obj, name, value):
        if obj is Connection:
            names.append(name)
        builtins.setattr(obj, name, value)

    monkeypatch.setattr(zodb, "setattr", recorded, raising=False)
    zodb._install_commit_reads()
    assert sorted(names) == sorted(zodb._COMMIT_NAMES)
    assert names[-1] == "_commit_savepoint"


@pytest.mark.parametrize(
    ("version", "known"),
    [
        ("5.8.1", False),
        ("6.0", True),
        ("6.0.1", True),
        ("6.0.2", False),
        ("6.1", True),
        ("6.2", True),
        ("6.3", True),
        ("6.4", True),
        ("6.4.dev0", False),
        ("6.4.1", False),
        ("6.5", True),
        ("6.5.1", True),
        ("6.5.2", False),
        ("6.6", False),
        ("7.0", False),
        (None, False),
        ("unknown", False),
    ],
)
def test_the_fix_knows_only_the_releases_whose_code_it_read(version, known):
    assert zodb._known_zodb(version) is known


def test_the_installed_zodb_is_a_release_that_the_fix_knows():
    # A new release of ZODB in a lock file fails this test. Read its
    # `Connection` first: when it holds the fix, remove the fix, else add
    # the release to the fix (ADR 0070).
    assert zodb._known_zodb(zodb._zodb_version())
