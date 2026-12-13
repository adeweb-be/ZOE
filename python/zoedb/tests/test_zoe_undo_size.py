"""Acceptance test of the key `size` in the entries of `undoLog` and
`undoInfo`, in process, on a fork, and through `zoe serve` with the stock
client of ZEO and with the native client.

`size` is the length of the transaction record of FileStorage: the same
transactions give the same `size` in ZOE and in FileStorage. A transaction
that writes more bytes has a larger `size`. A key `size` of the extension
replaces it, as in FileStorage.
"""

import pytest
from ZODB.Connection import TransactionMetaData
from ZODB.FileStorage import FileStorage
from ZODB.tests.MinPO import MinPO
from ZODB.tests.StorageTestBase import zodb_pickle
from ZODB.utils import z64

import zoe
import zoe.testing
from zoe.testing import ZoeServer

TIMEOUT = 30
MODES = ("in-process", "fork", "zeo-client", "native-client")
WRITES = ("small", "large", "delete")


def commit(storage, description, stores=(), deletes=(), extension=None):
    """Commit one transaction of `stores`, pairs of an oid and a value of
    a new object, and `deletes`, pairs of an oid and its serial. Return
    its tid."""
    txn = TransactionMetaData(
        user=b"a user", description=description.encode(), extension=extension or {}
    )
    storage.tpc_begin(txn)
    for oid, value in stores:
        storage.store(oid, z64, zodb_pickle(MinPO(value)), "", txn)
    for oid, serial in deletes:
        storage.deleteObject(oid, serial, txn)
    storage.tpc_vote(txn)
    return storage.tpc_finish(txn)


def write(storage, then=None):
    """Commit the transactions `small`, `large`, `delete` and `own` into
    `storage`. `then(storage)` gives the storage of the commits after
    `small`. Return the last storage."""
    a, b, c, d = (storage.new_oid() for _ in range(4))
    small = commit(storage, "small", stores=[(a, 1)])
    if then is not None:
        storage = then(storage)
    commit(storage, "large", stores=[(b, "x" * 10_000), (c, 2)])
    commit(storage, "delete", deletes=[(a, small)])
    commit(storage, "own", stores=[(d, 3)], extension={"size": "its own"})
    return storage


def by_description(entries):
    return {entry["description"].decode(): entry for entry in entries}


@pytest.fixture(scope="module")
def filestorage_sizes(tmp_path_factory):
    """The `size` that FileStorage gives each transaction of `write`."""
    storage = FileStorage(str(tmp_path_factory.mktemp("fs") / "Data.fs"))
    try:
        write(storage)
        entries = by_description(storage.undoLog(0, 10))
    finally:
        storage.close()
    assert entries["own"]["size"] == "its own"
    return {name: entries[name]["size"] for name in WRITES}


@pytest.fixture
def written(tmp_path):
    """Return a storage in `mode` that holds the transactions of
    `write`."""
    opened = []
    servers = []

    def open_storage(mode):
        path = str(tmp_path / f"store-{mode}")
        if mode in ("in-process", "fork"):
            storage = zoe.Storage(path)
        else:
            server = ZoeServer(path).start(TIMEOUT)
            servers.append(server)
            kw = dict(storage="1", wait_timeout=TIMEOUT)
            if mode == "zeo-client":
                from ZEO.ClientStorage import ClientStorage

                storage = ClientStorage(server.address, **kw)
            else:
                storage = zoe.testing.native_client(server.address, **kw)
        opened.append(storage)

        def fork(base):
            forked = zoe.testing.fork(base)
            opened.append(forked)
            return forked

        return write(storage, fork if mode == "fork" else None)

    yield open_storage
    for storage in reversed(opened):
        storage.close()
    for server in servers:
        server.kill()


@pytest.mark.parametrize("mode", MODES)
def test_each_entry_of_the_undo_log_holds_the_size_of_filestorage(
    written, filestorage_sizes, mode
):
    storage = written(mode)
    for entries in (storage.undoLog(0, 10), storage.undoInfo(0, 10)):
        entries = by_description(entries)
        assert set(entries) == {*WRITES, "own"}
        sizes = {name: entries[name]["size"] for name in WRITES}
        for size in sizes.values():
            assert type(size) is int
        assert sizes["large"] > sizes["small"] > 0
        assert sizes == filestorage_sizes
        # The key of the extension replaces the size, as in FileStorage.
        assert entries["own"]["size"] == "its own"


@pytest.mark.parametrize("mode", MODES)
def test_undo_info_matches_a_specification_with_the_size(
    written, filestorage_sizes, mode
):
    storage = written(mode)
    size = filestorage_sizes["large"]
    (entry,) = storage.undoInfo(0, 10, {"description": b"large"})
    assert entry["size"] == size
    (entry,) = storage.undoInfo(0, 10, {"size": size})
    assert entry["description"] == b"large"
    assert len(storage.undoInfo(0, 10, {"size": size + 1})) == 0


@pytest.mark.parametrize("mode", ("in-process", "fork"))
def test_a_filter_of_undo_log_reads_the_size(written, filestorage_sizes, mode):
    storage = written(mode)
    size = filestorage_sizes["large"]
    (entry,) = storage.undoLog(0, 10, lambda entry: entry["size"] == size)
    assert entry["description"] == b"large"
