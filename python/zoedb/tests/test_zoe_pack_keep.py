"""Acceptance test of the marks of `zoe.Storage` and of the native client
(ADR 0066, section 7).

`keep_revision(oid, tid, owner, transaction)` marks a revision in a
transaction, so that a pack keeps its record and its blob:
`loadSerial` and `loadBlob` still read it after a pack past its tid, and an
unmarked revision beside it goes. `tid=None` names the record that the
transaction writes. `release_revision` removes the mark, and the next pack
removes the revision. A keep of a revision that is not there fails the vote
with `POSKeyError`. An owner of 0 or of more than 255 bytes raises
`ValueError`, and an owner that is not a str `TypeError`. A read-only
storage refuses both calls with `ReadOnlyError`. The asyncio mode of
`zoe.zeo.ClientStorage` and a server without the extension `marks` give
`Unsupported`.
"""

import os
import pickle
import tempfile
import time

import pytest
from support import TIMEOUT, ZERO, commit_one, native, record
from ZODB.Connection import TransactionMetaData
from ZODB.POSException import POSKeyError, ReadOnlyError, Unsupported

import zoe
import zoe.zeo
from zoe.testing import ZoeServer

OWNER = "versions"


def blob_record():
    """Return the record that ZODB writes for a blob."""
    return pickle.dumps((("ZODB.blob", "Blob"), None), 3) + pickle.dumps(None, 3)


def read(path):
    with open(path, "rb") as file:
        return file.read()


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


def marks(storage, *calls):
    """Run `calls`, each `(keep, oid, tid, owner)`, in one transaction of
    `storage`, and commit it. Return the tid."""
    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    try:
        for keep, oid, tid, owner in calls:
            call = storage.keep_revision if keep else storage.release_revision
            call(oid, tid, owner, txn)
        storage.tpc_vote(txn)
        return storage.tpc_finish(txn)
    except BaseException:
        storage.tpc_abort(txn)
        raise


def pack(storage):
    """Pack `storage` at its last tid."""
    storage.pack(time.time() + 3600, None)


def check_the_calls(storage):
    """Run the calls of the marks on `storage`, and check what a pack keeps."""
    # The pack needs the root object, oid 0.
    commit_one(storage, ZERO, ZERO, record("root"))
    # Three revisions of an object and two of a blob, which no reader
    # reaches.
    oid = storage.new_oid()
    first = commit_one(storage, oid, ZERO, record(1))
    second = commit_one(storage, oid, first, record(2))
    blob = storage.new_oid()
    old_blob = store_blob(storage, blob, ZERO, b"old blob")
    new_blob = store_blob(storage, blob, old_blob, b"new blob")

    # A mark of the first revision and of the old blob, and a mark with
    # `tid=None` of the record that the transaction writes.
    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    storage.keep_revision(oid, first, OWNER, txn)
    storage.keep_revision(blob, old_blob, OWNER, txn)
    storage.store(oid, second, record(3), "", txn)
    storage.keep_revision(oid, None, OWNER, txn)
    storage.tpc_vote(txn)
    third = storage.tpc_finish(txn)

    # A mark changes no read.
    assert storage.load(oid) == (record(3), third)
    pack(storage)
    assert storage.loadSerial(oid, first) == record(1)
    assert storage.loadSerial(oid, third) == record(3)
    with pytest.raises(POSKeyError):
        storage.loadSerial(oid, second)
    assert storage.loadSerial(blob, old_blob) == blob_record()
    assert read(storage.loadBlob(blob, old_blob)) == b"old blob"
    with pytest.raises(POSKeyError):
        storage.loadSerial(blob, new_blob)

    # A keep of a revision that is not there fails the vote.
    with pytest.raises(POSKeyError):
        marks(storage, (True, oid, second, OWNER))
    # A bad owner fails the call, or the vote of the native client.
    for owner, error in (("", ValueError), ("x" * 256, ValueError), (7, TypeError)):
        with pytest.raises(error):
            marks(storage, (True, oid, first, owner))

    # After the release, the next pack removes the revision and its blob.
    # A release of a mark that is not there is no error.
    marks(
        storage,
        (False, oid, first, OWNER),
        (False, oid, second, OWNER),
        (False, blob, old_blob, OWNER),
    )
    pack(storage)
    with pytest.raises(POSKeyError):
        storage.loadSerial(oid, first)
    with pytest.raises(POSKeyError):
        storage.loadSerial(blob, old_blob)
    assert storage.loadSerial(oid, third) == record(3)


def test_the_calls_on_zoe_storage(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"))
    try:
        check_the_calls(storage)
    finally:
        storage.close()


def test_the_calls_on_the_native_client(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        # The blob calls of the native client need a blob cache.
        remote = native(server, blob_dir=str(tmp_path / "blobs"))
        try:
            assert "marks" in remote._info["extensions"]
            check_the_calls(remote)
        finally:
            remote.close()


def test_a_read_only_storage_refuses_the_calls(tmp_path):
    path = str(tmp_path / "store")
    writer = zoe.Storage(path)
    oid = writer.new_oid()
    tid = commit_one(writer, oid, ZERO, record(1))
    writer.close()

    reader = zoe.Storage(path, read_only=True)
    try:
        txn = TransactionMetaData()
        for call in (reader.keep_revision, reader.release_revision):
            with pytest.raises(ReadOnlyError):
                call(oid, tid, OWNER, txn)
    finally:
        reader.close()


def test_a_read_only_native_client_is_refused_at_the_vote(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        writer = native(server)
        reader = native(server, read_only=True)
        try:
            oid = writer.new_oid()
            tid = commit_one(writer, oid, ZERO, record(1))
            for keep in (True, False):
                with pytest.raises(ReadOnlyError):
                    marks(reader, (keep, oid, tid, OWNER))
        finally:
            writer.close()
            reader.close()


def test_the_asyncio_mode_has_no_marks(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        asyncio = zoe.zeo.ClientStorage(
            server.address, storage="1", native=False, wait_timeout=TIMEOUT
        )
        try:
            assert "marks" not in asyncio._info["extensions"]
            for call in (asyncio.keep_revision, asyncio.release_revision):
                with pytest.raises(Unsupported):
                    call(b"\0" * 8, b"\0" * 8, OWNER, None)
        finally:
            asyncio.close()


def test_a_server_without_the_extension_gives_unsupported(tmp_path):
    import ZEO

    # The native client speaks msgpack only.
    address, stop = ZEO.server(
        path=str(tmp_path / "Data.fs"), zeo_conf={"msgpack": "true"}
    )
    try:
        remote = native(address)
        try:
            meta = TransactionMetaData()
            remote.tpc_begin(meta)
            try:
                with pytest.raises(Unsupported):
                    remote.keep_revision(b"\0" * 8, None, OWNER, meta)
                with pytest.raises(Unsupported):
                    remote.release_revision(b"\0" * 8, b"\0" * 8, OWNER, meta)
            finally:
                remote.tpc_abort(meta)
        finally:
            remote.close()
    finally:
        stop()
