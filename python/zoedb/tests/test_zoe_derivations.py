"""Acceptance test of the derivations of `zoe.Storage`, of the native client
and of `zoe.derivations` (ADR 0064, sections 6 to 9 and 11).

A derivation is a value that the store keeps for one record, under a kind
and a name, outside any transaction. `zoe.Storage` and the native mode of
`zoe.zeo.ClientStorage` give `derivation_put`, `derivation_get`,
`derivation_list`, `derivation_delete`, `derivation_drop` and
`derivations_supported()`. `zoe.derivations` gives the same calls for a
storage, and raises `Unsupported` for a storage without derivations: the
asyncio mode, a stock client, a `DemoStorage`. The calls run from several
threads at once; on a free-threaded build, a child interpreter runs them
with the GIL off.
"""

import os
import pathlib
import subprocess
import sys
import sysconfig
import textwrap

import pytest
from support import TIMEOUT, ZERO, client, commit_one, native, record
from ZODB.DemoStorage import DemoStorage
from ZODB.MappingStorage import MappingStorage
from ZODB.POSException import ReadOnlyError, Unsupported

import zoe
import zoe.derivations
import zoe.zeo
from zoe.testing import ZoeServer

FREE_THREADED = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))

# A value of three parts of the store.
LARGE = bytes(range(256)) * 274


@pytest.fixture
def storage(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"))
    yield storage
    storage.close()


def new_record(storage):
    """Commit a new record through `storage`. Return its oid and its tid."""
    oid = storage.new_oid()
    return oid, commit_one(storage, oid, ZERO, record("image"))


def check_the_calls(storage):
    """Run each call of the derivations on `storage`, and check the
    replies."""
    assert storage.derivations_supported() is True
    oid, tid = new_record(storage)
    storage.derivation_put(oid, tid, "thumb", b"large", LARGE, keep=86400)
    storage.derivation_put(oid, tid, "thumb", b"empty", b"")
    storage.derivation_put(oid, tid, "thumb", "petite-é".encode(), b"small", None)
    assert storage.derivation_get(oid, tid, "thumb", b"large") == LARGE
    assert storage.derivation_get(oid, tid, "thumb", b"empty") == b""
    assert storage.derivation_get(oid, tid, "thumb", b"none") is None
    assert storage.derivation_get(oid, tid, "other", b"large") is None
    assert storage.derivation_list(oid, "thumb") == [
        (tid, b"empty", 0),
        (tid, b"large", len(LARGE)),
        (tid, "petite-é".encode(), 5),
    ]
    assert storage.derivation_list(oid, "other") == []

    # A put replaces the value of its key.
    storage.derivation_put(oid, tid, "thumb", b"empty", b"full")
    assert storage.derivation_get(oid, tid, "thumb", b"empty") == b"full"

    # The values of an older record stay, under their own tid.
    newer = commit_one(storage, oid, tid, record("edited"))
    assert storage.derivation_get(oid, newer, "thumb", b"large") is None
    storage.derivation_put(oid, newer, "thumb", b"large", b"new")
    assert [entry[:2] for entry in storage.derivation_list(oid, "thumb")] == [
        (newer, b"large"),
        (tid, b"empty"),
        (tid, b"large"),
        (tid, "petite-é".encode()),
    ]

    storage.derivation_delete(oid, tid, "thumb", b"empty")
    assert storage.derivation_get(oid, tid, "thumb", b"empty") is None
    storage.derivation_delete(oid, tid, "thumb", b"empty")
    assert storage.derivation_drop("thumb", 2) == 2
    assert storage.derivation_drop("thumb") == 1
    assert storage.derivation_drop("thumb") == 0
    assert storage.derivation_list(oid, "thumb") == []

    # The errors of the arguments.
    other = storage.new_oid()
    with pytest.raises(ValueError):
        storage.derivation_put(other, tid, "thumb", b"large", b"x")
    with pytest.raises(ValueError):
        storage.derivation_put(oid, tid, "thumb", b"\xff", b"x")
    with pytest.raises(ValueError):
        storage.derivation_put(oid, tid, "thumb", b"large", b"x", keep=-1)
    with pytest.raises(TypeError):
        storage.derivation_put(oid, tid, "thumb", b"large", b"x", keep=True)
    with pytest.raises(TypeError):
        storage.derivation_put(oid, tid, "thumb", b"large", b"x", keep=1.5)
    with pytest.raises(ValueError):
        storage.derivation_get(oid, tid, "", b"large")
    with pytest.raises(ValueError):
        storage.derivation_get(oid[:4], tid, "thumb", b"large")
    with pytest.raises(ValueError):
        storage.derivation_drop("thumb", -1)
    assert storage.derivation_list(oid, "thumb") == []


def test_the_calls_on_zoe_storage(storage):
    check_the_calls(storage)


def test_the_calls_on_the_native_client(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        remote = native(server)
        try:
            assert "derivations" in remote._info["extensions"]
            check_the_calls(remote)
        finally:
            remote.close()


def test_a_put_is_outside_any_transaction(storage):
    from ZODB.Connection import TransactionMetaData

    oid, tid = new_record(storage)
    meta = TransactionMetaData()
    storage.tpc_begin(meta)
    storage.store(oid, tid, record("staged"), "", meta)
    # A put during a transaction of the same thread, and an abort.
    storage.derivation_put(oid, tid, "thumb", b"large", b"value")
    storage.tpc_abort(meta)
    assert storage.derivation_get(oid, tid, "thumb", b"large") == b"value"
    # A put commits no transaction.
    assert storage.lastTransaction() == tid


def test_a_read_only_storage_refuses_the_writes(tmp_path):
    path = str(tmp_path / "store")
    writer = zoe.Storage(path)
    oid, tid = new_record(writer)
    writer.derivation_put(oid, tid, "thumb", b"large", b"value")
    writer.close()

    reader = zoe.Storage(path, read_only=True)
    try:
        with pytest.raises(ReadOnlyError):
            reader.derivation_put(oid, tid, "thumb", b"other", b"x")
        with pytest.raises(ReadOnlyError):
            reader.derivation_delete(oid, tid, "thumb", b"large")
        with pytest.raises(ReadOnlyError):
            reader.derivation_drop("thumb")
        # The value is durable after the close, and the reads work.
        assert reader.derivation_get(oid, tid, "thumb", b"large") == b"value"
        assert reader.derivation_list(oid, "thumb") == [(tid, b"large", 5)]
    finally:
        reader.close()


def test_a_read_only_native_client_is_refused_the_writes(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        writer = native(server)
        reader = native(server, read_only=True)
        try:
            oid, tid = new_record(writer)
            writer.derivation_put(oid, tid, "thumb", b"large", b"value")
            with pytest.raises(ReadOnlyError):
                reader.derivation_put(oid, tid, "thumb", b"other", b"x")
            with pytest.raises(ReadOnlyError):
                reader.derivation_delete(oid, tid, "thumb", b"large")
            with pytest.raises(ReadOnlyError):
                reader.derivation_drop("thumb")
            assert reader.derivation_get(oid, tid, "thumb", b"large") == b"value"
        finally:
            writer.close()
            reader.close()


def test_zoe_derivations_takes_a_storage(storage):
    oid, tid = new_record(storage)
    zoe.derivations.put(storage, oid, tid, "thumb", "large", b"value", keep=60)
    assert zoe.derivations.get(storage, oid, tid, "thumb", "large") == b"value"
    assert zoe.derivations.get(storage, oid, tid, "thumb", b"large") == b"value"
    assert zoe.derivations.list(storage, oid, "thumb") == [(tid, b"large", 5)]
    zoe.derivations.delete(storage, oid, tid, "thumb", "large")
    assert zoe.derivations.get(storage, oid, tid, "thumb", "large") is None
    zoe.derivations.put(storage, oid, tid, "thumb", "large", b"value")
    assert zoe.derivations.drop(storage, "thumb") == 1

    # A storage without derivations, a `DemoStorage` over a ZOE storage too.
    for other in (MappingStorage(), DemoStorage(base=storage)):
        with pytest.raises(Unsupported):
            zoe.derivations.get(other, oid, tid, "thumb", "large")
        with pytest.raises(Unsupported):
            zoe.derivations.put(other, oid, tid, "thumb", "large", b"value")


def test_the_asyncio_mode_and_a_stock_client_have_no_derivations(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        stock = client(server)
        asyncio = zoe.zeo.ClientStorage(
            server.address, storage="1", native=False, wait_timeout=TIMEOUT
        )
        try:
            oid, tid = new_record(asyncio)
            assert asyncio.derivations_supported() is False
            assert "derivations" not in asyncio._info["extensions"]
            with pytest.raises(Unsupported):
                asyncio.derivation_get(oid, tid, "thumb", b"large")
            for storage in (stock, asyncio):
                with pytest.raises(Unsupported):
                    zoe.derivations.put(storage, oid, tid, "thumb", "large", b"x")
                with pytest.raises(Unsupported):
                    zoe.derivations.list(storage, oid, "thumb")
        finally:
            stock.close()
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
            oid, tid = new_record(remote)
            assert remote.derivations_supported() is False
            with pytest.raises(Unsupported):
                remote.derivation_get(oid, tid, "thumb", b"large")
            with pytest.raises(Unsupported):
                remote.derivation_put(oid, tid, "thumb", b"large", b"x")
            with pytest.raises(Unsupported):
                zoe.derivations.get(remote, oid, tid, "thumb", "large")
        finally:
            remote.close()
    finally:
        stop()


def test_the_calls_run_from_several_threads(tmp_path):
    # The child runs the calls from 8 threads at once, on `zoe.Storage`
    # and on the native client. On a free-threaded build it runs with the
    # GIL off.
    child = textwrap.dedent(
        """
        import sys
        import sysconfig
        import threading

        import zoe
        import zoe.testing
        from support import ZERO, commit_one, record

        THREADS = 8
        ROUNDS = 20

        def run(storage):
            oids = [storage.new_oid() for _ in range(THREADS)]
            tids = [
                commit_one(storage, oid, ZERO, record(n))
                for n, oid in enumerate(oids)
            ]
            barrier = threading.Barrier(THREADS)
            errors = []

            def work(n):
                oid, tid = oids[n], tids[n]
                barrier.wait()
                try:
                    for i in range(ROUNDS):
                        name = str(i).encode()
                        value = bytes([n, i]) * (1000 * (i % 3) + 1)
                        storage.derivation_put(oid, tid, "thumb", name, value, keep=60)
                        assert storage.derivation_get(oid, tid, "thumb", name) == value
                        # Another thread works on a shared oid of its own kind.
                        shared = storage.derivation_get(oids[0], tids[0], "thumb", b"0")
                        assert shared is None or shared[0] == 0
                    listed = storage.derivation_list(oid, "thumb")
                    assert sorted(name for _, name, _ in listed) == sorted(
                        str(i).encode() for i in range(ROUNDS)
                    )
                    for i in range(0, ROUNDS, 2):
                        storage.derivation_delete(oid, tid, "thumb", str(i).encode())
                except Exception as error:
                    errors.append(error)
                    barrier.abort()

            threads = [threading.Thread(target=work, args=(n,)) for n in range(THREADS)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            assert not errors, errors
            for oid in oids:
                assert len(storage.derivation_list(oid, "thumb")) == ROUNDS // 2
            removed = 0
            while (dropped := storage.derivation_drop("thumb", 7)):
                removed += dropped
            assert removed == THREADS * ROUNDS // 2

        storage = zoe.Storage(sys.argv[1])
        run(storage)
        storage.close()
        remote = zoe.testing.native_client(
            (sys.argv[2], int(sys.argv[3])), storage="1", wait_timeout=30
        )
        run(remote)
        remote.close()
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            assert not sys._is_gil_enabled()
        print("ok")
        """
    )
    flags = ["-X", "gil=0"] if FREE_THREADED else []
    # The child imports `support` from the directory of this module.
    tests = str(pathlib.Path(__file__).parent)
    path = os.pathsep.join(filter(None, [tests, os.environ.get("PYTHONPATH")]))
    with ZoeServer(str(tmp_path / "served")) as server:
        host, port = server.address
        result = subprocess.run(
            [
                sys.executable,
                *flags,
                "-c",
                child,
                str(tmp_path / "store"),
                host,
                str(port),
            ],
            capture_output=True,
            text=True,
            timeout=300,
            env={**os.environ, "PYTHONPATH": path},
        )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
