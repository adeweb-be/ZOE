"""Acceptance test of the outbox of `zoe.Storage`, of the native client and
of `zoe.outbox` (ADR 0064, sections 1 to 4, 9 and 11).

A message commits or aborts with its transaction. A named consumer of a
topic subscribes, reads the messages after its position and acknowledges
the tid of the last message that it handled. `zoe.Storage` and the native
mode of `zoe.zeo.ClientStorage` give `outbox_put`, `outbox_subscribe`,
`outbox_read`, `outbox_acknowledge`, `outbox_unsubscribe` and
`outbox_supported()`. `zoe.outbox` gives `put` for a connection and
`Consumer` for a storage, and raises `Unsupported` for a storage without
the outbox: the asyncio mode, a stock client, a server without the
extension, a `DemoStorage`. A message staged in a transaction that aborts
is never delivered.

A transaction stages at most 1,000 messages and 1 MiB of payloads, and a
read gives whole transactions only (the amendment of ADR 0064).
"""

import contextlib
import logging
import threading
import time

import pytest
import transaction
from support import TIMEOUT, ZERO, client, commit_one, native, record
from ZODB import DB
from ZODB.Connection import TransactionMetaData
from ZODB.DemoStorage import DemoStorage
from ZODB.MappingStorage import MappingStorage
from ZODB.POSException import ReadOnlyError, StorageError, Unsupported

import zoe
import zoe.kv
import zoe.outbox
import zoe.zeo
from zoe.storage import ConsumerDropped
from zoe.testing import ZoeServer


@pytest.fixture
def storage(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"))
    yield storage
    storage.close()


def commit_messages(storage, *messages, abort=False):
    """Stage `messages`, each `(topic, payload)`, in one transaction of
    `storage`, and commit it, or abort it with `abort`. Return the tid of
    the commit."""
    meta = TransactionMetaData()
    storage.tpc_begin(meta)
    try:
        for topic, payload in messages:
            storage.outbox_put(topic, payload, meta)
        if abort:
            storage.tpc_abort(meta)
            return None
        storage.tpc_vote(meta)
        return storage.tpc_finish(meta)
    except BaseException:
        storage.tpc_abort(meta)
        raise


def check_the_calls(storage):
    """Run each call of the outbox on `storage`, and check the replies."""
    assert storage.outbox_supported() is True
    start = storage.lastTransaction()
    assert storage.outbox_subscribe(b"jobs", b"mailer") == start
    # A second subscribe of a live consumer keeps its position.
    assert storage.outbox_subscribe(b"jobs", b"mailer") == start

    # The index of a message is its place among all the messages of its
    # transaction.
    first = commit_messages(
        storage, (b"jobs", b"a"), (b"other", b"x"), (b"jobs", "é".encode())
    )
    assert storage.outbox_read(b"jobs", b"mailer") == [
        (first, 0, b"a"),
        (first, 2, "é".encode()),
    ]
    # A read gives whole transactions: the first one comes whole, also past
    # the limit.
    assert storage.outbox_read(b"jobs", b"mailer", None, 1) == [
        (first, 0, b"a"),
        (first, 2, "é".encode()),
    ]
    assert storage.outbox_read(b"jobs", b"mailer", after=first) == []

    # A message of an aborted transaction is never delivered.
    commit_messages(storage, (b"jobs", b"aborted"), abort=True)
    second = commit_messages(storage, (b"jobs", b"b"))
    assert [m[2] for m in storage.outbox_read(b"jobs", b"mailer")] == [
        b"a",
        "é".encode(),
        b"b",
    ]

    # A read does not move the position; an acknowledgement does, and
    # never back.
    assert storage.outbox_acknowledge(b"jobs", b"mailer", first) == first
    assert storage.outbox_read(b"jobs", b"mailer") == [(second, 0, b"b")]
    assert storage.outbox_acknowledge(b"jobs", b"mailer", start) == first
    assert storage.outbox_acknowledge(b"jobs", b"mailer", second) == second
    assert storage.outbox_read(b"jobs", b"mailer") == []

    # A consumer that subscribes later gets the messages of the later
    # commits only.
    assert storage.outbox_subscribe(b"jobs", b"indexer") == second
    third = commit_messages(storage, (b"jobs", b"c"))
    assert storage.outbox_read(b"jobs", b"indexer") == [(third, 0, b"c")]
    assert storage.outbox_read(b"jobs", b"mailer") == [(third, 0, b"c")]

    # The errors of the arguments.
    with pytest.raises(ValueError):
        storage.outbox_read(b"jobs", b"nobody")
    with pytest.raises(ValueError):
        storage.outbox_read(b"\xff", b"mailer")
    with pytest.raises(ValueError):
        storage.outbox_read(b"jobs", b"mailer", None, 0)
    with pytest.raises(ValueError):
        storage.outbox_read(b"jobs", b"mailer", b"\x00" * 4)
    with pytest.raises(ValueError):
        storage.outbox_acknowledge(b"jobs", b"mailer", b"\xff" * 8)

    storage.outbox_unsubscribe(b"jobs", b"indexer")
    storage.outbox_unsubscribe(b"jobs", b"indexer")
    with pytest.raises(ValueError):
        storage.outbox_read(b"jobs", b"indexer")
    assert storage.outbox_read(b"jobs", b"mailer") == [(third, 0, b"c")]


def test_the_calls_on_zoe_storage(storage):
    check_the_calls(storage)


def test_the_calls_on_the_native_client(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        remote = native(server)
        try:
            assert "outbox" in remote._info["extensions"]
            check_the_calls(remote)
        finally:
            remote.close()


def test_zoe_storage_refuses_a_bad_message_at_the_call(storage):
    meta = TransactionMetaData()
    storage.tpc_begin(meta)
    try:
        with pytest.raises(ValueError):
            storage.outbox_put(b"", b"x", meta)
        with pytest.raises(ValueError):
            storage.outbox_put(b"\xff", b"x", meta)
        with pytest.raises(ValueError):
            storage.outbox_put(b"jobs", b"x" * ((1 << 20) + 1), meta)
    finally:
        storage.tpc_abort(meta)


def zodb_round(db, payloads, abort=False, value=None):
    """Put `payloads` on the topic `jobs` through `zoe.outbox.put` in one
    ZODB transaction, with a change of the root when `value` is given, and
    commit it or abort it."""
    tm = transaction.TransactionManager()
    connection = db.open(tm)
    try:
        tm.begin()
        if value is not None:
            connection.root()["value"] = value
        for payload in payloads:
            zoe.outbox.put(connection, "jobs", payload)
        if abort:
            tm.abort()
        else:
            tm.commit()
    finally:
        connection.close()


def check_zoe_outbox(storage):
    """Run `zoe.outbox` on `storage` through a ZODB database."""
    db = DB(storage)
    try:
        consumer = zoe.outbox.Consumer(storage, "jobs", "mailer")
        assert repr(consumer) == "<Consumer b'mailer' of b'jobs'>"
        position = consumer.subscribe()

        # A message staged in a transaction that aborts is not delivered.
        zodb_round(db, [b"lost"], abort=True)
        # The messages commit with the objects of their transaction.
        zodb_round(db, [b"one", b"two"], value=1)
        tid = storage.lastTransaction()
        assert tid > position
        assert consumer.read() == [(tid, 0, b"one"), (tid, 1, b"two")]
        # A transaction that changes no object commits its messages too.
        zodb_round(db, [b"three"])
        alone = storage.lastTransaction()
        assert alone > tid
        assert consumer.read(after=tid) == [(alone, 0, b"three")]

        # A savepoint rollback drops the later messages.
        tm = transaction.TransactionManager()
        connection = db.open(tm)
        tm.begin()
        zoe.outbox.put(connection, "jobs", b"kept")
        savepoint = tm.savepoint()
        zoe.outbox.put(connection, "jobs", b"dropped")
        savepoint.rollback()
        tm.commit()
        connection.close()
        assert consumer.read(after=alone) == [(storage.lastTransaction(), 0, b"kept")]

        # A namespace write and a message of a transaction that changes no
        # object commit in one transaction.
        tm = transaction.TransactionManager()
        connection = db.open(tm)
        tm.begin()
        zoe.kv.Namespace(connection, "durable", "space").set("key", b"value")
        zoe.outbox.put(connection, "jobs", b"with a key")
        before = storage.lastTransaction()
        tm.commit()
        connection.close()
        both = storage.lastTransaction()
        connection = db.open()
        assert both == zoe.kv.Namespace(connection, "durable", "space").generation()
        connection.close()
        assert consumer.read(after=before) == [(both, 0, b"with a key")]

        assert consumer.acknowledge(both) == both
        assert consumer.read() == []
        consumer.unsubscribe()
        with pytest.raises(ValueError):
            consumer.read()

        # The arguments of `put`.
        connection = db.open()
        with pytest.raises(TypeError):
            zoe.outbox.put(connection, "jobs", "text")
        with pytest.raises(ValueError):
            zoe.outbox.put(connection, "", b"x")
        with pytest.raises(ValueError):
            zoe.outbox.put(connection, "jobs", b"x" * (zoe.outbox.MAX_PAYLOAD + 1))
        with pytest.raises(TypeError):
            zoe.outbox.Consumer(storage, 1, "mailer")
        transaction.abort()
        connection.close()
    finally:
        db.close()


def test_zoe_outbox_on_zoe_storage(tmp_path):
    check_zoe_outbox(zoe.Storage(str(tmp_path / "store")))


def test_zoe_outbox_on_the_native_client(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        check_zoe_outbox(native(server))


def test_a_consumer_reads_again_from_its_position_after_a_reopen(tmp_path):
    path = str(tmp_path / "store")
    storage = zoe.Storage(path)
    storage.outbox_subscribe(b"jobs", b"mailer")
    first = commit_messages(storage, (b"jobs", b"a"))
    second = commit_messages(storage, (b"jobs", b"b"))
    storage.outbox_acknowledge(b"jobs", b"mailer", first)
    storage.close()

    storage = zoe.Storage(path)
    try:
        assert storage.outbox_read(b"jobs", b"mailer") == [(second, 0, b"b")]
        assert storage.outbox_subscribe(b"jobs", b"mailer") == first
    finally:
        storage.close()


def test_the_sweep_removes_the_passed_messages_and_drops_a_late_consumer(
    tmp_path, caplog
):
    path = str(tmp_path / "store")
    storage = zoe.Storage(path, outbox_max_age=0)
    try:
        storage.outbox_subscribe(b"jobs", b"fast")
        storage.outbox_subscribe(b"jobs", b"late")
        tid = commit_messages(storage, (b"jobs", b"a"))
        storage.outbox_acknowledge(b"jobs", b"fast", tid)
        # The time of the tid passes.
        time.sleep(0.01)
        with caplog.at_level(logging.WARNING, logger="zoe.storage"):
            # The message is older than 0 seconds: the step drops the late
            # consumer. The message that only it held goes at a later step.
            assert storage._sweep_step() == 0
        assert "'late'" in caplog.text and "'jobs'" in caplog.text
        with pytest.raises(ConsumerDropped, match="late"):
            storage.outbox_read(b"jobs", b"late")
        with pytest.raises(ConsumerDropped):
            storage.outbox_acknowledge(b"jobs", b"late", tid)
    finally:
        storage.close()

    # A step removes a message after the fold of the write-ahead log, and
    # the close folds the whole log. The consumer stays dropped.
    storage = zoe.Storage(path, outbox_max_age=0)
    try:
        assert storage._sweep_step() == 1
        assert storage.outbox_read(b"jobs", b"fast") == []
        with pytest.raises(ConsumerDropped, match="late"):
            storage.outbox_read(b"jobs", b"late")

        # A subscribe makes the consumer live again at the last commit, and
        # logs it.
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="zoe.storage"):
            assert storage.outbox_subscribe(b"jobs", b"late") == tid
        assert "live again" in caplog.text
        assert storage.outbox_read(b"jobs", b"late") == []
    finally:
        storage.close()


def test_a_read_only_storage_refuses_the_writes(tmp_path):
    path = str(tmp_path / "store")
    writer = zoe.Storage(path)
    writer.outbox_subscribe(b"jobs", b"mailer")
    tid = commit_messages(writer, (b"jobs", b"a"))
    writer.close()

    reader = zoe.Storage(path, read_only=True)
    try:
        with pytest.raises(ReadOnlyError):
            reader.outbox_subscribe(b"jobs", b"other")
        with pytest.raises(ReadOnlyError):
            reader.outbox_acknowledge(b"jobs", b"mailer", tid)
        with pytest.raises(ReadOnlyError):
            reader.outbox_unsubscribe(b"jobs", b"mailer")
        with pytest.raises(ReadOnlyError):
            reader.tpc_begin(TransactionMetaData())
        assert reader.outbox_read(b"jobs", b"mailer") == [(tid, 0, b"a")]
    finally:
        reader.close()


def test_a_read_only_native_client_is_refused_the_writes(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        writer = native(server)
        reader = native(server, read_only=True)
        try:
            writer.outbox_subscribe(b"jobs", b"mailer")
            tid = commit_messages(writer, (b"jobs", b"a"))
            with pytest.raises(ReadOnlyError):
                reader.outbox_subscribe(b"jobs", b"other")
            with pytest.raises(ReadOnlyError):
                reader.outbox_acknowledge(b"jobs", b"mailer", tid)
            with pytest.raises(ReadOnlyError):
                reader.outbox_unsubscribe(b"jobs", b"mailer")
            assert reader.outbox_read(b"jobs", b"mailer") == [(tid, 0, b"a")]
        finally:
            writer.close()
            reader.close()


def test_a_storage_without_the_outbox_gives_unsupported(storage):
    db = DB(DemoStorage(base=storage))
    try:
        connection = db.open()
        with pytest.raises(Unsupported):
            zoe.outbox.put(connection, "jobs", b"x")
        connection.close()
    finally:
        db.close()
    for other in (MappingStorage(), DemoStorage(base=storage)):
        with pytest.raises(Unsupported):
            zoe.outbox.Consumer(other, "jobs", "mailer")


def test_the_asyncio_mode_and_a_stock_client_have_no_outbox(tmp_path):
    with ZoeServer(str(tmp_path / "store")) as server:
        stock = client(server)
        asyncio = zoe.zeo.ClientStorage(
            server.address, storage="1", native=False, wait_timeout=TIMEOUT
        )
        try:
            assert asyncio.outbox_supported() is False
            assert "outbox" not in asyncio._info["extensions"]
            with pytest.raises(Unsupported):
                asyncio.outbox_read(b"jobs", b"mailer")
            with pytest.raises(Unsupported):
                asyncio.outbox_put(b"jobs", b"x", None)
            for storage in (stock, asyncio):
                with pytest.raises(Unsupported):
                    zoe.outbox.Consumer(storage, "jobs", "mailer")
                db = DB(storage)
                try:
                    connection = db.open()
                    with pytest.raises(Unsupported):
                        zoe.outbox.put(connection, "jobs", b"x")
                    connection.close()
                finally:
                    db.close()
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
            assert remote.outbox_supported() is False
            with pytest.raises(Unsupported):
                remote.outbox_subscribe(b"jobs", b"mailer")
            with pytest.raises(Unsupported):
                remote.outbox_read(b"jobs", b"mailer")
            meta = TransactionMetaData()
            remote.tpc_begin(meta)
            try:
                with pytest.raises(Unsupported):
                    remote.outbox_put(b"jobs", b"x", meta)
            finally:
                remote.tpc_abort(meta)
            with pytest.raises(Unsupported):
                zoe.outbox.Consumer(remote, "jobs", "mailer")
        finally:
            remote.close()
    finally:
        stop()


@pytest.mark.parametrize("kind", ["in-process", "native"])
def test_writers_and_a_consumer_on_several_threads(tmp_path, kind):
    # Four threads commit messages while a consumer thread reads and
    # acknowledges them. The consumer gets each message once, in commit
    # order, since it acknowledges each read before the next.
    writers, rounds = 4, 10
    with contextlib.ExitStack() as stack:
        if kind == "native":
            server = stack.enter_context(ZoeServer(str(tmp_path / "served")))
            storage = native(server)
        else:
            storage = zoe.Storage(str(tmp_path / "store"))
        try:
            consumer = zoe.outbox.Consumer(storage, "jobs", "worker")
            consumer.subscribe()
            oids = [storage.new_oid() for _ in range(writers)]
            errors = []
            got = []
            done = threading.Event()

            def write(n):
                try:
                    serial = ZERO
                    for i in range(rounds):
                        meta = TransactionMetaData()
                        storage.tpc_begin(meta)
                        storage.store(oids[n], serial, record(i), "", meta)
                        storage.outbox_put(b"jobs", f"{n}:{i}".encode(), meta)
                        storage.tpc_vote(meta)
                        serial = storage.tpc_finish(meta)
                except Exception as error:
                    errors.append(error)

            def consume():
                try:
                    while True:
                        finished = done.is_set()
                        messages = consumer.read()
                        if messages:
                            got.extend(messages)
                            consumer.acknowledge(messages[-1][0])
                        elif finished:
                            return
                        else:
                            time.sleep(0.001)
                except Exception as error:
                    errors.append(error)

            reader = threading.Thread(target=consume)
            reader.start()
            threads = [
                threading.Thread(target=write, args=(n,)) for n in range(writers)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(TIMEOUT)
            done.set()
            reader.join(TIMEOUT)
            assert not errors, errors
            payloads = [payload for _, _, payload in got]
            assert sorted(payloads) == sorted(
                f"{n}:{i}".encode() for n in range(writers) for i in range(rounds)
            )
            assert [tid for tid, _, _ in got] == sorted(tid for tid, _, _ in got)
            # Each writer's messages keep their order.
            for n in range(writers):
                mine = [p for p in payloads if p.startswith(f"{n}:".encode())]
                assert mine == [f"{n}:{i}".encode() for i in range(rounds)]
        finally:
            storage.close()


def test_a_message_commits_with_the_record_of_its_transaction(storage):
    storage.outbox_subscribe(b"jobs", b"mailer")
    oid = storage.new_oid()
    tid = commit_one(storage, oid, ZERO, record("x"))
    meta = TransactionMetaData()
    storage.tpc_begin(meta)
    storage.store(oid, tid, record("y"), "", meta)
    storage.outbox_put(b"jobs", oid, meta)
    storage.tpc_vote(meta)
    newer = storage.tpc_finish(meta)
    assert storage.outbox_read(b"jobs", b"mailer") == [(newer, 0, oid)]
    assert storage.load(oid)[1] == newer


@contextlib.contextmanager
def opened(tmp_path, kind):
    """Give a `zoe.Storage`, or a native client of a `zoe serve`."""
    with contextlib.ExitStack() as stack:
        if kind == "native":
            server = stack.enter_context(ZoeServer(str(tmp_path / "served")))
            storage = native(server)
        else:
            storage = zoe.Storage(str(tmp_path / "store"))
        try:
            yield storage
        finally:
            storage.close()


@pytest.mark.parametrize("kind", ["in-process", "native"])
def test_a_transaction_past_the_bounds_of_the_outbox_is_refused(tmp_path, kind):
    with opened(tmp_path, kind) as storage:
        storage.outbox_subscribe(b"jobs", b"mailer")
        # The 1,001st message of a transaction is refused: in-process at the
        # call, through the server at the vote. Nothing commits.
        with pytest.raises(StorageError):
            commit_messages(storage, *[(b"jobs", b"m")] * 1001)
        # A message that brings the payloads of a transaction past 1 MiB is
        # refused too.
        with pytest.raises(StorageError):
            commit_messages(
                storage, (b"jobs", b"x" * (600 << 10)), (b"other", b"y" * (600 << 10))
            )
        assert storage.outbox_read(b"jobs", b"mailer") == []

        # 1,000 messages commit, and so do payloads of 1 MiB in all.
        many = commit_messages(storage, *[(b"jobs", b"m")] * 1000)
        full = commit_messages(
            storage, (b"jobs", b"x" * ((1 << 20) - 1)), (b"jobs", b"y")
        )
        read = storage.outbox_read(b"jobs", b"mailer")
        assert len(read) == 1000
        assert {tid for tid, _, _ in read} == {many}
        read = storage.outbox_read(b"jobs", b"mailer", after=many)
        assert [(tid, index) for tid, index, _ in read] == [(full, 0), (full, 1)]


@pytest.mark.parametrize("kind", ["in-process", "native"])
def test_zoe_outbox_refuses_a_transaction_past_the_bounds(tmp_path, kind):
    with opened(tmp_path, kind) as storage:
        db = DB(storage)
        try:
            consumer = zoe.outbox.Consumer(storage, "jobs", "mailer")
            consumer.subscribe()
            tm = transaction.TransactionManager()
            connection = db.open(tm)
            try:
                tm.begin()
                connection.root()["value"] = 1
                for _ in range(1001):
                    zoe.outbox.put(connection, "jobs", b"m")
                with pytest.raises(StorageError):
                    tm.commit()
                tm.abort()
            finally:
                connection.close()
            # Neither the messages nor the object committed.
            assert consumer.read() == []
            connection = db.open()
            assert "value" not in connection.root()
            connection.close()
        finally:
            db.close()


@pytest.mark.parametrize("kind", ["in-process", "native"])
def test_a_consumer_gets_a_transaction_of_more_messages_than_its_limit_whole(
    tmp_path, kind
):
    with opened(tmp_path, kind) as storage:
        consumer = zoe.outbox.Consumer(storage, "jobs", "worker")
        consumer.subscribe()
        first = commit_messages(storage, *[(b"jobs", bytes([n])) for n in range(3)])
        big = commit_messages(storage, *[(b"jobs", bytes([n])) for n in range(25)])
        # A read never ends inside a transaction: the 25 messages would take
        # it past its limit, so it gives the 3 before them.
        assert consumer.read(limit=10) == [(first, n, bytes([n])) for n in range(3)]
        assert consumer.acknowledge(first) == first
        # The first transaction of a read comes whole, also past the limit.
        assert consumer.read(limit=10) == [(big, n, bytes([n])) for n in range(25)]
        assert consumer.acknowledge(big) == big
        assert consumer.read(limit=10) == []
