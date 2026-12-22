"""Acceptance test of `zoe.plone` on a group of databases of which one is
closed, without a Plone site.

ZODB keeps a closed database in the `databases` of its group. The group of
the tests has the root database `main`, then `other`, which closes, then
`last`. So a loop that stops at `other` does not reach `last`. The pool of
`main` holds a connection that was joined with one of `other`: the close of
`other` ends it too.

The test checks, with `other` closed before the entry and with `other`
closed during it:

- the registration writes the key of the site of `main` and removes the key
  of a catalog that is gone from `last`;
- the drain of the reindex queue serves the keys of `main` and of `last`, and
  keeps the key of an object whose site is in `other`. When the store of
  `other` opens again, the drain reindexes the object;
- the start of the scales starts a worker for `main` and for `last`.

It also checks:

- the start of queued indexing starts a thread for `main` and for `last`, and
  applies the queue of the site of `main`;
- the threads of a closed database end;
- the indexer keeps the entry and the operation of a path below a mount point
  of `other`, and applies the other operations;
- a close of `other` during a batch, or during a turn of a worker of the
  scales, loses no operation;
- a request that waits for the queue of `other` goes on when `other` closes;
- the uninstall of the security index changes the sites of the open
  databases, and names no closed one.
"""

import atexit
import logging
import sys
import time
import types

import pytest
import test_zoe_plone_indexing_failures as failures
import test_zoe_plone_reindex as drain
import test_zoe_plone_scales as images
import test_zoe_plone_sites as sites
import transaction
import ZODB
import Zope2
from Acquisition import aq_base
from OFS.Application import Application
from OFS.Folder import Folder
from support import commit_kv
from ZODB.POSException import StorageError
from ZODB.utils import oid_repr
from zope.processlifetime import DatabaseOpenedWithRoot

import zoe
import zoe.kv
import zoe.outbox
from zoe.plone import catalog, indexing, reindex, scales, security
from zoe.plone._bases import open_connection

# The site of `other`, below the mount point `/mnt`.
INNER = "/mnt/inner"


@pytest.fixture
def group(tmp_path):
    """The databases `main`, `other` and `last` of one group."""
    databases = {}
    for name in ("main", "other", "last"):
        storage = zoe.Storage(str(tmp_path / name))
        ZODB.DB(storage, databases=databases, database_name=name)
    found = list(databases.values())
    yield found
    for db in found:
        db.close()


@pytest.fixture
def cmfcore(monkeypatch):
    """Stand-ins of the modules of CMFCore, which give `ISiteRoot`."""
    interfaces = types.ModuleType("Products.CMFCore.interfaces")
    interfaces.ISiteRoot = sites.ISiteRoot
    package = types.ModuleType("Products.CMFCore")
    package.__path__ = []
    package.interfaces = interfaces
    monkeypatch.setitem(sys.modules, "Products.CMFCore", package)
    monkeypatch.setitem(sys.modules, "Products.CMFCore.interfaces", interfaces)


def add_application(db):
    """Commit a Zope application."""
    with db.transaction() as conn:
        conn.root()["Application"] = Application()


def join(main):
    """Leave a connection in the pool of `main` that is joined with one of
    `other`."""
    connection = main.open()
    connection.get_connection("other").root()
    transaction.abort()
    connection.close()


@pytest.mark.parametrize("during", [False, True])
def test_the_registration_serves_the_open_databases(
    group, cmfcore, monkeypatch, during
):
    main, other, last = group
    add_application(main)
    oid = sites.add_site(main, "/site", kind=None)
    gone = last.storage.new_oid()
    commit_kv(last.storage, ("durable", catalog.NAMESPACE, gone, b"", None))
    assert (sites.keys(main), sites.keys(last)) == (set(), {gone})
    join(main)
    main.cacheMinimize()
    if during:
        search = catalog.candidates

        def candidates(*args, **options):
            other.close()
            return search(*args, **options)

        monkeypatch.setattr(catalog, "candidates", candidates)
    else:
        other.close()
    catalog.register(main)
    assert (sites.keys(main), sites.keys(last)) == ({oid}, set())


@pytest.fixture
def queued(group, monkeypatch):
    """The site `/site` of `main` with the object `doc-1`, and the site
    `INNER` of `other` with the object `doc-3`, which is in `main`. Return
    the oids of the two objects."""
    main, _other, _last = group
    monkeypatch.setattr(reindex, "POLL", 0.05)
    monkeypatch.setattr(reindex, "KEY_BACKOFF", 0.4)
    monkeypatch.delenv(reindex.EVENT, raising=False)
    monkeypatch.setattr(indexing, "_mount_paths", lambda: [("/mnt", "other")])
    for records in (drain.CALLS, drain.FAILING, drain.GATES):
        records.clear()
    with main.transaction() as conn:
        app = conn.root()["Application"] = Application()
        below = conn.get_connection("other").root()["Application"] = Application()
        below._setObject("mnt", Folder("mnt"), set_owner=False)
        oids = []
        for folder, path, name in (
            (app, "/site", "doc-1"),
            (below["mnt"], INNER, "doc-3"),
        ):
            id = path.rsplit("/", 1)[1]
            folder._setObject(id, drain.Site(id), set_owner=False)
            site = folder[id]
            tool = drain.Catalog("portal_catalog")
            site._setObject("portal_catalog", tool, set_owner=False)
            obj = drain.Content(name, f"uid-{name}")
            conn.add(obj)
            oids.append(obj._p_oid)
            site._setObject(name, obj, set_owner=False)
            site.portal_catalog.uids[f"uid-{name}"] = f"{path}/{name}"
    with main.transaction() as conn:
        app = conn.root()["Application"]
        app._setObject("mnt", Folder("mnt"), set_owner=False)
        app._setOb("mnt", failures.MountPoint("/mnt"))
    yield oids
    reindex.uninstall()


@pytest.mark.parametrize("during", [False, True])
def test_the_reindex_queue_keeps_the_keys_of_a_site_of_a_closed_database(
    group, queued, tmp_path, caplog, during
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    main, other, last = group
    served, kept = queued
    if not during:
        other.close()
    drain.start(main)
    drain.wait_for(lambda: drain.marker(last) is not None, "write the marker")
    if during:
        # The drain closes its connection, and opens none until a key waits.
        drain.wait_for(
            lambda: not any(info["opened"] for info in main.connectionDebugInfo()),
            "close its connection",
        )
        other.close()
    now = time.time_ns().to_bytes(8, "big")
    commit_kv(
        main.storage,
        *(("durable", reindex.NAMESPACE, oid, now, None) for oid in (served, kept)),
    )
    gone = last.storage.new_oid()
    commit_kv(last.storage, ("durable", reindex.NAMESPACE, gone, now, None))
    drain.wait_for(
        lambda: drain.logged(caplog, oid_repr(kept), "failed 2 times"), "try again"
    )
    drain.wait_for(lambda: not drain.queued(last), "empty the queue of `last`")
    drain.wait_for(lambda: drain.queued(main) == {kept}, "serve the queue of `main`")
    assert drain.CALLS == [("/site/doc-1", ("Title", "UID"))]

    # The store of `other` opens again in a new process.
    reindex.uninstall()
    del main.databases["other"]
    again = ZODB.DB(
        zoe.Storage(str(tmp_path / "other")),
        databases=main.databases,
        database_name="other",
    )
    try:
        drain.start(main)
        drain.wait_for(lambda: not drain.queued(main), "empty the queue of `main`")
        assert drain.CALLS[1:] == [(f"{INNER}/doc-3", ("Title", "UID"))]
    finally:
        reindex.uninstall()
        again.close()


@pytest.mark.parametrize("during", [False, True])
def test_the_scales_start_a_worker_for_each_open_database(group, monkeypatch, during):
    main, other, last = group
    monkeypatch.setitem(scales._installed, "test", True)
    monkeypatch.setattr(scales, "_root", {})
    monkeypatch.setattr(scales, "_workers", {})
    if during:
        works_on = scales._works_on

        def closing(db):
            works = works_on(db)
            if db is other:
                db.close()
            return works

        monkeypatch.setattr(scales, "_works_on", closing)
    else:
        join(main)
        other.close()
    scales.database_opened(DatabaseOpenedWithRoot(main))
    workers = list(scales._workers.values())
    try:
        assert [worker._db for worker in workers] == [main, last]
        for db in (main, last):
            # The read of a consumer that does not exist fails.
            consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER)
            assert consumer.read() == []
    finally:
        for worker in workers:
            worker.stop()
            atexit.unregister(worker.stop)


def test_a_worker_keeps_the_messages_of_a_turn_that_a_close_ends(group, monkeypatch):
    main, other, _last = group
    monkeypatch.setattr(scales, "_image_fields", lambda obj: ["image"])
    consumer = zoe.outbox.Consumer(main.storage, scales.TOPIC, scales.CONSUMER)
    consumer.subscribe()
    images.application(main)
    [(_oid, path)] = images.import_contents(main, 1)
    join(main)
    jobs = []

    def job(self, app, context, oid, path):
        jobs.append(path)
        other.close()

    monkeypatch.setattr(scales._Worker, "_job", job)
    worker = scales._Worker(main, main)
    atexit.unregister(worker.stop)
    assert worker._turn(consumer)
    assert consumer.read()
    # The next turn has a new connection.
    assert worker._turn(consumer)
    assert not consumer.read()
    assert jobs == [path, path]


def test_the_indexing_starts_a_thread_for_each_open_database(
    group, cmfcore, monkeypatch
):
    main, other, last = group
    # `_uid` needs plone.uuid.
    monkeypatch.setattr(indexing, "_uid", lambda obj: None)
    # The indexer makes the site the local site.
    manager = sites.LocalSite.getSiteManager
    monkeypatch.setattr(sites.Site, "getSiteManager", manager, raising=False)
    monkeypatch.setitem(indexing._installed, "test", True)
    monkeypatch.setattr(indexing, "_root", {})
    monkeypatch.setattr(indexing, "_services", {})
    add_application(main)
    sites.add_site(main, "/site", kind=None)
    # A save deleted the object, and the process stopped.
    with sites.application(main) as app:
        app.site._delObject("doc")
        name = indexing.queue_name(app.site.portal_catalog._p_oid)
        operation = indexing.encode("unindex", "/site/doc", (), True)
        key = indexing.make_key(1, b"\0" * 8, 0)
        zoe.kv.Namespace(app._p_jar, "durable", name).set(key, operation)
        transaction.commit()
    join(main)
    other.close()
    indexing.database_opened(DatabaseOpenedWithRoot(main))
    services = list(indexing._services.values())
    try:
        assert [service._db for service in services] == [main, last]
        drain.wait_for(
            lambda: not main.storage.kv_scan("durable", name), "apply the queue"
        )
    finally:
        for service in services:
            service.stop()
            atexit.unregister(service.stop)
            service.join(drain.WAIT)
    with sites.application(main) as app:
        assert not list(app.site.portal_catalog._catalog.uids)


@pytest.mark.parametrize("kind", [indexing._Service, scales._Worker])
def test_the_thread_of_a_closed_database_ends(group, kind):
    main, other, _last = group
    other.close()
    thread = kind(other, main)
    atexit.unregister(thread.stop)
    thread.start()
    thread.join(drain.WAIT)
    assert not thread.is_alive()


@pytest.fixture
def mounted(group, monkeypatch):
    """The site of the tests of the failures in `main`, with the document
    `DOC`, and the folder `ARCHIVE` of `other` mounted in it, with the
    document `KEPT`. The catalog holds each of them."""
    main, _other, _last = group
    # `_uid` needs plone.uuid.
    monkeypatch.setattr(
        indexing, "_uid", lambda obj: getattr(aq_base(obj), "UID", None)
    )
    with main.transaction() as conn:
        app = conn.root()["Application"] = Application()
        app._setObject("site", failures.Site("site"), set_owner=False)
        site = app["site"]
        tool = failures.Catalog("portal_catalog")
        site._setObject("portal_catalog", tool, set_owner=False)
        site._setObject("folder", failures.TreeFolder("folder"), set_owner=False)
        failures.add(site, "doc")
    with main.transaction() as conn:
        app = conn.get_connection("other").root()["Application"] = Application()
        app._setObject("site", Folder("site"), set_owner=False)
        app["site"]._setObject("archive", failures.Archive("archive"), set_owner=False)
        app["site"]["archive"]._tree["kept"] = failures.Doc("kept")
        site = failures.site_of(conn)
        mount = failures.MountPoint(failures.ARCHIVE)
        site._setObject("archive", mount, set_owner=False)
        for obj in (site["archive"], site["archive"]["kept"]):
            site.portal_catalog._indexObject(obj)
    with main.transaction() as conn:
        failures.site_of(conn)["folder"]["doc"].title = "new"


OLD = {failures.DOC: "old", failures.ARCHIVE: "old", failures.KEPT: "old"}


def run(main):
    """Run the indexer of the site once."""
    connection = open_connection(main)
    try:
        indexer = indexing.Indexer(failures.site_of(connection))
    finally:
        connection.close()
    return indexer.run()


@pytest.mark.usefixtures("mounted")
@pytest.mark.parametrize("op", ["index", "reindex", "unindex"])
def test_a_path_below_a_mount_point_of_a_closed_database_is_not_gone(group, op):
    main, other, _last = group
    failures.queue(main, op, failures.KEPT, failures.DOC)
    other.close()
    run(main)
    [value] = failures.values(main)
    assert (value["op"], value["path"], value["failures"]) == (op, failures.KEPT, 1)
    assert failures.entries(main) == {**OLD, failures.DOC: "new"}


@pytest.mark.usefixtures("mounted")
def test_a_close_during_a_batch_loses_no_operation(group, monkeypatch):
    main, other, _last = group
    key = failures.queue(main, "reindex", failures.DOC)

    with monkeypatch.context() as patch:

        def closing(self, jar):
            # The close of `other` starts in another thread, and aborts the
            # transaction of the batch. The batch then deletes the key in the
            # next transaction.
            patch.setitem(vars(other), "close", None)
            jar.transaction_manager.abort()
            zoe.kv.Namespace(jar, "durable", self.name).delete(key)

        patch.setattr(indexing.Indexer, "_keep_lease", closing)
        with pytest.raises(StorageError, match="closed during the transaction"):
            run(main)
    [value] = failures.values(main)
    assert value["path"] == failures.DOC
    assert failures.entries(main) == OLD
    run(main)
    assert failures.values(main) == []
    assert failures.entries(main) == {**OLD, failures.DOC: "new"}


def test_a_request_goes_on_when_the_database_of_its_queue_closes(group, monkeypatch):
    main, other, _last = group
    oid = other.storage.new_oid()
    key = indexing.make_key(int(time.time() * 1_000_000), b"\0" * 8, 0)
    operation = indexing.encode("reindex", "/site/doc", (), True)
    commit_kv(
        other.storage, ("durable", indexing.queue_name(oid), key, operation, None)
    )
    cookie = f"{oid.hex()}-{key.hex()}-{b'other'.hex()}-/site"
    expired = []
    response = types.SimpleNamespace(
        expireCookie=lambda name, path: expired.append((name, path))
    )
    request = types.SimpleNamespace(
        cookies={indexing.COOKIE: cookie}, response=response, method="GET"
    )
    monkeypatch.setitem(indexing._installed, "test", True)
    monkeypatch.setattr(Zope2, "DB", main, raising=False)
    with monkeypatch.context() as patch:
        # The database closes while the request waits.
        patch.setattr(indexing.time, "sleep", lambda seconds: other.close())
        indexing.request_started(types.SimpleNamespace(request=request))
    transaction.abort()
    assert expired == [(indexing.COOKIE, "/site")]


def test_the_uninstall_of_the_security_index_names_no_closed_database(
    group, cmfcore, monkeypatch
):
    main, other, _last = group
    add_application(main)
    sites.add_site(main, "/site", kind=None)
    join(main)
    other.close()
    changed = []

    def swap(db, path, change):
        changed.append(path)
        return True

    monkeypatch.setattr(security, "_swap", swap)
    security._restore_all(main)
    assert changed == [("", "site")]
