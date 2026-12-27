"""Acceptance test of `zoe.plone` on a group of databases of which one is
closed, without a Plone site.

ZODB keeps a closed database in the `databases` of its group. The group of
the tests has the root database `main`, then `other`, which closes, then
`last`. So a loop that stops at `other` does not reach `last`. The close of
`other` also ends the connection in the pool of `main` that was joined with
one of `other`.

The test checks, with `other` closed:

- the registration writes the key of the site of `main` and removes the key
  of a catalog that is gone from `last`. A site of `main` that refers to an
  object of `other` stops neither;
- the drain of the reindex queue serves the keys of `main` and of `last`. It
  keeps the key of an object whose site is in `other`, or whose site has its
  catalog there;
- the start of the scales starts a worker for `main` and for `last`;
- the start of queued indexing starts a thread for `main` and for `last`, and
  applies the queue of the site of `main`;
- the indexer keeps the entry and the operation of a path below a mount point
  of `other`, and applies the other operations;
- the uninstall of the security index changes the site of `main`, and raises
  nothing.
"""

import atexit
import logging
import sys
import time
import types

import pytest
import test_zoe_plone_indexing_failures as failures
import test_zoe_plone_reindex as drain
import test_zoe_plone_sites as sites
import transaction
import ZODB
from Acquisition import aq_base
from OFS.Application import Application
from OFS.Folder import Folder
from support import commit_kv
from ZODB.utils import oid_repr
from zope.processlifetime import DatabaseOpenedWithRoot

import zoe
import zoe.kv
from zoe.plone import catalog, indexing, reindex, scales, security
from zoe.plone._bases import open_connection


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


def test_the_registration_serves_the_open_databases(group, cmfcore):
    main, other, last = group
    add_application(main)
    sites.add_site(main, "/apart", kind=None)
    oid = sites.add_site(main, "/site", kind=None)
    with main.transaction() as conn:
        far = Folder("far")
        conn.get_connection("other").add(far)
        conn.root()["Application"].apart.far = far
    gone = last.storage.new_oid()
    commit_kv(last.storage, ("durable", catalog.NAMESPACE, gone, b"", None))
    other.close()
    catalog.register(main)
    assert (sites.keys(main), sites.keys(last)) == ({oid}, set())


@pytest.fixture
def queued(group, monkeypatch):
    """Three sites with an object of `main` each: `/site` in `main`, `/apart`
    in `main` with its catalog in `other`, and `/mnt/inner` in `other`.
    Return the oids of the objects."""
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
        for name in ("mnt", "apart"):
            below._setObject(name, Folder(name), set_owner=False)
        oids = []
        for parent, path in (
            (app, "/site"),
            (app, "/apart"),
            (below["mnt"], "/mnt/inner"),
        ):
            id = path.rsplit("/", 1)[1]
            parent._setObject(id, drain.Site(id), set_owner=False)
            site = parent[id]
            tool = drain.Catalog("portal_catalog")
            tool.uids[path] = f"{path}/doc"
            place = below["apart"] if path == "/apart" else site
            place._setObject("portal_catalog", tool, set_owner=False)
            obj = drain.Content("doc", path)
            conn.add(obj)
            oids.append(obj._p_oid)
            site._setObject("doc", obj, set_owner=False)
    with main.transaction() as conn:
        app = conn.root()["Application"]
        app._setObject("mnt", Folder("mnt"), set_owner=False)
        app._setOb("mnt", failures.MountPoint("/mnt"))
        apart = app["apart"]
        apart._setObject("portal_catalog", Folder("portal_catalog"), set_owner=False)
        apart._setOb("portal_catalog", failures.MountPoint("/apart/portal_catalog"))
    yield oids
    reindex.uninstall()


def test_the_reindex_queue_keeps_the_keys_of_the_sites_of_a_closed_database(
    group, queued, caplog
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    main, other, last = group
    _served, *kept = queued
    now = time.time_ns().to_bytes(8, "big")
    commit_kv(
        main.storage,
        *(("durable", reindex.NAMESPACE, oid, now, None) for oid in queued),
    )
    gone = last.storage.new_oid()
    commit_kv(last.storage, ("durable", reindex.NAMESPACE, gone, now, None))
    other.close()
    drain.start(main)
    for oid in kept:
        drain.wait_for(
            lambda oid=oid: drain.logged(caplog, oid_repr(oid), "failed 2 times"),
            "try again",
        )
    drain.wait_for(lambda: not drain.queued(last), "empty the queue of `last`")
    assert drain.queued(main) == set(kept)
    assert drain.CALLS == [("/site/doc", ("Title", "UID"))]


def test_the_scales_start_a_worker_for_each_open_database(group, monkeypatch):
    main, other, last = group
    monkeypatch.setitem(scales._installed, "test", True)
    monkeypatch.setattr(scales, "_root", {})
    monkeypatch.setattr(scales, "_workers", {})
    other.close()
    scales.database_opened(DatabaseOpenedWithRoot(main))
    workers = list(scales._workers.values())
    try:
        assert [worker._db for worker in workers] == [main, last]
    finally:
        for worker in workers:
            worker.stop()
            atexit.unregister(worker.stop)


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


@pytest.mark.usefixtures("mounted")
@pytest.mark.parametrize("op", ["index", "reindex", "unindex"])
def test_a_path_below_a_mount_point_of_a_closed_database_is_not_gone(group, op):
    main, other, _last = group
    failures.queue(main, op, failures.KEPT, failures.DOC)
    with main.transaction() as conn:
        indexer = indexing.Indexer(failures.site_of(conn))
    other.close()
    # The close ended the connection in the pool. Put a new one there.
    open_connection(main, transaction.TransactionManager()).close()
    indexer.run()
    [value] = failures.values(main)
    assert (value["op"], value["path"], value["failures"]) == (op, failures.KEPT, 1)
    assert failures.entries(main) == {
        failures.DOC: "new",
        failures.ARCHIVE: "old",
        failures.KEPT: "old",
    }


@pytest.mark.usefixtures("mounted")
def test_the_thread_goes_on_after_the_close_of_a_mounted_database(group):
    main, other, _last = group
    service = indexing._Service(main, main)
    try:
        # The path below the mount point joins the connection of the thread
        # with one of `other`.
        failures.queue(main, "reindex", failures.KEPT)
        service._serve(("", "site"))
        assert failures.values(main) == []
        assert failures.entries(main)[failures.DOC] == "old"
        other.close()
        failures.queue(main, "reindex", failures.DOC)
        service._serve(("", "site"))
        assert failures.values(main) == []
        assert failures.entries(main)[failures.DOC] == "new"
    finally:
        service.stop()
        atexit.unregister(service.stop)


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
