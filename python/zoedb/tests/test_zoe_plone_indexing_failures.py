"""Operations that fail in queued indexing (ADR 0047), without a Plone site:
the indexer of `zoe.plone.indexing` on a `zoe.Storage`.

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder with a
`portal_catalog`, whose `Catalog` of Products.ZCatalog holds the indexes
`title`, `UID` and `allowedRolesAndUsers`, and a folder that keeps its items
in a tree. An item has the tokens of its folder. The tests write the keys of
the queue themselves.

The tests of the waits between the tries do not start the thread of the
database. They call its `_serve`, as its loop does, and set the clock of the
waits.
"""

import atexit
import collections
import itertools
import json
import types

import Acquisition
import pytest
import transaction
import ZODB
import Zope2
from Acquisition import aq_base
from BTrees.OOBTree import OOBTree
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
from Products.PluginIndexes.UUIDIndex.UUIDIndex import UUIDIndex
from test_zoe_plone_indexing_security import SECURITY, Site, path_of
from test_zoe_plone_indexing_security import Catalog as SecurityCatalog
from Testing.makerequest import makerequest
from ZODB.Connection import Connection
from ZODB.POSException import POSKeyError, StorageError, StorageSystemError

import zoe
import zoe.kv
from zoe.plone import indexing

FOLDER = "/site/folder"
DOC = "/site/folder/doc"
OTHER = "/site/folder/other"

# The time of the clock of the waits at the start of a test.
START = 1_000_000.0

# The times in the keys of the queue: each key is new.
TIMES = itertools.count(1)


class Catalog(SecurityCatalog):
    """The calls of the catalog tool of CMFCore that the indexer makes."""

    def __init__(self, id):
        super().__init__(id)
        self._catalog.addIndex("title", FieldIndex("title"))
        self._catalog.addIndex("UID", UUIDIndex("UID"))

    def uncatalog_object(self, path):
        self._catalog.uncatalogObject(path)


class TreeFolder(Folder):
    """A folder that keeps its items in a tree, as a container of Dexterity
    does: an item is missing when a record of the tree does not load, and
    `hasObject` raises the error."""

    _tree = None

    def __init__(self, id):
        self._tree = OOBTree()
        super().__init__(id)
        self.readers = ["Anonymous"]

    def allowedRolesAndUsers(self):
        return self.readers

    def reindexObject(self, idxs=()):
        raise NotImplementedError

    def __getattr__(self, name):
        try:
            return self._tree[name]
        except KeyError:
            raise AttributeError(name) from None

    def __getitem__(self, name):
        try:
            return self._getOb(name)
        except AttributeError:
            raise KeyError(name) from None

    def _getOb(self, id):
        try:
            return self._tree[id].__of__(self)
        except KeyError:
            raise AttributeError(id) from None

    def hasObject(self, id):
        return id in self._tree


# The mount point, and a document of its folder.
ARCHIVE = "/site/archive"
KEPT = "/site/archive/kept"


class Archive(TreeFolder):
    """A folder that the catalog holds."""

    title = "old"

    def reindexObject(self, idxs=()):
        raise NotImplementedError


class MountPoint(SimpleItem):
    """The stand-in of the mount point of Products.ZODBMountPoint. It gives
    the object at the same path in the application of the database `other`.
    When this fails, it keeps the error, and gives itself."""

    _isMountedObject = 1
    _v_connect_error = None

    def __init__(self, path):
        self.id = path.rsplit("/", 1)[1]
        self._path = path

    def __of__(self, parent):
        self._v_connect_error = None
        try:
            jar = (self._p_jar or parent._p_jar).get_connection("other")
            app = jar.root()["Application"]
            folder = app.unrestrictedTraverse(self._path)
            return Acquisition.aq_base(folder).__of__(parent)
        except Exception as error:
            self._v_connect_error = (type(error), error, "")
            return Acquisition.ImplicitAcquisitionWrapper(self, parent)


class Doc(SimpleItem):
    """A content object of the site."""

    def __init__(self, id, title="old", uid=None):
        self.id = id
        self.title = title
        self.UID = uid

    def allowedRolesAndUsers(self):
        # The folder gives the attribute.
        return self.readers

    def reindexObject(self, idxs=()):
        raise NotImplementedError


@pytest.fixture
def db(tmp_path, monkeypatch):
    """A store with a site, whose catalog holds the document `DOC`."""
    # `_uid` needs plone.uuid.
    monkeypatch.setattr(
        indexing, "_uid", lambda obj: getattr(aq_base(obj), "UID", None)
    )
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    with db.transaction() as conn:
        app = Application()
        conn.root()["Application"] = app
        app._setObject("site", Site("site"), set_owner=False)
        site = app["site"]
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        site._setObject("folder", TreeFolder("folder"), set_owner=False)
        add(site, "doc")
    yield db
    db.close()


@pytest.fixture
def mounted(db, tmp_path):
    """Mount the folder `ARCHIVE` of another store in the site of `db`. The
    folder holds the document `KEPT`, and the catalog holds both. Give the
    database of the folder."""
    other = ZODB.DB(
        zoe.Storage(str(tmp_path / "other")),
        databases=db.databases,
        database_name="other",
    )
    with db.transaction() as conn:
        app = conn.get_connection("other").root()["Application"] = Application()
        app._setObject("site", Folder("site"), set_owner=False)
        app["site"]._setObject("archive", Archive("archive"), set_owner=False)
        app["site"]["archive"]._tree["kept"] = Doc("kept")
        site = site_of(conn)
        site._setObject("archive", MountPoint(ARCHIVE), set_owner=False)
        for obj in (site["archive"], site["archive"]["kept"]):
            site.portal_catalog._indexObject(obj)
    yield other
    other.close()


def add(site, *names):
    """Add documents to the folder and to the catalog."""
    for name in names:
        site["folder"]._tree[name] = Doc(name)
        site.portal_catalog._indexObject(site["folder"][name])


def site_of(connection):
    return connection.root()["Application"]["site"]


def namespace(connection, name_of=indexing.queue_name):
    """Return the queue of the catalog, or its failed namespace."""
    oid = site_of(connection).portal_catalog._p_oid
    return zoe.kv.Namespace(connection, "durable", name_of(oid))


def queue(db, op, *paths, idxs=(), metadata=True):
    """Commit one operation for each path to the queue. Return the last
    key."""
    with db.transaction() as conn:
        for path in paths:
            key = indexing.make_key(next(TIMES), b"\x00" * 8, 0)
            namespace(conn).set(key, indexing.encode(op, path, idxs, metadata))
    return key


def values(db, name_of=indexing.queue_name):
    """Return the operations of the queue, or of the failed namespace."""
    with db.transaction() as conn:
        return [
            indexing.decode(value) for _key, value in namespace(conn, name_of).scan()
        ]


def entries(db):
    """Return the title that the catalog holds for each path."""
    with db.transaction() as conn:
        catalog = site_of(conn).portal_catalog._catalog
        index = catalog.getIndex("title")
        return {
            path: index.getEntryForObject(rid) for path, rid in catalog.uids.items()
        }


def run(db):
    """Run the indexer once."""
    connection = db.open()
    try:
        indexer = indexing.Indexer(site_of(connection))
    finally:
        connection.close()
    return indexer.run()


def lose(db, lost, monkeypatch, error=POSKeyError):
    """Make each load of the record `lost` of `db` fail with `error`."""
    db.cacheMinimize()
    load = Connection.setstate

    def setstate(self, obj):
        if obj._p_oid == lost and self.db() is db:
            raise error(lost)
        load(self, obj)

    monkeypatch.setattr(Connection, "setstate", setstate)


def lose_the_tree(db, monkeypatch):
    """Make each load of the record of the tree of the folder fail."""
    with db.transaction() as conn:
        lost = site_of(conn)["folder"]._tree._p_oid
    lose(db, lost, monkeypatch)


@pytest.mark.parametrize("op", ["reindex", "unindex"])
def test_a_tree_record_that_does_not_load_keeps_the_entry(db, monkeypatch, op):
    queue(db, op, DOC)
    lose_the_tree(db, monkeypatch)
    run(db)
    [value] = values(db)
    assert value["failures"] == 1
    assert value["error"].startswith("POSKeyError: ")
    assert entries(db) == {DOC: "old"}


@pytest.mark.parametrize("acquired", [False, True])
def test_a_path_below_a_damaged_tree_is_not_gone(db, monkeypatch, acquired):
    if acquired:
        # Traversal of `DOC` finds this object when the folder gives none.
        with db.transaction() as conn:
            site_of(conn)._setObject("doc", Doc("doc"), set_owner=False)
    lose_the_tree(db, monkeypatch)
    with db.transaction() as conn:
        app = makerequest(conn.root()["Application"])
        for ask in (indexing._resolve, indexing._missing):
            with pytest.raises(POSKeyError):
                ask(app, DOC)


@pytest.mark.parametrize("error", [POSKeyError, StorageSystemError])
@pytest.mark.parametrize("name", ["application", "folder"])
@pytest.mark.parametrize("op", ["index", "reindex", "unindex"])
@pytest.mark.parametrize("path", [ARCHIVE, KEPT])
def test_a_mounted_database_that_fails_keeps_its_entries_and_operations(
    db, mounted, monkeypatch, path, op, name, error
):
    """The mount point gives itself in the place of the folder, or the
    record of the folder does not load."""
    with db.transaction() as conn:
        app = conn.get_connection("other").root()["Application"]
        archive = app["site"]["archive"]
        lost = (app if name == "application" else archive)._p_oid
        for obj in (archive, archive["kept"], site_of(conn)["folder"]["doc"]):
            obj.title = "new"
    queue(db, op, path, DOC)
    old = {DOC: "old", ARCHIVE: "old", KEPT: "old"}
    with monkeypatch.context() as patch:
        lose(mounted, lost, patch, error)
        run(db)
        [value] = values(db)
        assert (value["op"], value["path"], value["failures"]) == (op, path, 1)
        assert entries(db) == {**old, DOC: "new"}
    # The database answers again.
    run(db)
    assert values(db) == []
    assert entries(db) == {**old, DOC: "new", path: "new"}


@pytest.mark.parametrize("gone", [[KEPT], [ARCHIVE, KEPT]])
def test_an_object_that_a_mounted_database_lost_loses_its_entry(db, mounted, gone):
    with mounted.transaction() as conn:
        site = conn.root()["Application"]["site"]
        if ARCHIVE in gone:
            # The mount point finds no object, and gives itself.
            site._delObject("archive")
        else:
            del site["archive"]._tree["kept"]
    queue(db, "unindex", *gone)
    run(db)
    assert values(db) == []
    old = {DOC: "old", ARCHIVE: "old", KEPT: "old"}
    assert entries(db) == {path: old[path] for path in old if path not in gone}


def test_a_path_below_a_mount_point_that_fails_is_not_gone(db, mounted, monkeypatch):
    with db.transaction() as conn:
        # Traversal of `KEPT` finds this object when the mount point fails.
        site_of(conn)._setObject("kept", Doc("kept"), set_owner=False)
        lost = conn.get_connection("other").root()["Application"]._p_oid
    lose(mounted, lost, monkeypatch)
    with db.transaction() as conn:
        app = makerequest(conn.root()["Application"])
        for ask in (indexing._resolve, indexing._missing):
            for path in (ARCHIVE, KEPT):
                with pytest.raises(StorageError):
                    ask(app, path)
        # Traversal finds the mount point here too, by acquisition.
        assert indexing._resolve(app, "/site/folder/archive") is None
        assert indexing._missing(app, "/site/folder/archive")


def test_the_entries_of_gone_objects_go_and_load_each_container_once(db, monkeypatch):
    names = [f"doc-{number}" for number in range(50)]
    with db.transaction() as conn:
        add(site_of(conn), *names)
    with db.transaction() as conn:
        folder = site_of(conn)["folder"]
        for name in names:
            del folder._tree[name]
        containers = [site_of(conn)._p_oid, folder._p_oid, folder._tree._p_oid]
    queue(db, "unindex", *(f"/site/folder/{name}" for name in names))
    db.cacheMinimize()
    loads = collections.Counter()
    load = Connection.setstate

    def setstate(self, obj):
        loads[obj._p_oid] += 1
        load(self, obj)

    monkeypatch.setattr(Connection, "setstate", setstate)
    assert run(db) == 50
    assert [loads[oid] for oid in containers] == [1, 1, 1]
    assert values(db) == []
    assert entries(db) == {DOC: "old"}


@pytest.fixture
def clock(monkeypatch):
    """The clock of the waits: a list with the time, which a test changes."""
    now = [START]
    monkeypatch.setattr(indexing, "_now", lambda: now[0])
    return now


@pytest.fixture
def service(db):
    """The thread of the database, which does not start."""
    service = indexing._Service(db, db)
    yield service
    service.stop()
    atexit.unregister(service.stop)


def serve(service, clock, seconds=1):
    """Serve the site once a second."""
    for _second in range(seconds):
        service._serve(("", "site"))
        clock[0] += 1


def edit(db, name, title):
    """Give a document of the folder a title, and queue its reindex."""
    with db.transaction() as conn:
        site_of(conn)["folder"][name].title = title
    return queue(db, "reindex", f"/site/folder/{name}")


def fail_until(monkeypatch, clock, seconds, paths=(DOC,)):
    """Make each reindex of `paths` fail until `seconds` after the start.
    Return the list of the times of their tries, from the start."""
    tries = []
    stock = Catalog._reindexObject

    def reindex(self, obj, idxs=(), update_metadata=1):
        if path_of(obj) in paths:
            tries.append(clock[0] - START)
            if tries[-1] < seconds:
                raise ValueError("a service does not answer")
        stock(self, obj, idxs, update_metadata)

    monkeypatch.setattr(Catalog, "_reindexObject", reindex)
    return tries


def test_an_operation_waits_longer_after_each_failure(db, service, clock, monkeypatch):
    tries = fail_until(monkeypatch, clock, 5)
    edit(db, "doc", "new")
    serve(service, clock, 20)
    assert tries == [0, 2, 10]
    assert values(db) == []
    assert values(db, indexing.failed_name) == []
    assert entries(db) == {DOC: "new"}


def test_the_thread_leaves_the_queue_of_a_read_only_store(db, tmp_path, clock):
    edit(db, "doc", "new")
    db.close()
    read_only = ZODB.DB(zoe.Storage(str(tmp_path / "store"), read_only=True))
    service = indexing._Service(read_only, read_only)
    try:
        # Without the check, the lease raises `ReadOnlyError`.
        serve(service, clock)
        assert len(values(read_only)) == 1
        assert entries(read_only) == {DOC: "old"}
    finally:
        service.stop()
        atexit.unregister(service.stop)
        read_only.close()


def test_a_request_during_a_batch_gets_the_connection_of_the_last_one(
    db, service, clock, monkeypatch
):
    begin = indexing.Indexer._begin
    used = []
    given = []

    def request():
        """Return the connection of a request that reads the document."""
        connection = db.open()
        assert site_of(connection)["folder"]["doc"].title
        connection.close()
        return connection

    def asking(self, tm, connection):
        begin(self, tm, connection)
        used.append(connection)
        given.append(request())

    # The thread opens its connection before the requests.
    serve(service, clock)
    last = request()
    monkeypatch.setattr(indexing.Indexer, "_begin", asking)
    for title in ("new", "newer"):
        edit(db, "doc", title)
        serve(service, clock)
        assert entries(db) == {DOC: title}
    # Each batch ran on the one connection of the thread.
    assert given == [last, last]
    assert used[0] is used[1] is not last


def test_retry_failed_puts_an_operation_back(db, service, clock, monkeypatch):
    tries = fail_until(monkeypatch, clock, 200)
    edit(db, "doc", "new")
    [queued] = values(db)
    serve(service, clock, 200)
    assert tries == [0, 2, 10, 42, 170]
    assert values(db) == []
    [failed] = values(db, indexing.failed_name)
    assert failed["failures"] == indexing.FAILURES
    assert failed["error"] == "ValueError: a service does not answer"
    assert entries(db) == {DOC: "old"}
    with db.transaction() as conn:
        assert indexing.retry_failed(site_of(conn)) == 1
    assert values(db) == [queued]
    assert values(db, indexing.failed_name) == []
    serve(service, clock)
    assert values(db) == []
    assert entries(db) == {DOC: "new"}


def test_retry_failed_leaves_a_value_that_is_not_an_operation(db):
    record = {"error": "ValueError: the value is not JSON", "value": "00"}
    with db.transaction() as conn:
        key = indexing.make_key(next(TIMES), b"\x00" * 8, 0)
        failed = namespace(conn, indexing.failed_name)
        failed.set(key, json.dumps(record).encode())
    with db.transaction() as conn:
        assert indexing.retry_failed(site_of(conn)) == 0
    assert values(db) == []
    assert values(db, indexing.failed_name) == [record]


def test_the_other_operations_do_not_wait(db, service, clock, monkeypatch):
    with db.transaction() as conn:
        add(site_of(conn), "other")
    tries = fail_until(monkeypatch, clock, 5)
    edit(db, "doc", "new")
    service._serve(("", "site"))
    # Nothing is due: the thread does not serve the site again at once.
    assert not service._event.is_set()
    edit(db, "other", "new")
    service._serve(("", "site"))
    assert tries == [0]
    assert entries(db) == {DOC: "old", OTHER: "new"}
    [value] = values(db)
    assert (value["path"], value["failures"]) == (DOC, 1)


def test_a_run_without_a_lease_does_not_wait(db, clock, monkeypatch):
    tries = fail_until(monkeypatch, clock, 5)
    edit(db, "doc", "new")
    run(db)
    run(db)
    assert tries == [0, 0]


@pytest.mark.parametrize("retry", [None, START - 1, START + 1_000])
def test_a_failed_operation_without_a_wait_is_due(db, service, clock, retry):
    # No time of a next try, a time in the past, and one that is further
    # away than each wait.
    with db.transaction() as conn:
        site_of(conn)["folder"]["doc"].title = "new"
        key = indexing.make_key(next(TIMES), b"\x00" * 8, 0)
        value = indexing.encode("reindex", DOC, (), True, 2, "ValueError: x", retry)
        namespace(conn).set(key, value)
    serve(service, clock)
    assert values(db) == []
    assert entries(db) == {DOC: "new"}


def test_a_request_does_not_wait_for_an_operation_that_waits(
    db, service, clock, monkeypatch
):
    fail_until(monkeypatch, clock, 5)
    key = edit(db, "doc", "new")
    serve(service, clock)
    assert len(values(db)) == 1
    with db.transaction() as conn:
        oid = site_of(conn).portal_catalog._p_oid
    name = db.database_name.encode().hex()
    cookie = f"{oid.hex()}-{key.hex()}-{name}-/site"
    expired = []
    response = types.SimpleNamespace(
        expireCookie=lambda name, path: expired.append((name, path))
    )
    request = types.SimpleNamespace(
        cookies={indexing.COOKIE: cookie}, response=response, method="GET"
    )

    def sleep(seconds):
        raise AssertionError("the request waits")

    monkeypatch.setitem(indexing._installed, "test", True)
    monkeypatch.setattr(Zope2, "DB", db)
    with monkeypatch.context() as patch:
        patch.setattr(indexing.time, "sleep", sleep)
        indexing.request_started(types.SimpleNamespace(request=request))
    transaction.abort()
    assert expired == [(indexing.COOKIE, "/site")]


def close(db, *readers):
    """Give the folder the tokens `readers`, and queue the reindex of its
    security."""
    with db.transaction() as conn:
        site_of(conn)["folder"].readers = list(readers)
    queue(db, "reindex", FOLDER, idxs=[SECURITY], metadata=False)


def readers(db):
    """Return the tokens that the catalog holds for each path."""
    with db.transaction() as conn:
        catalog = site_of(conn).portal_catalog._catalog
        index = catalog.getIndex(SECURITY)
        return {
            path: list(index.getEntryForObject(rid, ()))
            for path, rid in catalog.uids.items()
        }


def counts(db):
    """Return the operations in the queue and the failed ones, as the status
    of the site gives them."""
    with db.transaction() as conn:
        status = indexing.status(site_of(conn))
        return status["pending"], status["failed"]


def test_an_entry_below_a_folder_that_fails_keeps_an_operation(
    db, service, clock, monkeypatch
):
    with db.transaction() as conn:
        add(site_of(conn), "other")
    tries = fail_until(monkeypatch, clock, 5)
    close(db, "Manager")
    serve(service, clock)
    # The first batch applied the other entries, and the key of the folder
    # is gone.
    assert readers(db) == {
        FOLDER: ["Manager"],
        DOC: ["Anonymous"],
        OTHER: ["Manager"],
    }
    [value] = values(db)
    assert (value["op"], value["path"], value["idxs"]) == ("reindex", DOC, [SECURITY])
    assert (value["metadata"], value["failures"]) == (False, 1)
    assert counts(db) == (1, 0)
    serve(service, clock, 20)
    assert tries == [0, 2, 10]
    assert readers(db)[DOC] == ["Manager"]
    assert values(db) == []
    assert counts(db) == (0, 0)


def test_retry_failed_brings_an_entry_below_a_folder_back(
    db, service, clock, monkeypatch
):
    tries = fail_until(monkeypatch, clock, 200)
    close(db, "Manager")
    serve(service, clock, 200)
    assert tries == [0, 2, 10, 42, 170]
    [failed] = values(db, indexing.failed_name)
    assert (failed["path"], failed["failures"]) == (DOC, indexing.FAILURES)
    assert counts(db) == (0, 1)
    assert readers(db)[DOC] == ["Anonymous"]
    with db.transaction() as conn:
        assert indexing.retry_failed(site_of(conn)) == 1
    assert counts(db) == (1, 0)
    serve(service, clock)
    assert readers(db)[DOC] == ["Manager"]
    assert counts(db) == (0, 0)


def test_a_kill_after_the_failure_loses_no_operation(db, service, clock, monkeypatch):
    class Killed(BaseException):
        """The end of the process."""

    tries = fail_until(monkeypatch, clock, 5)
    close(db, "Manager")
    begin = indexing.Indexer._begin

    def killed(self, tm, connection):
        if tries:
            raise Killed
        begin(self, tm, connection)

    with monkeypatch.context() as patch:
        patch.setattr(indexing.Indexer, "_begin", killed)
        with pytest.raises(Killed):
            service._serve(("", "site"))
    assert sorted(value["path"] for value in values(db)) == [FOLDER, DOC]
    assert readers(db) == {DOC: ["Anonymous"]}
    # The entry fails again for the same reindex of the folder: it keeps the
    # one operation that it has.
    serve(service, clock)
    [value] = values(db)
    assert (value["path"], value["failures"]) == (DOC, 1)
    serve(service, clock, 20)
    assert readers(db) == {FOLDER: ["Manager"], DOC: ["Manager"]}
    assert values(db) == []


def test_a_later_reindex_of_the_folder_does_not_wait_for_the_entry(
    db, service, clock, monkeypatch
):
    tries = fail_until(monkeypatch, clock, 1)
    close(db, "Manager")
    begin = indexing.Indexer._begin
    begins = []

    def changing(self, tm, connection):
        begin(self, tm, connection)
        begins.append(clock[0])
        if len(begins) == 2:
            # The entry failed, and the same run takes the new operation of
            # the folder in its next batch.
            clock[0] += 1
            close(db, "Editor")

    monkeypatch.setattr(indexing.Indexer, "_begin", changing)
    service._serve(("", "site"))
    assert tries == [0, 1]
    assert readers(db) == {FOLDER: ["Editor"], DOC: ["Editor"]}
    # The operation of the entry still waits.
    assert [value["path"] for value in values(db)] == [DOC]
    serve(service, clock, 2)
    assert readers(db) == {FOLDER: ["Editor"], DOC: ["Editor"]}
    assert values(db) == []


def test_a_run_ends_with_more_failing_entries_than_batches(
    db, service, clock, monkeypatch
):
    names = [f"doc-{number}" for number in range(5)]
    with db.transaction() as conn:
        add(site_of(conn), *names)
    paths = [f"/site/folder/{name}" for name in names]
    monkeypatch.setattr(indexing, "THREAD_BATCHES", 2)
    tries = fail_until(monkeypatch, clock, 1, paths)
    close(db, "Manager")
    serve(service, clock)
    assert len(tries) == 5
    assert readers(db)[FOLDER] == ["Manager"]
    assert readers(db)[DOC] == ["Manager"]
    assert sorted(value["path"] for value in values(db)) == paths
    assert not service._event.is_set()
    serve(service, clock, 2)
    assert set(map(tuple, readers(db).values())) == {("Manager",)}
    assert values(db) == []


def test_a_stale_path_whose_removal_fails_goes_later(db, service, clock, monkeypatch):
    # The document is at another path now. The queue has no operation for
    # the old path: another batch read it before the move.
    moved = "/site/folder/moved"
    with db.transaction() as conn:
        site = site_of(conn)
        site["folder"]["doc"].UID = "uid"
        site.portal_catalog._reindexObject(site["folder"]["doc"], ["UID"])
    with db.transaction() as conn:
        tree = site_of(conn)["folder"]._tree
        del tree["doc"]
        tree["moved"] = Doc("moved", "new", "uid")
    queue(db, "index", moved)
    stock = Catalog.uncatalog_object
    calls = []

    def uncatalog_object(self, path):
        calls.append(path)
        if len(calls) == 1:
            raise ValueError("an index does not remove the entry")
        stock(self, path)

    def holder():
        """Return the path that the catalog holds for the UID."""
        with db.transaction() as conn:
            catalog = site_of(conn).portal_catalog._catalog
            return catalog.paths[catalog.getIndex("UID")._index["uid"]]

    monkeypatch.setattr(Catalog, "uncatalog_object", uncatalog_object)
    serve(service, clock)
    assert entries(db) == {DOC: "old", moved: "new"}
    assert holder() == moved
    [value] = values(db)
    assert (value["op"], value["path"], value["failures"]) == ("unindex", DOC, 1)
    serve(service, clock, 2)
    assert calls == [DOC, DOC]
    assert entries(db) == {moved: "new"}
    assert holder() == moved
    assert values(db) == []
