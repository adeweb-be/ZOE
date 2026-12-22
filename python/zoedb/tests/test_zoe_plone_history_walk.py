"""Unit tests of the walk of the workflow histories of `zoe.plone`, without
a Plone site: `move_histories`, `restore_histories` and their import steps
(ADR 0046, section 10).

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder with a `portal_catalog`
that gives one entry for each path of a list, as the catalog tool of CMFCore
does. The tests give `getToolByName` of CMFCore, and the interface of the
Dexterity types.

The tests check:

- an entry whose object is gone does not stop the walk: the object after it
  changes, and the log gives the path of the entry;
- an entry at the old path of an object that traversal acquires counts as
  gone too;
- an error of the store stops the walk, also the one that a folder gives as
  a missing item, and the one that a mount point hides;
- the walk frees the pickle cache, and loses no change that is not
  committed;
- the import steps log the number of skipped entries.
"""

import logging
import sys
import types

import pytest
import transaction
import ZODB
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from persistent.mapping import PersistentMapping
from test_zoe_plone_indexing_failures import MountPoint
from Testing.makerequest import makerequest
from ZODB.Connection import Connection
from ZODB.POSException import (
    ConflictError,
    POSKeyError,
    StorageError,
    StorageSystemError,
)
from zope.globalrequest import clearRequest, setRequest
from zope.interface import Interface, alsoProvides

import zoe
from zoe.plone import history


class Brain:
    """An entry of the catalog, which finds its object by traversal."""

    def __init__(self, catalog, path):
        self._catalog = catalog
        self._path = path

    def getPath(self):
        return self._path

    def _unrestrictedGetObject(self):
        return self._catalog.unrestrictedTraverse(self._path)


class Catalog(SimpleItem):
    """The catalog of a site: a list of paths."""

    def __init__(self, id):
        self.id = id
        self.paths = ()

    def unrestrictedSearchResults(self, **query):
        return [Brain(self, path) for path in self.paths]


class Doc(SimpleItem):
    """A content object of a site."""

    def __init__(self, id):
        self.id = id


class DamagedFolder(Folder):
    """A folder whose tree of items does not load. As a BTreeFolder2, it
    gives each item as missing, and `hasObject` raises the error."""

    def hasObject(self, id):
        raise POSKeyError(self._p_oid)


class Context:
    """The context of an import step: the files of a profile and a site."""

    def __init__(self, site, *files):
        self._site = site
        self._files = files

    def readDataFile(self, name):
        return b"marker" if name in self._files else None

    def getSite(self):
        return self._site

    def getLogger(self, name):
        return logging.getLogger(name)


@pytest.fixture(autouse=True)
def plone(monkeypatch):
    """Give the names of Plone that the walk and the import steps import."""

    class IDexterityFTI(Interface):
        """The interface of a Dexterity type."""

    modules = {
        "Products.CMFCore.utils": {"getToolByName": getattr},
        "plone.dexterity.interfaces": {"IDexterityFTI": IDexterityFTI},
    }
    for name, names in modules.items():
        module = types.ModuleType(name)
        module.__dict__.update(names)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(history, "history_types", lambda site: ["Document"])


@pytest.fixture
def db(tmp_path):
    """A store with a Zope application that holds the empty site `site`. The
    pickle cache of a connection keeps 20 objects."""
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")), cache_size=20)
    with db.transaction() as conn:
        app = Application()
        conn.root()["Application"] = app
        app._setObject("site", Folder("site"), set_owner=False)
        site = app["site"]
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        site._setObject("portal_types", Folder("portal_types"), set_owner=False)
    yield db
    db.close()


@pytest.fixture
def site(db):
    """The site in a connection of the thread, with a request."""
    connection = db.open()
    app = makerequest(connection.root()["Application"])
    setRequest(app.REQUEST)
    yield app["site"]
    clearRequest()
    transaction.abort()
    connection.close()


def add(container, name, kind=history.WorkflowHistory):
    """Add a content object with the behaviour and a history of the class
    `kind`."""
    doc = Doc(name)
    doc.workflow_history = kind({"wf": ({"review_state": name},)})
    alsoProvides(doc, history.IAppendOnlyHistory)
    container._setObject(name, doc, set_owner=False)


def fill(db, paths, kind=history.WorkflowHistory, names=("good",)):
    """Commit the objects `names` to the site, and the entries `paths` to
    its catalog."""
    with db.transaction() as conn:
        site = conn.root()["Application"]["site"]
        for name in names:
            add(site, name, kind)
        site.portal_catalog.paths = tuple(paths)


def committed(db, name="good"):
    """The class of the committed history of the object `name`, and its
    items."""
    with db.transaction() as conn:
        found = conn.root()["Application"]["site"][name].workflow_history
        return type(found), dict(found)


def messages(caplog):
    return [record.getMessage() for record in caplog.records]


MOVES = [
    (history.restore_histories, history.WorkflowHistory, history._stock()),
    (history.move_histories, PersistentMapping, history.WorkflowHistory),
]


@pytest.mark.parametrize("walk, before, after", MOVES, ids=["restore", "move"])
def test_a_stale_entry_does_not_stop_the_walk(db, site, caplog, walk, before, after):
    stale = ("/site/gone", "/site/gone/below")
    fill(db, [*stale, "/site/good"], before)
    transaction.begin()
    with caplog.at_level("WARNING", logger="zoe.plone"):
        assert walk(site) == 1
    assert committed(db) == (after, {"wf": ({"review_state": "good"},)})
    for path in stale:
        assert sum(f"{path}:" in text for text in messages(caplog)) == 1
    # A second run changes nothing, and ends too.
    assert walk(site) == 0


def test_an_entry_at_an_old_path_counts_as_gone(db, site, caplog):
    # `moved` was in `folder`. Traversal of its old path acquires the object
    # at its new path.
    with db.transaction() as conn:
        root = conn.root()["Application"]["site"]
        root._setObject("folder", Folder("folder"), set_owner=False)
    fill(db, ["/site/folder/moved"], names=("moved",))
    transaction.begin()
    assert site.unrestrictedTraverse("/site/folder/moved").getId() == "moved"
    with caplog.at_level("INFO", logger="zoe.plone"):
        history.uninstall(Context(site, history.UNINSTALL))
    # The log says that the entry has no object, and what to check.
    assert any("/site/folder/moved:" in text for text in messages(caplog))
    assert any("skipped 1 catalog entries" in text for text in messages(caplog))
    assert any("zoe convert --to-data-fs" in text for text in messages(caplog))
    assert committed(db, "moved")[0] is history.WorkflowHistory


@pytest.mark.parametrize(
    "error", [ConflictError(), POSKeyError(b"\0" * 8), StorageSystemError("damage")]
)
def test_an_error_of_the_store_stops_the_walk(db, site, monkeypatch, error):
    fill(db, ["/site/good"])
    transaction.begin()

    def fail(brain):
        raise error

    monkeypatch.setattr(Brain, "_unrestrictedGetObject", fail)
    with pytest.raises(type(error)):
        history.restore_histories(site)


def test_a_folder_whose_tree_does_not_load_stops_the_walk(db, site):
    with db.transaction() as conn:
        root = conn.root()["Application"]["site"]
        root._setObject("damaged", DamagedFolder("damaged"), set_owner=False)
    fill(db, ["/site/damaged/doc", "/site/good"])
    transaction.begin()
    with pytest.raises(POSKeyError):
        history.restore_histories(site)


@pytest.mark.parametrize("path", ["/site/archive", "/site/archive/doc"])
def test_a_mount_point_that_fails_stops_the_walk(db, site, monkeypatch, path):
    def fail(connection, name):
        raise StorageSystemError("damage")

    monkeypatch.setattr(Connection, "get_connection", fail)
    with db.transaction() as conn:
        root = conn.root()["Application"]["site"]
        root._setObject("archive", MountPoint("/site/archive"), set_owner=False)
    fill(db, [path, "/site/good"])
    transaction.begin()
    with pytest.raises(StorageError):
        history.restore_histories(site)


def test_the_walk_frees_the_pickle_cache(db, site, monkeypatch):
    # No history changes, so the walk commits nothing.
    names = [f"doc-{number}" for number in range(100)]
    fill(db, [f"/site/{name}" for name in names], PersistentMapping, names)
    transaction.begin()
    monkeypatch.setattr(history, "BATCH", 10)
    loaded = []

    def restore(obj, restore=history.restore):
        changed = restore(obj)
        loaded.append(site._p_jar._cache.cache_non_ghost_count)
        return changed

    monkeypatch.setattr(history, "restore", restore)
    assert history.restore_histories(site) == 0
    assert len(loaded) == 100
    # The cache keeps 20 objects, and the walk loads 10 between two releases.
    # Without a release, the cache holds each document at the end.
    assert max(loaded) < 50


def test_the_release_of_the_cache_loses_no_change(db, site, monkeypatch):
    # The walk frees the cache after each 10 entries. It commits the 6
    # changes at its end only.
    names = [f"doc-{number}" for number in range(60)]
    fill(db, [f"/site/{name}" for name in names], PersistentMapping, names)
    changed = names[::10]
    with db.transaction() as conn:
        root = conn.root()["Application"]["site"]
        for name in changed:
            history.ensure(root[name])
    transaction.begin()
    monkeypatch.setattr(history, "BATCH", 10)
    before = db.storage.lastTransaction()
    freed = []
    free = Connection.cacheGC

    def cache_gc(connection):
        freed.append(db.storage.lastTransaction())
        free(connection)

    monkeypatch.setattr(Connection, "cacheGC", cache_gc)
    assert history.restore_histories(site) == len(changed)
    assert freed == [before] * 6
    for name in changed:
        state = {"wf": ({"review_state": name},)}
        assert committed(db, name) == (history._stock(), state)


@pytest.mark.parametrize(
    "step, name, before, verb",
    [
        (history.uninstall, history.UNINSTALL, history.WorkflowHistory, "restored"),
        (history.import_histories, history.MOVE, PersistentMapping, "moved"),
    ],
    ids=["uninstall", "default"],
)
def test_the_import_logs_the_number_of_skipped_entries(
    db, site, caplog, step, name, before, verb
):
    fill(db, ["/site/gone", "/site/good", "/site/lost"], before)
    transaction.begin()
    with caplog.at_level("INFO", logger="zoe.plone"):
        step(Context(site, name))
    expected = (
        f"{verb} 1 workflow histories, skipped 2 catalog entries without an object"
    )
    assert expected in messages(caplog)
