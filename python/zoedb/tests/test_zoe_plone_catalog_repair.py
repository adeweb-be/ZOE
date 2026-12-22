"""The repair of the half-catalogued rows of a catalog
(`zoe.plone.catalog_repair`), without a Plone site.

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder with a
`portal_catalog`, whose `Catalog` of Products.ZCatalog holds the index
`portal_type`. Four objects have a row in the catalog and no entry in this
index: one at the top of the site, one in a folder that keeps its items in a
tree, the folder of a mount point, which is in another store, and one in this
folder. The objects have no `reindexObject`.

The tests check:

- the row of an object stays when its record, its container, the tree of its
  container or the application of the mounted database does not load. The
  report names the error, the other rows are repaired, and a run after the
  repair of the store repairs this one;
- a `ConflictError` ends the repair;
- the row of an object that is gone goes, also when traversal of its path
  finds another object;
- the row of an object that its container holds under another physical path
  stays.
"""

import contextlib

import pytest
import ZODB
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
from Products.ZCatalog.Catalog import Catalog as ZCatalogCatalog
from test_zoe_plone_indexing_failures import MountPoint, TreeFolder, lose
from Testing.makerequest import makerequest
from ZEO.Exceptions import ClientDisconnected
from ZODB.POSException import ConflictError, POSKeyError, StorageSystemError
from zope.globalrequest import clearRequest, setRequest

import zoe
from zoe.plone.catalog_repair import find_damage, repair

TOP = "/site/top"
DOC = "/site/folder/doc"
ARCHIVE = "/site/archive"
KEPT = "/site/archive/kept"
ROWS = (TOP, DOC, ARCHIVE, KEPT)


class Catalog(SimpleItem):
    """The calls of the catalog tool of CMFCore that the repair makes."""

    id = "portal_catalog"

    def __init__(self):
        self._catalog = ZCatalogCatalog()
        self._catalog.addIndex("portal_type", FieldIndex("portal_type"))

    def catalog_object(self, obj, uid):
        self._catalog.catalogObject(obj, uid)


class Item(SimpleItem):
    """An object of the site."""

    portal_type = "Item"

    def __init__(self, id):
        self.id = id


@pytest.fixture
def db(tmp_path):
    """The store of the site, with the store of the mounted folder in its
    `databases`."""
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    other = ZODB.DB(
        zoe.Storage(str(tmp_path / "other")),
        databases=db.databases,
        database_name="other",
    )
    with db.transaction() as conn:
        for connection in (conn, conn.get_connection("other")):
            app = connection.root()["Application"] = Application()
            app._setObject("site", Folder("site"), set_owner=False)
        app["site"]._setObject("archive", TreeFolder("archive"), set_owner=False)
        app["site"]["archive"].portal_type = "Folder"
        app["site"]["archive"]._tree["kept"] = Item("kept")
        site = conn.root()["Application"]["site"]
        site._setObject("portal_catalog", Catalog(), set_owner=False)
        site._setObject("top", Item("top"), set_owner=False)
        site._setObject("folder", TreeFolder("folder"), set_owner=False)
        site["folder"]._tree["doc"] = Item("doc")
        site._setObject("archive", MountPoint(ARCHIVE), set_owner=False)
        for path in ROWS:
            half_catalog(site, path)
    yield db
    clearRequest()
    other.close()
    db.close()


def half_catalog(site, path):
    """Add the row `path` to the catalog, without its entry in the index."""
    catalog = site.portal_catalog._catalog
    catalog.catalogObject(Item("row"), path)
    catalog.getIndex("portal_type").unindex_object(catalog.uids[path])


@contextlib.contextmanager
def tool(db):
    """Give the catalog of the site in a transaction, with a request."""
    with db.transaction() as conn:
        app = makerequest(conn.root()["Application"])
        setRequest(app.REQUEST)
        yield app["site"].portal_catalog


def run(db):
    """Repair the catalog. Return the number of the repaired rows, and the
    reason of each row that the repair left, by its path."""
    with tool(db) as catalog:
        report = repair(catalog, dry_run=False)
    left = {entry["path"]: entry["reason"] for entry in report["unrepaired"]}
    return report["half_catalogued"]["repaired"], left


def rows(db):
    """Return the paths of the catalog, and whether the index holds each."""
    with tool(db) as catalog:
        inner = catalog._catalog
        held = inner.getIndex("portal_type")._unindex
        return {path: rid in held for path, rid in inner.uids.items()}


def oid_of(db, name):
    """Return the database and the oid of an object that a test damages."""
    with db.transaction() as conn:
        if name == "mount point":
            app = conn.get_connection("other").root()["Application"]
            return db.databases["other"], app._p_oid
        folder = conn.root()["Application"]["site"]["folder"]
        found = {"object": folder["doc"], "container": folder, "tree": folder._tree}
        return db, found[name]._p_oid


@pytest.mark.parametrize("error", [POSKeyError, StorageSystemError, ClientDisconnected])
@pytest.mark.parametrize("name", ["object", "container", "tree", "mount point"])
def test_an_object_that_does_not_load_keeps_its_row(db, monkeypatch, name, error):
    paths = {ARCHIVE, KEPT} if name == "mount point" else {DOC}
    with monkeypatch.context() as patch:
        lose(*oid_of(db, name), patch, error)
        repaired, left = run(db)
        assert repaired == len(ROWS) - len(paths)
        assert set(left) == paths
        assert all(error.__name__ in reason for reason in left.values())
        assert rows(db) == {path: path not in paths for path in ROWS}
    # The store is repaired.
    assert run(db) == (len(paths), {})
    assert rows(db) == dict.fromkeys(ROWS, True)
    with tool(db) as catalog:
        assert not find_damage(catalog)["damaged"]


def test_a_conflict_ends_the_repair(db, monkeypatch):
    def conflict(oid):
        return ConflictError(oid=oid)

    with monkeypatch.context() as patch:
        lose(*oid_of(db, "object"), patch, conflict)
        with pytest.raises(ConflictError):
            run(db)
    assert rows(db) == dict.fromkeys(ROWS, False)


@pytest.mark.parametrize("path", [DOC, KEPT, "/site/folder/top", "/site/top/below"])
def test_the_row_of_an_object_that_is_gone_goes(db, path):
    """Traversal of `/site/folder/top` finds the object at `TOP`, and the
    object at `TOP` holds no other."""
    with db.transaction() as conn:
        site = conn.root()["Application"]["site"]
        if path in (DOC, KEPT):
            _, _, folder, name = path.split("/")
            del site[folder]._tree[name]
        else:
            half_catalog(site, path)
    assert run(db)[1] == {}
    assert rows(db) == {each: True for each in ROWS if each != path}


def test_an_object_with_another_physical_path_keeps_its_row(db):
    path = "/site/folder/alias"
    with db.transaction() as conn:
        site = conn.root()["Application"]["site"]
        site["folder"]._tree["alias"] = Item("name")
        half_catalog(site, path)
    repaired, left = run(db)
    assert repaired == len(ROWS)
    assert list(left) == [path]
    assert rows(db) == {**dict.fromkeys(ROWS, True), path: False}
