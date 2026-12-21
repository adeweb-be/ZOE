"""Acceptance test of the swap of the index `allowedRolesAndUsers` of the
backend `security`, without a Plone site: a request in flight during the
swap loses no change of the index.

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder that is a local site
of zope.component and holds a `ZCatalog` with two indexes. Each content
object gives its own value of `allowedRolesAndUsers`. Without the indexer
of CMFPlone, each entry of the `ZoeSecurityIndex` is opaque: it keeps that
value.

A request runs as the publisher of Zope runs it: again after a
`ConflictError`. It changes the index on its own connection, the swap
commits, then the request commits. Each test runs in both directions, with
the structural merges of the storage on and off.

The test checks:

- a request that changes, adds or removes an entry runs again, and the new
  index then holds its value;
- the same for an index of an old site, which holds no counter yet;
- a request that changes another index of the catalog does not run again;
- a change that commits during the swap makes the swap run again;
- the undo of the swap gives the old index back, and a request that began
  before the swap then commits on it at its first try.
"""

import pytest
import transaction
import ZODB
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
from Products.PluginIndexes.KeywordIndex.KeywordIndex import KeywordIndex
from Products.ZCatalog.ZCatalog import ZCatalog
from ZODB.POSException import ConflictError
from zope.component import getGlobalSiteManager
from zope.component.interfaces import ISite
from zope.interface import implementer

import zoe
from zoe.plone import security

INDEX = security.INDEX
SITE = ("", "site")
# The class of the index after each swap.
AFTER = {
    "replace_index": security.ZoeSecurityIndex,
    "restore_index": KeywordIndex,
}
# The tries of a request before its error goes out.
TRIES = 3


@implementer(ISite)
class Site(Folder):
    """A folder that is a local site and holds a catalog."""

    def getSiteManager(self):
        return getGlobalSiteManager()

    def setSiteManager(self, manager):
        raise NotImplementedError


class Catalog(ZCatalog):
    """A catalog that makes a `KeywordIndex` from its name, without the
    registration of its product."""

    def addIndex(self, name, type, extra=None):
        if type == "KeywordIndex":
            type = KeywordIndex(name)
        super().addIndex(name, type, extra)


class Content(SimpleItem):
    """A content object that gives its value of each index."""

    def __init__(self, id, *allowed):
        self.id = id
        self.Title = id
        self.allowedRolesAndUsers = allowed


@pytest.fixture(params=["on", "off"])
def db(request, tmp_path, monkeypatch):
    """A store with a site, its catalog and the contents `doc` and
    `other`."""
    monkeypatch.setattr(security, "_stock_entry", lambda obj, tool: False)
    storage = zoe.Storage(str(tmp_path / "store"), structural_merges=request.param)
    db = ZODB.DB(storage)
    with db.transaction() as conn:
        app = conn.root()["Application"] = Application()
        app._setObject("site", Site("site"), set_owner=False)
        site = app.site
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        site.portal_catalog.addIndex("Title", FieldIndex("Title"))
        site.portal_catalog.addIndex(INDEX, "KeywordIndex")
        add(site, "doc", "Anonymous")
        add(site, "other", "Manager")
    yield db
    db.close()


@pytest.fixture(params=["replace_index", "restore_index"])
def change(request, db):
    """The name of the swap. The catalog of `db` holds the index that the
    swap takes out."""
    if request.param == "restore_index":
        swap(db, "replace_index")
    return request.param


def add(site, name, *allowed):
    site._setObject(name, Content(name, *allowed), set_owner=False)
    site.portal_catalog.catalog_object(site[name], f"/site/{name}")


def share(site):
    """Change the value of `doc`, and reindex it as a security reindex."""
    site.doc.allowedRolesAndUsers = ("Manager", "user:reader")
    site.portal_catalog.catalog_object(
        site.doc, "/site/doc", idxs=[INDEX], update_metadata=0
    )


def create(site):
    add(site, "new", "user:author")


def remove(site):
    site.portal_catalog.uncatalog_object("/site/doc")
    site._delObject("doc")


def rename(site):
    """Change the title of `doc`, and reindex the title alone."""
    site.doc.Title = "renamed"
    site.portal_catalog.catalog_object(
        site.doc, "/site/doc", idxs=["Title"], update_metadata=0
    )


def run(db, work, meanwhile=lambda: None):
    """Run the request `work` on its own connection, again after each
    conflict. Call `meanwhile` before its first commit. Return the number
    of its tries."""
    manager = transaction.TransactionManager()
    conn = db.open(transaction_manager=manager)
    try:
        for tries in range(1, TRIES + 1):
            manager.begin()
            work(conn.root()["Application"].site)
            if tries == 1:
                meanwhile()
            try:
                manager.commit()
            except ConflictError:
                manager.abort()
            else:
                return tries
        raise AssertionError(f"the request has a conflict at each of {TRIES} tries")
    finally:
        manager.abort()
        conn.close()


def swap(db, name):
    """Run the swap `name` in its own transaction, as the backend does."""
    security._swap(db, SITE, getattr(security, name))
    assert type_of_index(db) is AFTER[name]


def undo_the_swap(db):
    (newest, *_) = [
        entry["id"]
        for entry in db.undoLog(0, 20)
        if entry["description"].startswith("zoe.plone: security index")
    ]
    manager = transaction.TransactionManager()
    db.undo(newest, manager.get())
    manager.commit()


def type_of_index(db):
    with db.transaction() as conn:
        catalog = conn.root()["Application"].site.portal_catalog
        return type(catalog._catalog.indexes[INDEX])


def values(db):
    """Return the value of each entry of the catalog, by its path. The
    index holds no entry outside the catalog."""
    with db.transaction() as conn:
        catalog = conn.root()["Application"].site.portal_catalog._catalog
        index = catalog.getIndex(INDEX)
        assert index.numObjects() == len(catalog.paths)
        return {
            path: sorted(index.getEntryForObject(rid, ()))
            for rid, path in catalog.paths.items()
        }


@pytest.mark.parametrize(
    ("work", "expected"),
    [
        (share, {"/site/doc": ["Manager", "user:reader"], "/site/other": ["Manager"]}),
        (
            create,
            {
                "/site/doc": ["Anonymous"],
                "/site/new": ["user:author"],
                "/site/other": ["Manager"],
            },
        ),
        (remove, {"/site/other": ["Manager"]}),
    ],
    ids=["share", "create", "remove"],
)
def test_the_new_index_holds_the_change_of_a_request_in_flight(
    db, change, work, expected
):
    tries = run(db, work, meanwhile=lambda: swap(db, change))
    assert type_of_index(db) is AFTER[change]
    assert values(db) == expected
    assert tries == 2


def test_a_request_in_flight_makes_the_counter_of_an_old_index(db):
    with db.transaction() as conn:
        catalog = conn.root()["Application"].site.portal_catalog._catalog
        del catalog.indexes[INDEX]._counter
        assert catalog.indexes[INDEX]._counter is None
    tries = run(db, share, meanwhile=lambda: swap(db, "replace_index"))
    assert values(db)["/site/doc"] == ["Manager", "user:reader"]
    assert tries == 2


def test_a_request_that_changes_another_index_commits_at_its_first_try(db, change):
    assert run(db, rename, meanwhile=lambda: swap(db, change)) == 1
    assert type_of_index(db) is AFTER[change]


def test_a_change_that_commits_during_the_swap_makes_it_run_again(
    db, change, monkeypatch
):
    stock = getattr(security, change)
    tries = []

    def late(catalog):
        """Run the swap, then commit a request before its commit."""
        changed = stock(catalog)
        tries.append(changed)
        if len(tries) == 1:
            assert run(db, share) == 1
        return changed

    monkeypatch.setattr(security, change, late)
    swap(db, change)
    assert tries == [True, True]
    assert values(db)["/site/doc"] == ["Manager", "user:reader"]


def test_the_undo_of_the_swap_gives_the_old_index_back(db, change):
    before = type_of_index(db)

    def swap_and_undo():
        swap(db, change)
        undo_the_swap(db)

    assert run(db, share, meanwhile=swap_and_undo) == 1
    assert type_of_index(db) is before
    assert values(db)["/site/doc"] == ["Manager", "user:reader"]
