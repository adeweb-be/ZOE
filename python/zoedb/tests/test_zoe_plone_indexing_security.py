"""The security of the entries below a folder with queued indexing
(ADR 0047), without a Plone site: the processor and the indexer of
`zoe.plone.indexing` on a `zoe.Storage`.

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder with a
`portal_catalog`, whose `Catalog` of Products.ZCatalog holds the indexes
`allowedRolesAndUsers` and `review_state`. An item without tokens of its
own has those of its container, as the View of an item without a workflow
in Plone. `IndexQueue` stands for the indexing queue of CMFCore: it merges
the operations of an object as CMFCore does.

In each race, a batch takes its snapshot, then a save changes the security
of the folder, then the batch commits an item that it read before the
save. The save does not see the item in the catalog. The next batch must
still give the item the security of the folder.

The last tests search the catalog as an anonymous visitor, while an
operation waits for the indexer (`zoe.plone.access`).
"""

import contextlib
import sys
import types

import pytest
import transaction
import ZODB
from AccessControl.SecurityManagement import noSecurityManager
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
from Products.PluginIndexes.KeywordIndex.KeywordIndex import KeywordIndex
from Products.ZCatalog.Catalog import Catalog as ZCatalogCatalog
from ZODB.POSException import ConflictError, MountedStorageError, POSKeyError
from ZODB.utils import z64
from zope.component import getGlobalSiteManager, getUtility
from zope.component.interfaces import ISite
from zope.globalrequest import getRequest
from zope.interface import Interface, implementer

import zoe
import zoe.kv
from zoe.plone import access, indexing

SECURITY = "allowedRolesAndUsers"
STATE = "review_state"
FOLDER = "/site/folder"
ITEM = "/site/folder/item"

# The operations of the queue of CMFCore.
UNINDEX = -1
REINDEX = 0
INDEX = 1

# The queue of the current save.
QUEUE = []
# The paths that the indexer searched below.
SEARCHES = []


class IProcessor(Interface):
    """Stands for `IPortalCatalogQueueProcessor` of CMFCore."""


class StockProcessor:
    """Stands for `PortalCatalogProcessor` of CMFCore. No test reaches its
    catalog calls: the storage has namespaces."""

    def begin(self):
        pass


class IndexQueue:
    """The indexing queue of CMFCore, for the operations `INDEX`,
    `REINDEX` and `UNINDEX`."""

    def getState(self):
        return QUEUE[:]

    def optimize(self):
        """Merge the operations of each object: the union of the indexes,
        or no index when one operation names none."""
        merged = {}
        for op, obj, idxs, metadata in self.getState():
            path = path_of(obj)
            if path in merged:
                old_op, _obj, old_idxs, old_metadata = merged[path]
                op = max(op, old_op)
                idxs = sorted({*idxs, *old_idxs}) if idxs and old_idxs else []
                metadata = max(metadata, old_metadata)
            merged[path] = (op, obj, idxs, metadata)
        QUEUE[:] = merged.values()

    def process(self):
        self.optimize()
        processor = getUtility(IProcessor, name=indexing.UTILITY)
        processor.begin()
        for op, obj, idxs, metadata in QUEUE:
            if op == INDEX:
                processor.index(obj, idxs)
            elif op == UNINDEX:
                processor.unindex(obj)
            else:
                processor.reindex(obj, idxs, update_metadata=metadata)
        QUEUE.clear()


STOCK_OPTIMIZE = IndexQueue.optimize


class OutOfReach(SimpleItem):
    """Stands for a mount point of Products.ZODBMountPoint in the place of
    the catalog, whose database gives an error."""

    id = "portal_catalog"
    _isMountedObject = 1
    _v_connect_error = (POSKeyError, POSKeyError(z64), "")


def path_of(obj):
    return "/".join(obj.getPhysicalPath())


class Brain:
    """A result of a search of the catalog."""

    def __init__(self, path):
        self._path = path

    def getPath(self):
        return self._path


@implementer(ISite)
class Site(Folder):
    """A folder that is a local site and holds a catalog."""

    def getSiteManager(self):
        return getGlobalSiteManager()

    def setSiteManager(self, manager):
        raise NotImplementedError


class Catalog(SimpleItem):
    """The calls of the catalog tool of CMFCore that the indexer makes."""

    def __init__(self, id):
        self.id = id
        self._catalog = ZCatalogCatalog()
        self._catalog.addIndex(SECURITY, KeywordIndex(SECURITY))
        self._catalog.addIndex(STATE, FieldIndex(STATE))

    def _indexObject(self, obj):
        self._catalog.catalogObject(obj, path_of(obj))

    def _reindexObject(self, obj, idxs=(), update_metadata=1):
        self._catalog.catalogObject(
            obj, path_of(obj), idxs=list(idxs), update_metadata=update_metadata
        )

    def uncatalog_object(self, path):
        self._catalog.uncatalogObject(path)

    def searchResults(self):
        """Search with the rights of an anonymous visitor."""
        return self._catalog.searchResults({SECURITY: ["Anonymous"]})

    def unrestrictedSearchResults(self, path):
        SEARCHES.append(path)
        return [
            Brain(found)
            for found in self._catalog.uids.keys(path, path + "0")
            if found == path or found.startswith(path + "/")
        ]


class Content(Folder):
    """A content object. `inherited` holds the tokens of the object and of
    the items below it, when it has its own. `shown` holds the tokens of
    the object alone."""

    shown = None

    def __init__(self, id, inherited=None, shown=None):
        self.id = id
        self.review_state = "published"
        if inherited is not None:
            self.inherited = inherited
        if shown is not None:
            self.shown = shown

    def allowedRolesAndUsers(self):
        return list(self.shown or self.inherited)

    @property
    def _View_Permission(self):
        """The roles with the permission View. An item without tokens of its
        own takes them from its container."""
        return tuple(self.shown or self.inherited)

    def indexObject(self):
        QUEUE.append((INDEX, self, [], 1))

    def unindexObject(self):
        QUEUE.append((UNINDEX, self, [], 1))

    def reindexObject(self, idxs=(), update_metadata=1):
        QUEUE.append((REINDEX, self, list(idxs), update_metadata))

    def reindexObjectSecurity(self):
        """Reindex the security of each entry of the catalog at or below
        the object, as CMFCore does. The search processes the queue."""
        IndexQueue().process()
        for brain in self.portal_catalog.unrestrictedSearchResults(path=path_of(self)):
            obj = self.unrestrictedTraverse(brain.getPath())
            obj.reindexObject(idxs=[SECURITY], update_metadata=0)


@pytest.fixture(autouse=True)
def backend(monkeypatch):
    """The backend, installed on the stand-ins of CMFCore."""
    modules = {
        "": {},
        ".indexing": {
            "IndexQueue": IndexQueue,
            "PortalCatalogProcessor": StockProcessor,
        },
        ".interfaces": {"IPortalCatalogQueueProcessor": IProcessor},
        ".utils": {"getToolByName": getattr},
        ".CatalogTool": {"CatalogTool": Catalog},
    }
    for name, names in modules.items():
        module = types.ModuleType(f"Products.CMFCore{name}")
        vars(module).update(names)
        monkeypatch.setitem(sys.modules, module.__name__, module)
    # `_uid` needs plone.uuid.
    monkeypatch.setattr(indexing, "_uid", lambda obj: None)
    QUEUE.clear()
    indexing.install()
    yield
    indexing.uninstall()


@pytest.fixture
def db(tmp_path):
    """A store with a Zope application and a site with an empty catalog."""
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    with db.transaction() as conn:
        app = Application()
        conn.root()["Application"] = app
        app._setObject("site", Site("site"), set_owner=False)
        catalog = Catalog("portal_catalog")
        app["site"]._setObject("portal_catalog", catalog, set_owner=False)
    yield db
    db.close()


@contextlib.contextmanager
def save(db):
    """Yield the site on a connection of its own, then process the queue
    and commit, as a request does."""
    manager = transaction.TransactionManager()
    connection = db.open(transaction_manager=manager)
    try:
        yield connection.root()["Application"]["site"]
        IndexQueue().process()
        manager.commit()
    finally:
        QUEUE.clear()
        manager.abort()
        connection.close()


def add(container, id, **kwargs):
    container._setObject(id, Content(id, **kwargs), set_owner=False)
    container[id].indexObject()


def run(db, change=None):
    """Run the indexer until the queue is empty. Call `change` after the
    first batch took its snapshot."""
    changes = [] if change is None else [change]

    class Window(indexing.Indexer):
        def _begin(self, tm, connection):
            super()._begin(tm, connection)
            if changes:
                changes.pop()()

    connection = db.open()
    try:
        indexer = Window(connection.root()["Application"]["site"])
    finally:
        connection.close()
    SEARCHES.clear()
    indexer.run()
    assert changes == []
    assert queued(db) == []


def queued(db):
    """Return the operations of the queue, in order."""
    connection = db.open()
    try:
        catalog = connection.root()["Application"]["site"].portal_catalog
        name = indexing.queue_name(catalog._p_oid)
        return [
            indexing.decode(value)
            for _key, value in zoe.kv.Namespace(connection, "durable", name).scan()
        ]
    finally:
        connection.close()


def values(db):
    """Return the tokens of each entry of the catalog, by path."""
    connection = db.open()
    try:
        catalog = connection.root()["Application"]["site"].portal_catalog._catalog
        index = catalog.getIndex(SECURITY)
        return {
            path: sorted(index.getEntryForObject(rid, ()))
            for path, rid in catalog.uids.items()
        }
    finally:
        connection.close()


def close(folder):
    """Make `folder` private, as a transition of its workflow does."""
    folder.inherited = ["Manager"]
    folder.review_state = "private"
    folder.reindexObject(idxs=[STATE])
    folder.reindexObjectSecurity()


def change_state(site):
    """`Change state` of the folder contents."""
    close(site["folder"])
    site["folder"].reindexObject()


def remap(site):
    """The change of the workflow of a type in its control panel."""
    site["folder"].inherited = ["Manager"]
    site["folder"].reindexObject(idxs=[SECURITY, STATE])


@pytest.mark.parametrize("change", [change_state, remap])
def test_a_security_reindex_that_merges_with_another_reaches_a_new_item(db, change):
    with save(db) as site:
        add(site, "folder", inherited=["Anonymous"])
    run(db)
    with save(db) as site:
        add(site["folder"], "item")

    def later():
        with save(db) as site:
            # The batch did not commit the item yet.
            assert site.portal_catalog._catalog.uids.get(ITEM) is None
            change(site)

    run(db, later)
    assert values(db) == {FOLDER: ["Manager"], ITEM: ["Manager"]}


def test_a_share_that_goes_away_reaches_a_new_item_of_a_public_folder(db):
    # The value of the folder is Anonymous, with the share and without it.
    with save(db) as site:
        add(site, "folder", inherited=["Manager", "user:reader"], shown=["Anonymous"])
    run(db)
    with save(db) as site:
        add(site["folder"], "item")

    def later():
        with save(db) as site:
            folder = site["folder"]
            folder.inherited = ["Manager"]
            folder.reindexObjectSecurity()
            # The event of the Sharing page.
            folder.reindexObject()

    run(db, later)
    assert values(db) == {FOLDER: ["Anonymous"], ITEM: ["Manager"]}


def test_a_transition_of_a_folder_that_the_catalog_does_not_hold_yet(db):
    with save(db) as site:
        add(site, "folder", inherited=["Anonymous"])
        add(site["folder"], "item")

    def later():
        with save(db) as site:
            assert not site.portal_catalog._catalog.uids
            close(site["folder"])

    run(db, later)
    assert values(db) == {FOLDER: ["Manager"], ITEM: ["Manager"]}


def test_the_processor_writes_the_security_reindex_that_the_merge_hides(db):
    with save(db) as site:
        add(site, "folder", inherited=["Anonymous"])
    run(db)
    with save(db) as site:
        change_state(site)
    assert [(value["op"], value["path"], value["idxs"]) for value in queued(db)] == [
        # The search of `reindexObjectSecurity` processed the queue.
        ("reindex", FOLDER, [STATE]),
        ("reindex", FOLDER, []),
        ("reindex", FOLDER, [SECURITY]),
    ]
    assert [value["metadata"] for value in queued(db)] == [True, True, False]


def test_a_reindex_without_a_security_change_searches_no_subtree(db):
    with save(db) as site:
        add(site, "folder", inherited=["Anonymous"])
        # The save created the folder: no batch read it before.
        IndexQueue().process()
        site["folder"].reindexObject(idxs=[STATE])
    assert [value["op"] for value in queued(db)] == ["index", "reindex"]
    run(db)
    # The add of an item reindexes all indexes of its folder.
    with save(db) as site:
        add(site["folder"], "item")
        site["folder"].reindexObject()
    assert len(queued(db)) == 2
    run(db)
    assert SEARCHES == []


def test_a_save_fails_while_the_catalog_is_out_of_reach(db):
    """The operations of the save would go to a queue that no indexer
    reads."""
    with db.transaction() as conn:
        conn.root()["Application"]["site"]._setOb("portal_catalog", OutOfReach())
    last = db.storage.lastTransaction()
    with pytest.raises(MountedStorageError), save(db) as site:
        add(site, "doc")
    assert db.storage.lastTransaction() == last


def test_uninstall_gives_the_stock_merge_back():
    assert IndexQueue.optimize is not STOCK_OPTIMIZE
    indexing.uninstall()
    assert IndexQueue.optimize is STOCK_OPTIMIZE


def published(db):
    """Give the site a public folder with two items that take the tokens of
    the folder, and run the indexer."""
    with save(db) as site:
        add(site, "folder", inherited=["Anonymous"])
        add(site["folder"], "item")
        add(site["folder"], "other")
    run(db)


@contextlib.contextmanager
def visitor(db):
    """Yield the search of an anonymous visitor, on a snapshot of its own. It
    gives paths."""
    noSecurityManager()
    manager = transaction.TransactionManager()
    connection = db.open(transaction_manager=manager)
    catalog = connection.root()["Application"]["site"].portal_catalog
    try:
        yield lambda: sorted(
            catalog._catalog.paths[brain.getRID()] for brain in catalog.searchResults()
        )
    finally:
        manager.abort()
        connection.close()


def seen(db):
    """Return the paths that a new visitor finds."""
    with visitor(db) as search:
        return search()


def access_keys(db, flavour="durable", prefix=access.WAITING):
    """Return the paths of the access keys of a namespace."""
    with db.transaction() as conn:
        oid = conn.root()["Application"]["site"].portal_catalog._p_oid
        pairs = zoe.kv.Namespace(conn, flavour, prefix + oid.hex()).scan()
        return sorted({path.decode() for _key, path in pairs})


OTHER = "/site/folder/other"


def test_a_visitor_does_not_find_the_items_of_a_folder_that_closes(db):
    published(db)
    assert seen(db) == [FOLDER, ITEM, OTHER]
    with visitor(db) as before:
        with save(db) as site:
            close(site["folder"])
        with visitor(db) as during:
            run(db)
            # The key left the queue after the snapshot of this visitor.
            assert access_keys(db) == []
            assert during() == []
        # The folder was public in this snapshot.
        assert before() == [FOLDER, ITEM, OTHER]
    assert seen(db) == []


def test_a_visitor_does_not_find_an_item_that_is_gone(db):
    published(db)
    with save(db) as site:
        site["folder"]["item"].unindexObject()
        IndexQueue().process()
        site["folder"]._delObject("item")
    assert access_keys(db) == [ITEM]
    assert seen(db) == [FOLDER, OTHER]
    run(db)
    assert seen(db) == [FOLDER, OTHER]
    assert access_keys(db) == []
    assert access_keys(db, "ephemeral", access.DONE) == [ITEM]


def test_an_add_and_an_edit_write_no_access_key(db):
    published(db)
    with save(db) as site:
        add(site["folder"], "new")
        site["folder"]["new"].reindexObjectSecurity()
        site["folder"]["item"].reindexObject()
        site["folder"]["other"].reindexObject(idxs=[STATE])
    assert access_keys(db) == []


def test_a_visitor_keeps_the_entry_of_an_item_that_stays_public(db):
    published(db)
    with save(db) as site:
        site["folder"].reindexObjectSecurity()
    assert access_keys(db) == [FOLDER, ITEM, OTHER]
    assert seen(db) == [FOLDER, ITEM, OTHER]


def test_the_highest_paths():
    paths = {"/a/b", "/a/b/c", "/a/b-c", "/a/b/c/d", "/a/bc", "/b", "/a/b.c/d"}
    assert access.highest(paths) == ["/a/b-c", "/a/b.c/d", "/a/b", "/a/bc", "/b"]
    assert access.highest([]) == []


def test_the_searches_of_one_connection_follow_the_keys(db):
    published(db)
    noSecurityManager()
    manager = transaction.TransactionManager()
    connection = db.open(transaction_manager=manager)
    catalog = connection.root()["Application"]["site"].portal_catalog

    def found():
        manager.begin()
        return sorted(
            catalog._catalog.paths[brain.getRID()] for brain in catalog.searchResults()
        )

    try:
        everything = [FOLDER, ITEM, OTHER]
        assert found() == everything
        for _ in range(2):
            with save(db) as site:
                close(site["folder"])
            assert found() == found() == []
            run(db)
            assert found() == []
            with save(db) as site:
                site["folder"].inherited = ["Anonymous"]
                site["folder"].reindexObjectSecurity()
            run(db)
            assert found() == found() == everything
    finally:
        manager.abort()
        connection.close()


def test_each_try_of_a_batch_has_a_request_of_its_own(db):
    # Plone keeps values for the life of a request, such as the settings of
    # the registry. A batch must not read those of an older snapshot.
    requests = []

    class Watched(indexing.Indexer):
        def _begin(self, tm, connection):
            super()._begin(tm, connection)
            requests.append(getRequest())
            if len(requests) == 1:
                raise ConflictError("the first try fails")

    with save(db) as site:
        for name in ("one", "two", "three"):
            add(site, name)
    connection = db.open()
    try:
        indexer = Watched(connection.root()["Application"]["site"], batch_size=1)
    finally:
        connection.close()
    indexer.run()
    assert queued(db) == []
    assert len(requests) >= 4
    assert None not in requests
    assert len({id(request) for request in requests}) == len(requests)
    assert getRequest() is None
