"""Acceptance test of the registration of a site inside a folder (ADR 0059,
section 1), and of the search of the sites that the backends of `zoe.plone`
share, without a Plone site.

Plone is not installed in the environment of these tests. The Zope
application of the store holds sites: OFS folders with the interfaces of a
site, each with a ZCatalog `portal_catalog`, a lexicon and a text index. A
stand-in of `Products.CMFCore.interfaces` gives `ISiteRoot`. The test calls
`site_added` and `site_removed` of the backend `catalog` as the events of
Plone do.

- A start of an instance keeps the key of a site in a folder, twice in a
  row and also after the store opens again, and a text search of the site
  answers.
- A start that changes no key commits nothing.
- The key of a deleted site goes: at the delete with the backend, at the
  first start after a pack without it. A key without a record, a key of
  another object and a key that is no oid go.
- An error of the storage removes no key.
- Each of two databases keeps the keys of its own sites, also when two
  catalogs have one oid.
- A site gets its key when one transaction creates it and the folder that
  holds it. The key goes to the database that holds the catalog.
- A closed database of the group stops no registration.
- `uninstall()` refuses while a site in a folder holds a `ZoeTextIndex`,
  then removes its key.
- The import of `zoe.plone:text` registers a site that has no key.
- The backends `security`, `indexing` and `reindex` find a site in a
  folder.
- The search tells which registered catalogs an error of the store hides,
  and logs each one once. A catalog that is gone is not one of them.
- `uninstall()` also refuses while a site that does not load holds a
  `ZoeTextIndex`.
- While one site does not load, the catalog mirror registers the other one,
  the indexer of a new process serves it, and the backend `security` puts
  its index into it. The uninstall of `security` changes it and names the
  site that does not load; after the repair, a second call does the rest.
"""

import atexit
import contextlib
import logging
import sys
import time
import types

import Products
import pytest
import transaction
import ZODB
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from Products.PluginIndexes.interfaces import IPluggableIndex
from Products.PluginIndexes.KeywordIndex.KeywordIndex import KeywordIndex
from Products.ZCatalog.ZCatalog import ZCatalog
from Products.ZCTextIndex.Lexicon import CaseNormalizer, Splitter
from Products.ZCTextIndex.ZCTextIndex import PLexicon, ZCTextIndex
from support import TIMEOUT, commit_kv
from test_zoe_plone_indexing_failures import TreeFolder
from ZODB.Connection import Connection
from ZODB.POSException import (
    POSKeyError,
    StorageError,
    StorageSystemError,
    Unsupported,
)
from ZODB.utils import oid_repr, u64
from zope.component import getGlobalSiteManager
from zope.component.interfaces import ISite
from zope.interface import Interface, implementer
from zope.lifecycleevent import ObjectAddedEvent, ObjectRemovedEvent
from zope.processlifetime import DatabaseOpenedWithRoot

import zoe
import zoe.kv
import zoe.storage
from zoe.plone import _sites, indexing, reindex, security, textindex
from zoe.plone import catalog as backend
from zoe.plone.textindex import ZoeTextIndex

INDEX = "SearchableText"


class ISiteRoot(Interface):
    """The stand-in of the interface of CMFCore."""


@implementer(ISiteRoot, ISite)
class Site(Folder):
    """A folder that is a site."""


class Document(SimpleItem):
    """An object of a site, with a text."""

    def __init__(self, id, text):
        self.id = id
        self.text = text

    def SearchableText(self):
        return self.text


@pytest.fixture
def backend_on(monkeypatch):
    """Install the backend `catalog` for the test, with no root database."""
    interfaces = types.ModuleType("Products.CMFCore.interfaces")
    interfaces.ISiteRoot = ISiteRoot
    package = types.ModuleType("Products.CMFCore")
    package.__path__ = []
    package.interfaces = interfaces
    monkeypatch.setitem(sys.modules, "Products.CMFCore", package)
    monkeypatch.setitem(sys.modules, "Products.CMFCore.interfaces", interfaces)
    monkeypatch.setattr(backend, "_root", {})
    backend.install()
    yield
    # The uninstall reads no database of the test.
    backend._root.clear()
    backend.uninstall()


@contextlib.contextmanager
def application(db):
    """Open the Zope application of `db` with the transaction manager of the
    thread. At the end, abort the transaction."""
    connection = db.open()
    try:
        yield connection.root()["Application"]
    finally:
        transaction.abort()
        connection.close()


def create(path, **options):
    """Create a store in `path` with a Zope application that holds the
    folder `folder`. Return its database."""
    db = ZODB.DB(zoe.Storage(str(path)), **options)
    connection = db.open()
    app = Application()
    connection.root()["Application"] = app
    app._setObject("folder", Folder("folder"), set_owner=False)
    transaction.commit()
    connection.close()
    return db


@pytest.fixture
def db(tmp_path, backend_on):
    db = create(tmp_path / "store")
    yield db
    db.close()


@pytest.fixture
def mounted(tmp_path, backend_on, monkeypatch):
    """A root database `main`, and a database `other` of its group that
    holds the folder at the mount point `/mnt`, with a folder in it."""
    main = create(tmp_path / "main", database_name="main")
    other = ZODB.DB(
        zoe.Storage(str(tmp_path / "other")),
        databases=main.databases,
        database_name="other",
    )
    with application(main) as app:
        folder = Folder("mnt")
        app._p_jar.get_connection("other").add(folder)
        app._setObject("mnt", folder, set_owner=False)
        app.mnt._setObject("folder", Folder("folder"), set_owner=False)
        transaction.commit()
    monkeypatch.setattr(indexing, "_mount_paths", lambda: [("/mnt", "other")])
    yield main, other
    main.close()
    other.close()


def add_site(db, path, kind=ZoeTextIndex, text="kalo mite"):
    """Add a site at `path` with the backend, as Plone does. Its catalog
    holds a text index of the class `kind`, or none, and the object `doc`
    with the text `text`, or no object. Return the oid of the catalog."""
    with application(db) as app:
        place, name = path.rsplit("/", 1)
        parent = app.unrestrictedTraverse(place) if place else app
        parent._setObject(name, Site(name), set_owner=False)
        site = parent._getOb(name)
        site._setObject("portal_catalog", ZCatalog("portal_catalog"), set_owner=False)
        tool = site.portal_catalog
        lexicon = PLexicon("lexicon", "", Splitter(), CaseNormalizer())
        tool._setObject("lexicon", lexicon, set_owner=False)
        backend.site_added(site, ObjectAddedEvent(site, parent, name))
        transaction.commit()
        if kind is not None:
            extra = types.SimpleNamespace(
                lexicon_id="lexicon", index_type="Okapi BM25 Rank"
            )
            tool._catalog.addIndex(INDEX, kind(INDEX, extra, tool))
        if text is not None:
            site._setObject("doc", Document("doc", text), set_owner=False)
            tool.catalog_object(site.doc, f"{path}/doc")
        transaction.commit()
        return tool._catalog._p_oid


def delete_site(db, path, event):
    """Delete the site at `path`. With `event`, call the backend as the
    event of Plone does."""
    with application(db) as app:
        site = app.unrestrictedTraverse(path)
        place, name = path.rsplit("/", 1)
        parent = app.unrestrictedTraverse(place) if place else app
        if event:
            backend.site_removed(site, ObjectRemovedEvent(site, parent, name))
        parent._delObject(name)
        transaction.commit()


def keys(db):
    """The registration keys in the store of `db`."""
    return {bytes(k) for k, _ in db.storage.kv_scan("durable", backend.NAMESPACE)}


def search(db, path, word):
    """The paths that the text search of the site at `path` gives, once the
    text index of the store answers."""
    deadline = time.monotonic() + TIMEOUT
    with application(db) as app:
        tool = app.unrestrictedTraverse(path).portal_catalog
        while True:
            try:
                return [brain.getPath() for brain in tool.searchResults({INDEX: word})]
            except zoe.storage.Unavailable:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.05)


def test_a_restart_keeps_the_key_of_a_site_in_a_folder(tmp_path, backend_on):
    db = create(tmp_path / "store")
    try:
        nested = add_site(db, "/folder/site")
        top = add_site(db, "/site")
        assert keys(db) == {nested, top}
        backend.register(db)
        backend.register(db)
        assert keys(db) == {nested, top}
        assert search(db, "/folder/site", "kalo") == ["/folder/site/doc"]
    finally:
        db.close()
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        backend.database_opened(DatabaseOpenedWithRoot(db))
        assert keys(db) == {nested, top}
        assert search(db, "/folder/site", "kalo") == ["/folder/site/doc"]
        assert search(db, "/site", "mite") == ["/site/doc"]
    finally:
        db.close()


def test_a_start_that_changes_no_key_commits_nothing(db):
    # The search finds no site for a catalog without a path. Its key stays.
    oids = {add_site(db, "/folder/site"), add_site(db, "/folder/empty", text=None)}
    last = db.storage.lastTransaction()
    backend.register(db)
    assert db.storage.lastTransaction() == last
    assert keys(db) == oids


def test_the_delete_of_a_site_removes_its_key(db):
    kept = add_site(db, "/folder/kept", kind=None)
    add_site(db, "/folder/site", kind=None)
    delete_site(db, "/folder/site", event=True)
    backend.register(db)
    assert keys(db) == {kept}


def test_the_key_of_a_site_deleted_without_the_backend_goes_after_a_pack(db):
    kept = add_site(db, "/folder/kept", kind=None)
    gone = add_site(db, "/folder/site", kind=None)
    delete_site(db, "/folder/site", event=False)
    # The record of the catalog stays in the store until a pack.
    backend.register(db)
    assert keys(db) == {kept, gone}
    db.pack(time.time() + 1)
    backend.register(db)
    assert keys(db) == {kept}


def test_a_key_that_loads_no_catalog_goes(db):
    oid = add_site(db, "/folder/site")
    with application(db) as app:
        folder = app.folder._p_oid
    commit_kv(
        db.storage,
        *(
            ("durable", backend.NAMESPACE, key, b"", None)
            for key in (db.storage.new_oid(), folder, b"short")
        ),
    )
    assert len(keys(db)) == 4
    backend.register(db)
    assert keys(db) == {oid}


@pytest.mark.parametrize("good", [0, 1])
def test_an_error_of_the_storage_removes_no_key(db, monkeypatch, good):
    """The first load of the catalog is in the search of the sites, the
    second one in the check of the key."""
    oid = add_site(db, "/folder/site", kind=None)
    delete_site(db, "/folder/site", event=False)
    get = Connection.get
    loads = []

    def failing(self, wanted):
        if wanted == oid:
            loads.append(wanted)
            if len(loads) > good:
                raise StorageError("the server is gone")
        return get(self, wanted)

    monkeypatch.setattr(Connection, "get", failing)
    backend.register(db)
    assert keys(db) == {oid}
    assert len(loads) == good + 1


def test_each_database_keeps_the_keys_of_its_sites(mounted):
    main, other = mounted
    first = add_site(main, "/folder/site")
    second = add_site(main, "/mnt/folder/site", text="ruso")
    assert (keys(main), keys(other)) == ({first}, {second})
    backend.register(main)
    backend.register(main)
    assert (keys(main), keys(other)) == ({first}, {second})
    assert search(main, "/folder/site", "kalo") == ["/folder/site/doc"]
    assert search(main, "/mnt/folder/site", "ruso") == ["/mnt/folder/site/doc"]


def test_two_databases_can_hold_two_catalogs_with_one_oid(mounted):
    main, other = mounted
    # Each oid that `main` gives from now on is new in `other` too.
    floor = u64(other.storage.new_oid()) + 100
    while u64(main.storage.new_oid()) < floor:
        pass
    first = add_site(main, "/site", kind=None)
    # The next oid of `other` is the oid of the first catalog.
    while u64(other.storage.new_oid()) < u64(first) - 1:
        pass
    assert add_site(main, "/mnt/site", kind=None) == first
    backend.register(main)
    assert (keys(main), keys(other)) == ({first}, {first})


@pytest.mark.parametrize(
    ("place", "holder"), [("/new", "main"), ("/mnt/new", "other"), ("/late", "other")]
)
def test_a_site_and_its_folder_in_one_transaction_give_a_key(mounted, place, holder):
    main, other = mounted
    with application(main) as app:
        path, name = place.rsplit("/", 1)
        parent = app.unrestrictedTraverse(path) if path else app
        folder = Folder(name)
        if name == "late":
            # A new mount point of `other`.
            app._p_jar.get_connection("other").add(folder)
        parent._setObject(name, folder, set_owner=False)
        folder = parent._getOb(name)
        folder._setObject("site", Site("site"), set_owner=False)
        site = folder.site
        site._setObject("portal_catalog", ZCatalog("portal_catalog"), set_owner=False)
        event = ObjectAddedEvent(site, folder, "site")
        if name == "late":
            # The site also gets the event of the add of its folder.
            event = ObjectAddedEvent(folder, parent, name)
        backend.site_added(site, event)
        transaction.commit()
        catalog = site.portal_catalog._catalog
        assert catalog._p_jar.db().database_name == holder
        oid = catalog._p_oid
    found = {"main": keys(main), "other": keys(other)}
    assert found == {"main": set(), "other": set(), holder: {oid}}


def test_a_closed_database_of_the_group_stops_no_registration(tmp_path, backend_on):
    main = create(tmp_path / "main", database_name="main")
    try:
        storage = zoe.Storage(str(tmp_path / "other"))
        ZODB.DB(storage, databases=main.databases, database_name="other").close()
        assert "other" in main.databases
        oid = add_site(main, "/site", kind=None)
        commit_kv(main.storage, ("delete", "durable", backend.NAMESPACE, oid))
        assert keys(main) == set()
        backend.register(main)
        assert keys(main) == {oid}
    finally:
        main.close()


def test_the_uninstall_sees_a_site_in_a_folder(db):
    oid = add_site(db, "/folder/site")
    backend.database_opened(DatabaseOpenedWithRoot(db))
    with pytest.raises(Unsupported, match="holds a ZoeTextIndex"):
        backend.uninstall()
    assert backend.installed()
    assert keys(db) == {oid}
    with application(db) as app:
        app.folder.site.portal_catalog._catalog.delIndex(INDEX)
        transaction.commit()
    backend.uninstall()
    assert keys(db) == set()


@pytest.mark.parametrize("kind", [ZCTextIndex, ZoeTextIndex])
def test_the_text_import_registers_a_site_without_a_key(db, monkeypatch, kind):
    oid = add_site(db, "/folder/site", kind=kind)
    commit_kv(db.storage, ("delete", "durable", backend.NAMESPACE, oid))
    with application(db) as app:
        site = app.folder.site
        monkeypatch.setattr(textindex, "_site_of", lambda setup: site)
        textindex.install_text(None)
        transaction.commit()
    assert keys(db) == {oid}
    assert search(db, "/folder/site", "kalo") == ["/folder/site/doc"]


def test_the_other_backends_find_a_site_in_a_folder(mounted, monkeypatch):
    main, _other = mounted
    paths = {"/site", "/folder/site", "/mnt/site", "/mnt/folder/site"}
    for path in paths:
        add_site(main, path, kind=None)
    assert {"/".join(path) for path in security._sites(main)} == paths
    with application(main) as app:
        assert set(reindex._sites(app)) == paths
    # Each thread of queued indexing searches its own database.
    services = [indexing._Service(each, main) for each in mounted]
    for service in services:
        atexit.unregister(service.stop)
        monkeypatch.setitem(indexing._services, id(service._db), service)
        service._find_sites()
    assert [{"/".join(path) for path in service._sites} for service in services] == [
        {"/site", "/folder/site"},
        {"/mnt/site", "/mnt/folder/site"},
    ]


@pytest.fixture
def lost(db, monkeypatch):
    """The errors of the records that do not load, by their oids, which a
    test changes. The folder has the folder `tree`, which keeps its items in
    a tree."""
    with application(db) as app:
        app.folder._setObject("tree", TreeFolder("tree"), set_owner=False)
        transaction.commit()
    lost = {}
    load = Connection.setstate

    def setstate(self, obj):
        if obj._p_oid in lost:
            raise lost[obj._p_oid]
        load(self, obj)

    monkeypatch.setattr(Connection, "setstate", setstate)
    return lost


def add_hidden_site(db, lost, error, kind=None):
    """Add the site `inner` in the folder `tree`, then make the tree of the
    folder not load, with `error`. Return the oid of the catalog."""
    with application(db) as app:
        app.folder.tree._tree["inner"] = Folder("inner")
        transaction.commit()
    oid = add_site(db, "/folder/tree/inner/site", kind=kind)
    with application(db) as app:
        lost[app.folder.tree._tree._p_oid] = error
    db.cacheMinimize()
    return oid


@pytest.mark.parametrize("kind", [POSKeyError, StorageSystemError])
def test_the_search_tells_which_catalogs_do_not_load(db, lost, caplog, kind):
    caplog.set_level(logging.WARNING, logger="zoe.plone.sites")
    add_site(db, "/folder/site", kind=None)
    gone = db.storage.new_oid()
    commit_kv(db.storage, ("durable", backend.NAMESPACE, gone, b"", None))
    error = kind(b"\0" * 8)
    hidden = add_hidden_site(db, lost, error)
    for _ in range(2):
        with application(db) as app:
            unreached = {}
            found = _sites.candidates(app, unreached=unreached)
            paths = ["/".join(obj.getPhysicalPath()) for obj in found]
        assert "/folder/site" in paths
        assert "/folder/tree/inner/site" not in paths
        assert unreached == {(db.database_name, hidden): error}
    # The log names the catalog once.
    (record,) = [r for r in caplog.records if r.name == "zoe.plone.sites"]
    assert record.levelno == logging.WARNING
    assert oid_repr(hidden) in record.getMessage()
    assert kind.__name__ in record.getMessage()
    # The records load again: the search finds the site.
    lost.clear()
    with application(db) as app:
        unreached = {}
        found = _sites.candidates(app, unreached=unreached)
        paths = ["/".join(obj.getPhysicalPath()) for obj in found]
    assert "/folder/tree/inner/site" in paths
    assert not unreached


def test_the_uninstall_sees_the_text_index_of_a_site_that_does_not_load(db, lost):
    oid = add_hidden_site(db, lost, POSKeyError(b"\0" * 8), kind=ZoeTextIndex)
    backend.database_opened(DatabaseOpenedWithRoot(db))
    with pytest.raises(Unsupported, match="holds a ZoeTextIndex"):
        backend.uninstall()
    assert backend.installed()
    assert keys(db) == {oid}


ERRORS = [POSKeyError, StorageSystemError]


class LocalSite(Site):
    """A site that can be the local site of zope.component."""

    def getSiteManager(self):
        return getGlobalSiteManager()

    def setSiteManager(self, manager):
        raise NotImplementedError


def lose(db, lost, error, *names):
    """Make the record of an object at the top of the Zope root, or below
    it, not load, with `error`. Return its oid."""
    with application(db) as app:
        obj = app
        for name in names:
            obj = getattr(obj, name)
        oid = obj._p_oid
    lost[oid] = error(oid)
    db.cacheMinimize()
    return oid


@pytest.mark.parametrize("error", ERRORS)
def test_a_start_registers_the_sites_that_load(db, lost, error):
    oids = {name: add_site(db, f"/{name}", kind=None) for name in ("other", "site")}
    commit_kv(
        db.storage,
        *(("delete", "durable", backend.NAMESPACE, oid) for oid in oids.values()),
    )
    lose(db, lost, error, "other")
    backend.register(db)
    assert keys(db) == {oids["site"]}
    # The site loads again: the next start registers it.
    lost.clear()
    backend.register(db)
    assert keys(db) == set(oids.values())


@pytest.mark.parametrize("error", ERRORS)
def test_a_new_indexer_serves_the_sites_that_load(db, lost, monkeypatch, error):
    # `_uid` needs plone.uuid.
    monkeypatch.setattr(indexing, "_uid", lambda obj: None)
    # The indexer makes the site the local site.
    manager = LocalSite.getSiteManager
    monkeypatch.setattr(Site, "getSiteManager", manager, raising=False)
    add_site(db, "/other", kind=None)
    add_site(db, "/site", kind=None)
    # A save deleted the object, and the process stopped.
    with application(db) as app:
        app.site._delObject("doc")
        name = indexing.queue_name(app.site.portal_catalog._p_oid)
        queue = zoe.kv.Namespace(app._p_jar, "durable", name)
        operation = indexing.encode("unindex", "/site/doc", (), True)
        queue.set(indexing.make_key(1, b"\0" * 8, 0), operation)
        transaction.commit()
    lose(db, lost, error, "other")
    service = indexing._Service(db, db)
    atexit.unregister(service.stop)
    monkeypatch.setitem(indexing._services, id(db), service)
    service._find_sites()
    assert service._sites == {("", "site")}
    service._serve(("", "site"))
    with application(db) as app:
        assert not zoe.kv.Namespace(app._p_jar, "durable", name).scan()
        assert not list(app.site.portal_catalog._catalog.uids)
    # The site loads again: the next search finds it.
    lost.clear()
    service._find_sites()
    assert service._sites == {("", "site"), ("", "other")}


@pytest.fixture
def secured(db, lost, monkeypatch):
    """The sites `site` and `other` at the top of the Zope root, each with
    the stock index of the security. Stand-ins of the modules of CMFCore
    give the methods that the backend `security` replaces."""

    class CatalogAware:
        def reindexObjectSecurity(self, skip_self=False):
            raise NotImplementedError

    class MembershipTool:
        def deleteLocalRoles(self, obj, member_ids, REQUEST=None):
            raise NotImplementedError

    for kind in (CatalogAware, MembershipTool):
        name = {"CatalogAware": "CMFCatalogAware"}.get(kind.__name__, kind.__name__)
        module = types.ModuleType(f"Products.CMFCore.{name}")
        setattr(module, kind.__name__, kind)
        monkeypatch.setitem(sys.modules, module.__name__, module)
    stock = {
        "name": "KeywordIndex",
        "interfaces": (IPluggableIndex,),
        "instance": KeywordIndex,
    }
    monkeypatch.setattr(Products, "meta_types", (stock,), raising=False)
    monkeypatch.setattr(security, "_root", {"db": db})
    with application(db) as app:
        for name in ("site", "other"):
            app._setObject(name, LocalSite(name), set_owner=False)
            tool = ZCatalog("portal_catalog")
            app[name]._setObject("portal_catalog", tool, set_owner=False)
            app[name].portal_catalog.addIndex(security.INDEX, "KeywordIndex")
        transaction.commit()
    yield CatalogAware
    lost.clear()
    security.uninstall()


def index_of(db, name):
    """Return the class of the security index of the site `name`."""
    with application(db) as app:
        catalog = app[name].portal_catalog._catalog
        return type(catalog.indexes[security.INDEX])


@pytest.mark.parametrize("error", ERRORS)
def test_the_security_index_goes_into_the_sites_that_load(db, lost, secured, error):
    lose(db, lost, error, "other")
    security.install()
    security._join()
    assert index_of(db, "site") is security.ZoeSecurityIndex
    lost.clear()
    assert index_of(db, "other") is KeywordIndex


@pytest.mark.parametrize("error", ERRORS)
@pytest.mark.parametrize("damaged", ["site", "catalog"])
def test_the_security_uninstall_names_a_site_that_does_not_load(
    db, lost, secured, error, damaged
):
    stock = secured.reindexObjectSecurity
    security.install()
    security._join()
    assert index_of(db, "site") is security.ZoeSecurityIndex
    assert index_of(db, "other") is security.ZoeSecurityIndex
    if damaged == "site":
        name = oid_repr(lose(db, lost, error, "other"))
    else:
        # The search finds the site, and the change of the index fails.
        lose(db, lost, error, "other", "portal_catalog", "_catalog")
        name = "/other"
    for _ in range(2):
        with pytest.raises(StorageError, match=name) as raised:
            security.uninstall()
        assert "/site" not in str(raised.value)
        assert not security.installed()
        assert secured.reindexObjectSecurity is stock
        assert index_of(db, "site") is KeywordIndex
    # The site loads again: the next call does the rest.
    lost.clear()
    assert index_of(db, "other") is security.ZoeSecurityIndex
    security.uninstall()
    assert index_of(db, "other") is KeywordIndex
