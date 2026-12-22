"""The catalog backend of `zoe.plone` (ADR 0059): `Catalog.search` answered
by the catalog mirror of the store.

`install()` hooks `Products.ZCatalog.Catalog.Catalog.search`, as
collective.solr does. The hook reads `catalog_supported()` of the storage
of the catalog with `getattr`, as `zoe.kv` reads `kv_supported()`. A
`zoe.Storage` answers from the mirror of the process; a
`zoe.zeo.ClientStorage` with the native client inside answers from the
mirror of `zoe serve`, when its server accepted `catalog_query`. A stock
`ZEO.ClientStorage`, the asyncio mode of `zoe.zeo.ClientStorage` and a
test storage have no `catalog_supported`, so their searches take the
Python path (`unsupported`). It
builds the plan of the query with ZCatalog's own `IndexQuery` and the
conversion of each index, sends it with the start of the snapshot of the
Connection to `catalog_query` of the storage, and gives a `LazyMap` of
brains in the order of the reply. For a refusal, or for a query that it
cannot type, the hook runs the stock search, whole.

The transaction overlay. A search in a transaction that changed records of
the database of the catalog sends these records with the query (ADR 0059,
section 8): the pickles of the objects that the Connection registered, the
records of its savepoint storage that no registered object replaces, and
the new objects that they reach. A new object that no savepoint stored has
no oid, so the hook names it with a provisional oid: the high bit set, then
a counter of the overlay. The hook pickles copies of the states with
ZODB's `ObjectWriter` and changes no object: a new object, and a weak
reference to a new object, get no oid and no jar; the stock writer sees
only the objects that it does not change. It sends every record, with no
filter, and pickles the overlay again for each search. A plan and an
overlay that pass the cap of a call, 50,000 msgpack values or 16 MiB, take
the Python path (`too_large`): the hook counts the records before any
pickle, and stops as soon as the overlay passes the cap. An object that the
hook cannot name without a change to it (a weak reference to an object of
another database, a persistent class without an oid), and an overlay that
does not pickle, take the Python path (`overlay`); the second goes to the
log once for each class. A `ConflictError` and a `POSKeyError` of a pickle
go on to the caller.

The brains. The plan names the columns of the `schema` of the catalog, in
the order of their positions (`cols`), and the number of rids that get
their rows (`rn`): a page of `_CELLS` cells, or `b_size` when it is
smaller. The reply gives the row and the path of each of these rids; a
row becomes Python values only when its brain is made. The hook makes the
brain of such a rid as `Catalog.instantiate` makes it from `data`, with the
cells of the row, and its `getPath()` gives the path of the reply: the
Connection loads no bucket of `data` and no bucket of `paths` for it. A
rid whose row is `None` (a cell of a type that the mirror does not model),
a rid past `rn`, and each brain made after the Connection registered an
object, stored a savepoint record or moved to another snapshot, gets the
brain of the stock `Catalog.__getitem__`, which reads `data` as the
Connection sees it then. A search with an overlay sends no columns: a
change of a registered object leaves no trace, so each of its brains comes
from `Catalog.__getitem__`. A schema that does not give each position from
0 once sends no columns.

This version types the clauses of FieldIndex, KeywordIndex, DateIndex,
UUIDIndex and the `ZoeSecurityIndex` of `zoe.plone.security` (`"k": "v"`),
of BooleanIndex (`"k": "b"`, the truth of the first key), of
DateRangeIndex (`"k": "d"`, the date in minutes of `_convertDateTime`) and
of ExtendedPathIndex (`"k": "p"`, each path with
its level, the options of `ExtendedPathIndex.query_index` and the
physical path of the index), and a sort on FieldIndexes, DateIndexes and
UUIDIndexes. A sort on an ExtendedPathIndex takes the Python path
(`sort`).

The order clause (ADR 0059, its amendment). A sort on the
`GopipIndex` of plone.folder, alone, over one folder, sends the oid of the
order of the folder with the plan (`"o"`), and the mirror sorts the rows as
`documentToKeyMap` does. The plan must have one path clause, with one
path, the level 0, `depth` 1 and no `navtree`. The hook finds the folder
of that path as `documentToKeyMap` finds it, from `getPhysicalRoot()` of
the `ISiteRoot` utility. Its ordering must be a `DefaultOrdering`, and the
order that `_order()` gives a `PersistentList` with an oid, in the
Connection of the catalog. Else the hook splits the search (below):
several folders (several paths, another level or depth, `navtree`, no path
clause), a folder that does not traverse or has another ordering, an order
of another class, an order that is new in the transaction, or an order in
another database. A sort on the `GopipIndex` with another sort index
takes the Python path (`sort`). A `ConflictError` of these steps goes to
the caller.

The split (ADR 0059, the amendment of the order over several containers).
The hook splits a sort on the `GopipIndex` alone that the order clause
does not take. It sends the plan without its sort, and the mirror gives
every rid of the filter. The hook then calls the stock `sortResults` on
these rids, with a sort index whose `documentToKeyMap` gives the keys of
plone.folder: it reads the positions of a folder of `DefaultOrdering` once,
and calls `getObjectPosition` for each row of another container and for an
id outside the positions. So the order, the ties, the exceptions and the
batches are those of the Python path, and each brain comes from
`Catalog.__getitem__`. A split search counts as native, and once more as
`client_sort`.

The vector clause (ADR 0073, sections 6 and 8). `@search` of
`zoe.plone.vectors` sets the context variable `_vector` to a
`_VectorSearch` around its call of `searchResults`. The hook takes it
once, and only for its `Catalog`, and puts a vector clause at the end of
the plan: in the mode `vector`, the text of the query and the texts that
the transaction staged for the catalog (`st`); in the mode `hybrid`, the
text of the query, beside the text clause of the plan; in the mode `bm25`,
a clause that asks only for the passages, when the plan has a text clause
and the search asks for passages. A search with passages and an overlay
keeps `rn` and sends no columns, so the first rids get their passages. A
native reply gives the `_VectorSearch` the scores of the mode `vector`,
the passages, the pending count and the reason `vx`. A search with a
vector clause builds no throwaway mirror and is not compared in the mode
`compare`. On the Python path, the mode `vector` raises
`zoe.storage.Unavailable` and keeps the reason in the `_VectorSearch`; the
modes `hybrid` and `bm25` run the stock search, with no vector clause, and
give the reason as `degraded`.

The hook decides the reasons `unsupported`, `index`, `option`,
`and_range`, `sort`, `too_large` and the `overlay` that it cannot pickle;
the store decides the others. An error of `catalog_query` that the hook
catches (`Unsupported`, `StorageError`) goes to the log once for each
class, at WARNING, and the search takes the Python path (`unsupported`).
A reply `refused`, and a reply `index_unavailable` whose text names a rid
outside `paths` or the `_length` of a UUIDIndex, go to the log once for
each catalog and each text, at WARNING, with the name of the view
`@@zoe-catalog-repair` of `zoe.plone.catalog_repair`, which repairs that
damage. The text (`why`) of each other reply that takes the Python path
goes to the log once for each process: the first text of a reason at
WARNING (at INFO for `not_ready`, a normal state while the mirror builds),
each later new text of that reason at DEBUG. A text that the repair can
mend goes to the log only with the name of the view. The texts name
indexes, oids and rids, never a value of a query.

The modes: `on`, the default, and `compare`, which also runs the stock
search, logs each difference at ERROR with the indexes and the options of
the query and no value, counts it, and returns the stock result.
`ZOE_PLONE_CATALOG_MODE` gives the mode of a process. ZCatalog keeps the
interim sets of an index in a cache of the request, and a hit of that cache
can give another answer than a miss. So a difference runs the stock search
again with an empty cache for the catalog: when that answer equals the
native answer, the difference comes from the cache of ZCatalog. It logs at
WARNING and counts apart, and it is no mismatch. The comparison also
takes the brains of the first rids that the reply gives rows for: each
brain of the mirror must hold the values of the stock brain in each column
and give its path. A test can replace a method of `Catalog` with a mock, so
the stock search gives no reference: a search while a method of `Catalog`
that a search calls (`_SEARCH_METHODS`) differs from the method at
`install()` is not compared, and counts as unchecked (`patched`); so is a
search of an instance of a subclass that overrides one of these methods
(`subclass`).

The throwaway mirror (ADR 0059, section 9). A test storage, a `DemoStorage`
whose chain of bases ends at a ZOE storage, has no mirror. In the mode
`compare`, a search there builds a throwaway mirror with the private
function `zoe._zoe._catalog_throwaway`: the build reads the test storage
at the snapshot of the Connection, then the query reads the transaction
overlay. The mirror answers the one search and is dropped. In the mode
`on`, the search takes the Python path (`unsupported`).

The counts. `_counts_now()` gives the queries by path, the reasons of the
Python path with their side (`client` for the reasons of the hook,
`server` for the reasons of a reply), the texts of the replies by reason
(`whys`, each text cut to 200 characters, at most `_WHYS` texts for each
reason and the others under `_OTHER`), the comparisons of the mode
`compare` and the throwaway mirrors among them, the mismatches, and the
differences of the cache of the request. With `ZOE_PLONE_CATALOG_COUNTS`,
the process adds its counts and the indexes and the options of each
mismatch, with no value, as one JSON line to the end of that file when it
exits.

The registration. The backend writes one registration key for the catalog
of each Plone site to the durable namespace `zoe.catalog` of the store that
holds the catalog: the 8 bytes of the oid of the `Catalog` object, with an
empty value. It finds the sites at the top of the Zope root in the root
database, and at or just below each mount point in a mounted database
(`zoe.plone._sites`). At each `IDatabaseOpenedWithRoot` it writes the
missing keys of these sites, and removes each key whose oid loads no
catalog. It keeps the key of a site in a folder, and commits nothing when
no key changes. A site created later writes its key in the transaction that
creates it, at any place, and a site deleted removes its key. The import of
`zoe.plone:text` writes the key of its site when it is missing. A
read-only storage gets no key. On a `DemoStorage` over a ZOE storage, the
keys go to the overlay of `zoe.kv`. `uninstall()` gives the stock search
back in the process and removes, in a transaction of its own, the keys of
the databases that the process has open.

Only `install()` and the functions that Plone calls import Plone.
"""

import atexit
import collections
import contextlib
import contextvars
import functools
import json
import logging
import os
import threading

import transaction

import zoe.kv
from zoe.plone._bases import again_after_close, open_connection, open_storage
from zoe.plone._sites import candidates, catalog_of, load_catalog

__all__ = ["MODES", "NAMESPACE", "install", "installed", "uninstall"]

logger = logging.getLogger("zoe.plone.catalog")

#: The durable namespace of the registration keys.
NAMESPACE = "zoe.catalog"

#: The modes of the backend.
MODES = ("on", "compare")

# The classes of the indexes that the mirror serves, with the kind of their
# clauses, and the classes of the sort indexes that it serves.
_PLUGIN_INDEXES = "Products.PluginIndexes"
_CLAUSES = {
    f"{_PLUGIN_INDEXES}.FieldIndex.FieldIndex.FieldIndex": "v",
    f"{_PLUGIN_INDEXES}.KeywordIndex.KeywordIndex.KeywordIndex": "v",
    f"{_PLUGIN_INDEXES}.DateIndex.DateIndex.DateIndex": "v",
    f"{_PLUGIN_INDEXES}.UUIDIndex.UUIDIndex.UUIDIndex": "v",
    f"{_PLUGIN_INDEXES}.BooleanIndex.BooleanIndex.BooleanIndex": "b",
    f"{_PLUGIN_INDEXES}.DateRangeIndex.DateRangeIndex.DateRangeIndex": "d",
    "Products.ExtendedPathIndex.ExtendedPathIndex.ExtendedPathIndex": "p",
    # The security index of `zoe.plone` (ADR 0061): a clause of tokens.
    "zoe.plone.security.ZoeSecurityIndex": "v",
    # The text index of `zoe.plone` (ADR 0060): the text clause.
    "zoe.plone.textindex.ZoeTextIndex": "t",
}
_SORTS = {
    f"{_PLUGIN_INDEXES}.FieldIndex.FieldIndex.FieldIndex",
    f"{_PLUGIN_INDEXES}.DateIndex.DateIndex.DateIndex",
    f"{_PLUGIN_INDEXES}.UUIDIndex.UUIDIndex.UUIDIndex",
}
# The sort index of an order clause: the position of an object in its
# folder.
_GOPIP = "plone.folder.nogopip.GopipIndex"

# The stock `Catalog.search` and the mode, while the backend is installed.
_installed = {}
# The methods of `_SEARCH_METHODS` at the last `install()`, under `code`,
# kept after `uninstall()`: `_unchecked` reads them, also in a search that
# runs while `uninstall()` runs.
_originals = {}

# The lock of `install()` and `uninstall()`. A call holds it to its end,
# its transactions included. Only these two functions take it: no search
# and no request waits for it. A call of one inside the other deadlocks.
_install_lock = threading.Lock()

# The root database of the process, from `IDatabaseOpenedWithRoot`.
_root = {}

# The stock `Catalog.addIndex` and `Catalog.delIndex`, from the first
# `install()`.
_stock_methods = {}

# The counts of this process: `("queries", path)`, `("fallbacks", reason)`
# for the reasons that the hook decides, `("refusals", reason)` for the
# reasons of a reply, `("whys", reason, text)` for the text of each reply,
# `("compared",)`, `("throwaways",)`, `("mismatches",)`,
# `("cache_differences",)`, `("unchecked", why)`, `("stock_errors",)` for
# a native answer whose stock search raised, `("overlay_bound",)` for
# an overlay that does not fit `catalog-memory`, `("refused", why)` for
# the text of each refusal of a throwaway build, and `("client_sort",)` for
# a native search that the hook sorts.
_counts = collections.Counter()
_counts_lock = threading.Lock()

# The texts of the replies that this process counted, by reason. A reason
# keeps at most `_WHYS` texts; the others count under `_OTHER`.
_whys = {}
_WHYS = 50
_OTHER = "(other texts)"

# The indexes and the options of each mismatch of the mode `compare`, as
# the log gives them, at most `_KEPT`.
_mismatched = []
_KEPT = 1000

# The file of `ZOE_PLONE_CATALOG_COUNTS`, once its write is registered.
_counts_file = {}

# The last search of the thread: `outcome` is "native", or the reason of the
# Python path with its side, or None; `mismatch` is the shape of its
# mismatch, or None. The replay reads it.
_last = threading.local()

# The vector clause of the current search of `@search`: a `_VectorSearch`
# or None.
_vector = contextvars.ContextVar("zoe.plone.catalog.vector", default=None)

# A function that the tests give to change a native result before the
# comparison of the mode `compare`. None outside the tests.
_plant = None

# The largest int of a plan: msgpack carries 64 bits.
_INT = 2**63

# The cells of the rows that a reply gives for a query without `b_size`.
_CELLS = 50_000

# The cap of a call (ADR 0059, section 8): the msgpack values and the bytes
# of the plan and of the overlay.
_CAP_VALUES = 50_000
_CAP_BYTES = 16 * 1024 * 1024

# The high bit of a provisional oid.
_PROVISIONAL = 1 << 63

# The classes of the errors of `catalog_query` that went to the log.
_logged = set()


def installed():
    """Tell if the backend is installed."""
    return bool(_installed)


def mode():
    """Return the mode of the process: `ZOE_PLONE_CATALOG_MODE`, or `on`.
    Another mode raises `ValueError`."""
    value = os.environ.get("ZOE_PLONE_CATALOG_MODE", "").strip().lower() or "on"
    if value not in MODES:
        raise ValueError(
            f"ZOE_PLONE_CATALOG_MODE={value!r}: the modes are {', '.join(MODES)}"
        )
    return value


def install():
    """Hook `Catalog.search`, in the mode of `ZOE_PLONE_CATALOG_MODE`, and
    write the registration keys of the databases that the process has open.
    A second call does nothing. A call waits for the end of an `install()`
    or an `uninstall()` in progress."""
    from Products.ZCatalog.Catalog import Catalog

    with _install_lock:
        if _installed:
            return
        current = mode()
        _originals["code"] = _code(Catalog)
        _installed.update(
            stock=Catalog.search,
            mode=current,
            code=_originals["code"],
            addIndex=Catalog.addIndex,
            delIndex=Catalog.delIndex,
        )
        # The stock methods stay here after `uninstall()`, for a call in
        # flight.
        _stock_methods.update(addIndex=Catalog.addIndex, delIndex=Catalog.delIndex)
        Catalog.search = _search
        Catalog.addIndex = _add_index
        Catalog.delIndex = _del_index
        path = os.environ.get("ZOE_PLONE_CATALOG_COUNTS", "").strip()
        if path and not _counts_file:
            _counts_file["path"] = path
            atexit.register(_write_counts, path)
        db = _root.get("db")
        if db is not None:
            register(db)


# The methods of `Catalog` that the stock search and the hook call.
_SEARCH_METHODS = (
    "__getitem__",
    "__len__",
    "_get_index_query_names",
    "_limit_sequence",
    "_maintain_zodb_cache",
    "_search_index",
    "_sort_iterate_index",
    "_sort_iterate_resultset",
    "_sort_limit_arguments",
    "_sort_nbest",
    "_sort_nbest_reverse",
    "_sorted_search_indexes",
    "getCatalogPlan",
    "getIndex",
    "instantiate",
    "make_query",
    "sortResults",
)


def _code(cls):
    """The methods of `_SEARCH_METHODS` that the class `cls` defines, by
    name."""
    found = vars(cls)
    return {name: found[name] for name in _SEARCH_METHODS if name in found}


def _unchecked(catalog):
    """Why the stock search of `catalog` gives no reference, or None: a
    method that a search calls differs from the method at `install()`
    (`patched`), or the class of `catalog` overrides one (`subclass`)."""
    from Acquisition import aq_base
    from Products.ZCatalog.Catalog import Catalog

    if _code(Catalog) != _originals["code"]:
        return "patched"
    mro = type(aq_base(catalog)).__mro__
    below = mro[: mro.index(Catalog)] if Catalog in mro else mro
    if any(_code(cls) for cls in below):
        return "subclass"
    return None


def uninstall():
    """Give the stock search back, then remove, in a transaction of its own,
    the registration keys of each database that the process has open. A
    second call does nothing. A call waits for the end of an `install()` or
    an `uninstall()` in progress. A search that runs meanwhile ends with the
    stock search. While a catalog of the databases that the process has
    open holds a `ZoeTextIndex`, raise `Unsupported` and change nothing:
    the profile step `zoe.plone:text-uninstall` puts ZCTextIndex back
    first."""
    from Products.ZCatalog.Catalog import Catalog
    from ZODB.POSException import Unsupported

    with _install_lock:
        if not _installed:
            return
        held = _text_index_held()
        if held:
            raise Unsupported(
                f"the catalog of {held} holds a ZoeTextIndex: import the profile"
                " zoe.plone:text-uninstall before the uninstall of the backend"
            )
        Catalog.search = _installed["stock"]
        Catalog.addIndex = _installed["addIndex"]
        Catalog.delIndex = _installed["delIndex"]
        # `_originals` keeps the methods for the searches in flight.
        _installed.clear()
        db = _root.get("db")
        if db is None:
            return
        for each in _databases(db):
            _write_keys(each, set())


def _text_index_held():
    """The oid of a catalog of a site of the databases that the process has
    open that holds a `ZoeTextIndex`, as a text, or None."""
    db = _root.get("db")
    # No catalog of a closed database is open.
    if open_storage(db) is None:
        return None
    for catalog in _catalogs(db, {}, hidden=True):
        for index in catalog.indexes.values():
            if _class_of(index) == _TEXT:
                return f"the oid {catalog._p_oid.hex()}"
    return None


# The class of the text index of `zoe.plone`.
_TEXT = "zoe.plone.textindex.ZoeTextIndex"


def _add_index(self, name, index_type):
    """`Catalog.addIndex`, which also writes the settings of a
    `ZoeTextIndex` in `zoe.text` before the commit."""
    _stock_methods["addIndex"](self, name, index_type)
    if _class_of(self.indexes[name]) == _TEXT:
        from zoe.plone.textindex import settings_changed

        settings_changed(self)


def _del_index(self, name):
    """`Catalog.delIndex`, which first stages a clear delta of a
    `ZoeTextIndex`, so an index added again with the same id starts empty,
    and writes the settings in `zoe.text` before the commit."""
    text = name in self.indexes and _class_of(self.indexes[name]) == _TEXT
    if text:
        self.getIndex(name).clear()
    _stock_methods["delIndex"](self, name)
    if text:
        from zoe.plone.textindex import settings_changed

        settings_changed(self)


def database_opened(event):
    """Write the missing registration keys of the databases of the event and
    remove the keys of the catalogs that are gone, when the backend is
    installed."""
    _root["db"] = event.database
    if _installed:
        register(event.database)


def register(db):
    """Write the registration key of the catalog of each site of the root
    database `db` and of its mounted databases, in the database of the
    catalog, and remove the keys of the catalogs that are gone. A key whose
    oid loads a catalog stays, also when the search does not find its
    site. So does the key of a catalog that an error of the store hides. A
    closed database keeps its keys."""
    try:
        found, unreached = again_after_close(db, _find_catalogs, db)
    except Exception:
        logger.exception("catalog mirror: the search of the sites failed")
        return
    for each in _databases(db):
        kept = {where for name, where in unreached if name == each.database_name}
        _write_keys(each, found.get(id(each), set()), kept)


def _find_catalogs(db):
    """Return the oids of the catalogs of the sites, by the id of their
    database, and what an error of the store hides from the search."""
    found = {}
    unreached = {}
    for catalog in _catalogs(db, unreached):
        jar = catalog._p_jar
        found.setdefault(id(jar.db()), set()).add(catalog._p_oid)
    return found, unreached


def _databases(db):
    """The root database `db` and its mounted databases that are open, with
    KV namespaces and a writable storage."""
    out = []
    for each in list(db.databases.values()):
        storage = open_storage(each)
        if storage is None or storage.isReadOnly():
            continue
        try:
            zoe.kv._storage_of(each)
        except Exception:
            continue
        out.append(each)
    return out


def _write_keys(db, oids, kept=None):
    """Write the missing keys of the oids `oids` to the namespace of `db`
    and remove the other keys, in a transaction of its own. With the set
    `kept`, a key whose oid is in it or loads a catalog stays. An error of
    the storage changes no key, and neither does the close of `db`: log it,
    so the caller goes on with the other databases."""
    try:
        again_after_close(db, _change_keys, db, oids, kept)
    except Exception:
        logger.exception(
            "catalog mirror: the registration keys of %s were not written",
            db.database_name,
        )


def _change_keys(db, oids, kept):
    """Do the work of `_write_keys`. An error goes to the caller."""
    manager = transaction.TransactionManager()
    connection = open_connection(db, manager)
    try:
        keys = zoe.kv.Namespace(connection, "durable", NAMESPACE)
        present = {bytes(k) for k, _ in zoe.kv.scan_all(keys.scan)}
        # Begin after the scan: the snapshot then holds the catalog of each
        # key that another instance wrote.
        manager.begin()
        gone = present - oids
        if kept is not None:
            gone = {oid for oid in gone - kept if load_catalog(connection, oid) is None}
        missing = oids - present
        if not missing and not gone:
            return
        for oid in missing:
            keys.set(oid, b"")
        for oid in gone:
            keys.delete(oid)
        manager.commit()
    finally:
        manager.abort()
        connection.close()


def _catalogs(db, unreached, hidden=False):
    """Yield the `Catalog` objects of the sites of the root database `db`
    and of its mounted databases that `zoe.plone._sites` finds. Its dict
    `unreached` gets what an error of the store hides. With `hidden`, yield
    also each registered catalog whose site does not load."""
    from Acquisition import aq_base
    from Products.CMFCore.interfaces import ISiteRoot

    manager = transaction.TransactionManager()
    connection = open_connection(db, manager)
    try:
        seen = set()
        for obj in candidates(connection.root()["Application"], unreached=unreached):
            if not ISiteRoot.providedBy(aq_base(obj)):
                continue
            catalog = catalog_of(obj)
            if catalog is None or catalog._p_oid is None:
                continue
            # Two databases can hold two catalogs with one oid.
            place = (id(catalog._p_jar), catalog._p_oid)
            if place in seen:
                continue
            seen.add(place)
            yield catalog
        for name, where in unreached if hidden else ():
            # A mount point has a path, and no oid.
            if not isinstance(where, bytes):
                continue
            catalog = load_catalog(connection.get_connection(name), where)
            if catalog is not None:
                yield catalog
    finally:
        manager.abort()
        connection.close()


def site_added(site, event):
    """Write the key of the catalog of a new site, in the transaction that
    creates it, before its commit."""
    if not _installed or event.oldParent is not None:
        return
    transaction.get().addBeforeCommitHook(_register_new_site, (site, event.newParent))


def _register_new_site(site, parent):
    """Write the key of the catalog of `site`, which the current transaction
    added below `parent`, in the database that the commit puts it in."""
    from Acquisition import aq_base, aq_chain, aq_inner

    catalog = catalog_of(site)
    if catalog is None:
        return
    # The commit puts a new object in the database of the nearest container
    # that has a connection. That container can be in a mounted database.
    # `parent` can be far above the site, when the transaction adds a folder
    # that holds the site. So the containers of the site come first.
    containers = (*aq_chain(aq_inner(site), True), *aq_chain(aq_inner(parent), True))
    jars = (getattr(aq_base(each), "_p_jar", None) for each in (catalog, *containers))
    jar = next((jar for jar in jars if jar is not None), None)
    if jar is None or not zoe.kv._supported(jar) or jar.db().storage.isReadOnly():
        return
    register_catalog(catalog, jar)


def register_catalog(catalog, jar):
    """Write the registration key of `catalog`, an object of the connection
    `jar` or a new one, in the current transaction. Write nothing when the
    catalog has its key."""
    if catalog._p_oid is None:
        jar.add(catalog)
    keys = zoe.kv.Namespace(jar, "durable", NAMESPACE)
    if keys.get(catalog._p_oid) is None:
        keys.set(catalog._p_oid, b"")


def site_removed(site, event):
    """Remove the key of the catalog of a deleted site."""
    if not _installed or event.newParent is not None:
        return
    catalog = catalog_of(site)
    if catalog is None or catalog._p_oid is None or catalog._p_jar is None:
        return
    jar = catalog._p_jar
    if not zoe.kv._supported(jar) or jar.db().storage.isReadOnly():
        return
    zoe.kv.Namespace(jar, "durable", NAMESPACE).delete(catalog._p_oid)


def _count(*key):
    with _counts_lock:
        _counts[key] += 1


def _counts_now():
    """The counts of this process, with the names of ADR 0059, section 11:
    the queries by path, the fallbacks by reason and side (`client` for the
    reasons that the hook decided, `server` for the reasons of a reply),
    the texts of the replies by reason, the comparisons of the mode
    `compare`, the throwaway mirrors, the mismatches, the differences of
    the cache of the request, and the native searches that the hook sorts
    (`client_sort`)."""
    with _counts_lock:
        counts = dict(_counts)
    out = {
        "queries": {},
        "client_sort": counts.get(("client_sort",), 0),
        "fallbacks": {},
        "compared": counts.get(("compared",), 0),
        "throwaways": counts.get(("throwaways",), 0),
        "mismatches": counts.get(("mismatches",), 0),
        "cache_differences": counts.get(("cache_differences",), 0),
        "unchecked": {},
        "overlay_bound": counts.get(("overlay_bound",), 0),
        "stock_errors": counts.get(("stock_errors",), 0),
        "refused": {},
        "whys": {},
    }
    for key, n in counts.items():
        if key[0] == "queries":
            out["queries"][key[1]] = n
        elif key[0] == "unchecked":
            out["unchecked"][key[1]] = n
        elif key[0] == "refused":
            out["refused"][key[1]] = n
        elif key[0] == "fallbacks":
            out["fallbacks"][(key[1], "client")] = n
        elif key[0] == "refusals":
            out["fallbacks"][(key[1], "server")] = n
        elif key[0] == "whys":
            out["whys"].setdefault(key[1], {})[key[2]] = n
    return out


def _write_counts(path):
    """Add the counts of this process and the indexes and the options of
    each mismatch, with no value, to the end of the file `path`, as one
    JSON line."""
    counts = _counts_now()
    with _counts_lock:
        mismatched = list(_mismatched)
    line = {
        "pid": os.getpid(),
        "queries": counts["queries"],
        "client_sort": counts["client_sort"],
        "fallbacks": [
            [reason, side, n]
            for (reason, side), n in sorted(counts["fallbacks"].items())
        ],
        "compared": counts["compared"],
        "throwaways": counts["throwaways"],
        "mismatches": counts["mismatches"],
        "cache_differences": counts["cache_differences"],
        "unchecked": counts["unchecked"],
        "overlay_bound": counts["overlay_bound"],
        "stock_errors": counts["stock_errors"],
        "refused": counts["refused"],
        "whys": counts["whys"],
        "mismatched": mismatched,
    }
    try:
        with open(path, "a") as out:
            out.write(json.dumps(line, sort_keys=True) + "\n")
    except OSError:
        logger.exception("catalog mirror: the counts were not written to %s", path)


def _search(self, query, sort_index=None, reverse=False, limit=None, merge=True):
    """`Catalog.search` with the mirror. The search reads the state of the
    backend once, so a search that runs while `uninstall()` runs ends in
    the mode that it started in."""
    state = _installed.copy()
    stock = state.get("stock")
    if stock is None:
        from Products.ZCatalog.Catalog import Catalog

        return Catalog.search(self, query, sort_index, reverse, limit, merge)
    vector = _take_vector(self)
    _last.outcome = None
    _last.mismatch = None
    native, reason, plan = _native(
        self, query, sort_index, reverse, limit, merge, vector
    )
    if native is None:
        _count("queries", "python")
        if reason is not None:
            _count("fallbacks", reason)
            _last.outcome = (reason, "client")
    else:
        _count("queries", "native")
        _last.outcome = "native"
    if vector is not None:
        return _vector_result(
            vector,
            native,
            lambda: stock(self, query, sort_index, reverse, limit, merge),
        )
    if state.get("mode") == "compare":
        try:
            result = stock(self, query, sort_index, reverse, limit, merge)
        except Exception:
            # The stock search raises for this query: there is nothing to
            # compare the native answer with.
            if native is not None:
                _count("stock_errors")
            raise
        why = _unchecked(self) if native is not None else None
        if why is not None:
            _count("unchecked", why)
        elif native is not None:
            _count("compared")
            if _plant is not None:
                native = _plant(native)
            _compare(
                plan,
                native,
                result,
                lambda: _uncached(
                    self, lambda: stock(self, query, sort_index, reverse, limit, merge)
                ),
            )
        return result
    if native is not None:
        return native
    return stock(self, query, sort_index, reverse, limit, merge)


def _native(catalog, query, sort_index, reverse, limit, merge, vector=None):
    """Answer the query from the mirror. Return the result, or None with
    the reason that the hook decided (None for a reason of the store), and
    the plan. With the `_VectorSearch` `vector`, the plan holds its vector
    clause, and `vector` keeps what the reply gives back."""
    jar = getattr(catalog, "_p_jar", None)
    oid = getattr(catalog, "_p_oid", None)
    if jar is None or oid is None:
        return None, "unsupported", None
    storage = jar.db().storage
    supported = getattr(storage, "catalog_supported", None)
    throwaway = False
    if supported is None or not supported():
        if (
            _installed.get("mode") != "compare"
            or vector is not None
            or not _test_storage(storage)
        ):
            return None, "unsupported", None
        throwaway = True
    start = _start_of(jar)
    if start is None:
        return None, "unsupported", None
    plan, reason = plan_of(
        catalog, query, sort_index, reverse, limit, merge, split=True
    )
    if plan is None:
        return None, reason, None
    text = any(c["k"] == "t" for c in plan["c"])
    if throwaway and text:
        # A throwaway mirror has no text index.
        return None, "unsupported", plan
    if vector is not None:
        clause = vector.clause(text, oid, jar)
        if clause is not None:
            plan["c"].append(clause)
    kept = {name: plan[name] for name in ("bs", "bz", "rn")}
    split = "o" not in plan and _gopip_alone(sort_index) is not None
    if split:
        # The mirror gives every rid of the filter, with no row.
        kept.update(s=plan["s"], l=plan["l"])
        plan.update(s=[], l=None, bs=0, bz=None, cols=None, rn=0)
    shift = _shift(plan) if text else 0
    from ZODB.POSException import ConflictError, POSKeyError, StorageError, Unsupported

    from zoe.storage import Unavailable

    overlay = None
    if jar._registered_objects or _savepoint_records(jar):
        # Each brain of a result over an overlay comes from
        # `Catalog.__getitem__`.
        cols, rn = plan["cols"], plan["rn"]
        plan["cols"], plan["rn"] = None, 0
        if vector is not None and vector.passages:
            # The rids of `rn` get their passages, and no row.
            plan["rn"] = rn
        try:
            overlay = _overlay(jar)
        except _TooLarge:
            return None, "too_large", plan
        except _Unsure:
            return None, "overlay", plan
        except (ConflictError, POSKeyError):
            raise
        except Exception as e:
            _log_once(e, "the transaction overlay does not pickle")
            return None, "overlay", plan
        if not overlay:
            overlay = None
            plan["cols"], plan["rn"] = cols, rn
    if _too_large(plan, overlay):
        return None, "too_large", plan

    if throwaway:
        _count("throwaways")
        reply = _throwaway(storage, oid, start, plan, overlay)
    else:
        try:
            reply = storage.catalog_query(oid, start, plan, overlay)
        except Unavailable:
            # The text index of the catalog cannot answer: the Python path
            # cannot either.
            raise
        except (Unsupported, StorageError) as e:
            # The server stopped serving the extension, as an older server
            # after a failover, or the connection is lost. The stock search
            # answers. A plan of another form raises `ValueError`, a fault
            # of the hook, which goes on.
            _log_once(e, "catalog_query failed")
            return None, "unsupported", plan
    # The plan gives the options of the query again, for the log of a
    # mismatch.
    plan.update(kept)
    if "f" in reply:
        _count("refusals", reply["f"])
        _last.outcome = (reply["f"], "server")
        why = str(reply.get("why", ""))
        if reply["f"] == "overlay" and why.startswith("the overlay passes"):
            _count("overlay_bound")
        if throwaway and reply["f"] == "refused":
            # The text names oids and records, never a value of a query.
            _count("refused", why[:200])
        _fallback_why(oid, reply["f"], why, log=not throwaway)
        return None, None, plan
    if shift:
        reply = _unshift(reply, shift)
    if vector is not None:
        vector.took(reply)
    if split:
        result = _split_result(catalog, reply, query, sort_index, reverse, limit)
        _count("client_sort")
        return result, None, plan
    return _result(catalog, reply, jar, start, overlay is None), None, plan


class _VectorSearch:
    """The vector clause of one search of `@search` (ADR 0073, section 8),
    and what the hook gives back.

    `catalog` is the `Catalog` object of `portal_catalog`, `mode` is
    `vector`, `hybrid` or `bm25`, `text` is the text of the query (None in
    the mode `bm25`), and `passages` is the most passages of each hit. The
    hook sets `taken` when it takes the clause. A native reply gives
    `scores` (the score of each rid in the mode `vector`), `hits` (the
    passages of each rid), `pending` and, in the mode `hybrid`, `degraded`
    (the reason of a failure of the vector side). A search on the Python
    path gives `degraded`, or `reason` in the mode `vector`."""

    def __init__(self, catalog, mode, text, passages):
        from Acquisition import aq_base

        self.catalog = aq_base(catalog)
        self.mode = mode
        self.text = text
        self.passages = passages
        self.taken = False
        self.scores = {}
        self.hits = {}
        self.pending = None
        self.degraded = None
        self.reason = None

    def clause(self, text, oid, jar):
        """The vector clause of a plan with a text clause (`text`) or
        without one, of the catalog `oid` in the Connection `jar`; None
        when the plan gets no vector clause. The mode `bm25` asks only for
        the passages of the hits of the text clause."""
        if self.mode == "vector":
            return {
                "k": "e",
                "m": "vector",
                "q": self.text,
                "ps": self.passages,
                "st": _staged_texts(oid, jar),
            }
        if self.mode == "hybrid":
            return {"k": "e", "m": "hybrid", "q": self.text, "ps": self.passages}
        if text and self.passages:
            return {"k": "e", "m": "bm25", "ps": self.passages}
        return None

    def took(self, reply):
        """Keep the scores, the passages, the pending count and the reason
        of a failure of the vector side of the native `reply`."""
        rids = list(reply["r"])
        if self.mode == "vector" and reply.get("sc") is not None:
            self.scores = dict(zip(rids, reply["sc"], strict=True))
        # The passages cover the first `rn` rids only.
        self.hits = dict(zip(rids, reply.get("ps") or (), strict=False))
        self.pending = reply.get("pd")
        if reply.get("vx") is not None:
            self.degraded = reply["vx"]


@contextlib.contextmanager
def _vector_clause(search):
    """Set the vector clause of the searches of the block to the
    `_VectorSearch` `search`, or to None. The hook takes it once."""
    token = _vector.set(search)
    try:
        yield search
    finally:
        _vector.reset(token)


def _take_vector(catalog):
    """Take the vector clause of the current search when `catalog` is its
    `Catalog`, once. Return it, or None."""
    found = _vector.get()
    if found is None or found.taken:
        return None
    from Acquisition import aq_base

    if aq_base(catalog) is not found.catalog:
        return None
    found.taken = True
    return found


def _vector_result(vector, native, stock):
    """The result of a search with the vector clause `vector`: the native
    result; else `Unavailable` in the mode `vector`, which has no Python
    path; else the result of `stock()`, with the reason in `degraded`."""
    if native is not None:
        return native
    outcome = _last.outcome
    reason = outcome[0] if isinstance(outcome, tuple) else "unsupported"
    if vector.mode == "vector":
        from zoe.storage import Unavailable

        vector.reason = reason
        raise Unavailable(f"the vector search takes no Python path: {reason}")
    vector.degraded = reason
    return stock()


def _staged_texts(oid, jar):
    """The texts that the current transaction of `jar` staged for the
    catalog `oid`, as the text clause holds them."""
    from zoe.plone.textindex import _deltas

    deltas = _deltas(jar, create=False)
    if deltas is None:
        return []
    return [
        [index, rid, language, text]
        for (catalog, index, rid), (language, text) in sorted(
            deltas.texts.items(), key=lambda item: item[0]
        )
        if catalog == oid
    ]


def _gopip_alone(sort_index):
    """The `GopipIndex` of plone.folder when it is the one sort index of a
    search, or None."""
    if isinstance(sort_index, list):
        if len(sort_index) != 1:
            return None
        sort_index = sort_index[0]
    if sort_index is None or _class_of(sort_index) != _GOPIP:
        return None
    return sort_index


def _split_result(catalog, reply, query, sort_index, reverse, limit):
    """The result of a split search: the stock `sortResults` on the rids of
    the reply, with the arguments of `Catalog.search`, and the keys of
    `_key_map`."""
    from BTrees.IIBTree import IISet
    from ZTUtils.Lazy import LazyCat

    rs = IISet(reply["r"])
    if not rs:
        return LazyCat([])
    made = catalog.make_query(query)
    b_start, b_size, limit, _ = catalog._sort_limit_arguments(
        made, sort_index, reverse, limit
    )
    if isinstance(sort_index, list):
        keys = [_SplitKeys(sort_index[0], rs)]
    else:
        keys = _SplitKeys(sort_index, rs)
    return catalog.sortResults(
        rs,
        keys,
        reverse,
        limit,
        True,
        actual_result_count=len(rs),
        b_start=b_start,
        b_size=b_size,
    )


class _SplitKeys:
    """The sort index that a split search gives `sortResults`: the
    `GopipIndex` of the search, with the keys of `_key_map` for the rids
    `rs`."""

    def __init__(self, index, rs):
        self._index = index
        self._rs = rs

    def __len__(self):
        return len(self._index)

    def getId(self):
        return self._index.getId()

    def documentToKeyMap(self):
        return _key_map(self._index, self._rs)


def _key_map(index, rs):
    """The keys of `documentToKeyMap` of the `GopipIndex` `index` for the
    rids `rs`. It reads the positions of a folder of `DefaultOrdering` once
    for all its rows. For an id outside the positions, and for each row of
    another container, it calls `getObjectPosition` as plone.folder does, so
    the keys and the exceptions are those of plone.folder."""
    from Acquisition import aq_base
    from plone.folder.default import DefaultOrdering
    from plone.folder.nogopip import traverse
    from plone.folder.ordered import OrderedBTreeFolderBase
    from Products.CMFCore.interfaces import ISiteRoot
    from ZODB.POSException import ConflictError
    from zope.component import getUtility

    getpath = aq_base(index).catalog.paths.get
    root = getUtility(ISiteRoot).getPhysicalRoot()
    rids = {}
    items = []
    containers = {}
    for rid in rs:
        parent, id = getpath(rid).rsplit("/", 1)
        container = containers.get(parent)
        if container is None:
            containers[parent] = container = traverse(root, parent)
        rids[id] = rid
        items.append((rid, parent, container, id))
    pos = {}
    if len(containers) == 1:
        # One container: the place of each id in its order.
        folder = list(containers.values())[0]
        if getattr(aq_base(folder), "getOrdering", None):
            ids = folder.getOrdering().idsInOrder()
        else:
            ids = folder.objectIds()
        for idx, id in enumerate(ids):
            rid = rids.get(id)
            if rid:
                pos[rid] = idx
        return pos
    stock = OrderedBTreeFolderBase.getObjectPosition
    # The positions of each container, or None when its rows call
    # `getObjectPosition`.
    positions = {}
    for rid, parent, container, id in items:
        if parent not in positions:
            positions[parent] = None
            base = aq_base(container)
            if getattr(type(base), "getObjectPosition", None) is stock:
                try:
                    ordering = container.getOrdering()
                    if type(ordering) is DefaultOrdering:
                        positions[parent] = ordering._pos()
                except ConflictError:
                    raise
                except Exception:
                    # `getObjectPosition` raises as it does on the Python
                    # path.
                    pass
        found = positions[parent]
        if found is not None and id in found:
            pos[rid] = found[id]
        elif getattr(aq_base(container), "getObjectPosition", None):
            pos[rid] = container.getObjectPosition(id)
        else:
            # A container without positions.
            pos[rid] = 0
    return pos


# The refusals that the repair of `zoe.plone.catalog_repair` can mend, and
# that went to the log: (oid, reason, text).
_hinted = set()

# The texts of the store for damage that the repair mends.
_REPAIRABLE = ("is not in paths", "the _length of the UUIDIndex differs")


def _fallback_why(oid, reason, why, log):
    """Count the text `why` of a reply of the reason `reason` for the
    catalog `oid`. With `log`, log the first text of the reason at WARNING,
    or at INFO for `not_ready`, and each later new text at DEBUG, once for
    each process. A text that the repair can mend goes to the log only
    through `_repair_hint`."""
    text = why[:200]
    with _counts_lock:
        seen = _whys.setdefault(reason, set())
        first = not seen
        new = text not in seen and len(seen) < _WHYS
        if new:
            seen.add(text)
        _counts[("whys", reason, text if text in seen else _OTHER)] += 1
    if not log:
        return
    if _repair_hint(oid, reason, why) or not new:
        return
    if not first:
        level = logging.DEBUG
    elif reason == "not_ready":
        # The mirror builds after each open of the store.
        level = logging.INFO
    else:
        level = logging.WARNING
    logger.log(
        level,
        "catalog mirror: a search of the catalog %s takes the Python path (%s): %s",
        "0x" + oid.hex(),
        reason,
        why,
    )


def _repair_hint(oid, reason, why):
    """Log once for each catalog and each text a refusal that the repair
    can mend: a refused catalog, and an index whose reverse map names a
    rid outside `paths` or whose `_length` is off. Return True for such a
    refusal."""
    if reason == "refused":
        text = (
            "catalog mirror: the store refused the catalog %s (%s); its"
            " searches take the Python path. Run @@zoe-catalog-repair on"
            " the site: a GET gives the dry run, a POST with repair=1"
            " repairs the catalog. The mirror then builds at the next open"
            " of the store."
        )
    elif reason == "index_unavailable" and any(t in why for t in _REPAIRABLE):
        text = (
            "catalog mirror: an index of the catalog %s is unavailable (%s);"
            " the searches on it take the Python path. Run"
            " @@zoe-catalog-repair on the site: a GET gives the dry run, a"
            " POST with repair=1 repairs the index."
        )
    else:
        return False
    key = (oid, reason, why)
    with _counts_lock:
        if key in _hinted:
            return True
        _hinted.add(key)
    logger.warning(text, "0x" + oid.hex(), why)
    return True


def _shift(plan):
    """For a plan with a text clause and no sort, ask the hits from the
    first one: the score of the first hit gives the normalized scores, as
    `Catalog.search` computes them. Return `b_start`, which the reply skips
    in the client, or 0."""
    size = plan["bz"] if plan["bz"] is not None else (plan["l"] or None)
    start = plan["bs"]
    if plan["s"] or not start or size is None:
        return 0
    plan["bs"], plan["bz"] = 0, start + size
    if plan["cols"]:
        page = max(1, _CELLS // max(1, len(plan["cols"])))
        plan["rn"] = max(0, min(start + size, page))
    return start


def _unshift(reply, shift):
    """The reply of a shifted plan, with the first `shift` hits out of it,
    but the score of the first hit kept in `max`."""
    out = dict(reply)
    scores = list(reply.get("sc") or [])
    out["max"] = scores[0] if scores else None
    out["r"] = list(reply["r"])[shift:]
    out["sc"] = scores[shift:]
    out["n"] = len(out["r"])
    for name in ("rows", "paths", "ps"):
        if reply.get(name) is not None:
            out[name] = list(reply[name])[shift:]
    return out


def _test_storage(storage):
    """Tell if `storage` is a test storage: a `DemoStorage` whose chain of
    bases ends at a storage with KV namespaces, a ZOE storage."""
    from ZODB.DemoStorage import DemoStorage

    if not isinstance(storage, DemoStorage):
        return False
    base = storage
    while isinstance(base, DemoStorage):
        base = base.base
    return zoe.kv._has_namespaces(base)


def _throwaway(storage, oid, start, plan, overlay):
    """Answer the plan from a throwaway mirror of the catalog `oid` of the
    test storage `storage`, as of the snapshot `start`, with the overlay."""
    from ZODB.POSException import POSKeyError

    from zoe import _zoe

    def load(oid):
        try:
            found = storage.loadBefore(oid, start)
        except POSKeyError:
            return None
        return None if found is None else found[0]

    return _zoe._catalog_throwaway(load, oid, start, plan, overlay)


def _log_once(error, what):
    """Log an error that the hook caught, with `what` it was doing, once for
    each class and each `what` in the process."""
    cls = type(error)
    name = f"{cls.__module__}.{cls.__qualname__}"
    with _counts_lock:
        if (what, name) in _logged:
            return
        _logged.add((what, name))
    logger.warning(
        "catalog mirror: %s with %s: %s; the search takes the Python path",
        what,
        name,
        error,
    )


class _TooLarge(Exception):
    """The overlay passes the cap of a call."""


class _Unsure(Exception):
    """The overlay holds an object that the hook cannot name without a
    change to it."""


def _overlay(jar):
    """The transaction overlay of the Connection `jar`: a list of `(oid,
    pickle)` pairs of bytes. It holds the pickles of the objects that the
    Connection registered and that changed, the records of its savepoint
    storage that no registered object replaces, and the new objects that
    they reach, with provisional oids. It changes no object.

    The count of the records comes before any pickle, and the pickles stop
    as soon as the overlay alone passes the cap of a call: then it raises
    `_TooLarge`. So a search does at most the work of one cap. An object
    that the hook cannot name without a change to it raises `_Unsure`."""
    changed = {}
    for obj in list(jar._registered_objects):
        oid = obj._p_oid
        # As `Connection._commit`: an object of another jar fails the commit,
        # and an object that is no longer changed stores nothing.
        if obj._p_jar is not jar or oid in changed:
            continue
        if oid not in jar._added and not obj._p_changed:
            continue
        changed[oid] = obj
    savepoint = getattr(jar, "_savepoint_storage", None)
    kept = [oid for oid in savepoint.index if oid not in changed] if savepoint else []
    # The array of the overlay, then three values for each record: its
    # array, its oid and its pickle.
    values = _CAP_VALUES - 1 - 3 * (len(changed) + len(kept))
    size = _CAP_BYTES - 5
    if values < 0 or size < 0:
        raise _TooLarge()
    records = []

    def take(oid, data):
        nonlocal size
        size -= 16 + len(data)
        if size < 0:
            raise _TooLarge()
        records.append((oid, data))

    writer = _overlay_writer()(jar)
    for oid, obj in changed.items():
        take(bytes(oid), writer.serialize(obj))
        while writer.pending:
            values -= 3
            if values < 0:
                raise _TooLarge()
            new, obj = writer.pending.pop()
            take(new, writer.serialize(obj))
    for oid in kept:
        data, _ = savepoint.load(oid)
        take(bytes(oid), bytes(data))
    return records


@functools.cache
def _overlay_writer():
    """The class of the writer of an overlay, made at its first use, so the
    import of the module imports no ZODB."""
    from persistent import Persistent
    from persistent.wref import WeakRef
    from ZODB.serialize import ObjectWriter, binary
    from ZODB.utils import p64

    class OverlayWriter(ObjectWriter):
        """An `ObjectWriter` that names a new object with a provisional oid,
        and gives it no oid and no jar."""

        def __init__(self, jar):
            super().__init__()
            self._jar = jar
            self.pending = []
            self._new = {}

        def provisional(self, obj):
            """The provisional oid of the new object `obj`."""
            found = self._new.get(id(obj))
            if found is not None:
                return found[0]
            oid = binary(p64(_PROVISIONAL | (len(self._new) + 1)))
            # The entry keeps the object alive, so no other object takes
            # its id.
            self._new[id(obj)] = (oid, obj)
            self.pending.append((bytes(oid), obj))
            return oid

        def persistent_id(self, obj):
            # The stock `persistent_id` gives an oid and a jar to an object
            # without an oid, and an oid to a weak reference without one.
            # So it sees only the objects that it does not change.
            if isinstance(obj, WeakRef):
                if obj.oid is not None:
                    return super().persistent_id(obj)
                target = obj()
                if target is None:
                    raise _Unsure()
                if getattr(target, "_p_oid", None) is None:
                    return ["w", (self.provisional(target),)]
                if target._p_jar is self._jar:
                    return ["w", (binary(target._p_oid),)]
                raise _Unsure()
            if isinstance(obj, type):
                if getattr(obj, "_p_oid", 0) is None:
                    raise _Unsure()
                return super().persistent_id(obj)
            if isinstance(obj, Persistent) and obj._p_oid is None:
                oid = self.provisional(obj)
                if hasattr(type(obj), "__getnewargs__"):
                    return oid
                return oid, type(obj)
            return super().persistent_id(obj)

    return OverlayWriter


def _size(value):
    """The msgpack values of `value` and a bound of its bytes."""
    if value is None or isinstance(value, bool):
        return 1, 1
    if isinstance(value, (int, float)):
        return 1, 9
    if isinstance(value, str):
        return 1, 5 + len(value.encode("utf-8", "surrogatepass"))
    if isinstance(value, bytes):
        return 1, 5 + len(value)
    if isinstance(value, dict):
        values, size = 1, 5
        for k, v in value.items():
            for item in (k, v):
                n, b = _size(item)
                values, size = values + n, size + b
        return values, size
    values, size = 1, 5
    for item in value:
        n, b = _size(item)
        values, size = values + n, size + b
    return values, size


def _too_large(plan, overlay):
    """Tell if the plan and the overlay pass the cap of a call."""
    values, size = _size(plan)
    if overlay:
        values += 1 + 3 * len(overlay)
        size += 5 + sum(16 + len(pickle) for _, pickle in overlay)
    return values > _CAP_VALUES or size > _CAP_BYTES


def _start_of(jar):
    """The start of the snapshot of the Connection `jar`, or None. After a
    savepoint, `_storage` is the savepoint storage, so the start comes from
    the storage under it."""
    # The MVCC adapter takes the `__len__` of its storage, so an empty
    # storage gives a false adapter: the test is on None.
    storage = getattr(jar, "_normal_storage", None)
    if storage is None:
        storage = getattr(jar, "_storage", None)
    return getattr(storage, "_start", None)


def _savepoint_records(jar):
    """Tell if the savepoint storage of the connection holds a record."""
    savepoint = getattr(jar, "_savepoint_storage", None)
    if savepoint is None:
        return False
    try:
        return len(savepoint) > 0
    except TypeError:
        return True


def _result(catalog, reply, jar, start, rows=True):
    """The lazy result of a reply, as ZCatalog gives it. Without `rows`,
    each brain comes from `Catalog.__getitem__`.

    A reply with scores (`sc`) gives the result of `Catalog.search` for a
    text index and no sort: a `LazyMap` of `(score, rid)` pairs, whose
    brains hold the score and the normalized score, `100 * score / max`
    with `max` the score of the first hit. A `max` of 0 or less, which a
    vector search can give, gives the normalized score 0."""
    from ZTUtils.Lazy import LazyCat, LazyMap

    if not reply["r"] and not reply["a"]:
        return LazyCat([])
    brain = _brains(catalog, reply, jar, start) if rows else None
    scores = reply.get("sc")
    if scores is not None:
        seq = list(zip(scores, reply["r"], strict=True))
        top = reply.get("max", scores[0] if scores else None)
        top = float(top) if top is not None else 1.0

        def scored(item):
            score, rid = item
            norm = int(100.0 * score / top) if top > 0 else 0
            if brain is not None:
                return brain(rid, (score, norm))
            return catalog.instantiate(
                (rid, catalog.data[rid]), score_data=(score, norm)
            )

        return LazyMap(scored, seq, reply["n"], actual_result_count=reply["a"])
    return LazyMap(
        brain or catalog.__getitem__,
        list(reply["r"]),
        reply["n"],
        actual_result_count=reply["a"],
    )


def _brains(catalog, reply, jar, start):
    """The function that makes the brain of a rid of `reply`: from its row
    and its path, as `Catalog.instantiate` makes it from `data`, or with the
    stock `Catalog.__getitem__`.

    The `LazyMap` makes a brain when the caller reads it. The stock brain
    then reads `data` and `paths` as the Connection sees them at that
    moment. So a brain comes from the row only while the Connection holds
    no registered object and no savepoint record, and still has the
    snapshot `start` of the query. A row is decoded only when its brain is
    made."""
    from Acquisition import aq_parent

    rows = reply.get("rows")
    paths = reply.get("paths")

    def stock(rid, score=None):
        if score is None:
            return catalog.__getitem__(rid)
        return catalog.instantiate((rid, catalog.data[rid]), score_data=score)

    if not rows or not paths:
        return stock
    rids = reply["r"]
    places = {}

    def place(rid):
        # The place of each rid with a row, made at the first brain.
        if not places:
            places.update((r, k) for k, r in enumerate(rids[: len(rows)]))
        return places.get(rid)

    def moved():
        return (
            jar._registered_objects
            or _savepoint_records(jar)
            or _start_of(jar) != start
        )

    def brain(rid, score=None):
        k = place(rid)
        if k is None or paths[k] is None or moved():
            return stock(rid, score)
        row = rows[k]
        klass = catalog._v_result_class
        # The fast path of `instantiate`: one value for each column, then
        # the rid and the two scores.
        if row is None or len(row) + 3 != len(klass.__record_schema__):
            return stock(rid, score)
        path = paths[k]
        catalog._maintain_zodb_cache()
        record = klass(row + (rid, *(score or (1, 1))))
        # A brain takes no attribute outside its schema, but keeps a dict:
        # the path of the reply shadows `getPath`, which reads `paths`.
        record.__dict__["getPath"] = lambda: path
        return record.__of__(aq_parent(catalog))

    return brain


def _columns(catalog):
    """The columns of the schema of `catalog` in the order of their
    positions, or None when the schema does not map strs to ints that give
    each position from 0 once."""
    schema = getattr(catalog, "schema", None)
    if not isinstance(schema, dict):
        return None
    if not all(type(k) is str and type(v) is int for k, v in schema.items()):
        return None
    if sorted(schema.values()) != list(range(len(schema))):
        return None
    return sorted(schema, key=schema.__getitem__)


def _wire(value):
    """Tell if the value goes in a plan: None, a bool, an int of 64 bits, a
    float, a str, or a tuple of them."""
    if value is None or isinstance(value, (bool, float, str)):
        return True
    if isinstance(value, int):
        return -_INT <= value < _INT
    if isinstance(value, tuple):
        return all(_wire(item) for item in value)
    return False


def plan_of(
    catalog,
    query,
    sort_index=None,
    reverse=False,
    limit=None,
    merge=True,
    *,
    split=False,
):
    """Return the plan of a search of `catalog`, in the form of ADR 0059,
    section 8, and None; or None and the reason of the Python path.

    The arguments are those of `Catalog.search`. The plan takes each index
    whose names are in the query after `make_query`, typed with ZCatalog's
    `IndexQuery` and the conversion of the index, and the sort as
    `searchResults` gives it.

    A sort on the `GopipIndex` alone that the order clause does not take
    gives `sort`. With `split`, it gives the plan without the key `o`: the
    hook then splits the search.
    """
    from Products.ZCatalog.query import IndexQuery

    if not merge:
        return None, "sort"
    try:
        made = catalog.make_query(query)
    except Exception:
        return None, "option"
    clauses = []
    for name in list(catalog.indexes):
        index = catalog.getIndex(name)
        if not any(n in made for n in catalog._get_index_query_names(index)):
            continue
        kind = _CLAUSES.get(_class_of(index))
        if kind is None:
            return None, "index"
        try:
            rec = IndexQuery(
                made, index.id, index.query_options, index.operators, index.useOperator
            )
        except Exception:
            return None, "option"
        if rec.keys is None:
            continue
        if kind == "t":
            if any(c["k"] == "t" for c in clauses):
                # A plan holds one text clause at most.
                return None, "index"
            text = " ".join(rec.keys)
            if not text:
                # `query_index` gives None: the stock search gives no row.
                return None, "option"
            try:
                clauses.append(index._plan_clause(text, made))
            except Exception:
                # A query that the parser refuses, a storage without the
                # extension text, or staged texts past the cap: the stock
                # search raises as `query_index` does.
                return None, "option"
            continue
        if kind == "b":
            # `BooleanIndex.query_index` reads the truth of the first key.
            keys = list(rec.keys)
            clauses.append({"k": "b", "i": name, "q": bool(keys[0]) if keys else None})
            continue
        if kind == "p":
            try:
                clause, reason = _path_clause(index, name, rec)
            except Exception:
                return None, "option"
            if clause is None:
                return None, reason
            clauses.append(clause)
            continue
        if kind == "d":
            if not rec.keys:
                return None, "option"
            try:
                term = index._convertDateTime(rec.keys[0])
            except Exception:
                return None, "option"
            if not (term is None or (isinstance(term, int) and _wire(term))):
                return None, "option"
            clauses.append({"k": "d", "i": name, "t": term})
            continue
        try:
            clause, reason = _value_clause(index, name, rec)
        except Exception:
            # A key that the conversion of the index refuses: the stock
            # search raises as it does.
            return None, "option"
        if clause is None:
            return None, reason
        clauses.append(clause)
    sort = []
    gopip = None
    if sort_index is not None:
        indexes = sort_index if isinstance(sort_index, list) else [sort_index]
        orders = reverse if isinstance(reverse, list) else [bool(reverse)]
        for i, each in enumerate(indexes):
            if _class_of(each) == _GOPIP and len(indexes) == 1:
                gopip = each.getId()
            elif _class_of(each) not in _SORTS:
                return None, "sort"
            if len(orders) == 1:
                order = orders[0]
            else:
                order = orders[i] if i < len(orders) else None
            sort.append([each.getId(), None if order is None else bool(order)])
        if limit == 0:
            return None, "sort"
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int)):
        return None, "option"
    try:
        b_start = int(made.get("b_start", 0))
        b_size = made.get("b_size", None)
        b_size = int(b_size) if b_size is not None else None
    except (TypeError, ValueError):
        return None, "option"
    order = None
    if gopip is not None:
        order = _order_clause(catalog, clauses, gopip)
        if order is None and not split:
            return None, "sort"
    cols = _columns(catalog)
    if cols is None:
        rn = 0
    else:
        page = max(1, _CELLS // max(1, len(cols)))
        rn = page if b_size is None else max(0, min(b_size, page))
    plan = {
        "c": clauses,
        "s": sort,
        "l": limit,
        "bs": b_start,
        "bz": b_size,
        "cols": cols,
        "rn": rn,
    }
    if order is not None:
        plan["o"] = order
    return plan, None


def _order_clause(catalog, clauses, name):
    """The order clause of a sort on the GopipIndex `name` (ADR 0059, its
    amendment): the oid of the order of the one folder that the
    path clause of `clauses` names, and the path of the folder. None when
    the search does not have one folder of `DefaultOrdering`."""
    from ZODB.POSException import ConflictError

    paths = [c for c in clauses if c["k"] == "p"]
    if len(paths) != 1:
        return None
    clause = paths[0]
    if len(clause["q"]) != 1 or clause["lv"] != 0 or clause["d"] != 1 or clause["nt"]:
        return None
    path, level = clause["q"][0]
    if level not in (None, 0):
        return None
    path = "/" + "/".join(p for p in path.split("/") if p)
    try:
        order = _order_of(path)
    except ConflictError:
        raise
    except Exception:
        return None
    if order is None or order._p_oid is None or order._p_jar is not catalog._p_jar:
        return None
    return {"i": name, "oid": bytes(order._p_oid), "p": path}


def _order_of(path):
    """The order of the folder at `path`, found as `documentToKeyMap` of
    plone.folder finds it: the `PersistentList` that `_order()` of its
    `DefaultOrdering` gives. None for another folder or another order."""
    from Acquisition import aq_base
    from persistent.list import PersistentList
    from plone.folder.default import DefaultOrdering
    from plone.folder.nogopip import traverse
    from Products.CMFCore.interfaces import ISiteRoot
    from zope.component import getUtility

    root = getUtility(ISiteRoot).getPhysicalRoot()
    folder = traverse(root, path)
    if folder is None or getattr(aq_base(folder), "getOrdering", None) is None:
        return None
    ordering = folder.getOrdering()
    if type(ordering) is not DefaultOrdering:
        return None
    # `idsInOrder()` copies this list.
    order = ordering._order()
    if type(order) is not PersistentList:
        return None
    return order


def _class_of(index):
    """The class of an index, as `module.name`."""
    from Acquisition import aq_base

    cls = type(aq_base(index))
    return f"{cls.__module__}.{cls.__qualname__}"


def _value_clause(index, name, rec):
    """Return the clause of keys of `rec` for an index of the `UnIndex`
    family, and None; or None and the reason of the Python path."""
    if rec.get("usage", None):
        return None, "option"
    conjunction = rec.operator == "and"
    clause = {"k": "v", "i": name, "q": [], "and": conjunction, "r": None}
    range_ = rec.get("range", None)
    if range_:
        if conjunction:
            return None, "and_range"
        if not rec.keys:
            return None, "option"
        keys = [index._convert(k) for k in rec.keys]
        try:
            low = min(keys) if "min" in range_ else None
            high = max(keys) if "max" in range_ else None
        except TypeError:
            return None, "option"
        # `if hi:` of ZCatalog: a false bound is no bound.
        clause["r"] = [low, high if high else None]
    else:
        keys = [index._convert(k) for k in rec.keys if k is not None]
        if conjunction and not keys:
            return None, "option"
        clause["q"] = keys
    nots = list(rec.get("not", None) or [])
    # Keys that are all None: ZCatalog looks none up and gives no row,
    # whatever `not` holds. With `not`, the plan would read as a query of
    # `not` alone, which gives rows.
    if rec.keys and not clause["q"] and not range_ and nots:
        return None, "option"
    # `UnIndex.query_index` converts the keys of `not` for a query of `not`
    # alone. With keys or a range, it looks them up as they are.
    if not rec.keys:
        nots = [index._convert(k) for k in nots]
    clause["not"] = nots
    if not all(_wire(v) for v in clause["q"] + nots + (clause["r"] or [])):
        return None, "option"
    return clause, None


# The options of a path clause, with the defaults of
# `ExtendedPathIndex.query_index`.
_PATH_DEFAULTS = {"lv": 0, "d": -1, "nt": False, "ns": 0}


def _int(value):
    """The value as an int of a plan, for a level or a depth that
    ExtendedPathIndex compares with ints; None for another value."""
    if isinstance(value, int) and _wire(value):
        return int(value)
    return None


def _path_clause(index, name, rec):
    """Return the clause of `rec` for an ExtendedPathIndex, with the options
    as `ExtendedPathIndex.query_index` reads them, and None; or None and the
    reason of the Python path."""
    level = _int(rec.get("level", 0))
    depth = _int(getattr(rec, "depth", -1))
    navtree = bool(rec.get("navtree", 0))
    start = rec.get("navtree_start", 0)
    # Without navtree, `search` does not read navtree_start.
    start = _int(start) if navtree else (_int(start) or 0)
    if level is None or depth is None or start is None:
        return None, "option"
    paths = []
    for key in rec.keys:
        if isinstance(key, str):
            paths.append([key, None])
            continue
        # `search` reads a key that is not a str as (path, level).
        path, key_level = key[0], _int(int(key[1]))
        if not isinstance(path, str) or key_level is None:
            return None, "option"
        paths.append([path, key_level])
    return {
        "k": "p",
        "i": name,
        "q": paths,
        "lv": level,
        "and": rec.operator == "and",
        "d": depth,
        "nt": navtree,
        "ns": start,
        "ip": [p for p in index.getPhysicalPath() if p],
    }, None


def _differences(native, stock, rows=0):
    """The names of the parts of the answer where the native and the stock
    result of a search differ: the rids, `len()`, `actual_result_count`,
    and the brains of the first `rows` rids."""
    differences = []
    if list(native._seq if hasattr(native, "_seq") else []) != _rids(stock):
        differences.append("rids")
    if len(native) != len(stock):
        differences.append("len")
    actual = getattr(stock, "actual_result_count", len(stock))
    if getattr(native, "actual_result_count", len(native)) != actual:
        differences.append("actual_result_count")
    if not differences and rows and not _same_brains(native, stock, rows):
        differences.append("rows")
    return differences


def _same_brains(native, stock, rows):
    """Tell if the first `rows` brains of the native result hold the values
    of the stock brains in each column, and give their paths."""
    seq = getattr(native, "_seq", None) or []
    func = getattr(native, "_func", None)
    if func is None:
        return True
    stock_func = getattr(stock, "_func", None)
    stock_seq = getattr(stock, "_seq", None)
    for k in range(min(rows, len(seq))):
        try:
            mine = func(seq[k])
            theirs = (
                stock_func(stock_seq[k])
                if stock_func is not None and stock_seq is not None
                else stock[k]
            )
            if tuple(mine) != tuple(theirs) or mine.getPath() != theirs.getPath():
                return False
        except Exception:
            return False
    return True


def _uncached(catalog, run):
    """Return `run()` with an empty cache of the request for `catalog`, and
    keep the cache of the request as it was. Without a cache of the
    request, return None: the stock search had no cache."""
    from Acquisition import aq_base, aq_get
    from Products.PluginIndexes.cache import RequestCache

    request = aq_get(catalog, "REQUEST", None)
    container = request.get("__catalog_cache__") if hasattr(request, "get") else None
    if container is None:
        return None
    key = aq_base(catalog)
    kept = container.get(key)
    container[key] = RequestCache()
    try:
        return run()
    finally:
        if kept is None:
            container.pop(key, None)
        else:
            container[key] = kept


def _compare(plan, native, stock, uncached=None):
    """Log and count a difference between the native and the stock result
    of a search, with the indexes and the options of the plan and no
    value. `uncached()` gives the stock result with an empty cache of the
    request, or None when the search had no such cache: a difference that
    it does not show comes from the cache of ZCatalog."""
    rows = plan["rn"] if plan.get("cols") else 0
    differences = _differences(native, stock, rows)
    if not differences:
        return
    again = uncached() if uncached is not None else None
    cache = again is not None and not _differences(native, again, rows)
    clauses = []
    for clause in plan["c"]:
        options = [
            name
            for name in ("q", "r", "not", "t")
            if clause.get(name) not in (None, [], False)
        ]
        # The options of a path clause that differ from their defaults.
        options += [
            name
            for name, default in _PATH_DEFAULTS.items()
            if name in clause and clause[name] != default
        ]
        clauses.append(f"{clause['i']}({','.join(options)})")
    sort = [f"{name}:{'desc' if r else 'asc'}" for name, r in plan["s"]]
    shape = (
        f"{', '.join(differences)} for the clauses {' '.join(clauses) or 'none'},"
        f" the sort {' '.join(sort) or 'none'},"
        f" sort_limit {'set' if plan['l'] is not None else 'none'},"
        f" b_start {'set' if plan['bs'] else 'none'},"
        f" b_size {'set' if plan['bz'] is not None else 'none'}"
    )
    if cache:
        _count("cache_differences")
        logger.warning(
            "catalog mirror: the cache of the request of ZCatalog gives a"
            " difference of %s; the search without the cache equals the mirror",
            shape,
        )
        return
    _count("mismatches")
    _last.mismatch = shape
    with _counts_lock:
        if len(_mismatched) < _KEPT:
            _mismatched.append(shape)
    logger.error("catalog mirror: a mismatch of %s", shape)


def _rids(result):
    """The rids of a lazy result of ZCatalog, without making brains."""
    seq = getattr(result, "_seq", None)
    if seq is not None and getattr(result, "_func", None) is not None:
        return list(seq)
    return [brain.getRID() for brain in result]
