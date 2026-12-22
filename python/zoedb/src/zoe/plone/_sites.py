"""The search of the sites, for the backends of `zoe.plone`.

A site is at the top of the Zope root, at or just below a mount point, or
in a folder. The search reads the first two places. It walks no tree of
folders: it finds a site in a folder through the registration key of its
catalog (`zoe.plone.catalog`). The paths of the catalog give the place of
the site. So a site in a folder whose catalog has no key, or holds no
path, is not found.

An error of the store can hide a site from the search, and so can a closed
database of the group. The search finds the other sites all the same. It
logs once what it does not reach, and tells it to a caller that asks.

Nothing goes because a database is closed: the registration keys, the
catalog entries below its mount points and the operations of its queues
stay.
"""

import contextlib
import logging
import weakref

from transaction.interfaces import TransientError
from ZODB import POSException
from ZODB.POSException import (
    MountedStorageError,
    POSKeyError,
    StorageError,
    Unsupported,
)
from ZODB.utils import oid_repr

import zoe.kv
from zoe.plone._bases import closed_databases, open_storage

logger = logging.getLogger("zoe.plone.sites")

# What ZODB raises for a state that does not load. `StateLoadError` needs ZODB
# 6.4 or later.
_NOT_LOADED = (
    AttributeError,
    getattr(POSException, "StateLoadError", AttributeError),
)

# The places that `_skipping` logged, by their root database.
_logged = weakref.WeakKeyDictionary()


def candidates(app, database=None, unreached=None):
    """Return the objects of the Zope root `app` that can be sites, each in
    its place: the objects at the top of the root, the object at each mount
    point and the objects just below it, and the site of each registered
    catalog that is at another place. With the name `database`, read only
    this database: the top of the root when it is the root database, its
    mount points, and its registered catalogs. The caller checks that an
    object is a site. An object can come twice.

    The search skips an object, a mount point and the site of a registered
    catalog that an error of the store hides. It leaves out each closed
    database. The dict `unreached`, if any, gets the error, by the name of
    the database and the oid of the object or the catalog, the path of the
    mount point, or None for a closed database. A `TransientError` goes to
    the caller. A catalog without a record is gone: it is not in the
    dict."""
    from Acquisition import aq_base

    from zoe.plone.indexing import _mount_paths

    jar = aq_base(app)._p_jar
    root = jar.db()
    if unreached is None:
        unreached = {}
    names = list(root.databases) if database is None else [database]
    closed = closed_databases(root).intersection(names)
    for name in closed:
        with _skipping(root, (name, None), unreached):
            raise MountedStorageError("the database is closed")
    found = []
    if database is None or database == root.database_name:
        found.extend(app.objectValues())
    for path, name in _mount_paths():
        if name in closed or (database is not None and database != name):
            continue
        with _skipping(root, (name, path), unreached):
            found.extend(_mounted(app, path))
    known = set()
    loaded = []
    for obj in found:
        with _skipping(root, _place_of(aq_base(obj)), unreached):
            load_state(aq_base(obj))
            known.add(_place_of(catalog_of(obj)))
            loaded.append(obj)
    for name in names:
        if _has_keys(root.databases.get(name)):
            connection = jar.get_connection(name)
            loaded.extend(_registered(app, root, connection, known, unreached))
    return loaded


def catalog_of(site):
    """Return the `Catalog` object of the `portal_catalog` of `site`,
    without its wrapper, or None."""
    from Acquisition import aq_base

    tool = getattr(aq_base(site), "portal_catalog", None)
    return aq_base(getattr(aq_base(tool), "_catalog", None))


def load_state(obj):
    """Load the state of `obj`, if it is persistent. A state that refers to an
    object of a closed database does not load. Before 6.4, ZODB gives an
    `AttributeError`, which `getattr` takes for a missing attribute. So raise
    `StorageError`."""
    if hasattr(type(obj), "_p_activate"):
        try:
            obj._p_activate()
        except _NOT_LOADED as error:
            raise StorageError(f"an object does not load: {error!r}") from error


def load_catalog(connection, oid):
    """Return the `Catalog` object with the oid `oid` of `connection`, or
    None when `oid` has no record or is an object of another class. An
    error of the storage goes to the caller."""
    from Products.ZCatalog.Catalog import Catalog

    if len(oid) != 8:
        return None
    try:
        catalog = connection.get(oid)
        if not isinstance(catalog, Catalog):
            return None
        # The cache of the connection can hold an object that a pack
        # removed. Read the record.
        catalog._p_deactivate()
        catalog._p_activate()
    except POSKeyError:
        return None
    return catalog


def text_of(place):
    """Return the text for the place `place`, a key of the dict `unreached`
    of `candidates`."""
    database, where = place
    if where is None:
        return f"the database {database!r}"
    if isinstance(where, bytes):
        where = oid_repr(where)
    return f"{where} of the database {database!r}"


def _place_of(obj):
    """Return the name of the database of `obj` and its oid, or None for an
    object that is in no database."""
    jar = getattr(obj, "_p_jar", None)
    return None if jar is None else (jar.db().database_name, obj._p_oid)


def _has_keys(db):
    """Tell if the database `db` is open and has KV namespaces."""
    if open_storage(db) is None:
        return False
    try:
        zoe.kv._storage_of(db)
    except Unsupported:
        return False
    return True


@contextlib.contextmanager
def _skipping(root, place, unreached):
    """Run a block that reads the object at `place`. At an error of the
    store, skip the rest of the block, add the error to the dict `unreached`,
    and log it the first time for the root database `root`. A
    `TransientError` goes to the caller."""
    try:
        yield
    except TransientError:
        raise
    except (POSKeyError, StorageError) as error:
        # The traceback holds the objects of the connection.
        unreached[place] = error.with_traceback(None)
        logged = _logged.setdefault(root, set())
        if place not in logged:
            logged.add(place)
            logger.warning(
                "sites: the search does not reach %s: %s: %s",
                text_of(place),
                type(error).__name__,
                error,
            )


def _mounted(app, path):
    """Return the object at the mount point `path` and the objects just
    below it, or nothing when no object is there."""
    from zoe.plone.indexing import _held_object

    mounted = _held_object(app, path)
    if mounted is None:
        return []
    values = getattr(mounted, "objectValues", None)
    return [mounted, *(values() if values is not None else ())]


def is_mount_point(obj):
    """Tell if `obj` is a mount point of Products.ZODBMountPoint in the
    place of its object: its database gives no object."""
    from Acquisition import aq_base

    return getattr(type(aq_base(obj)), "_isMountedObject", False)


def through_mount(obj):
    """Return `obj`, an item of a container. When its database gives no
    object, a mount point of Products.ZODBMountPoint hides the error, and
    is itself the item. Then return None when the database holds no object
    there, and raise `MountedStorageError` for another error. The mount of a
    closed database gives an `AttributeError` too. So while a database of the
    group is closed, no error tells that there is no object."""
    from Acquisition import aq_base
    from zExceptions import NotFound

    if not is_mount_point(obj):
        return obj
    base = aq_base(obj)
    _type, error, _traceback = base._v_connect_error or (None, None, None)
    missing = isinstance(error, (KeyError, AttributeError, NotFound))
    if missing and not isinstance(error, POSKeyError):
        jar = base._p_jar
        if jar is None or not closed_databases(jar.db()):
            return None
    raise MountedStorageError(
        f"the mount point {base.getId()} gives no object:"
        f" {type(error).__name__}: {error}"
    )


def _registered(app, root, connection, known, unreached):
    """Yield the site of each registered catalog of the database of
    `connection` whose place is not in `known`. `root` is the root database.
    An error that hides a site goes to the dict `unreached`."""
    from zoe.plone.catalog import NAMESPACE

    name = connection.db().database_name
    keys = zoe.kv.Namespace(connection, "durable", NAMESPACE)
    for key, _ in zoe.kv.scan_all(keys.scan):
        oid = bytes(key)
        if (name, oid) in known:
            continue
        site = None
        with _skipping(root, (name, oid), unreached):
            catalog = load_catalog(connection, oid)
            if catalog is not None:
                site = _site_of(app, catalog)
        if site is not None:
            yield site


def _site_of(app, catalog):
    """Return the object below the Zope root `app` whose `portal_catalog`
    holds `catalog`, or None. The first path of the catalog is the path of
    the site or of an object in the site, so the walk of this path meets
    the site. An error of the store on the path goes to the caller."""
    from Acquisition import aq_base

    path = next(iter(catalog.uids), None)
    if path is None:
        return None
    found = app
    for name in path.split("/")[1:]:
        # A BTreeFolder2 gives an item as missing when a record of its tree
        # does not load, but its `hasObject` raises the error.
        has = getattr(aq_base(found), "hasObject", None)
        if has is None or not has(name):
            return None
        # `_getOb` takes no object by acquisition.
        found = through_mount(found._getOb(name))
        if found is None:
            return None
        load_state(aq_base(found))
        if catalog_of(found) is catalog:
            return found
    return None
