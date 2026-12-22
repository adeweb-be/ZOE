"""The search of the sites, for the backends of `zoe.plone`.

A site is at the top of the Zope root, at or just below a mount point, or
in a folder. The search reads the first two places. It walks no tree of
folders: it finds a site in a folder through the registration key of its
catalog (`zoe.plone.catalog`). The paths of the catalog give the place of
the site. So a site in a folder whose catalog has no key, or holds no
path, is not found.

A record that does not load can hide a site from the search. The search
logs this once for each catalog, and tells it to a caller that asks.
"""

import logging
import weakref

from transaction.interfaces import TransientError
from ZODB.POSException import POSKeyError, StorageError, Unsupported
from ZODB.utils import oid_repr

import zoe.kv

logger = logging.getLogger("zoe.plone.sites")

# The oids that `_missed` logged, by their database.
_logged = weakref.WeakKeyDictionary()


def candidates(app, database=None, unreached=None):
    """Return the objects of the Zope root `app` that can be sites, each in
    its place: the objects at the top of the root, the object at each mount
    point and the objects just below it, and the site of each registered
    catalog that is at another place. With the name `database`, read only
    this database: the top of the root when it is the root database, its
    mount points, and its registered catalogs. The caller checks that an
    object is a site. An object can come twice.

    An error of the store can hide the site of a registered catalog, or an
    object at the top of the root. With the dict `unreached`, the search
    skips it, and adds the error to the dict by the name of the database
    and the oid of the catalog or the object. Without the dict, the search
    skips only the site of a catalog, and only for a `POSKeyError`. Another
    error goes to the caller. A catalog without a record is gone: it is not
    in the dict."""
    from Acquisition import aq_base

    from zoe.plone.indexing import _mount_paths

    jar = aq_base(app)._p_jar
    root = jar.db()
    found = []
    if database is None or database == root.database_name:
        found.extend(app.objectValues())
    for path, name in _mount_paths():
        if database is not None and database != name:
            continue
        try:
            mounted = app.unrestrictedTraverse(path)
        except (KeyError, AttributeError):
            continue
        found.append(mounted)
        values = getattr(mounted, "objectValues", None)
        if values is not None:
            found.extend(values())
    known = set()
    loaded = []
    for obj in found:
        try:
            known.add(_place_of(catalog_of(obj)))
        except (POSKeyError, StorageError) as error:
            if unreached is None or isinstance(error, TransientError):
                raise
            base = aq_base(obj)
            _missed(base._p_jar.db(), base._p_oid, error, unreached)
            continue
        loaded.append(obj)
    names = list(root.databases) if database is None else [database]
    for name in names:
        if _has_keys(root.databases.get(name)):
            connection = jar.get_connection(name)
            loaded.extend(_registered(app, connection, known, unreached))
    return loaded


def catalog_of(site):
    """Return the `Catalog` object of the `portal_catalog` of `site`,
    without its wrapper, or None."""
    from Acquisition import aq_base

    tool = getattr(aq_base(site), "portal_catalog", None)
    return aq_base(getattr(aq_base(tool), "_catalog", None))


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


def _place_of(catalog):
    """Return the name of the database of `catalog` and its oid, or None
    for a catalog that is in no database."""
    jar = getattr(catalog, "_p_jar", None)
    return None if jar is None else (jar.db().database_name, catalog._p_oid)


def _has_keys(db):
    """Tell if the database `db` is open and has KV namespaces."""
    if getattr(db, "storage", None) is None:
        return False
    try:
        zoe.kv._storage_of(db)
    except Unsupported:
        return False
    return True


def _missed(db, oid, error, unreached):
    """Add to the dict `unreached`, if any, the error of the store that
    hides the catalog or the object `oid` of the database `db`. Log it the
    first time."""
    logged = _logged.setdefault(db, set())
    if oid not in logged:
        logged.add(oid)
        logger.warning(
            "sites: a record does not load, so the search does not reach the site"
            " of %s in the database %r: %s: %s",
            oid_repr(oid),
            db.database_name,
            type(error).__name__,
            error,
        )
    if unreached is not None:
        # The traceback holds the objects of the connection.
        unreached[db.database_name, oid] = error.with_traceback(None)


def _registered(app, connection, known, unreached):
    """Yield the site of each registered catalog of the database of
    `connection` whose place is not in `known`. `candidates` tells what
    `unreached` gets."""
    from zoe.plone.catalog import NAMESPACE

    name = connection.db().database_name
    keys = zoe.kv.Namespace(connection, "durable", NAMESPACE)
    for key, _ in zoe.kv.scan_all(keys.scan):
        oid = bytes(key)
        if (name, oid) in known:
            continue
        try:
            catalog = load_catalog(connection, oid)
            site = None if catalog is None else _site_of(app, catalog)
        except TransientError:
            raise
        except (POSKeyError, StorageError) as error:
            if unreached is None and not isinstance(error, POSKeyError):
                raise
            _missed(connection.db(), oid, error, unreached)
            continue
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
        found = found._getOb(name)
        if catalog_of(found) is catalog:
            return found
    return None
