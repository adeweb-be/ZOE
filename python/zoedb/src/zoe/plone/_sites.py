"""The search of the sites, for the backends of `zoe.plone`.

A site is at the top of the Zope root, at or just below a mount point, or
in a folder. The search reads the first two places. It walks no tree of
folders: it finds a site in a folder through the registration key of its
catalog (`zoe.plone.catalog`). The paths of the catalog give the place of
the site. So a site in a folder whose catalog has no key, or holds no
path, is not found.
"""

from ZODB.POSException import POSKeyError, Unsupported

import zoe.kv


def candidates(app, database=None):
    """Return the objects of the Zope root `app` that can be sites, each in
    its place: the objects at the top of the root, the object at each mount
    point and the objects just below it, and the site of each registered
    catalog that is at another place. With the name `database`, read only
    this database: the top of the root when it is the root database, its
    mount points, and its registered catalogs. The caller checks that an
    object is a site. An object can come twice."""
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
    known = {_place_of(catalog_of(obj)) for obj in found}
    names = list(root.databases) if database is None else [database]
    for name in names:
        if _has_keys(root.databases.get(name)):
            found.extend(_registered(app, jar.get_connection(name), known))
    return found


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


def _registered(app, connection, known):
    """Yield the site of each registered catalog of the database of
    `connection` whose place is not in `known`."""
    from zoe.plone.catalog import NAMESPACE

    name = connection.db().database_name
    keys = zoe.kv.Namespace(connection, "durable", NAMESPACE)
    for key, _ in zoe.kv.scan_all(keys.scan):
        oid = bytes(key)
        if (name, oid) in known:
            continue
        catalog = load_catalog(connection, oid)
        if catalog is None:
            continue
        try:
            site = _site_of(app, catalog)
        except POSKeyError:
            continue
        if site is not None:
            yield site


def _site_of(app, catalog):
    """Return the object below the Zope root `app` whose `portal_catalog`
    holds `catalog`, or None. The first path of the catalog is the path of
    the site or of an object in the site, so the walk of this path meets
    the site."""
    path = next(iter(catalog.uids), None)
    if path is None:
        return None
    found = app
    for name in path.split("/")[1:]:
        # `_getOb` takes no object by acquisition.
        get = getattr(found, "_getOb", None)
        found = get(name, None) if get is not None else None
        if found is None:
            return None
        if catalog_of(found) is catalog:
            return found
    return None
