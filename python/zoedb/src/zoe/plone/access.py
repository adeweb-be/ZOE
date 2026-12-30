"""The entries of the catalog that a save takes from a reader, during the
window of queued indexing (ADR 0047).

Until the indexer applies a save, the catalog shows an object as it was
before the save. When the save changes who can view the object, or removes
it, a search gives an entry that its reader cannot open. A page that opens
it fails: with the login form, or with an error.

So a save writes an access key beside each operation that can do this: a
security reindex, or an unindex. The key is that of the operation, in the
durable namespace `WAITING` followed by the oid of the catalog in hex. Its
value is the path. The key stays as long as the operation is not applied,
also after the last failure of the operation. The batch that applies the
operation deletes the access key, and writes it for `DONE_TTL` seconds in the
ephemeral namespace `DONE` followed by the oid. A request that began before
that batch still has the old catalog, and finds the key there.

`install()` wraps the searches of the catalog tools that filter by the
rights of the user. For each entry at or below the path of an access key,
the search asks the object. It leaves the entry out when the object is gone,
or when the user does not have the permission View on it. An unrestricted
search gives every entry.
"""

import functools
import importlib
import itertools
import threading

from ZODB.DemoStorage import DemoStorage

import zoe.kv

# The durable namespace of the access keys of a catalog: this prefix, then
# the oid of the catalog in 16 hex digits.
WAITING = "zoe.plone.indexing.access:"
# The ephemeral namespace of the access keys that a batch applied.
DONE = "zoe.plone.indexing.access.done:"
# The TTL of a key in `DONE`, in seconds. A transaction that is open for
# longer can miss the key.
DONE_TTL = 60
# The most objects that one search asks. It leaves out the other entries
# with an access key.
CHECKS = 1000

# The classes of the catalog tools, and their searches that filter by the
# rights of the user.
_TOOLS = ("Products.CMFCore.CatalogTool", "Products.CMFPlone.CatalogTool")
_SEARCHES = ("searchResults", "search", "__call__")

# The stock methods while the wrappers are installed: `(class, name)` to
# the method.
_stock = {}
_install_lock = threading.Lock()


def install():
    """Wrap the searches of the catalog tools. A second call does
    nothing."""
    with _install_lock:
        if _stock:
            return
        for module in _TOOLS:
            try:
                tool = importlib.import_module(module).CatalogTool
            except ImportError:
                # A CMF site without Plone.
                continue
            for name in _SEARCHES:
                stock = vars(tool).get(name)
                if stock is not None:
                    _stock[tool, name] = stock
                    setattr(tool, name, _filtered(stock))


def uninstall():
    """Put the stock searches back. A second call does nothing."""
    with _install_lock:
        for (tool, name), stock in _stock.items():
            setattr(tool, name, stock)
        _stock.clear()


def _filtered(stock):
    """Return the search that gives the result of `stock` without the
    entries that the user cannot open."""

    @functools.wraps(stock)
    def search(self, *args, **kwargs):
        return visible(self, stock(self, *args, **kwargs))

    return search


def note(jar, oid, key, path):
    """Write the access key of the operation `key` on `path`, in the current
    transaction of `jar`. `oid` is that of the catalog."""
    waiting = zoe.kv.Namespace(jar, "durable", WAITING + oid.hex())
    waiting.set(key, path.encode("utf-8"))


def applied(jar, oid, keys):
    """Move the access keys of the operations `keys` to the namespace
    `DONE`, in the transaction of the batch that applies them."""
    waiting = zoe.kv.Namespace(jar, "durable", WAITING + oid.hex())
    done = zoe.kv.Namespace(jar, "ephemeral", DONE + oid.hex())
    keys = set(keys)
    for key, path in list(
        zoe.kv.scan_all(waiting.scan, min(keys), max(keys) + b"\x00")
    ):
        if key in keys:
            waiting.delete(key)
            done.set(key, path, ttl=DONE_TTL)


def visible(catalog, result):
    """Return `result`, the result of a search of the tool `catalog`,
    without the entries that the user cannot open."""
    from ZTUtils.Lazy import LazyMap

    # Another type is an empty result, or the parts of a merge.
    if not isinstance(result, LazyMap) or not len(result):
        return result
    changed = _changed(catalog)
    if not changed:
        return result
    root = catalog.getPhysicalRoot()
    kept = []
    checks = 0
    for item in itertools.islice(result._seq, len(result)):
        # A search by score gives pairs of a score and a rid.
        path = changed.get(item[-1] if isinstance(item, tuple) else item)
        if path is not None:
            checks += 1
            if checks > CHECKS or not _opens(root, path):
                continue
        kept.append(item)
    dropped = len(result) - len(kept)
    if not dropped:
        return result
    return LazyMap(
        result._func, kept, actual_result_count=result.actual_result_count - dropped
    )


def _changed(catalog):
    """Return the entries of `catalog` at or below the path of an access
    key, as a dict of rid to path. The catalog keeps the dict for the
    snapshot of its connection: a later commit adds nothing that this
    snapshot shows."""
    from Acquisition import aq_base

    from zoe.plone.catalog import _start_of

    base = aq_base(catalog)
    jar = getattr(base, "_p_jar", None)
    if jar is None or not zoe.kv._supported(jar):
        return {}
    start = _start_of(jar)
    kept = getattr(base, "_v_zoe_access", None)
    if kept is not None and start is not None and kept[0] == start:
        return kept[1]
    generation, paths = _paths(jar, base._p_oid, start, kept and kept[2:])
    changed = {}
    uids = base._catalog.uids
    for top in highest(paths):
        rid = uids.get(top)
        if rid is not None:
            changed[rid] = top
        for path, rid in uids.items(top + "/", top + "0", excludemax=True):
            changed[rid] = path
    base._v_zoe_access = (start, changed, generation, paths)
    return changed


def _paths(jar, oid, start, kept):
    """Return the paths of the access keys that count for the snapshot
    `start`: those that wait, and those that a batch applied after the
    snapshot. Return the generation of the waiting keys before them.

    `kept` is the last answer for the connection, or None. It holds as long
    as the generation stays the same, and is older than the snapshot. Else
    the scan of the waiting keys comes first, so a key that moves meanwhile
    is in one of the two namespaces."""
    storage = zoe.kv._storage_of(jar)
    name = WAITING + oid.hex()
    # The generations of a DemoStorage are not tids.
    tids = start is not None and not isinstance(jar.db().storage, DemoStorage)
    generation = storage.kv_generation(name)
    if tids and kept is not None and kept[0] == generation < start:
        return kept

    def scan(flavour, name):
        pages = functools.partial(storage.kv_scan, flavour, name)
        return {path.decode("utf-8") for _key, path in zoe.kv.scan_all(pages)}

    paths = scan("durable", name)
    if tids and storage.kv_generation(name) < start:
        return generation, paths
    # The paths that a batch applied do not count for a later snapshot.
    return None, paths | scan("ephemeral", DONE + oid.hex())


def highest(paths):
    """Return the paths of `paths` that are below no other path of it."""
    tops = []
    # With the slash, the paths below a path follow it at once.
    for path in sorted(path + "/" for path in paths):
        if not tops or not path.startswith(tops[-1]):
            tops.append(path)
    return [path[:-1] for path in tops]


def _opens(root, path):
    """Tell if the user can open the object at `path`: the object is there,
    and the user has the permission View on it. A read error of the store
    stays an error."""
    from AccessControl import getSecurityManager

    from zoe.plone.indexing import _is_at, _missing, _traverse

    obj = _traverse(root, path)
    if not _is_at(obj, path):
        # Nothing, or an object of another path that traversal acquired.
        return not _missing(root, path)
    return bool(getSecurityManager().checkPermission("View", obj))
