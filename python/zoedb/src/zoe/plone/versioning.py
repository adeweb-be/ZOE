"""The versioning backend of `zoe.plone`: the versions of an object come
from its history in the store (ADR 0069).

CMFEditions keeps a copy of an object for each version in
`portal_historiesstorage`. With this backend, a version is a record of the
object itself:

- A save sets the attribute `_zoe_version` of the object to a new marker: a
  dict with a token, the system metadata and the application metadata. The
  save writes no other record. The record that the commit writes for the
  object is the version.
- A record of the object is a version when it is the first record that
  holds the token of its marker, and the marker names the oid of the
  object. A hook before the commit puts the oid in the marker. A write
  that does not save a version keeps the marker of the last version, an
  undo gives back a token of an earlier record, and a copy of the state
  names another oid, so none of them is a version.
- The number of a version is its position in the history of the object:
  the versions of CMFEditions of a converted site first, then the
  versions of the backend and the tombstones of the purged versions, in
  the order of their tids. The backend does not write `version_id`.
- The commit marks the record of the version and the records of the
  objects that the object owns, with the owner `versions/<token>` (ADR
  0066, section 7). So a pack keeps them, and `history` of the store gives
  them after the pack.
- `retrieve` reads a version through a historical connection at its tid.
  The version gets the workflow and the permission settings of the
  working copy, as the stock modifiers of CMFEditions give them.
- A save in the current transaction is a pending version until the commit.
  A transaction that saves one object twice writes one record: after the
  commit, its saves are one version, the last one.
- A purge releases the marks of a version and writes a tombstone in the
  durable namespace `zoe.plone.versioning`. A delete of the object
  releases the marks of all its versions and removes its tombstones.

The import step of the profile `zoe.plone:versioning` calls `install_site`:
the tools `portal_repository` and `portal_archivist` of the site get the
classes of this module in place, with their state. The import step of
`zoe.plone:uninstall` calls `uninstall_site`, which gives them back their
stock classes. `install()` registers the event handlers of the backend in
the process.
"""

import copy
import json
import logging
import pickle
import shutil
import threading
import time
import uuid
from io import BytesIO

import transaction
import transaction.interfaces
import zope.interface
from Acquisition import Implicit, aq_base, aq_inner, aq_parent
from persistent import Persistent
from ZODB.POSException import POSKeyError, StorageError, Unsupported
from ZODB.utils import p64, u64, z64

__all__ = [
    "FIELD",
    "OWNER_PREFIX",
    "HistoryArchivistTool",
    "HistoryRepositoryTool",
    "install",
    "install_site",
    "installed",
    "uninstall_site",
]

logger = logging.getLogger("zoe.plone")

#: The attribute of the marker of a version in the state of an object.
FIELD = "_zoe_version"

#: The start of the owner of the marks of a version.
OWNER_PREFIX = "versions/"

# The durable namespace of the tombstones of the purged versions.
NAMESPACE = "zoe.plone.versioning"

# The file that marks the profile zoe.plone:versioning for its import
# step, and the file that marks the profile zoe.plone:uninstall.
INSTALL = "zoe-plone-versioning.txt"
UNINSTALL = "zoe-plone-uninstall.txt"

# The most records of an object that a listing reads.
HISTORY_SIZE = 100_000

# The attributes of a container that hold its children. A version of the
# container does not own them, and its retrieve takes them from the
# working copy.
CHILD_ATTRIBUTES = frozenset({"_tree", "_mt_index", "_count", "_objects"})

# The most objects that the walk of the owned objects of a version takes.
MAX_OWNED = 1000

# The attributes of the workflow of an object. A retrieved version takes
# them, and the permission settings, from the working copy.
SECURITY_ATTRIBUTES = frozenset({"review_state", "workflow_history"})

# The attributes that a revert keeps as they are: the identity, the place,
# the workflow and the security of the object. The stock modifiers of
# CMFEditions keep the same.
RETAINED = frozenset(
    {
        "id",
        "__name__",
        "__parent__",
        "_plone.uuid",
        "workflow_history",
        "__ac_local_roles__",
        "__ac_local_roles_block__",
    }
)


def _retained(name):
    """Tell if a revert keeps the attribute `name` of the current object."""
    return (
        name in RETAINED
        or name in CHILD_ATTRIBUTES
        or name == FIELD
        or name.endswith("_Permission")
    )


_installed = False
_install_lock = threading.Lock()

# The keys of the data of a transaction: the pending versions, the data
# managers of the marks, the listings and the historical connections.
_PENDING = "zoe.plone.versioning.pending"
_MARKS = "zoe.plone.versioning.marks"
_LISTINGS = "zoe.plone.versioning.listings"
_READERS = "zoe.plone.versioning.readers"


def installed():
    """Tell if `install()` ran in this process."""
    return _installed


def install():
    """Register the event handlers of the backend in the global registry:
    a copy drops the marker, and a delete releases the marks of the
    versions. A second call does nothing."""
    global _installed
    with _install_lock:
        if _installed:
            return
        from zope.component import getGlobalSiteManager

        registry = getGlobalSiteManager()
        for handler, required in _handlers():
            registry.registerHandler(handler, required)
        _installed = True


def _handlers():
    """Return the event handlers of the backend as `(handler, required)`
    pairs, for the layers that clear the global registry."""
    from zope.lifecycleevent.interfaces import IObjectCopiedEvent, IObjectRemovedEvent

    return [
        (copied, (zope.interface.Interface, IObjectCopiedEvent)),
        (removed, (zope.interface.Interface, IObjectRemovedEvent)),
    ]


def copied(obj, event):
    """Drop the marker of a copy: the copy starts a history of its own, and
    its first save makes its first version."""
    base = aq_base(obj)
    if FIELD in getattr(base, "__dict__", {}):
        delattr(base, FIELD)


def removed(obj, event):
    """Release the marks of each version of a deleted object and remove
    its tombstones, in the transaction of the delete. A move is not a
    delete."""
    if getattr(event, "newParent", None) is not None:
        return
    base = aq_base(obj)
    if not isinstance(base, Persistent) or base._p_jar is None:
        return
    if getattr(base, FIELD, None) is None:
        # An object without a marker has no version of the backend.
        return
    for entry in _committed(obj):
        if not entry.purged:
            _release(obj, entry)
    namespace = _namespace(base._p_jar)
    if namespace is not None:
        for key, _value in _tombstone_rows(namespace, base._p_oid):
            namespace.delete(key)
    _forget(obj)


# The swap of the tools.


def _swap(site, name, klass):
    """Give the tool `name` of `site` the class `klass` in place: its oid
    and its state stay. Return True when the class changed."""
    tool = aq_base(site._getOb(name))
    if type(tool) is klass:
        return False
    tool._p_activate()
    tool.__class__ = klass
    tool._p_changed = True
    _write_reference(aq_base(site), name, tool)
    _require(site, name, klass)
    return True


def _write_reference(container, name, tool):
    """Make `container` write its reference to `tool` again.

    A reference to a persistent object holds the class of the object, and
    a connection makes the ghost of a reference with that class. So each
    record that refers to the tool must hold the new class. A BTree folder
    keeps its items in the buckets of `_tree`: a set of the item marks its
    bucket as changed. Another folder keeps them in its own state."""
    tree = getattr(container, "_tree", None)
    if tree is not None and name in tree:
        tree[name] = tool
    else:
        container._p_changed = True


def _require(site, name, klass):
    """Name `klass` as the class of the required tool `name` in the toolset
    registry of `portal_setup`. A later import of a `toolset.xml` replaces
    each required tool whose class is not the class of the registry with a
    new tool, so the registry must name the class of the tool."""
    setup = getattr(aq_base(site), "portal_setup", None)
    if setup is None:
        return
    registry = setup.getToolsetRegistry()
    if name not in registry.listRequiredTools():
        return
    registry.addRequiredTool(name, f"{klass.__module__}.{klass.__name__}")
    # The registry keeps its tools in a plain dict.
    setup._p_changed = True


def _storage_refusal(storage):
    """Return why `storage` keeps no marks, or None when it keeps them.
    Log a warning for a `DemoStorage` and a test fork, whose writes never
    reach the base store: they keep no marks, and they pass."""
    from ZODB.DemoStorage import DemoStorage

    if isinstance(storage, DemoStorage) or getattr(storage, "_fork_base", None):
        logger.warning(
            "zoe.plone.versioning: the %s keeps no marks, so a pack of it"
            " can remove a version; its writes never reach the base store",
            type(storage).__name__,
        )
        return None
    try:
        from zoe.zeo import ClientStorage, _NativeClientStorage
    except ImportError:  # pragma: no cover - without ZEO
        ClientStorage = _NativeClientStorage = ()
    if isinstance(storage, _NativeClientStorage):
        if "marks" in storage._native.extensions():
            return None
        return "the server of the native client did not accept the extension marks"
    if isinstance(storage, ClientStorage):
        return "the asyncio client of zoe.zeo has no marks"
    if not callable(getattr(storage, "keep_revision", None)):
        return f"the storage {type(storage).__name__} has no marks"
    return None


def install_site(site):
    """Give the tools `portal_repository` and `portal_archivist` of `site`
    the classes of this module, with their state, and derive the merge
    policy of the site again when a profile with overrides was imported
    there. Return the names of the tools that changed.

    A storage without marks raises `Unsupported` with the reason: a pack
    of it would lose every version but the last. A `DemoStorage` and a
    test fork pass with a warning."""
    reason = _storage_refusal(site._p_jar.db().storage)
    if reason is not None:
        raise Unsupported(
            f"zoe.plone:versioning needs a storage that keeps marks: {reason}."
            " A pack of this storage would lose every version but the last."
        )
    changed = []
    for name, klass in (
        ("portal_repository", HistoryRepositoryTool),
        ("portal_archivist", HistoryArchivistTool),
    ):
        if _swap(site, name, klass):
            changed.append(name)
    _update_policy(site, changed)
    return changed


def uninstall_site(site):
    """Give the tools of `site` their stock classes back, and derive the
    merge policy of the site again when a profile with overrides was
    imported there. The versions of the backend stay in the history of the
    store, and the stock tools do not show them. Return the names of the
    tools that changed."""
    from Products.CMFEditions.ArchivistTool import ArchivistTool
    from Products.CMFEditions.CopyModifyMergeRepositoryTool import (
        CopyModifyMergeRepositoryTool,
    )

    changed = []
    for name, klass in (
        ("portal_repository", CopyModifyMergeRepositoryTool),
        ("portal_archivist", ArchivistTool),
    ):
        if _swap(site, name, klass):
            changed.append(name)
    _update_policy(site, changed)
    return changed


def _update_policy(site, changed):
    """Derive the merge policy of `site` again when the tools changed and
    a profile with overrides was imported there: the derived fields hold
    the marker only on a site with the backend."""
    from zoe.plone import merges

    if changed and merges.site_overrides(site) is not None:
        merges.update_policy(site)


def _on_site(site):
    """Tell if the `portal_repository` of `site` is the tool of the
    backend."""
    tool = getattr(aq_base(site), "portal_repository", None)
    return isinstance(aq_base(tool), HistoryRepositoryTool)


def import_step(context):
    """The import step `zoe.plone.versioning`: `install_site` when the
    profile holds `INSTALL`, `uninstall_site` when it holds `UNINSTALL`."""
    if context.readDataFile(INSTALL) is not None:
        changed = install_site(context.getSite())
        logger.info("zoe.plone.versioning: the backend tools: %s", changed)
    if context.readDataFile(UNINSTALL) is not None:
        changed = uninstall_site(context.getSite())
        logger.info("zoe.plone.versioning: the stock tools: %s", changed)


# The records of the store.


def _jar(obj):
    """Return the connection of `obj`, or of the first object of its
    acquisition chain that has one, or None."""
    while obj is not None:
        jar = getattr(aq_base(obj), "_p_jar", None)
        if jar is not None:
            return jar
        obj = aq_parent(aq_inner(obj)) if hasattr(obj, "aq_parent") else None
    return None


def _transaction(obj):
    """Return the current transaction of the connection of `obj`, else the
    current transaction of the thread."""
    jar = _jar(obj)
    if jar is None:
        return transaction.get()
    return jar.transaction_manager.get()


def _data(obj, key, factory):
    """Return the data `key` of the current transaction of `obj`. Make it
    with `factory` when the transaction has none."""
    txn = _transaction(obj)
    try:
        return txn.data(key)
    except KeyError:
        value = factory(txn)
        txn.set_data(key, value)
        return value


class _StateReader(pickle.Unpickler):
    """An unpickler of a record that reads no other record: a reference to
    a persistent object gives None, and a class that does not import gives
    `_Unknown`."""

    def persistent_load(self, ref):
        return None

    def find_class(self, module, name):
        try:
            return super().find_class(module, name)
        except Exception:
            return _Unknown


class _Unknown:
    """A class that the listing cannot import: its state is not read."""

    def __init__(self, *args, **kwargs):
        pass

    def __setstate__(self, state):
        pass


def _marker_of(data):
    """Return the marker in the state of the record `data`, or None."""
    reader = _StateReader(BytesIO(data))
    try:
        reader.load()
        state = reader.load()
    except Exception:
        return None
    if isinstance(state, tuple) and state:
        # A state with slots: (dict, slots).
        state = state[0]
    if not isinstance(state, dict):
        return None
    marker = state.get(FIELD)
    if isinstance(marker, dict) and "token" in marker:
        return marker
    return None


class _Committed:
    """A version that the store holds: the record of `oid` at `tid`."""

    pending = False
    purged = False

    def __init__(self, oid, tid, marker):
        self.oid = oid
        self.tid = tid
        self.marker = marker
        self.token = marker["token"]

    def metadata(self):
        return dict(self.marker["sys_metadata"]), dict(
            self.marker.get("app_metadata") or {}
        )


class _Purged:
    """A version that a purge removed: its tombstone, with the tid and the
    system metadata of the version."""

    pending = False
    purged = True

    def __init__(self, oid, tid, token, sys_metadata):
        self.oid = oid
        self.tid = tid
        self.token = token
        self.sys_metadata = sys_metadata

    def metadata(self):
        return dict(self.sys_metadata), {}


class _Pending:
    """A version that the current transaction saved: a copy of the object
    at the save."""

    pending = True
    purged = False

    def __init__(self, marker, clone):
        self.marker = marker
        self.token = marker["token"]
        self.clone = clone

    def metadata(self):
        return dict(self.marker["sys_metadata"]), dict(
            self.marker.get("app_metadata") or {}
        )


def _committed(obj):
    """Return the committed versions and the tombstones of `obj`, oldest
    first, as the connection of `obj` sees them."""
    base = aq_base(obj)
    oid = getattr(base, "_p_oid", None)
    jar = getattr(base, "_p_jar", None)
    if oid is None or jar is None:
        return []
    base._p_activate()
    serial = base._p_serial
    if serial == z64:
        return []
    storage = jar.db().storage
    # The records of an oid up to a serial do not change, and the purges
    # and deletes of the transaction forget the listing of their oid. So
    # a listing stays true for the whole transaction.
    listings = _data(obj, _LISTINGS, lambda txn: {})
    key = (id(storage), oid, serial)
    if key not in listings:
        listings[key] = _list(storage, oid, serial, _tombstones(jar, oid))
    return list(listings[key])


def _forget(obj):
    """Forget the listings of `obj` in the current transaction."""
    oid = aq_base(obj)._p_oid
    listings = _data(obj, _LISTINGS, lambda txn: {})
    for key in [key for key in listings if key[1] == oid]:
        del listings[key]


def _list(storage, oid, serial, tombstones):
    """Return the versions of the records of `oid` up to `serial`, and the
    tombstones `tombstones` (token -> (tid, sys_metadata)) of its purged
    versions, in the order of their tids. `history` of the store gives the
    records and the kept revisions (ADR 0069, section 6)."""
    try:
        entries = storage.history(oid, HISTORY_SIZE)
    except POSKeyError:
        entries = []
    found = []
    seen = set()
    for tid in sorted({entry["tid"] for entry in entries}):
        if tid > serial:
            break
        try:
            data = storage.loadSerial(oid, tid)
        except POSKeyError:
            continue
        marker = _marker_of(data)
        if marker is None or marker["token"] in seen:
            continue
        seen.add(marker["token"])
        if marker["token"] in tombstones:
            continue
        # A marker that names another oid came with a copy of the state.
        if marker.get("oid") == oid:
            found.append(_Committed(oid, tid, marker))
    for token, (tid, sys_metadata) in tombstones.items():
        if tid <= serial:
            found.append(_Purged(oid, tid, token, sys_metadata))
    found.sort(key=lambda entry: entry.tid)
    return found


# The tombstones of the purged versions.


def _namespace(jar):
    """Return the durable namespace of the tombstones on the store of
    `jar`, or None when the store has no namespaces."""
    import zoe.kv

    try:
        return zoe.kv.Namespace(jar, "durable", NAMESPACE)
    except Unsupported:
        return None


def _tombstone_rows(namespace, oid):
    """Return the list of the rows `(key, value)` of the tombstones of
    `oid`."""
    import zoe.kv

    stop = p64(u64(oid) + 1) if u64(oid) < 2**64 - 1 else None
    return list(zoe.kv.scan_all(namespace.scan, oid, stop))


def _tombstones(jar, oid):
    """Return the tombstones of `oid`: token -> (tid, sys_metadata)."""
    namespace = _namespace(jar)
    if namespace is None:
        return {}
    found = {}
    for key, value in _tombstone_rows(namespace, oid):
        row = json.loads(value)
        found[key[8:].hex()] = (bytes.fromhex(row["tid"]), row["sys_metadata"])
    return found


def _json_safe(value):
    """Return `value` with the str of each value that JSON does not take,
    such as a translatable message."""
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return str(value)


def _bury(jar, entry):
    """Write the tombstone of the committed version `entry`."""
    namespace = _namespace(jar)
    if namespace is None:
        return
    sys_metadata, _app = entry.metadata()
    value = {"tid": entry.tid.hex(), "sys_metadata": _json_safe(sys_metadata)}
    namespace.set(entry.oid + bytes.fromhex(entry.token), json.dumps(value).encode())


# The pending versions.


def _pending_entry(obj):
    """Return the pending saves of `obj` in the current transaction:
    `[base, saves, jar, marker before the first save]`, or None."""
    try:
        pending = _transaction(obj).data(_PENDING)
    except KeyError:
        return None
    entry = pending.get(id(aq_base(obj)))
    if entry is None or entry[0] is not aq_base(obj):
        return None
    return entry


def _pending_of(obj):
    """Return the pending versions of `obj` in the current transaction."""
    entry = _pending_entry(obj)
    return [] if entry is None else list(entry[1])


def _versions(obj):
    """Return the versions of the backend for `obj`, oldest first: the
    committed ones and the tombstones, then the pending ones of the current
    transaction."""
    return _committed(obj) + _pending_of(obj)


def _clone(base):
    """Return a copy of `base` by pickle, which keeps each other persistent
    object of its state by reference, and the size of its pickle."""
    refs = {}

    def persistent_id(value):
        if value is not base and isinstance(value, Persistent):
            refs[id(value)] = value
            return id(value)
        return None

    stream = BytesIO()
    pickler = pickle.Pickler(stream, 3)
    pickler.persistent_id = persistent_id
    pickler.dump(base)
    size = stream.tell()
    stream.seek(0)
    unpickler = pickle.Unpickler(stream)
    unpickler.persistent_load = refs.__getitem__
    return unpickler.load(), size


# The owned objects of a version.


def _is_content(value):
    """Tell if the persistent object `value` is content or a tool, which a
    version does not own: an item with an id and a physical path."""
    base = aq_base(value)
    return callable(getattr(base, "getPhysicalPath", None)) and callable(
        getattr(base, "getId", None)
    )


def _owned(base):
    """Return the persistent objects that `base` owns: the persistent
    objects that its state reaches, without content, tools, the children
    of a container and the attributes that a revert keeps, at most
    `MAX_OWNED`."""
    found = []
    seen = {id(base)}

    def visit(value, depth):
        if depth > 64 or len(found) >= MAX_OWNED:
            return
        if isinstance(value, Persistent):
            if id(value) in seen:
                return
            seen.add(id(value))
            if _is_content(value):
                return
            found.append(value)
            value._p_activate()
            visit(value.__getstate__(), depth + 1)
            return
        if isinstance(value, dict):
            for item in value.values():
                visit(item, depth + 1)
        elif isinstance(value, (list, tuple, set, frozenset)):
            for item in value:
                visit(item, depth + 1)
        else:
            state = getattr(value, "__dict__", None)
            if isinstance(state, dict):
                visit(state, depth + 1)

    base._p_activate()
    state = base.__getstate__()
    if isinstance(state, tuple):
        state = state[0]
    if isinstance(state, dict):
        for name, value in state.items():
            if not _retained(name):
                visit(value, 1)
    return found


# The marks.


@zope.interface.implementer(transaction.interfaces.IDataManager)
class _Marks:
    """The data manager of the marks of one transaction of one connection
    (ADR 0066, section 7).

    A hook before the commit walks the owned objects of each saved object
    and adds the new ones to the connection, so they have an oid. At the
    commit, after the connection stored its objects, the data manager
    calls `keep_revision` of the storage for each record of a save: the
    tid `None` for a record that the commit writes, else the serial that
    the connection read. Then it calls `release_revision` for each mark
    that a purge or a delete released.

    A purge in a transaction that changes no object of the connection
    writes its tombstone through `zoe.kv`, whose data manager then begins
    a storage transaction of its own. Its sort key comes before the key of
    this data manager, so the releases go into that storage transaction.
    """

    def __init__(self, jar, storage, txn):
        self.transaction_manager = jar.transaction_manager
        self._jar = jar
        self._storage = storage
        # id(base) -> (base, token)
        self._saved = {}
        # [(base, token, [owned objects])]
        self._plan = []
        # [(oid, tid, owner)]
        self._released = []
        self.calls = 0
        txn.join(self)
        txn.addBeforeCommitHook(self._prepare)

    def add(self, base, token):
        self._saved[id(base)] = (base, token)

    def release(self, oid, tid, owner):
        self._released.append((oid, tid, owner))

    def _prepare(self):
        for base, token in self._saved.values():
            marker = getattr(base, FIELD, None)
            if not isinstance(marker, dict) or marker.get("token") != token:
                # A rollback to a savepoint or a purge undid the save.
                continue
            objects = _owned(base)
            for value in objects:
                if value._p_jar is None:
                    self._jar.add(value)
            self._plan.append((base, token, objects))

    def abort(self, txn):
        self._saved.clear()
        self._plan.clear()
        self._released.clear()

    def tpc_begin(self, txn):
        pass

    def commit(self, txn):
        try:
            meta = txn.data(self._jar)
        except KeyError:
            # The connection changed no object, so it began no storage
            # transaction. Use the storage transaction of the namespace
            # writes, when they began one.
            import zoe.kv

            meta = getattr(zoe.kv._managers.get(self._jar), "_meta", None)
            if meta is None:
                return
        written = set(self._jar._modified) | set(self._jar._creating)
        calls = []
        for base, token, objects in self._plan:
            owner = OWNER_PREFIX + token
            for value in [base, *objects]:
                oid = value._p_oid
                if oid is None:
                    continue
                tid = None if oid in written else value._p_serial
                if tid == z64:
                    continue
                calls.append((self._storage.keep_revision, oid, tid, owner))
        release = getattr(self._storage, "release_revision", None)
        if callable(release):
            calls.extend((release, *args) for args in self._released)
        for call, oid, tid, owner in calls:
            try:
                call(oid, tid, owner, meta)
            except (StorageError, Unsupported):
                # A fork and a client without marks refuse the call before
                # they stage or send anything. The commit goes on without
                # marks.
                return
            self.calls += 1

    def tpc_vote(self, txn):
        pass

    def tpc_finish(self, txn):
        self.abort(txn)

    def tpc_abort(self, txn):
        self.abort(txn)

    def sortKey(self):
        # After the connection, whose key starts with the key of its
        # storage.
        return f"{self._storage.sortKey()}:zoe.plone.versioning:{id(self)}"

    def savepoint(self):
        return _NoSavepoint()


def _marks(obj):
    """Return the data manager of the marks of the connection of `obj` in
    the current transaction, or None when the storage keeps no marks."""
    jar = _jar(obj)
    if jar is None:
        return None
    storage = jar.db().storage
    if not callable(getattr(storage, "keep_revision", None)):
        return None
    managers = _data(obj, _MARKS, lambda txn: {})
    manager = managers.get(id(jar))
    if manager is None:
        manager = managers[id(jar)] = _Marks(
            jar, storage, jar.transaction_manager.get()
        )
    return manager


def _release(obj, entry):
    """Release the marks of the committed version `entry` of `obj`: the
    record of the object and the records of the objects that the version
    owns, from a walk of the version in a historical connection at its
    tid, which closes when the walk ends. A walk can miss a mark of an
    owned object that another transaction wrote between the read and the
    commit of the save; that mark stays and keeps one record."""
    marks = _marks(obj)
    if marks is None:
        return
    owner = OWNER_PREFIX + entry.token
    marks.release(entry.oid, entry.tid, owner)
    connection, manager = _open(obj, entry)
    try:
        for value in _owned(aq_base(connection.get(entry.oid))):
            if value._p_oid is not None:
                marks.release(value._p_oid, value._p_serial, owner)
    finally:
        _close(connection, manager)


def _close(connection, manager):
    """Free the objects of the historical connection `connection`, whose
    transaction manager is `manager`, and close it.

    The DB keeps the closed connection of each tid with its cache, and a
    later use of the version gets it back. A retrieve changes the dict of
    the version without `_p_changed`, so `cacheMinimize` frees the version
    as an object without changes. It frees no object with `_p_changed`: the
    abort does. The abort comes first, because a connection that joined a
    transaction does not close.

    An error of a step goes to the log. The next steps run, and the error
    that ended the transaction stays."""
    for step in (manager.abort, connection.cacheMinimize, connection.close):
        try:
            step()
        except Exception:
            logger.exception(
                "zoe.plone.versioning: the close of a historical connection failed"
            )


@zope.interface.implementer(transaction.interfaces.IDataManager)
class _Readers:
    """The data manager that closes the historical connections of one
    transaction at its end. An object of such a connection has no state
    after that, and a read of it raises `ConnectionStateError` while the
    connection is closed."""

    def __init__(self, txn):
        self.transaction_manager = None
        self.connections = []
        txn.join(self)

    def _close(self):
        connections, self.connections = self.connections, []
        for connection, manager in connections:
            _close(connection, manager)

    def abort(self, txn):
        self._close()

    def tpc_begin(self, txn):
        pass

    def commit(self, txn):
        pass

    def tpc_vote(self, txn):
        pass

    def tpc_finish(self, txn):
        self._close()

    def tpc_abort(self, txn):
        self._close()

    def sortKey(self):
        return f"~zoe.plone.versioning.readers:{id(self)}"

    def savepoint(self):
        return _NoSavepoint()


@zope.interface.implementer(transaction.interfaces.IDataManagerSavepoint)
class _NoSavepoint:
    """A savepoint of a data manager that keeps nothing to roll back."""

    def rollback(self):
        pass


def _open(obj, version):
    """Open a historical connection at the tid of the committed `version` of
    `obj`, with a transaction manager of its own. Return the two."""
    db = aq_base(obj)._p_jar.db()
    manager = transaction.TransactionManager()
    connection = db.open(transaction_manager=manager, before=p64(u64(version.tid) + 1))
    storage = connection._normal_storage
    # The DB gives a closed connection back for the same tid, with its
    # wrapper. The wrapper holds that tid and the storage of the DB, and
    # nothing of the use before.
    if not isinstance(storage, _KeptAware):
        connection._storage = connection._normal_storage = _KeptAware(
            storage, db.storage
        )
    return connection, manager


def _historical(obj, version):
    """Return the object of the committed `version` of `obj`, through a
    historical connection at its tid that stays open until the end of the
    current transaction."""
    connection, manager = _open(obj, version)
    readers = _data(obj, _READERS, _Readers)
    readers.connections.append((connection, manager))
    return connection.get(version.oid)


def _current_children(found, obj):
    """Give the version `found` of a container the children of the working
    copy `obj` and their order, as the modifiers of CMFEditions do. The
    change goes into the dict of the object of the historical connection,
    which writes nothing."""
    found = aq_base(found)
    live = aq_base(obj)
    found._p_activate()
    live._p_activate()
    for name in CHILD_ATTRIBUTES:
        if name in live.__dict__:
            found.__dict__[name] = live.__dict__[name]
        elif name in found.__dict__:
            del found.__dict__[name]
    _current_order(found, live)


def _is_security(name):
    """Tell if the attribute `name` holds the workflow or the security of an
    object, as the modifiers `RetainWorkflowStateAndHistory` and
    `RetainPermissionsSettings` of CMFEditions find them."""
    return name in SECURITY_ATTRIBUTES or (
        name.startswith("_") and name.endswith("_Permission")
    )


def _current_security(found, obj):
    """Give the version `found` the workflow state, the workflow history and
    the permission settings of the working copy `obj` (ADR 0069, section 3).
    A view of the version then applies the security of today. An attribute
    that `obj` does not have leaves the version too. The change goes into
    the dict of the version, so nothing writes it."""
    found = aq_base(found)
    live = aq_base(obj)
    found._p_activate()
    live._p_activate()
    for name in [name for name in found.__dict__ if _is_security(name)]:
        if name not in live.__dict__:
            del found.__dict__[name]
    for name, value in live.__dict__.items():
        if _is_security(name):
            found.__dict__[name] = value


def _current_order(found, live):
    """Give the annotations of `found` the order of the children of `live`.
    The annotations of `found` become a copy that no connection holds, with
    the oid of the annotations of the version."""
    try:
        from plone.folder.default import DefaultOrdering
    except ImportError:
        return
    keys = (DefaultOrdering.ORDER_KEY, DefaultOrdering.POS_KEY)
    annotations = found.__dict__.get("__annotations__")
    current = live.__dict__.get("__annotations__")
    if annotations is None or current is None:
        return
    if not any(key in current or key in annotations for key in keys):
        return
    copied = type(annotations)()
    copied.update(annotations.items())
    for key in keys:
        if key in current:
            copied[key] = current[key]
        elif key in copied:
            del copied[key]
    copied._p_oid = annotations._p_oid
    found.__dict__["__annotations__"] = copied


class _KeptAware:
    """A historical storage that reads a kept revision when the records
    hold none before its tid: the newest entry of `history` of the oid
    before the tid, read with `loadSerial` (ADR 0069, section 6). An object
    that has neither, which the version does not own and whose record of
    that time a pack removed, reads as its current record."""

    def __init__(self, historical, storage):
        self._historical = historical
        self._storage = storage

    def __getattr__(self, name):
        return getattr(self._historical, name)

    def load(self, oid, version=""):
        try:
            return self._historical.load(oid, version)
        except POSKeyError:
            before = self._historical._before
            try:
                entries = self._storage.history(oid, HISTORY_SIZE)
            except POSKeyError:
                entries = []
            tids = sorted(entry["tid"] for entry in entries if entry["tid"] < before)
            if not tids:
                return self._storage.load(oid)
            return self._storage.loadSerial(oid, tids[-1]), tids[-1]


# The history that the tools give.


def _tool(obj, name):
    """Return the tool `name` of the site of `obj`, or None. Without
    CMFCore, there is no tool."""
    try:
        from Products.CMFCore.utils import getToolByName
    except ImportError:  # pragma: no cover - without Plone
        return None
    return getToolByName(obj, name, None)


def _stock_history(obj):
    """Return the history id of `obj` and `portal_historiesstorage` when
    CMFEditions keeps a history for `obj`, else None."""
    handler = _tool(obj, "portal_historyidhandler")
    storage = _tool(obj, "portal_historiesstorage")
    if handler is None or storage is None:
        return None
    history_id = handler.queryUid(obj, None)
    if history_id is None or not storage.isRegistered(history_id):
        return None
    return history_id, storage


class History:
    """The history of one object: the versions of CMFEditions, then those
    of the backend. It has the methods of the history metadata of
    CMFEditions (`getLength`, `retrieve`, `getVersionId`, `getSize`), which
    the history views call.

    A version id counts the purged versions. With `countPurged` false, a
    selector counts only the versions that are not purged."""

    __allow_access_to_unprotected_subobjects__ = 1

    def __init__(self, obj):
        self._obj = obj
        self._stock = _stock_history(obj)
        self._stock_length = 0
        stock_available = []
        if self._stock is not None:
            history_id, storage = self._stock
            shadow = storage.getHistoryMetadata(history_id)
            self._stock_length = shadow.getLength(True)
            stock_available = [
                shadow.getVersionId(i, False) for i in range(shadow.getLength(False))
            ]
        self._own = _versions(obj)
        self._available = stock_available + [
            self._stock_length + i
            for i, entry in enumerate(self._own)
            if not entry.purged
        ]

    def __len__(self):
        return self.getLength(True)

    def __bool__(self):
        return self.getLength(True) > 0

    def getLength(self, countPurged=True):
        if countPurged:
            return self._stock_length + len(self._own)
        return len(self._available)

    def getSize(self):
        size = 0
        for entry in self._own:
            if not entry.purged:
                size += entry.metadata()[0].get("approxSize") or 0
        if self._stock is not None:
            history_id, storage = self._stock
            size += storage.getHistoryMetadata(history_id).getSize()[0]
        return size, "approximate"

    def getVersionId(self, selector, countPurged=True):
        """Return the version id that `selector` names, or None."""
        length = self.getLength(countPurged)
        if selector is None:
            selector = length - 1
        selector = int(selector)
        if selector < 0:
            selector += length
        if not 0 <= selector < length:
            return None
        return selector if countPurged else self._available[selector]

    def _entry(self, selector, countPurged=True):
        """Return the version id that `selector` names and the entry of the
        backend, or None for a version of CMFEditions. A selector that
        names no version raises `ArchivistRetrieveError`."""
        version_id = self.getVersionId(selector, countPurged)
        if version_id is None:
            raise _retrieve_error(self._obj, selector)
        if version_id < self._stock_length:
            return version_id, None
        return version_id, self._own[version_id - self._stock_length]

    def retrieve(self, selector=None, countPurged=True):
        """Return the stored data of a version as CMFEditions gives it: a
        dict with `metadata`."""
        version_id, entry = self._entry(selector, countPurged)
        if entry is None:
            history_id, storage = self._stock
            shadow = storage.getHistoryMetadata(history_id)
            return shadow.retrieve(version_id, True)
        sys_metadata, app_metadata = entry.metadata()
        return {
            "metadata": {"sys_metadata": sys_metadata, "app_metadata": app_metadata}
        }

    def version(self, selector=None, countPurged=True):
        """Return `(version_id, object, sys_metadata, app_metadata)` of the
        version that `selector` names. A version of CMFEditions gives None
        as the object: the stock tools retrieve it. A purged version gives
        the version that `retrieveSubstitute` of the purge policy names."""
        version_id, entry = self._entry(selector, countPurged)
        if entry is None:
            return version_id, None, None, None
        if entry.purged:
            return self.version(self._substitute(version_id), True)
        if entry.pending:
            obj = entry.clone
        else:
            obj = _historical(self._obj, entry)
            _current_children(obj, self._obj)
        _current_security(obj, self._obj)
        sys_metadata, app_metadata = entry.metadata()
        return version_id, obj, sys_metadata, app_metadata

    def _substitute(self, version_id):
        """Return the version id of the substitute of the purged version
        `version_id`, from `retrieveSubstitute` of the purge policy."""
        policy = _tool(self._obj, "portal_purgepolicy")
        if policy is not None:
            view = _PolicyStorage(self._obj)
            found = _for_policy(policy, view).retrieveSubstitute(
                None, version_id, default=None
            )
            if found is not None and found.isValid():
                return found.version_id
        raise _retrieve_error(self._obj, version_id)


class _PolicyStorage(Persistent):
    """The histories storage that the purge policy sees at a save or a
    retrieve of the backend: the history of one object, with the version
    ids of `History`. `KeepLastNVersionsTool` reads its length and purges
    through it.

    The `getToolByName` of CMFPlone accepts only a persistent object or an
    item as a tool, so the class is persistent. No connection stores it.
    """

    def __init__(self, obj):
        from Products.CMFEditions.interfaces.IStorage import StorageRetrieveError

        self._obj = obj
        self.StorageRetrieveError = StorageRetrieveError

    def getHistory(self, history_id, countPurged=True, substitute=True):
        return _PolicyHistory(History(self._obj), countPurged)

    def retrieve(self, history_id, selector=None, countPurged=True, substitute=True):
        history = History(self._obj)
        version_id = history.getVersionId(selector, countPurged)
        if version_id is None:
            raise self.StorageRetrieveError(
                f"Retrieving of version {selector!r} of {self._obj!r} failed."
            )
        return _PolicyData(history, version_id)

    def purge(self, history_id, selector, metadata=None, countPurged=True):
        archivist = _tool(self._obj, "portal_archivist")
        archivist.purge(
            obj=self._obj,
            selector=selector,
            metadata=metadata or {},
            countPurged=countPurged,
        )


class _PolicyHistory:
    """The history of one object as the purge policy counts it."""

    def __init__(self, history, countPurged):
        self._length = history.getLength(countPurged)

    def __len__(self):
        return self._length


class _PolicyData:
    """One version as the purge policy reads it: `isValid()` is false for a
    purged version."""

    def __init__(self, history, version_id):
        self.version_id = version_id
        _, entry = history._entry(version_id, True)
        self._valid = entry is None or not entry.purged

    def isValid(self):
        return self._valid


class _PolicyContext(Implicit):
    """The container of the purge policy at a call of the backend: its
    `portal_historiesstorage` is the history of the backend."""

    def __init__(self, storage):
        self.portal_historiesstorage = storage


def _for_policy(policy, storage):
    """Return the purge policy `policy` in a context where its
    `portal_historiesstorage` is `storage`, so the stock policy works on
    the history of the backend. A policy that does not acquire stays as it
    is."""
    base = aq_base(policy)
    if not hasattr(base, "__of__"):
        return policy
    return base.__of__(_PolicyContext(storage).__of__(aq_parent(aq_inner(policy))))


def _retrieve_error(obj, selector):
    from Products.CMFEditions.interfaces.IArchivist import ArchivistRetrieveError

    return ArchivistRetrieveError(
        f"Retrieving of {obj!r} failed. Version {selector!r} does not exist."
    )


def _unregistered(obj):
    from Products.CMFEditions.interfaces.IArchivist import ArchivistUnregisteredError

    return ArchivistUnregisteredError(f"The object {obj!r} is not registered")


def _sys_metadata(obj, comment, size):
    """Return the system metadata of a save of `obj`, with the keys that
    CMFEditions builds. The history id of the parent is the one that it has
    already: the save registers none, so it writes no record of the
    parent."""
    from AccessControl import getSecurityManager

    workflow = _tool(obj, "portal_workflow")
    review_state = None
    if workflow is not None:
        review_state = workflow.getInfoFor(obj, "review_state", None)
    parent = aq_parent(aq_inner(obj))
    handler = _tool(obj, "portal_historyidhandler")
    history_id = None
    if handler is not None and parent is not None:
        history_id = handler.queryUid(parent, None)
    # Outside Zope, AccessControl can give no user.
    user = getSecurityManager().getUser()
    return {
        "comment": comment,
        "timestamp": time.time(),
        "originator": None,
        "principal": None if user is None else user.getUserName(),
        "review_state": review_state,
        "parent": {
            "history_id": history_id,
            "version_id": getattr(aq_base(parent), "version_id", None),
            "location_id": getattr(aq_base(parent), "location_id", None),
        },
        "approxSize": size,
    }


def _save(obj, comment="", metadata=None):
    """Save a version of `obj`: set its marker, keep a copy for the reads
    of the current transaction, and mark its records at the commit."""
    base = aq_base(obj)
    clone, size = _clone(base)
    token = uuid.uuid4().hex
    marker = {
        "token": token,
        "sys_metadata": _sys_metadata(obj, comment, size),
        "app_metadata": dict(metadata or {}),
    }
    txn = _transaction(obj)
    try:
        pending = txn.data(_PENDING)
    except KeyError:
        pending = {}
        txn.set_data(_PENDING, pending)
        txn.addBeforeCommitHook(_name_oids, (pending,))
    entry = pending.get(id(base))
    if entry is None or entry[0] is not base:
        entry = pending[id(base)] = [base, [], _jar(obj), getattr(base, FIELD, None)]
    setattr(base, FIELD, marker)
    entry[1].append(_Pending(marker, clone))
    manager = _marks(obj)
    if manager is not None:
        manager.add(base, token)
    return marker


def _name_oids(pending):
    """Put the oid of each saved object in its marker, before the commit.
    A new object gets its oid from its connection here."""
    for base, saves, jar, _before in pending.values():
        marker = getattr(base, FIELD, None)
        if not saves or not isinstance(marker, dict):
            continue
        if marker.get("token") != saves[-1].token:
            # A rollback to a savepoint or a purge undid the save.
            continue
        if base._p_oid is None:
            if jar is None:
                continue
            jar.add(base)
        if marker.get("oid") != base._p_oid:
            setattr(base, FIELD, dict(marker, oid=base._p_oid))


def _purge(obj, entry):
    """Purge the version `entry` of `obj` in the current transaction. A
    committed version gets a tombstone and its marks go. A pending version
    leaves the pending versions; the marker of the object goes back to the
    one before the save when it was the last save."""
    if entry.pending:
        found = _pending_entry(obj)
        saves = found[1]
        last = saves[-1] is entry
        saves.remove(entry)
        if last:
            before = saves[-1].marker if saves else found[3]
            base = aq_base(obj)
            if before is None:
                if FIELD in base.__dict__:
                    delattr(base, FIELD)
            else:
                setattr(base, FIELD, before)
        return
    _release(obj, entry)
    _bury(aq_base(obj)._p_jar, entry)
    _forget(obj)


def _modified(obj):
    """Return the modification date of `obj` as CMFEditions compares it."""
    modified = getattr(obj, "modified", None)
    return modified() if callable(modified) else None


# The tools.


def _wrap(obj, context):
    from Products.CMFEditions.utilities import wrap

    return wrap(obj, aq_parent(aq_inner(context)))


try:
    from AccessControl.class_init import InitializeClass
    from Products.CMFEditions.ArchivistTool import ArchivistTool as _StockArchivist
    from Products.CMFEditions.ArchivistTool import ObjectData
    from Products.CMFEditions.ArchivistTool import VersionData as _ArchivistData
    from Products.CMFEditions.CopyModifyMergeRepositoryTool import (
        CopyModifyMergeRepositoryTool as _StockRepository,
    )
    from Products.CMFEditions.interfaces.IRepository import IVersionData
except ImportError:  # pragma: no cover - without Plone
    _StockArchivist = _StockRepository = object
    IVersionData = zope.interface.Interface

    def InitializeClass(klass):
        return klass


@zope.interface.implementer(IVersionData)
class _VersionData:
    """The data of a version that `portal_repository.retrieve` gives: the
    attributes of the `VersionData` of CMFEditions, with the number of the
    version from the history, not from the object."""

    __allow_access_to_unprotected_subobjects__ = 1

    def __init__(self, obj, version_id, sys_metadata, app_metadata):
        self.object = obj
        self.preserved_data = {}
        self.comment = sys_metadata.get("comment", "")
        self.metadata = app_metadata
        self.sys_metadata = sys_metadata
        self.version_id = version_id


class _ArchivistHistory:
    """The history of one object as `portal_archivist.getHistory` gives
    it: each item is the `VersionData` of the archivist of CMFEditions."""

    def __init__(self, archivist, obj, history, preserve, countPurged):
        self._archivist = archivist
        self._obj = obj
        self._history = history
        self._preserve = preserve
        self._countPurged = countPurged

    def __len__(self):
        return self._history.getLength(self._countPurged)

    def __getitem__(self, selector):
        from Products.CMFEditions.interfaces.IArchivist import ArchivistRetrieveError
        from Products.CMFEditions.interfaces.IStorage import StorageRetrieveError

        try:
            version_id, found, sys_metadata, app_metadata = self._history.version(
                selector, self._countPurged
            )
        except ArchivistRetrieveError as error:
            raise StorageRetrieveError(str(error)) from error
        if found is None:
            stock = _StockArchivist.getHistory(
                self._archivist, self._obj, None, self._preserve, True
            )
            return stock[version_id]
        metadata = {"sys_metadata": sys_metadata, "app_metadata": app_metadata}
        return _ArchivistData(ObjectData(found), [], [], {}, metadata)

    def __iter__(self):
        for selector in range(len(self)):
            yield self[selector]


class HistoryRepositoryTool(_StockRepository):
    """`portal_repository` with the versions of the backend. The policies
    and the settings stay those of the stock tool. `retrieve`, `getHistory`,
    `getHistoryMetadata`, `isUpToDate` and `purge` are the stock methods,
    which call the archivist of the backend and `_retrieve`."""

    def save(self, obj, comment="", metadata=None):
        from Products.CMFEditions.Permissions import SaveNewVersion

        self._assertAuthorized(obj, SaveNewVersion, "save")
        history = History(obj)
        if not comment and history and self.isUpToDate(obj):
            # A save without a comment of an object that is up to date with
            # its last version makes no version.
            return
        if not self._purge_before_save(obj, metadata):
            return
        _save(obj, comment, metadata)

    def applyVersionControl(self, obj, comment="", metadata=None):
        from Products.CMFEditions.Permissions import ApplyVersionControl

        self._assertAuthorized(obj, ApplyVersionControl, "applyVersionControl")
        if not self._purge_before_save(obj, metadata):
            return
        _save(obj, comment, metadata)

    def _purge_before_save(self, obj, metadata):
        """Call `beforeSaveHook` of the purge policy, as CMFEditions does,
        with the history of the backend as its histories storage. Return
        False when the policy refuses the save."""
        policy = _tool(self, "portal_purgepolicy")
        if policy is None:
            return True
        stock = _stock_history(obj)
        history_id = None if stock is None else stock[0]
        hook = _for_policy(policy, _PolicyStorage(obj)).beforeSaveHook
        return bool(hook(history_id, obj, {"app_metadata": dict(metadata or {})}))

    def _retrieve(self, obj, selector, preserve, countPurged):
        history = History(obj)
        if not history:
            raise _unregistered(obj)
        version_id, found, sys_metadata, app_metadata = history.version(
            selector, countPurged
        )
        if found is None:
            return _StockRepository._retrieve(
                self, obj, version_id, preserve, countPurged=True
            )
        return _VersionData(_wrap(found, obj), version_id, sys_metadata, app_metadata)

    def revert(self, obj, selector=None, countPurged=True):
        from Products.CMFEditions.Permissions import RevertToPreviousVersions

        self._assertAuthorized(obj, RevertToPreviousVersions, "revert")
        history = History(obj)
        if not history:
            raise _unregistered(obj)
        version_id, found, _sys, _app = history.version(selector, countPurged)
        if found is None:
            return _StockRepository.revert(self, obj, version_id, countPurged=True)
        _revert(obj, found)
        self._doInplaceFixups([obj], True)


InitializeClass(HistoryRepositoryTool)


class HistoryArchivistTool(_StockArchivist):
    """`portal_archivist` with the versions of the backend. A call by
    history id, without the object, runs the stock code."""

    def getHistoryMetadata(self, obj=None, history_id=None):
        if obj is None:
            return _StockArchivist.getHistoryMetadata(self, obj, history_id)
        history = History(obj)
        if not history:
            return []
        return history

    def isUpToDate(self, obj=None, history_id=None, selector=None, countPurged=True):
        if obj is None:
            return _StockArchivist.isUpToDate(
                self, obj, history_id, selector, countPurged
            )
        history = History(obj)
        if not history:
            raise _unregistered(obj)
        version_id, found, _sys, _app = history.version(selector, countPurged)
        if found is None:
            return _StockArchivist.isUpToDate(
                self, obj, None, version_id, countPurged=True
            )
        return _modified(found) == _modified(obj)

    def getHistory(self, obj=None, history_id=None, preserve=(), countPurged=True):
        if obj is None:
            return _StockArchivist.getHistory(
                self, obj, history_id, preserve, countPurged
            )
        history = History(obj)
        if not history:
            raise _unregistered(obj)
        return _ArchivistHistory(self, obj, history, preserve, countPurged)

    def queryHistory(
        self, obj=None, history_id=None, preserve=(), default=None, countPurged=True
    ):
        if obj is None:
            return _StockArchivist.queryHistory(
                self, obj, history_id, preserve, default, countPurged
            )
        history = History(obj)
        if not history:
            return [] if default is None else default
        return _ArchivistHistory(self, obj, history, preserve, countPurged)

    def purge(
        self, obj=None, history_id=None, selector=None, metadata=None, countPurged=True
    ):
        if obj is None:
            return _StockArchivist.purge(
                self, obj, history_id, selector, metadata or {}, countPurged
            )
        history = History(obj)
        if not history:
            raise _unregistered(obj)
        version_id, entry = history._entry(selector, countPurged)
        if entry is None:
            return _StockArchivist.purge(
                self, obj, None, version_id, metadata or {}, countPurged=True
            )
        if not entry.purged:
            _purge(obj, entry)


InitializeClass(HistoryArchivistTool)


def _revert(obj, found):
    """Give `obj` the state of the version object `found`, and give the
    objects that it owns the state of the version too. The attributes that
    `_retained` names keep their current value, so the marker of `obj`
    stays and the revert itself is not a version."""
    base = aq_base(obj)
    found = aq_base(found)
    base._p_activate()
    current = base.__getstate__()
    jar = base._p_jar
    hjar = getattr(found, "_p_jar", None)
    found._p_activate()
    if hjar is not None and hjar is not jar:
        # A committed version: map each object of the historical connection
        # to an object of the connection of `obj`.
        state = _remap(found.__getstate__(), _Resolver(jar, _owned(found)))
    else:
        # A pending version: its copy shares the other persistent objects
        # with `obj`, so only the state of `obj` goes back.
        state = copy.copy(found.__getstate__())
    state = {name: value for name, value in state.items() if not _retained(name)}
    state.update({name: value for name, value in current.items() if _retained(name)})
    base.__setstate__(state)
    base._p_changed = True


def _remap(state, resolve):
    """Return a copy of `state` in which `resolve` gives each persistent
    object."""
    refs = {}

    def persistent_id(value):
        if isinstance(value, Persistent):
            refs[id(value)] = value
            return id(value)
        return None

    stream = BytesIO()
    pickler = pickle.Pickler(stream, 3)
    pickler.persistent_id = persistent_id
    pickler.dump(state)
    stream.seek(0)
    unpickler = pickle.Unpickler(stream)
    unpickler.persistent_load = lambda key: resolve(refs[key])
    return unpickler.load()


class _Resolver:
    """Give, for an object of a historical connection, the object of the
    connection `jar` of a revert.

    An object that the version does not own is the live object of its oid.
    An object that the version owns gets the state of the version: the
    live object of its oid when the oid has a current record, else a new
    object with a new oid, as for the blob of a version that a pack with
    garbage collection moved into the kept revisions."""

    def __init__(self, jar, owned_objects):
        self._jar = jar
        self._owned = {id(value) for value in owned_objects}
        self._done = {}

    def __call__(self, value):
        key = id(value)
        if key in self._done:
            return self._done[key]
        oid = value._p_oid
        if key not in self._owned and oid is not None:
            live = self._jar.get(oid)
            self._done[key] = live
            return live
        if oid is not None and self._current(oid):
            live = self._jar.get(oid)
            self._done[key] = live
            live._p_activate()
            self._fill(live, value)
            return live
        return self._copy(value)

    def _current(self, oid):
        try:
            self._jar._storage.load(oid)
        except POSKeyError:
            return False
        return True

    def _copy(self, value):
        from ZODB.blob import Blob

        key = id(value)
        if isinstance(value, Blob):
            new = Blob()
            self._done[key] = new
            with value.open("r") as source, new.open("w") as target:
                shutil.copyfileobj(source, target)
            return new
        new = type(value).__new__(type(value))
        self._done[key] = new
        self._fill(new, value)
        self._jar.add(new)
        return new

    def _fill(self, target, value):
        from ZODB.blob import Blob

        if isinstance(value, Blob):
            with value.open("r") as source, target.open("w") as sink:
                shutil.copyfileobj(source, sink)
        else:
            value._p_activate()
            target.__setstate__(_remap(value.__getstate__(), self))
        target._p_changed = True
