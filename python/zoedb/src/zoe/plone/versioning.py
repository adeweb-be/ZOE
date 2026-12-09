"""The versioning backend of `zoe.plone`: the versions of an object come
from its history in the store.

A prototype. CMFEditions keeps a copy of an object for each version in
`portal_historiesstorage`, and a save writes 16 records. With this backend,
a version is a record of the object itself:

- A save sets the attribute `_zoe_version` of the object to a new marker: a
  dict with a token, the system metadata (comment, principal, timestamp)
  and the application metadata. The save writes no other record. The
  record that the commit writes for the object is the version.
- A record of the object is a version when it is the first record that
  holds the token of its marker, and the marker names the oid of the
  object. The commit of a save puts the oid in the marker. A write that
  does not save a version keeps the marker of the last version, an undo
  gives back a token of an earlier record, and a copy of the state names
  another oid, so none of them is a version.
- The number of a version is its position in the history of the object,
  as CMFEditions numbers its versions. The backend does not write
  `version_id`.
- In the store, the commit marks the record of the version and the records
  of the objects that the object owns (its annotations, its blobs, the
  other persistent objects of its state that are not content), with the
  owner `versions/<token>` (ADR 0066, section 7). So a pack keeps them.
- `retrieve` reads a version through a historical connection at its tid.
- A save in the current transaction is a pending version until the commit.
  A transaction that saves one object twice writes one record: after the
  commit, its saves are one version, the last one.
- A converted site keeps the versions that CMFEditions saved before the
  switch in `portal_historiesstorage`. They come first in the history, with
  their numbers; the versions of the backend follow.

`install_site(site)` gives the tools `portal_repository` and
`portal_archivist` of a site the classes of this module, with the state of
the stock tools. `uninstall_site(site)` gives them back their stock
classes. `install()` makes each new Plone site of the process get them, for
the layers of the tests, and derives the strategy `lww` for the marker in
the merge policy of `zoe.plone`.
"""

import copy
import pickle
import shutil
import threading
import time
import uuid
from io import BytesIO

import transaction
import transaction.interfaces
import zope.interface
from Acquisition import aq_base, aq_inner, aq_parent
from persistent import Persistent
from ZODB.POSException import POSKeyError
from ZODB.utils import p64, u64, z64

__all__ = [
    "FIELD",
    "OWNER_PREFIX",
    "install",
    "install_site",
    "installed",
    "uninstall_site",
    "versions",
]

#: The attribute of the marker of a version in the state of an object.
FIELD = "_zoe_version"

#: The start of the owner of the marks of a version.
OWNER_PREFIX = "versions/"

#: The most records of an object that a listing reads.
HISTORY_SIZE = 100_000

#: The attributes of a container that hold its children, which a version
#: of the container does not own.
CHILD_ATTRIBUTES = frozenset({"_tree", "_mt_index", "_count", "_objects"})

#: The most records that the walk of the owned records of a version takes.
MAX_OWNED = 1000

#: The attributes that a revert keeps as they are: the identity, the place,
#: the workflow and the security of the object. The stock modifiers of
#: CMFEditions keep the same.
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

# The key of the pending versions of a transaction in `txn.data`.
_PENDING = "zoe.plone.versioning.pending"
# The key of the data manager of the marks of a transaction.
_MARKS = "zoe.plone.versioning.marks"
# The key of the listings of a transaction.
_LISTINGS = "zoe.plone.versioning.listings"
# The key of the historical connections of a transaction.
_READERS = "zoe.plone.versioning.readers"
# The key in the pending versions that tells that the hook of the oids is
# in the transaction.
_HOOKED = "hooked"


def installed():
    """Tell if `install()` ran in this process."""
    return _installed


def install():
    """Give each new Plone site of the process the tools of this module,
    and give the marker the strategy `lww` in the derived merge policy.
    A second call does nothing."""
    global _installed
    with _install_lock:
        if _installed:
            return
        from Products.CMFPlone import factory

        from zoe.plone import merges

        merges.FIELDS[FIELD] = "lww"
        original = getattr(factory.addPloneSite, "_zoe_original", factory.addPloneSite)

        def addPloneSite(*args, **kwargs):
            site = original(*args, **kwargs)
            install_site(site)
            return site

        addPloneSite._zoe_original = original
        factory.addPloneSite = addPloneSite
        _installed = True


def _handlers():
    """Return the event handlers of the backend as `(handler, required)`
    pairs, for the layers that clear the global registry."""
    from zope.lifecycleevent.interfaces import IObjectCopiedEvent

    return [(copied, (zope.interface.Interface, IObjectCopiedEvent))]


def register_handlers(registry=None):
    """Register the event handlers of the backend in `registry`, by default
    the global registry."""
    if registry is None:
        from zope.component import getGlobalSiteManager

        registry = getGlobalSiteManager()
    for handler, required in _handlers():
        registry.registerHandler(handler, required)


def copied(obj, event):
    """Drop the marker of a copy: the copy starts a history of its own, and
    its first save makes its first version."""
    base = aq_base(obj)
    if FIELD in getattr(base, "__dict__", {}):
        delattr(base, FIELD)


# The swap of the tools.


def _swap(site, name, klass):
    """Give the tool `name` of `site` the class `klass` in place: its oid
    and its state stay."""
    tool = aq_base(site._getOb(name))
    if type(tool) is klass:
        return False
    tool._p_activate()
    tool.__class__ = klass
    tool._p_changed = True
    return True


def install_site(site):
    """Give the tools `portal_repository` and `portal_archivist` of `site`
    the classes of this module, with their state. Return the names of the
    tools that changed."""
    changed = []
    for name, klass in (
        ("portal_repository", HistoryRepositoryTool),
        ("portal_archivist", HistoryArchivistTool),
    ):
        if _swap(site, name, klass):
            changed.append(name)
    return changed


def uninstall_site(site):
    """Give the tools of `site` their stock classes back. The versions of
    the backend stay in the history of the store, and the stock tools do
    not show them."""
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
    return changed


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


def _transaction(obj):
    """Return the current transaction of the connection of `obj`, else the
    current transaction of the thread."""
    jar = _jar(obj)
    if jar is None:
        return transaction.get()
    return jar.transaction_manager.get()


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


class _Unknown:
    """A class that the listing cannot import: its state is not read."""

    def __init__(self, *args, **kwargs):
        pass

    def __setstate__(self, state):
        pass


def _kept_tids(storage, oid):
    """Return the tids of the marked revisions of `oid` that a pack moved
    out of the records, from the marks of a `zoe.Storage`, else an empty
    list."""
    marks = getattr(storage, "_marks_of", None)
    if marks is None:
        return []
    return sorted({tid for tid, owner in marks(oid) if owner.startswith(OWNER_PREFIX)})


class _Committed:
    """A version that the store holds: the record of `oid` at `tid`."""

    pending = False

    def __init__(self, oid, tid, marker):
        self.oid = oid
        self.tid = tid
        self.marker = marker


class _Pending:
    """A version that the current transaction saved: a copy of the object
    at the save."""

    pending = True

    def __init__(self, marker, clone):
        self.marker = marker
        self.clone = clone


def _committed(obj):
    """Return the committed versions of `obj` as `_Committed`, oldest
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
    listings = _listings(obj)
    key = (id(storage), oid, serial)
    if key not in listings:
        listings[key] = _list(storage, oid, serial)
    return list(listings[key])


def _listings(obj):
    """Return the listings of the current transaction, keyed by the
    storage, the oid and the serial. The records of an oid up to a serial
    do not change, so a listing stays true for the whole transaction."""
    txn = _transaction(obj)
    try:
        return txn.data(_LISTINGS)
    except KeyError:
        listings = {}
        txn.set_data(_LISTINGS, listings)
        return listings


def _list(storage, oid, serial):
    """Return the versions of the records of `oid` up to `serial`."""
    try:
        entries = storage.history(oid, HISTORY_SIZE)
    except POSKeyError:
        entries = []
    tids = {entry["tid"] for entry in entries}
    tids.update(_kept_tids(storage, oid))
    found = []
    seen = set()
    for tid in sorted(tids):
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
        # A marker that names another oid came with a copy of the state.
        if marker.get("oid") == oid:
            found.append(_Committed(oid, tid, marker))
    return found


def _pending_of(obj):
    """Return the pending versions of `obj` in the current transaction."""
    try:
        pending = _transaction(obj).data(_PENDING)
    except KeyError:
        return []
    entry = pending.get(id(aq_base(obj)))
    if entry is None or entry[0] is not aq_base(obj):
        return []
    return list(entry[1])


def versions(obj):
    """Return the versions of the backend for `obj`, oldest first: the
    committed ones, then the pending ones of the current transaction."""
    return _committed(obj) + _pending_of(obj)


def _clone(base):
    """Return a copy of `base` by pickle, which keeps each other persistent
    object of its state by reference."""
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
    stream.seek(0)
    unpickler = pickle.Unpickler(stream)
    unpickler.persistent_load = refs.__getitem__
    return unpickler.load()


# The owned records of a version.


def _is_content(value):
    """Tell if the persistent object `value` is content or a tool, which a
    version does not own: an item with an id and a physical path."""
    base = aq_base(value)
    return callable(getattr(base, "getPhysicalPath", None)) and callable(
        getattr(base, "getId", None)
    )


def owned(base):
    """Return the persistent objects that `base` owns: the persistent
    objects that its state reaches, without content, tools and the children
    of a container, at most `MAX_OWNED`."""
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
            state = value.__getstate__()
            visit(state, depth + 1)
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
            if _retained(name):
                continue
            visit(value, 1)
    return found


@zope.interface.implementer(transaction.interfaces.IDataManager)
class _Marks:
    """The data manager that marks the records of the versions that one
    transaction of one connection saves (ADR 0066, section 7).

    A hook before the commit walks the owned records of each saved object
    and adds the new ones to the connection, so they have an oid. At the
    commit, after the connection stored its objects, the data manager calls
    `keep_revision` of the storage for each record: the tid `None` for a
    record that the commit writes, else the serial that the connection
    read.
    """

    def __init__(self, jar, storage, txn):
        self.transaction_manager = jar.transaction_manager
        self._jar = jar
        self._storage = storage
        # id(base) -> (base, token)
        self._saved = {}
        # [(base, token, [owned objects])]
        self._plan = []
        self.calls = 0
        txn.join(self)
        txn.addBeforeCommitHook(self._prepare)

    def add(self, base, token):
        self._saved[id(base)] = (base, token)

    def _prepare(self):
        for base, token in self._saved.values():
            marker = getattr(base, FIELD, None)
            if not isinstance(marker, dict) or marker.get("token") != token:
                # A rollback to a savepoint undid the save.
                continue
            objects = owned(base)
            for value in objects:
                if value._p_jar is None:
                    self._jar.add(value)
            self._plan.append((base, token, objects))

    def abort(self, txn):
        self._saved.clear()
        self._plan.clear()

    def tpc_begin(self, txn):
        pass

    def commit(self, txn):
        from ZODB.POSException import StorageError, Unsupported

        meta = txn.data(self._jar)
        written = set(self._jar._modified) | set(self._jar._creating)
        for base, token, objects in self._plan:
            owner = OWNER_PREFIX + token
            for value in [base, *objects]:
                oid = value._p_oid
                if oid is None:
                    continue
                tid = None if oid in written else value._p_serial
                if tid == z64:
                    continue
                try:
                    self._storage.keep_revision(oid, tid, owner, meta)
                except (StorageError, Unsupported):
                    # A fork and a client without marks refuse the call
                    # before they stage or send anything. The commit goes
                    # on without marks.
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


def _mark(obj, base, token):
    """Mark the records of the version of `base` in the current
    transaction, when the storage keeps marks."""
    jar = _jar(obj)
    if jar is None:
        return
    storage = jar.db().storage
    if not callable(getattr(storage, "keep_revision", None)):
        return
    txn = jar.transaction_manager.get()
    try:
        marks = txn.data(_MARKS)
    except KeyError:
        marks = {}
        txn.set_data(_MARKS, marks)
    manager = marks.get(id(jar))
    if manager is None:
        manager = marks[id(jar)] = _Marks(jar, storage, txn)
    manager.add(base, token)


@zope.interface.implementer(transaction.interfaces.IDataManager)
class _Readers:
    """The data manager that closes the historical connections of one
    transaction at its end."""

    def __init__(self, txn):
        self.transaction_manager = None
        self.connections = []
        txn.join(self)

    def _close(self):
        connections, self.connections = self.connections, []
        for connection, manager in connections:
            manager.abort()
            connection.close()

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


def _historical(obj, version):
    """Return the object of the committed `version` of `obj`, through a
    historical connection at its tid that stays open until the end of the
    current transaction."""
    base = aq_base(obj)
    db = base._p_jar.db()
    manager = transaction.TransactionManager()
    connection = db.open(transaction_manager=manager, before=p64(u64(version.tid) + 1))
    connection._storage = connection._normal_storage = _KeptAware(
        connection._normal_storage, db.storage
    )
    txn = _transaction(obj)
    try:
        readers = txn.data(_READERS)
    except KeyError:
        readers = _Readers(txn)
        txn.set_data(_READERS, readers)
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
    hold none before its tid: the newest marked revision of the oid at or
    before the tid, read with `loadSerial`. An object that has neither,
    which the version does not own and a pack removed from its time, reads
    as its current record."""

    def __init__(self, historical, storage):
        self._historical = historical
        self._storage = storage

    def __getattr__(self, name):
        return getattr(self._historical, name)

    def load(self, oid, version=""):
        try:
            return self._historical.load(oid, version)
        except POSKeyError:
            before = u64(self._historical._before)
            kept = [tid for tid in _kept_tids(self._storage, oid) if u64(tid) < before]
            if not kept:
                return self._storage.load(oid)
            tid = kept[-1]
            return self._storage.loadSerial(oid, tid), tid


# The history that the tools give.


def _stock_history(obj):
    """Return the history that CMFEditions keeps for `obj` in
    `portal_historiesstorage`, or None."""
    from Products.CMFCore.utils import getToolByName

    handler = getToolByName(obj, "portal_historyidhandler", None)
    storage = getToolByName(obj, "portal_historiesstorage", None)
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
    the history views call."""

    __allow_access_to_unprotected_subobjects__ = 1

    def __init__(self, obj):
        self._obj = obj
        self._stock = _stock_history(obj)
        self._stock_length = 0
        self._stock_available = 0
        if self._stock is not None:
            history_id, storage = self._stock
            shadow = storage.getHistoryMetadata(history_id)
            self._stock_length = shadow.getLength(True)
            self._stock_available = shadow.getLength(False)
        self._own = versions(obj)

    def __len__(self):
        return self.getLength(True)

    def __bool__(self):
        return self.getLength(True) > 0

    def getLength(self, countPurged=True):
        stock = self._stock_length if countPurged else self._stock_available
        return stock + len(self._own)

    def getSize(self):
        return 0, "not available"

    def getVersionId(self, selector, countPurged=True):
        """Return the number of the version that `selector` names, or
        None. The numbers count the purged versions of CMFEditions."""
        position = self._position(selector, countPurged)
        if position is None:
            return None
        if not countPurged and position < self._stock_available:
            history_id, storage = self._stock
            shadow = storage.getHistoryMetadata(history_id)
            return shadow.getVersionId(position, False)
        if not countPurged:
            return self._stock_length + position - self._stock_available
        return position

    def _position(self, selector, countPurged=True):
        length = self.getLength(countPurged)
        if selector is None:
            selector = length - 1
        selector = int(selector)
        if selector < 0:
            selector += length
        if not 0 <= selector < length:
            return None
        return selector

    def _own_index(self, selector, countPurged=True):
        """Return the index of the version of the backend that `selector`
        names, or None for a version of CMFEditions."""
        version_id = self.getVersionId(selector, countPurged)
        if version_id is None:
            raise _retrieve_error(self._obj, selector)
        if version_id < self._stock_length:
            return None, version_id
        return version_id - self._stock_length, version_id

    def retrieve(self, selector=None, countPurged=True):
        """Return the stored data of a version as CMFEditions gives it: a
        dict with `metadata`."""
        index, version_id = self._own_index(selector, countPurged)
        if index is None:
            history_id, storage = self._stock
            shadow = storage.getHistoryMetadata(history_id)
            return shadow.retrieve(version_id, True)
        marker = self._own[index].marker
        return {
            "metadata": {
                "sys_metadata": dict(marker["sys_metadata"]),
                "app_metadata": dict(marker.get("app_metadata") or {}),
            }
        }

    def version(self, selector=None, countPurged=True):
        """Return `(version_id, object, sys_metadata, app_metadata)` of the
        version that `selector` names. A version of CMFEditions gives None
        as the object: the stock tools retrieve it."""
        index, version_id = self._own_index(selector, countPurged)
        if index is None:
            return version_id, None, None, None
        own = self._own[index]
        marker = own.marker
        if own.pending:
            obj = own.clone
        else:
            obj = _historical(self._obj, own)
            _current_children(obj, self._obj)
        return (
            version_id,
            obj,
            dict(marker["sys_metadata"]),
            dict(marker.get("app_metadata") or {}),
        )


def _retrieve_error(obj, selector):
    from Products.CMFEditions.interfaces.IArchivist import ArchivistRetrieveError

    return ArchivistRetrieveError(
        f"Retrieving of {obj!r} failed. Version {selector!r} does not exist."
    )


def _unregistered(obj):
    from Products.CMFEditions.interfaces.IArchivist import ArchivistUnregisteredError

    return ArchivistUnregisteredError(f"The object {obj!r} is not registered")


def _sys_metadata(comment):
    from AccessControl import getSecurityManager

    return {
        "comment": comment,
        "timestamp": time.time(),
        "originator": None,
        "principal": getSecurityManager().getUser().getUserName(),
    }


def save(obj, comment="", metadata=None, sys_metadata=None):
    """Save a version of `obj`: set its marker, keep a copy for the reads
    of the current transaction, and mark its records at the commit."""
    base = aq_base(obj)
    token = uuid.uuid4().hex
    sys_metadata = dict(sys_metadata or _sys_metadata(comment))
    marker = {
        "token": token,
        "sys_metadata": sys_metadata,
        "app_metadata": dict(metadata or {}),
    }
    setattr(base, FIELD, marker)
    txn = _transaction(obj)
    try:
        pending = txn.data(_PENDING)
    except KeyError:
        pending = {}
        txn.set_data(_PENDING, pending)
    entry = pending.get(id(base))
    if entry is None or entry[0] is not base:
        entry = pending[id(base)] = (base, [], _jar(obj))
    if not pending.get(_HOOKED):
        pending[_HOOKED] = True
        txn.addBeforeCommitHook(_name_oids, (pending,))
    clone = _clone(base)
    entry[1].append(_Pending(marker, clone))
    _mark(obj, base, token)
    return marker


def _name_oids(pending):
    """Put the oid of each saved object in its marker, before the commit.
    A new object gets its oid from its connection here."""
    for key, entry in pending.items():
        if key == _HOOKED:
            continue
        base, saves, jar = entry
        marker = getattr(base, FIELD, None)
        if (
            not isinstance(marker, dict)
            or marker.get("token") != saves[-1].marker["token"]
        ):
            # A rollback to a savepoint undid the save.
            continue
        if base._p_oid is None:
            if jar is None:
                continue
            jar.add(base)
        if marker.get("oid") != base._p_oid:
            setattr(base, FIELD, dict(marker, oid=base._p_oid))


def _modified(obj):
    """Return the modification date of `obj` as CMFEditions compares it."""
    modified = getattr(obj, "modified", None)
    return modified() if callable(modified) else None


# The tools.


def _wrap(obj, context):
    from Products.CMFEditions.utilities import wrap

    return wrap(obj, aq_parent(aq_inner(context)))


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


try:
    from AccessControl.class_init import InitializeClass
    from Products.CMFEditions.ArchivistTool import ArchivistTool as _StockArchivist
    from Products.CMFEditions.CopyModifyMergeRepositoryTool import (
        CopyModifyMergeRepositoryTool as _StockRepository,
    )
except ImportError:  # pragma: no cover - without Plone
    _StockArchivist = _StockRepository = object

    def InitializeClass(klass):
        return klass


class HistoryRepositoryTool(_StockRepository):
    """`portal_repository` with the versions of the backend. The policies
    and the settings stay those of the stock tool."""

    def save(self, obj, comment="", metadata=None):
        from Products.CMFEditions.Permissions import SaveNewVersion

        self._assertAuthorized(obj, SaveNewVersion, "save")
        if not comment and History(obj) and self.isUpToDate(obj):
            # A save without a comment of an object that is up to date with
            # its last version makes no version.
            return
        save(obj, comment, metadata)

    def applyVersionControl(self, obj, comment="", metadata=None):
        from Products.CMFEditions.Permissions import ApplyVersionControl

        self._assertAuthorized(obj, ApplyVersionControl, "applyVersionControl")
        save(obj, comment, metadata)

    def getHistoryMetadata(self, obj):
        from Products.CMFEditions.Permissions import AccessPreviousVersions

        self._assertAuthorized(obj, AccessPreviousVersions, "getHistoryMetadata")
        history = History(obj)
        if not history:
            return []
        return history

    def isUpToDate(self, obj, selector=None, countPurged=True):
        from Products.CMFCore.utils import getToolByName

        archivist = getToolByName(self, "portal_archivist")
        return archivist.isUpToDate(obj=obj, selector=selector, countPurged=countPurged)

    def retrieve(self, obj, selector=None, preserve=(), countPurged=True):
        from Products.CMFEditions.Permissions import AccessPreviousVersions

        self._assertAuthorized(obj, AccessPreviousVersions, "retrieve")
        return self._retrieve(obj, selector, preserve, countPurged)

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

    def getHistory(self, obj, oldestFirst=False, preserve=(), countPurged=True):
        from Products.CMFEditions.Permissions import AccessPreviousVersions

        self._assertAuthorized(obj, AccessPreviousVersions, "getHistory")
        history = History(obj)
        length = history.getLength(countPurged)
        order = range(length) if oldestFirst else range(length - 1, -1, -1)
        return [self._retrieve(obj, i, preserve, countPurged) for i in order]

    def revert(self, obj, selector=None, countPurged=True):
        from Products.CMFEditions.Permissions import RevertToPreviousVersions

        self._assertAuthorized(obj, RevertToPreviousVersions, "revert")
        history = History(obj)
        if not history:
            raise _unregistered(obj)
        version_id, found, _sys, _app = history.version(selector, countPurged)
        if found is None:
            return _StockRepository.revert(self, obj, version_id, countPurged=True)
        revert(obj, found)
        self._doInplaceFixups([obj], True)

    def purge(self, obj, selector, comment="", metadata=None, countPurged=True):
        raise NotImplementedError("the prototype does not purge a version")


InitializeClass(HistoryRepositoryTool)


class HistoryArchivistTool(_StockArchivist):
    """`portal_archivist` with the versions of the backend."""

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

    def queryHistory(
        self, obj=None, history_id=None, preserve=(), default=None, countPurged=True
    ):
        if obj is None:
            return _StockArchivist.queryHistory(
                self, obj, history_id, preserve, default, countPurged
            )
        from Products.CMFCore.utils import getToolByName

        history = History(obj)
        if not history:
            return [] if default is None else default
        repository = getToolByName(self, "portal_repository")
        return repository.getHistory(obj, True, preserve, countPurged)


InitializeClass(HistoryArchivistTool)


def revert(obj, found):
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
        state = _remap(found.__getstate__(), _Resolver(jar, owned(found)))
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
        new = self._copy(value)
        return new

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
