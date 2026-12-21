"""The locks of plone.locking in the ephemeral namespace of the store.

The edit form of a Plone item locks it when the form opens (plone.app.
lockingbehavior). With the stock storage of plone.locking, that GET writes
the content object: a WebDAV `LockItem` in its `_dav_writelocks`, and the
type of the lock in its annotation `plone.locking`. Two editors of one
item, or an editor and any other write of the item, then conflict.

`install()` keeps both in the ephemeral namespace `zoe.plone.locks` of the
store of the item, under the oid of the item, with the TTL of the lock. The
lock of an edit form then writes no object. A lock whose type is not
stealable stays on the item, as with the stock storage: the lock of a
checkout of plone.app.iterate lives for years, and the store keeps an
ephemeral namespace out of its backups and its copies. The backend replaces
two things, for an object that provides `ITTWLockable` and whose storage has
KV namespaces:

- `OFS.Lockable.LockableItem.wl_lockmapping`, the mapping of the WebDAV
  locks of the object, so every `wl_*` method of Zope reads and writes the
  namespace;
- `plone.locking.lockable.TTWLockable._locks`, the mapping of the types of
  the locks.

Every other object, and an object whose storage has no namespace, keeps the
stock behaviour.

An object can keep locks in two places: on itself and in its row. While a
valid lock is on the object, the locks on the object count and the row does
not. Else the row counts. So a lock of a process without the backend counts,
also a lock of before `install()`. The end of a lock on the object deletes
the row too. A type goes to the place of its lock. `wl_setLock` does not get
the type of the lock, so the lock goes to the row first, and the write of a
type that is not stealable moves it to the object, in the same transaction.

A read of the locks on the object writes nothing: an expired lock stays
there, and does not count. A `clear_locks` removes it, or the next lock that
goes to the object. An object that never had a lock on itself has no mapping
of locks, so the read loads the object only.

One row holds all the locks of one object: a pickle of the WebDAV locks and
of the types. A transaction decodes the row once, and its reads and its
changes go to that copy. Each change of a mapping stages the row in the
namespace at once, so a savepoint covers it. Each savepoint and a hook
before the commit stage the rows again, for a `LockItem` that changed in
place, as `refresh` does. A rollback to a savepoint drops the copies, and
the next read decodes the row again. The TTL of the row is the longest
time that a lock of the row stays valid, at least one second. A row
without a lock is deleted.

A lock that is no longer valid reads as absent. With `killinvalids`,
`wl_lockmapping` deletes such locks from the row only, and calls
`__no_valid_write_locks__` of the object when that leaves no lock, as OFS
does. The row expires with its longest valid lock, so a read writes only
in the second after a lock ends, or for an object with several locks.

The row is the unit of a write: when two transactions change the locks of
one object, the later commit wins for all the locks of the object (ADR
0043). So two editors who open one form at the same moment can both take
the lock. With the stock storage, one of them gets a `ConflictError`
instead. An edit form that opens during a checkout can take its lock too:
then the lock of the checkout counts.

The namespace keeps no history, so the rows do not follow the snapshot
of a connection, and undo gives back no row. The locks on an object do
both, as every state of an object does.
"""

import math
import pickle
import threading
import time
import weakref
from collections.abc import MutableMapping

import zoe.kv
from zoe.plone._bases import Observer, has_namespaces

__all__ = ["NAMESPACE", "install", "installed"]

# The name of the namespace of the locks.
NAMESPACE = "zoe.plone.locks"

# The longest TTL that the core takes, in seconds: the longest timeout of a
# WebDAV lock.
MAX_TTL = zoe.kv.MAX_TTL

# The stock methods while the backend is installed.
_stock = {}
# The lock of `install()`.
_install_lock = threading.Lock()

# The rows that the current transaction of each connection decoded:
# connection -> _Rows.
_rows = weakref.WeakKeyDictionary()


def installed():
    """Tell if the backend is installed."""
    return bool(_stock)


def install():
    """Keep the locks of plone.locking in the ephemeral namespace of the
    store. A second call does nothing."""
    from OFS.Lockable import LockableItem
    from plone.locking.lockable import TTWLockable

    def wl_lockmapping(self, killinvalids=0, create=0):
        row = _row_of(self)
        if row is None:
            return _stock["wl_lockmapping"](self, killinvalids, create)
        locks = _Locks(row, TTWLockable(self))
        if killinvalids and row.remove_invalid() and not locks:
            from Acquisition import aq_base

            if hasattr(aq_base(self), "__no_valid_write_locks__"):
                self.__no_valid_write_locks__()
        return locks

    def _locks(self, create=True):
        row = _row_of(self.context)
        if row is None:
            return _stock["_locks"](self, create)
        return _Types(row, self)

    with _install_lock:
        if _stock:
            return
        _stock["wl_lockmapping"] = LockableItem.wl_lockmapping
        _stock["_locks"] = TTWLockable._locks
        wl_lockmapping.__doc__ = _stock["wl_lockmapping"].__doc__
        LockableItem.wl_lockmapping = wl_lockmapping
        TTWLockable._locks = _locks


def _row_of(obj):
    """Return the row of the locks of `obj` for the current transaction of
    its connection, or None when `obj` keeps its locks itself."""
    from Acquisition import aq_base
    from plone.locking.interfaces import ITTWLockable

    base = aq_base(obj)
    if not ITTWLockable.providedBy(base):
        return None
    jar = getattr(base, "_p_jar", None)
    oid = getattr(base, "_p_oid", None)
    if jar is None or oid is None or not has_namespaces(jar):
        return None
    txn = jar.transaction_manager.get()
    rows = _rows.get(jar)
    if rows is None or rows.transaction is not txn:
        rows = _rows[jar] = _Rows(jar, txn)
    row = rows.get(oid)
    if row is None:
        row = rows[oid] = _Row(zoe.kv.Namespace(jar, "ephemeral", NAMESPACE), oid)
    return row


class _Rows(Observer, dict):
    """The rows that one transaction of one connection decoded, by oid.

    It joins the transaction as an `Observer`, so that a rollback to a
    savepoint drops the rows: the next read decodes them from the writes
    that the rollback gave back. The writes of the namespace stage the rows
    before each of their savepoints, so the savepoint keeps a `LockItem`
    that changed in place, whatever the order in which the two joined. A
    transaction that is not active takes no data manager: its reads decode
    the rows, and a write fails as any write after the commit does.
    """

    sort_prefix = "zoe.plone.locking"

    def __init__(self, jar, txn):
        super().__init__(jar, txn)
        if self.joined:
            self.flush_before_savepoint(zoe.kv.Namespace(jar, "ephemeral", NAMESPACE))
            txn.addBeforeCommitHook(self.write_back)

    def write_back(self):
        """Stage each row that changed: a `LockItem` can change in place."""
        for row in self.values():
            row.write()

    def rollback(self):
        self.clear()

    def end(self):
        self.clear()
        if _rows.get(self._jar) is self:
            del _rows[self._jar]


class _Row:
    """The locks of one object, decoded once in a transaction."""

    def __init__(self, namespace, oid):
        self._namespace = namespace
        self._oid = oid
        stored = namespace.get(oid)
        self.data = (
            {"locks": {}, "types": {}} if stored is None else pickle.loads(stored)
        )
        # The encoding of the row as read, so a row that a transaction only
        # read is never written.
        self._stored = None if stored is None else pickle.dumps(self.data, 3)

    def write(self):
        """Write the row when it differs from the stored one: with the TTL
        of its longest valid lock, or a delete when it holds no lock."""
        locks = self.data["locks"]
        if not locks and not self.data["types"]:
            if self._stored is not None:
                self._namespace.delete(self._oid)
                self._stored = None
            return
        encoded = pickle.dumps(self.data, 3)
        if encoded == self._stored:
            return
        self._namespace.set(self._oid, encoded, ttl=_ttl(locks.values()))
        self._stored = encoded

    def clear(self):
        """Remove every lock of the row, and the row."""
        self.data["locks"].clear()
        self.data["types"].clear()
        self.write()

    def remove_invalid(self):
        """Delete the locks that are no longer valid. Tell if there were
        some."""
        locks = self.data["locks"]
        invalid = [token for token, lock in locks.items() if not _is_valid(lock)]
        for token in invalid:
            del locks[token]
        if invalid:
            self.write()
        return bool(invalid)


def _ttl(locks):
    """Return the TTL of a row of `locks`: the longest time that one of
    them stays valid, in seconds, at least 1 and at most `MAX_TTL`."""
    now = time.time()
    left = 1.0
    for lock in locks:
        try:
            left = max(left, lock.getModifiedTime() + lock.getTimeout() - now)
        except (AttributeError, TypeError):
            left = MAX_TTL
    return min(MAX_TTL, max(1, math.ceil(left)))


def _is_valid(lock):
    """Tell if `lock` is valid. An object without `isValid` is no lock, such
    as the broken object of a class that is gone."""
    is_valid = getattr(lock, "isValid", None)
    return is_valid is not None and bool(is_valid())


def _safe_write(obj):
    """Tell plone.protect that the request can write `obj`, as plone.locking
    does for the objects of a lock."""
    from plone.locking.lockable import safeWrite

    safeWrite(obj)


class _Part(MutableMapping):
    """One part of the locks of an object: its WebDAV locks (`_Locks`) or
    their types (`_Types`).

    `row` is the row of the object, and `lockable` its `TTWLockable`. Each
    call finds the place that counts again: the locks on the object while
    one of them is valid, else the row.
    """

    def __init__(self, row, lockable):
        self._row = row
        self._lockable = lockable

    def _locks_on_object(self, purge=False):
        """Return the WebDAV locks on the object. The read writes nothing.
        With `purge`, delete those that are no longer valid, and make the
        mapping when the object has none."""
        return _stock["wl_lockmapping"](self._lockable.context, purge, purge)

    def _types_on_object(self, create=False):
        """Return the types of the locks on the object."""
        return _stock["_locks"](self._lockable, create)

    def _object_counts(self):
        """Tell if a valid lock is on the object."""
        return any(_is_valid(lock) for lock in self._locks_on_object().values())

    def __len__(self):
        return sum(1 for _key in self)


class _Locks(_Part):
    """The WebDAV locks of an object, by token. A lock that is no longer
    valid reads as absent."""

    def _items(self):
        if self._object_counts():
            return self._locks_on_object()
        return self._row.data["locks"]

    def _written(self, items):
        """Finish a write to `items`. The row does not count while a lock is
        on the object, so a write there deletes the row."""
        if items is self._row.data["locks"]:
            self._row.write()
        else:
            _safe_write(items)
            self._row.clear()

    def __getitem__(self, token):
        lock = self._items()[token]
        if not _is_valid(lock):
            raise KeyError(token)
        return lock

    def __setitem__(self, token, lock):
        items = self._items()
        items[token] = lock
        self._written(items)

    def __delitem__(self, token):
        items = self._items()
        del items[token]
        self._written(items)

    def __iter__(self):
        return iter([token for token, lock in self._items().items() if _is_valid(lock)])

    def clear(self):
        """Remove every lock of the object, from both places."""
        locks = self._locks_on_object()
        if locks:
            types = self._types_on_object()
            for name in [n for n, value in types.items() if value["token"] in locks]:
                del types[name]
            locks.clear()
            _safe_write(locks)
        self._row.clear()


class _Types(_Part):
    """The types of the locks of an object, by the name of the type. A type
    is in the place of its lock."""

    def _items(self):
        if self._object_counts():
            return self._types_on_object()
        return self._row.data["types"]

    def __getitem__(self, name):
        return self._items()[name]

    def __setitem__(self, name, value):
        if not getattr(value["type"], "stealable", True):
            self._move_to_object(value["token"])
        if self._object_counts():
            types = self._types_on_object(create=True)
            types[name] = value
            _safe_write(types)
        else:
            self._row.data["types"][name] = value
            self._row.write()

    def __delitem__(self, name):
        # `unlock` deletes the lock first, so the place that counts can be
        # another one than the place of the type.
        types = self._row.data["types"]
        if name in types:
            del types[name]
            self._row.write()
        else:
            del self._types_on_object()[name]

    def __iter__(self):
        return iter(list(self._items()))

    def clear(self):
        self._items().clear()
        self._row.write()

    def _move_to_object(self, token):
        """Move the lock `token` from the row to the object, and delete the
        row."""
        lock = self._row.data["locks"].get(token)
        if lock is None:
            return
        locks = self._locks_on_object(purge=True)
        locks[token] = lock
        _safe_write(locks)
        self._row.clear()
