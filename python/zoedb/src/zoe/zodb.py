"""ZODB integration: early write-intent locks (ADR 0045), the read sets (ADR
0068) and the reads of a commit (ADR 0070).

With `early-locks on`, an object of a hot class, a class that
`early-lock-classes` names, takes its intent lock when its state loads,
before the transaction sees any byte of it. The load waits for the lock,
then reads the record that was current at the grant, not the record of the
snapshot of the transaction. So a second writer of a hot object waits
before it reads, and reads the commit of the first one: its vote has no
conflict.

The costs: a transaction sees a hot object at a state newer than its
snapshot, and every transaction that reads a hot object waits for its
lock, also one that does not write it. So a hot class is one whose readers
nearly always write it, and whose invariants do not span other objects. A
hot class must also be a leaf record: a hot object that refers to other
persistent objects can name a child that its transaction loads at its
snapshot, older than the hot object, or that the snapshot does not hold.

`install()` puts the methods of `LockingConnection` on
`ZODB.Connection.Connection`, once per process. A storage with early locks
calls it when it opens. Each patched method checks the storage of the
database of the connection first: for a storage without hot classes, and
for a historical connection (`DB.open(before=...)`), it does what the
method that it replaced does. `install` keeps the methods that it finds on
`Connection`, so a patch that another package made before stays in the
chain. `LockingConnection` is the same methods as a subclass, for a program
that makes its `DB` with `klass` itself.

Each connection has an owner of intent locks of its own. The intent locks
come in oid order. A load of a hot object below a hot object that the
transaction holds releases the locks of the transaction and takes them all
again in oid order, with the new one: when every serial that the
transaction read is unchanged, the load goes on; otherwise it raises
`ConflictError`, which ends the attempt. The transaction manager of the
connection then keeps the hot oids of the attempt as a hint, and the first
load of a hot object in its next transaction takes them all in oid order,
in one request. The next transaction uses the hint or drops it at its end,
so no lock and no hint outlives it. The hint is on the transaction manager,
not on the connection, because a retry of Zope can run on another
connection of the pool. `tpc_begin` gives the locks to the
transaction of the storage, and its end releases them. The end of a
transaction that did not commit through `tpc_begin` releases them too, with
an implicit or an explicit transaction manager, and so does the close of
the connection, which also turns its hot objects into ghosts.

A storage with `read_sets` above 0 samples that share of the transactions
of its connections: a sampled transaction sends its read set in its
extension, under the key `READ_SET`. `install_read_sets()` puts the methods
of `ReadSetConnection` on `ZODB.Connection.Connection`, once per process; a
writable storage with `read_sets` above 0 calls it when it opens. A
connection of a storage with `read_sets` at 0, a historical connection and
a connection of a read-only storage sample nothing, and their transactions
send nothing more.

The commit of a connection reads the states that its transaction wrote (ADR
0070). With a savepoint, the commit of a transaction stores its changes from
the savepoint storage. The stock `Connection` of ZODB closes that storage
before the vote, and then loads a ghost at the snapshot from before the
transaction until `afterCompletion`. So a data manager that reads in the
commit can get the old state of an object that the transaction changed, or
`ReadConflictError` for an object that it created. The commit also makes a
ghost of each blob that it stores, with or without a savepoint. A blob that
loads after that in the commit holds its file from before the transaction,
and the stock `tpc_finish` gives it the serial of the commit, so the next
transaction can append to the old file. `_install_commit_reads()`
puts the methods of `_CommitConnection` on `ZODB.Connection.Connection`, once
per process; each ZOE storage calls it when it opens, before `install()`. So
the methods of `LockingConnection` run the fix too. A connection whose class
replaces a method of the fix keeps the stock reads. On a release of ZODB that
the fix does not know, it changes nothing and logs one warning.
"""

import importlib.metadata
import logging
import random
import re
import threading

from persistent import Persistent
from ZODB._compat import _protocol, dumps
from ZODB.blob import Blob
from ZODB.Connection import Connection
from ZODB.mvccadapter import MVCCAdapterInstance
from ZODB.POSException import ConflictError, StorageTransactionError

__all__ = [
    "READ_SET",
    "LockingConnection",
    "ReadSetConnection",
    "hot_classes",
    "install",
    "install_read_sets",
    "read_sets_limit",
    "read_sets_rate",
]

logger = logging.getLogger(__name__)

# The classes that tier 1 merges in the vote (ADR 0042): the buckets, sets,
# trees and tree sets of each family of BTrees but `fs`, and `Length`. The
# lock hand-off serves them, so none of them is a hot class.
_TIER1 = re.compile(
    r"BTrees\.(?!fs)[A-Z]{2}BTree\.[A-Z]{2}(Bucket|Set|BTree|TreeSet)|BTrees\.Length\.Length"
)


def hot_classes(early_locks, classes):
    """Return the hot classes of a storage, as a frozenset of `module.name`,
    or None when `early_locks` is false.

    `classes` names the hot classes. A class of tier 1 raises `ValueError`.
    """
    if not early_locks:
        return None
    classes = frozenset(classes or ())
    for name in sorted(classes):
        if not re.fullmatch(r"[\w.]+\.\w+", name):
            raise ValueError(f"early-lock-classes: {name!r} is not module.name")
        if _TIER1.fullmatch(name):
            raise ValueError(
                f"early-lock-classes: tier 1 merges {name}, so it is never hot"
            )
    return classes


class _IntentOwners:
    """The owners of the early write-intent locks of a storage (ADR 0045).

    The storage has a default owner. A connection names an owner of its own
    with `new_intent_owner`, and binds it to its thread for its
    `tpc_begin` with `bind_intent_owner`. A subclass gives `_new_owner()`,
    which returns a new owner, `_take_intents(owner, oids)` and
    `_release_intents(owner)`. It calls `_init_intents()` before the first
    lock, and its `tpc_begin` adopts the locks of `_begin_owner()`.
    """

    def _init_intents(self):
        """Make the default owner, and the owner that each thread binds."""
        self._default_intents = self._new_owner()
        self._bound_intents = threading.local()

    def new_intent_owner(self):
        """Return a new owner of early write-intent locks."""
        return self._new_owner()

    def lock_intent(self, oids, owner=None):
        """Take the early write-intent lock of each oid of `oids`, in
        ascending order, and return the current serial of each one.

        Without `owner`, the locks belong to the default owner of the
        storage, and the next `tpc_begin` adopts them. An oid at or below an
        oid that the owner holds raises `StorageTransactionError` and takes
        nothing. A wait past the lock timeout raises `ConflictError`.
        """
        return self._take_intents(self._owner(owner), list(oids))

    def unlock_intent(self, owner=None):
        """Release every early write-intent lock of the owner."""
        self._release_intents(self._owner(owner))

    def bind_intent_owner(self, owner):
        """Make `owner` the owner of the intent locks that the next
        `tpc_begin` of the calling thread adopts, or the default owner again
        when `owner` is None."""
        self._bound_intents.owner = owner

    def _owner(self, owner):
        """Return `owner`, or the default owner when it is None."""
        return self._default_intents if owner is None else owner

    def _begin_owner(self):
        """Return the owner whose locks the next `tpc_begin` of the calling
        thread adopts: the owner that the thread bound, or the default."""
        return getattr(self._bound_intents, "owner", None) or self._default_intents


class _Intents:
    """The intent locks of one connection."""

    def __init__(self, storage):
        self.storage = storage
        self.owner = storage.new_intent_owner()
        # The serial of each hot oid that the transaction holds, as the grant
        # gave it.
        self.held = {}
        # The hot oids that the cache holds up to date: the transaction
        # loaded them or committed them.
        self.cached = set()
        # The oids that the transaction committed. The commit released their
        # locks, so until the end they load without a lock.
        self.committed = set()
        # True when the owner asked for a lock since the last end. A failed
        # request can keep a connection of a pool for the owner.
        self.asked = False

    def lock(self, connection, oid):
        """Take the intent lock of oid, and return its serial."""
        serial = self.held.get(oid)
        if serial is not None:
            return serial
        self.asked = True
        hint = None if self.held else _take_hint(connection, self.storage)
        if hint:
            # The attempt before ended on the order of its locks: take its
            # hot oids with this one, in oid order.
            return self._lock_all(sorted({*hint, oid}), oid)
        try:
            serials = self.storage.lock_intent([oid], self.owner)
        except StorageTransactionError:
            # An oid below a held one: take the whole set again in oid
            # order.
            return self._relock(connection, oid)
        self.held[oid] = serials[0]
        return serials[0]

    def _lock_all(self, wanted, oid):
        """Take the locks of `wanted`, in oid order, and return the serial
        of oid."""
        serials = self.storage.lock_intent(wanted, self.owner)
        self.held.update(zip(wanted, serials, strict=True))
        return self.held[oid]

    def _relock(self, connection, oid):
        """Release the locks of the transaction, and take them again in oid
        order with `oid`. Raise `ConflictError` when another transaction
        changed an object that the transaction read meanwhile, and keep the
        hot oids as the hint of the next transaction."""
        read = dict(self.held)
        self.held.clear()
        self.storage.unlock_intent(self.owner)
        wanted = sorted({*read, oid})
        granted = self._lock_all(wanted, oid)
        if any(self.held[held] != serial for held, serial in read.items()):
            _keep_hint(connection, self.storage, wanted)
            raise ConflictError(oid=oid)
        return granted

    def end(self, connection):
        """End the locks of a transaction: release the ones that no
        `tpc_begin` took, and turn the hot objects of the cache into
        ghosts, so the next transaction loads them again with the lock.

        The local state goes first: a failed release changes no state of
        the connection, and the drop of the owner on the server, or its end
        of connection, releases the locks.
        """
        self.held.clear()
        self.committed.clear()
        if self.cached:
            connection._cache.invalidate(list(self.cached))
            self.cached.clear()
        if not self.asked:
            return
        self.asked = False
        try:
            self.storage.unlock_intent(self.owner)
        except Exception:
            logger.warning(
                "the release of the intent locks of a connection failed",
                exc_info=True,
            )


# The attribute of a transaction manager that holds its retry hints: for
# each storage, by its id, the storage, the hot oids of the attempt that
# ended on the order of its locks, and the transaction of that attempt. On
# `transaction.manager`, a `threading.local`, the hints are those of the
# thread.
_HINTS = "_zoe_retry_hints"


def _current(manager):
    """Return the transaction of manager, or None when it has none."""
    try:
        return manager.get()
    except Exception:
        return None


def _keep_hint(connection, storage, oids):
    """Keep `oids` as the hint of the next transaction of the transaction
    manager of connection, on storage."""
    manager = connection.transaction_manager
    failed = _current(manager)
    if manager is None or failed is None:
        return
    hints = getattr(manager, _HINTS, None)
    if hints is None:
        hints = {}
        try:
            setattr(manager, _HINTS, hints)
        except AttributeError:
            return
    hints[id(storage)] = (storage, frozenset(oids), failed)


def _take_hint(connection, storage):
    """Return the hint of the transaction manager of connection on storage,
    and drop it, or None. The transaction that kept a hint never takes
    it."""
    manager = connection.transaction_manager
    hints = getattr(manager, _HINTS, None) if manager is not None else None
    entry = hints.get(id(storage)) if hints else None
    if entry is None or entry[0] is not storage:
        return None
    if entry[2] is _current(manager):
        return None
    del hints[id(storage)]
    return entry[1]


def _drop_hint(connection, storage, completed):
    """Drop the hint on storage at the end of a transaction that did not
    keep it: that transaction had its chance to use it."""
    manager = connection.transaction_manager
    hints = getattr(manager, _HINTS, None) if manager is not None else None
    entry = hints.get(id(storage)) if hints else None
    if entry is not None and entry[2] is not completed:
        del hints[id(storage)]


def _hot_storage(connection):
    """Return the storage of the database of connection and its hot
    classes, or (None, None) when it has none or the connection is
    historical."""
    db = connection._db
    storage = getattr(db, "storage", None) if db is not None else None
    classes = getattr(storage, "early_lock_classes", None)
    if not classes or connection.before is not None:
        return None, None
    return storage, classes


def _is_hot(obj, classes):
    """Tell if obj is of a class of classes. ZODB pickles the class of a
    record as its module and its name."""
    klass = type(obj)
    return f"{klass.__module__}.{klass.__name__}" in classes


def _intents(connection, storage):
    """Return the intents of connection on storage."""
    intents = connection.__dict__.get("_zoe_intents")
    if intents is None or intents.storage is not storage:
        intents = connection.__dict__["_zoe_intents"] = _Intents(storage)
    return intents


# The methods of `Connection` that `install` replaced, from the time of the
# install. Until then, the methods of ZODB.
_NAMES = (
    "setstate",
    "newTransaction",
    "afterCompletion",
    "tpc_begin",
    "tpc_finish",
    "close",
)
_replaced = {name: getattr(Connection, name) for name in _NAMES}


class LockingConnection(Connection):
    """A ZODB `Connection` that takes early write-intent locks of the hot
    classes of its storage."""

    def setstate(self, obj):
        storage, classes = (
            _hot_storage(self) if self.opened is not None else (None, None)
        )
        if not classes or obj._p_oid is None or not _is_hot(obj, classes):
            return _replaced["setstate"](self, obj)
        if _savepoint_of(self, obj) is not None:
            # The commit of the transaction runs, and its savepoint storage
            # holds the state of the object. That state does not come from
            # the store, so the load takes no lock.
            return _replaced["setstate"](self, obj)
        oid = obj._p_oid
        intents = _intents(self, storage)
        if oid in intents.committed:
            # The transaction committed the object, and the commit released
            # its lock. The stock load reads the snapshot of the connection.
            _replaced["setstate"](self, obj)
            # The end of the transaction makes a ghost of the object, so the
            # next transaction loads it again with the lock.
            intents.cached.add(oid)
            return None
        serial = intents.lock(self, oid)
        savepoint = self._savepoint_storage
        if savepoint is not None and oid in savepoint.index:
            # A savepoint holds a change of the transaction: the stock load
            # reads it, under the lock.
            return _replaced["setstate"](self, obj)
        # The record that was current at the grant, past the snapshot of the
        # transaction: no other transaction can commit it while the lock
        # holds.
        data = storage.loadSerial(oid, serial)
        self._load_count += 1
        self._reader.setGhostState(obj, data)
        obj._p_serial = serial
        self._cache.update_object_size_estimation(oid, len(data))
        obj._p_estimated_size = len(data)
        if isinstance(obj, Blob):
            obj._p_blob_uncommitted = None
            obj._p_blob_committed = storage.loadBlob(oid, serial)
        intents.cached.add(oid)
        return None

    def newTransaction(self, transaction, sync=True):
        intents = self.__dict__.get("_zoe_intents")
        if intents is not None:
            intents.end(self)
        return _replaced["newTransaction"](self, transaction, sync)

    def afterCompletion(self, transaction):
        # An explicit transaction manager calls no `newTransaction` here.
        intents = self.__dict__.get("_zoe_intents")
        if intents is not None:
            intents.end(self)
        storage, classes = _hot_storage(self)
        if classes:
            _drop_hint(self, storage, transaction)
        return _replaced["afterCompletion"](self, transaction)

    def tpc_begin(self, transaction):
        storage, classes = _hot_storage(self)
        if not classes:
            return _replaced["tpc_begin"](self, transaction)
        # The transaction of the storage adopts the locks of the connection,
        # and never those of the default owner of the storage: a connection
        # that took no lock binds its own owner, which holds none.
        intents = _intents(self, storage)
        storage.bind_intent_owner(intents.owner)
        try:
            return _replaced["tpc_begin"](self, transaction)
        finally:
            storage.bind_intent_owner(None)

    def tpc_finish(self, transaction):
        storage, classes = _hot_storage(self)
        if not classes:
            return _replaced["tpc_finish"](self, transaction)
        oids = [*self._modified, *self._creating]
        result = _replaced["tpc_finish"](self, transaction)
        intents = _intents(self, storage)
        # A data manager after the connection can load a committed object.
        # The load takes no lock: another transaction can hold the lock now,
        # and the serial of the grant is older than the commit.
        intents.committed.update(oids)
        # The cache holds the committed hot objects up to date, without a
        # lock: the next transaction loads them again with the lock.
        for oid in oids:
            intents.held.pop(oid, None)
            obj = self._cache.get(oid)
            if obj is not None and _is_hot(obj, classes):
                intents.cached.add(oid)
        return result

    def close(self, primary=True):
        # A connection joined to a transaction refuses the close, and keeps
        # its locks.
        intents = self.__dict__.get("_zoe_intents")
        if intents is not None and self._needs_to_join:
            intents.end(self)
        return _replaced["close"](self, primary)


_installed = False
_install_lock = threading.Lock()


def install():
    """Put the methods of `LockingConnection` on `ZODB.Connection.Connection`,
    once per process. The methods that it replaces are those that
    `Connection` has at this call."""
    global _installed
    with _install_lock:
        if _installed:
            return
        for name in _NAMES:
            _replaced[name] = getattr(Connection, name)
            setattr(Connection, name, LockingConnection.__dict__[name])
        _installed = True


# The read sets (ADR 0068, section 1).
#
# A sampled transaction sends its read set in the transaction extension,
# under the key `READ_SET`: each oid that the transaction read, with the
# serial that it read, 16 bytes a pair, in oid order. The read set holds
# oids and serials only: no user, no class and no pickle.
#
# The transaction reads most objects from the object cache of its
# connection, with no call of the connection. So the connection cannot
# count the reads. The cache of `persistent` keeps its live objects in a
# ring, and each access of an object moves it to the newest end. At the
# start of a sampled transaction, a mark goes to the newest end of the
# ring. At `tpc_begin`, each object after the mark is an object that the
# transaction read or loaded.

READ_SET = "zoe.read_set"

# The most pairs of one read set, the default of `read_sets_limit` and its
# most.
READ_SETS_LIMIT = 4000

# The most bytes of the pickled extension of a transaction that sends a
# read set. A longer extension goes without the read set.
_EXTENSION_BYTES = 65_535

# The oid of the mark. ZOE reserves this oid, so no record has it.
_MARK_OID = b"\xff" * 8

_Z64 = b"\0" * 8


def read_sets_rate(value):
    """Return the sampling rate of the read sets, a float from 0 to 1.

    `value` is a number, or None for 0: no transaction sends a read set.
    Another value raises `ValueError`.
    """
    if value is None:
        return 0.0
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"read_sets: {value!r} is not a number from 0 to 1")
    rate = float(value)
    if not 0.0 <= rate <= 1.0:
        raise ValueError(f"read_sets: {value!r} is not a number from 0 to 1")
    return rate


def read_sets_limit(value):
    """Return the most pairs of one read set, an int from 1 to 4,000.

    `value` is an int, or None for 4,000. Another value raises
    `ValueError`.
    """
    if value is None:
        return READ_SETS_LIMIT
    valid = (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 1 <= value <= READ_SETS_LIMIT
    )
    if not valid:
        raise ValueError(
            f"read_sets_limit: {value!r} is not a count of pairs from 1 to"
            f" {READ_SETS_LIMIT}"
        )
    return value


class _Mark(Persistent):
    """The mark of the start of a sampled transaction in the cache ring."""


class _Reads:
    """The read set of the transactions of one connection."""

    def __init__(self, rate, limit):
        self.rate = rate
        self.limit = limit
        self.mark = None

    def begin(self, connection):
        """Remove the mark of the transaction before. Draw the sample of the
        new transaction, and put a new mark when it is sampled."""
        self.end(connection)
        if random.random() >= self.rate:
            return
        mark = _Mark()
        mark._p_oid = _MARK_OID
        mark._p_jar = connection
        connection._cache[_MARK_OID] = mark
        self.mark = mark

    def end(self, connection):
        """Remove the mark from the cache."""
        mark, self.mark = self.mark, None
        if mark is None:
            return
        try:
            del connection._cache[_MARK_OID]
        except KeyError:
            pass

    def pairs(self, connection):
        """Return the read set of the transaction as bytes, or None when the
        transaction is not sampled, the cache turned the mark into a ghost,
        or the read set holds more pairs than the limit."""
        mark = self.mark
        if mark is None or mark._p_status == "ghost":
            # A ghost mark: the start of the transaction is lost.
            return None
        items = connection._cache.lru_items()
        place = len(items) - 1
        while place >= 0 and items[place][0] != _MARK_OID:
            place -= 1
        read = {}
        for oid, obj in items[place + 1 :]:
            serial = obj._p_serial
            if serial != _Z64:
                read[oid] = serial
        if len(read) > self.limit:
            return None
        return b"".join(oid + read[oid] for oid in sorted(read))


def _reads(connection):
    """Return the read sets of `connection`, or None when it samples
    nothing: its storage has `read_sets` at 0 or is read-only, or the
    connection is historical."""
    reads = connection.__dict__.get("_zoe_reads")
    if reads is not None:
        return reads
    db = connection._db
    storage = getattr(db, "storage", None) if db is not None else None
    rate = getattr(storage, "read_sets", 0.0) or 0.0
    if rate <= 0.0 or connection.before is not None or storage.isReadOnly():
        return None
    limit = getattr(storage, "read_sets_limit", READ_SETS_LIMIT)
    reads = connection.__dict__["_zoe_reads"] = _Reads(rate, limit)
    return reads


# The methods of `Connection` that `install_read_sets` replaced, from the
# time of the install. Until then, the methods of ZODB.
_READ_NAMES = ("newTransaction", "tpc_begin", "close")
_read_replaced = {name: getattr(Connection, name) for name in _READ_NAMES}


class ReadSetConnection(Connection):
    """A ZODB `Connection` that sends the read set of a sampled transaction
    in its extension.

    `tpc_begin` gives the storage a copy of the extension of the
    transaction with the read set, and leaves the extension of the
    transaction as it is: another connection of the transaction, or a retry
    of it, does not see the read set of this one.
    """

    def newTransaction(self, transaction, sync=True):
        result = _read_replaced["newTransaction"](self, transaction, sync)
        reads = _reads(self)
        if reads is not None:
            reads.begin(self)
        return result

    def tpc_begin(self, transaction):
        reads = self.__dict__.get("_zoe_reads")
        pairs = None
        if reads is not None:
            pairs = reads.pairs(self)
            reads.end(self)
        if pairs is None:
            return _read_replaced["tpc_begin"](self, transaction)
        given = transaction.extension
        extension = dict(given)
        extension[READ_SET] = pairs
        if len(dumps(extension, _protocol)) > _EXTENSION_BYTES:
            return _read_replaced["tpc_begin"](self, transaction)
        transaction.extension = extension
        try:
            return _read_replaced["tpc_begin"](self, transaction)
        finally:
            transaction.extension = given

    def close(self, primary=True):
        reads = self.__dict__.get("_zoe_reads")
        if reads is not None:
            reads.end(self)
        return _read_replaced["close"](self, primary)


_read_installed = False


def install_read_sets():
    """Put the methods of `ReadSetConnection` on `ZODB.Connection.Connection`,
    once per process. The methods that it replaces are those that
    `Connection` has at this call."""
    global _read_installed
    with _install_lock:
        if _read_installed:
            return
        for name in _READ_NAMES:
            _read_replaced[name] = getattr(Connection, name)
            setattr(Connection, name, ReadSetConnection.__dict__[name])
        _read_installed = True


# The reads of a commit (ADR 0070).
#
# `commit` of a connection with a savepoint takes one more savepoint, whose
# garbage collection of the cache can make ghosts of objects that the
# transaction wrote. Their state is then only in the savepoint storage.
# `_commit_savepoint` stores the changes from it into the storage, and the
# stock method closes it at its end. Until `afterCompletion`, the connection
# loads a ghost at the snapshot from before the transaction.
#
# The fix keeps the savepoint storage open until the end of the commit. In
# the commit, `setstate` loads from it each object that it holds, but a
# blob, and `get` reads from it the oids that it holds. At the end of
# `tpc_finish`, the fix makes a ghost of each blob that the commit stored,
# with or without a savepoint. When the commit kept a savepoint storage, the
# fix then closes it and moves the connection to the snapshot of its own
# commit, as `newTransaction` does at `afterCompletion`. A commit without a
# savepoint does not move the snapshot. The fix applies only to a connection
# on ZODB's `MVCCAdapter` whose class takes the methods of the fix from
# `Connection`: a storage that is an `IMVCCStorage` itself, and a class that
# replaces a method of the fix, keep the stock behaviour.

# The key of the savepoint storage that a commit keeps, in the `__dict__` of
# the connection.
_SAVEPOINT = "_zoe_savepoint"

# The releases of ZODB whose `Connection` and `MVCCAdapterInstance` the fix
# read.
_ZODB_RELEASES = ("6.0", "6.0.1", "6.1", "6.2", "6.3", "6.4", "6.5", "6.5.1")


def _zodb_version():
    """Return the version of the installed ZODB, or None when the metadata
    does not give it."""
    try:
        return importlib.metadata.version("ZODB")
    except importlib.metadata.PackageNotFoundError:
        return None


def _known_zodb(version):
    """Tell if `version` is a release of ZODB that the fix read."""
    return version in _ZODB_RELEASES


def _kept_store(connection, oid):
    """Return the savepoint storage that the commit of connection keeps,
    when it holds oid, or None.

    The kept storage serves only while the connection is in a transaction.
    """
    store = connection.__dict__.get(_SAVEPOINT)
    if store is None or connection._needs_to_join or oid not in store.index:
        return None
    return store


def _savepoint_of(connection, obj):
    """Return the savepoint storage that the commit of connection keeps,
    when it holds the state of obj, or None.

    A blob loads from the storage: the commit gave the file of the blob to
    the storage, so the savepoint storage does not have it.
    """
    if isinstance(obj, Blob):
        return None
    return _kept_store(connection, obj._p_oid)


def _from_store(connection, store, method, *args):
    """Call method on connection with args. When store is not None, the
    method reads store as the storage of the connection: the stock methods
    load through `_storage`."""
    if store is None:
        return method(connection, *args)
    storage = connection._storage
    connection._storage = store
    try:
        return method(connection, *args)
    finally:
        connection._storage = storage


def _keep_open():
    """Do nothing: the close of a savepoint storage that a commit keeps."""


def _release(connection):
    """Close the savepoint storage that the commit of connection keeps, and
    return it, or None when the commit kept none."""
    store = connection.__dict__.pop(_SAVEPOINT, None)
    if store is not None:
        del store.close
        store.close()
    return store


def _adapted(connection):
    """Tell if connection reads through ZODB's `MVCCAdapter`."""
    return isinstance(connection._normal_storage, MVCCAdapterInstance)


def _runs_fix(connection):
    """Tell if the class of connection takes each method of the fix from
    `Connection`. A class that replaces one can skip the fix in it, and then
    never closes a savepoint storage that its commit keeps."""
    klass = type(connection)
    return all(
        getattr(klass, name) is getattr(Connection, name) for name in _COMMIT_NAMES
    )


def _stored_blobs(connection):
    """Return the oids of the blobs in the cache of connection that its
    commit stores. Return none when connection does not run the fix."""
    if not (_adapted(connection) and _runs_fix(connection)):
        return []
    cache = connection._cache
    return [
        oid
        for oids in (connection._modified, connection._creating)
        for oid in oids
        if isinstance(cache.get(oid), Blob)
    ]


def _read_commit(connection):
    """Move connection to the snapshot of its own commit, in the commit."""
    cache = connection._cache
    # This is the poll of the stock `newTransaction` and the drop of its
    # invalidations, without the call. The early locks and the read sets end
    # the transaction at its end, as without the fix.
    invalidated = connection._storage.poll_invalidations()
    if invalidated is None:
        invalidated = cache.cache_data.copy()
    cache.invalidate(invalidated)


# The methods of `Connection` that `_install_commit_reads` replaced, from
# the time of the install. Until then, the methods of ZODB, or None for a
# method that the installed ZODB does not have. `_commit_savepoint` keeps
# the savepoint storage, and `tpc_finish`, `tpc_abort` and `abort` release
# it, so the install puts `_commit_savepoint` last.
_COMMIT_NAMES = (
    "setstate",
    "get",
    "__getitem__",
    "tpc_finish",
    "tpc_abort",
    "abort",
    "_commit_savepoint",
)
_commit_replaced = {name: getattr(Connection, name, None) for name in _COMMIT_NAMES}


class _CommitConnection(Connection):
    """A ZODB `Connection` whose commit reads the states that its
    transaction wrote."""

    def _commit_savepoint(self, transaction):
        if _adapted(self) and _runs_fix(self):
            _release(self)
            store = self._savepoint_storage
            # The stock method closes the savepoint storage at its end. This
            # close does nothing, so the storage stays open until the end of
            # the commit.
            store.close = _keep_open
            self.__dict__[_SAVEPOINT] = store
        return _commit_replaced["_commit_savepoint"](self, transaction)

    def setstate(self, obj):
        store = _savepoint_of(self, obj)
        return _from_store(self, store, _commit_replaced["setstate"], obj)

    def get(self, oid):
        store = _kept_store(self, oid)
        return _from_store(self, store, _commit_replaced["get"], oid)

    def __getitem__(self, oid):
        store = _kept_store(self, oid)
        return _from_store(self, store, _commit_replaced["__getitem__"], oid)

    def tpc_finish(self, transaction):
        # The commit makes a ghost of each blob that it stores. A blob that
        # loads after that, in the commit, holds its file from before the
        # transaction, and the stock method gives it the serial of the
        # commit. So each of these blobs becomes a ghost again.
        blobs = _stored_blobs(self)
        try:
            result = _commit_replaced["tpc_finish"](self, transaction)
        finally:
            store = _release(self)
        self._cache.invalidate(blobs)
        if store is not None:
            # A data manager after the connection reads the commit.
            _read_commit(self)
        return result

    def tpc_abort(self, transaction):
        # The stock method can load an object again: it must not read the
        # savepoint storage.
        _release(self)
        return _commit_replaced["tpc_abort"](self, transaction)

    def abort(self, transaction):
        _release(self)
        return _commit_replaced["abort"](self, transaction)


_commit_installed = False


def _install_commit_reads():
    """Put the methods of `_CommitConnection` on `ZODB.Connection.Connection`,
    once per process. The methods that it replaces are those that
    `Connection` has at this call.

    On a release of ZODB that the fix did not read, change nothing and log
    one warning.
    """
    global _commit_installed
    with _install_lock:
        if _commit_installed:
            return
        _commit_installed = True
        version = _zodb_version()
        if not _known_zodb(version):
            logger.warning(
                "ZODB %s is not a release that zoe.zodb read (%s): it leaves the"
                " Connection of ZODB as it is, so a data manager that reads in a"
                " commit can read the state from before the transaction (ADR 0070)",
                version or "of an unknown version",
                ", ".join(_ZODB_RELEASES),
            )
            return
        for name in _COMMIT_NAMES:
            _commit_replaced[name] = getattr(Connection, name)
            setattr(Connection, name, _CommitConnection.__dict__[name])
