"""The guard of a stock registry of plone.registry (ADR 0050).

In a store with namespaces, `install_guard()` makes each stock registry
call `readCurrent` on the roots of its trees when code reads its records.
The move of `zoe.plone.registry_ops` empties those roots, so a write that
began before a move conflicts, and a write of an attribute of the registry
object does not. `configure.zcml` installs the guard whenever `zoe.plone`
loads. `zoe.plone.registry` gives these names.
"""

import threading
import weakref

import transaction.interfaces
from plone.registry.registry import Registry, _Records

from zoe.plone._bases import has_namespaces

__all__ = ["install_guard", "uninstall_guard"]

# The stock property `records` while the guard is installed.
_guard = {}
# The lock of `install_guard()` and `uninstall_guard()`.
_install_lock = threading.Lock()

# Whether the storage of each database has namespaces.
_namespaces = weakref.WeakKeyDictionary()

# The volatile attribute of a registry that holds its last check:
# `(transaction, _fields, oid of _fields, _values, oid of _values, whole)`.
# `whole` tells if the guard read the registry object current too. Each
# connection has its own registry object, so its own check.
_CHECK = "_v_zoe_registry_guard"


def _has_namespaces(jar):
    """Tell if the storage of the database of `jar` has namespaces."""
    db = jar.db()
    found = _namespaces.get(db)
    if found is None:
        found = _namespaces[db] = has_namespaces(jar)
    return found


def install_guard():
    """Make each stock registry in a store with namespaces call
    `readCurrent` on the roots of its trees when code reads its records. A
    second call does nothing. The replacement keeps the stock property,
    so a read that runs while `uninstall_guard()` runs ends with it.

    A page of Plone reads `records` some hundred times. So the property
    itself compares the last check, and calls `_read_current` only when a
    condition of that check fails."""
    from zoe.plone.registry_ops import MovedRecords

    with _install_lock:
        if _guard:
            return
        stock = Registry.__dict__["records"]

        def records(self):
            found = self._records
            if type(found) is not _Records:
                # The stock property also migrates old records.
                found = stock.fget(self)
                if isinstance(found, MovedRecords):
                    return found
            check = self.__dict__.get(_CHECK)
            if check is not None:
                txn, fields, fields_oid, values, values_oid, whole = check
                jar = self._p_jar
                if (
                    jar is not None
                    and found._fields is fields
                    and found._values is values
                    and fields._p_oid == fields_oid
                    and values._p_oid == values_oid
                    and not fields._p_changed
                    and not values._p_changed
                ):
                    read = jar._readCurrent
                    if (
                        fields_oid in read
                        and values_oid in read
                        and (not whole or self._p_oid in read or self._p_changed)
                        and _transaction(jar) is txn
                    ):
                        return found
            _read_current(self, found)
            return found

        _guard["records"] = stock
        Registry.records = property(records, doc=stock.__doc__)


def uninstall_guard():
    """Put the stock property `records` back."""
    with _install_lock:
        if _guard:
            Registry.records = _guard.pop("records")


def _holds_its_bucket(tree):
    """Tell if the loaded `tree` keeps its keys in its own state: an empty
    tree, or a tree of one bucket. A write of a record then writes the
    root itself."""
    state = tree.__getstate__()
    return state is None or len(state) == 1


def _transaction(jar):
    """Return the current transaction of `jar`, or None."""
    try:
        return jar.transaction_manager.get()
    except transaction.interfaces.NoTransaction:
        return None


def _read_current(registry, records):
    """Call `readCurrent` on the roots of `_fields` and `_values` of the
    stock `records` of `registry`, when it is in a store with namespaces.
    A move empties these roots, so a write that began before the move
    conflicts. A write of an attribute of the registry object does not.

    A root that keeps its own keys is written by each write of a record,
    and a resolution of a conflict could then merge the write into the
    trees that the move left. So for such a root, the guard calls
    `readCurrent` on the registry object too, which the move writes.

    The property `records` does not call this function when it checked the
    same roots in the current transaction, the roots are still read
    current and unchanged, and the registry object is still read current
    or changed, if the check read it. It then loads no tree and reads no
    state. A savepoint that stores an object takes it out of the objects
    read current, and a rollback does not put it back. So after such a
    rollback, the guard checks again."""
    jar = registry._p_jar
    if jar is None or registry._p_oid is None:
        return
    if not _has_namespaces(jar):
        return
    trees = (records._fields, records._values)
    whole = False
    for tree in trees:
        if tree._p_jar is not jar or tree._p_oid is None:
            # A tree that is not stored yet.
            whole = True
            continue
        # A ghost has no serial yet.
        tree._p_activate()
        if tree._p_oid not in jar._readCurrent:
            jar.readCurrent(tree)
        if _holds_its_bucket(tree):
            whole = True
    if whole and registry._p_oid not in jar._readCurrent:
        jar.readCurrent(registry)
    txn = _transaction(jar)
    if txn is not None:
        fields, values = trees
        check = (txn, fields, fields._p_oid, values, values._p_oid, whole)
        setattr(registry, _CHECK, check)
