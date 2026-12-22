"""The bases that the modules of `zoe.plone` share.

- `EntryMapping` is the base of the persistent mappings whose fields merge
  at the vote: `history.WorkflowHistory` and
  `properties.PrincipalProperties`. Each class that the store keeps stays
  in its own module, with its own name.
- `Observer` is the base of the data managers that write nothing
  themselves: the rows of `locking` and the moved registries of
  `registry_ops`.
- `has_namespaces(jar)` tells if the storage of a connection has KV
  namespaces.
- `open_storage(db)` gives the storage of an open database, and None for a
  closed one. `closed_databases(db)` names the closed databases of a group.
- `open_connection(db)` opens a connection, also after a database of the
  group closed. `private_connection(db)` opens one with a transaction
  manager of its own.
- `again_after_close(db, call)` calls a function again when the close of a
  database of the group stopped it. `has_ended(connection)` tells that such
  a close ends a connection, and `guarded_commit(connection)` commits only
  when none does.

This module needs no Plone.
"""

import contextlib
import sys
from collections.abc import MutableMapping

import transaction
import transaction.interfaces
import zope.interface
from persistent import Persistent
from ZODB.POSException import StorageError, Unsupported

import zoe.kv


class EntryMapping(Persistent, MutableMapping):
    """A persistent mapping whose state is the mapping itself.

    So each key is a field of the record, and the merge policy can give a
    strategy to each one. `__setstate__` interns the keys, as
    `Persistent.__setstate__` does, so the record of a client that loads
    the mapping and writes it again is the record of the store. A change
    of an item marks the object as changed.
    """

    def __init__(self, items=()):
        self._entries = dict(items)

    def __getstate__(self):
        return dict(self._entries)

    def __setstate__(self, state):
        entries = {
            (sys.intern(key) if type(key) is str else key): value
            for key, value in state.items()
        }
        self.__dict__.clear()
        self.__dict__["_entries"] = entries

    def __getitem__(self, key):
        return self._entries[key]

    def __setitem__(self, key, value):
        self._entries[key] = value
        self._p_changed = True

    def __delitem__(self, key):
        del self._entries[key]
        self._p_changed = True

    def __iter__(self):
        return iter(self._entries)

    def __len__(self):
        return len(self._entries)

    def __contains__(self, key):
        return key in self._entries

    def __repr__(self):
        return f"<{type(self).__name__} of {sorted(map(repr, self._entries))}>"


def has_namespaces(jar):
    """Tell if the storage of the database of the connection `jar` has KV
    namespaces."""
    try:
        zoe.kv._storage_of(jar.db())
    except Unsupported:
        return False
    return True


def open_storage(db):
    """Return the storage of the database `db`, or None when `db` is None or
    closed.

    A closed database stays in the `databases` of its group. `DB.close()`
    first gives the object an attribute `close` of its own. At its end, it
    deletes the attribute `storage` of the object. The class `ZODB.DB` has an
    attribute `storage` too, a text. So read the attributes of the object,
    and not those of its class. A database counts as closed from the start of
    its close, so before the close can fail a read."""
    if db is None:
        return None
    own = vars(db)
    return None if "close" in own else own.get("storage")


def closed_databases(db):
    """Return the names of the closed databases of the group of `db`. A
    closed `db` is one of them, although its close empties its
    `databases`."""
    group = {db.database_name: db, **db.databases}
    return {name for name, each in group.items() if open_storage(each) is None}


def open_connection(db, manager=None):
    """Open a connection of `db` with the transaction manager `manager`, or
    with that of the thread.

    The close of another database of the group also ends each connection that
    was joined with a connection of that database. The pool of `db` keeps
    such a connection. Its open raises `AttributeError` and takes it out of
    the pool, so then open the next one."""
    for _ in range(db.getPoolSize()):
        try:
            return db.open(transaction_manager=manager)
        except AttributeError:
            if open_storage(db) is None:
                raise
    return db.open(transaction_manager=manager)


def again_after_close(db, call, *args):
    """Return `call(*args)`, which reads databases of the group of `db`.

    The close of a database in another thread also ends the connections that
    are joined with a connection of it, so it can fail the call. Then call it
    again: it finds that database closed. Another error goes to the caller,
    and so does each error when `db` itself is closed."""
    while True:
        closed = closed_databases(db)
        try:
            return call(*args)
        except Exception:
            if open_storage(db) is None or closed_databases(db) <= closed:
                raise


def has_ended(connection):
    """Tell if the close of a database ended `connection`, or ends it now: a
    connection that is joined with it is one of a closed database."""
    joined = list(connection.connections.values())
    return any(open_storage(each.db()) is None for each in joined)


@contextlib.contextmanager
def private_connection(db):
    """Open a connection of `db` with a transaction manager of its own, so
    that its transactions are not those of the thread. Yield the connection
    and the manager. At the end, abort the transaction of the manager and
    close the connection."""
    manager = transaction.TransactionManager()
    connection = open_connection(db, manager)
    try:
        yield connection, manager
    finally:
        manager.abort()
        connection.close()


@zope.interface.implementer(transaction.interfaces.IDataManager)
class Observer:
    """A data manager of one transaction of one connection that writes
    nothing itself.

    It joins the transaction, so that a rollback to a savepoint and the end
    of the transaction reach it. A transaction that is not active, as in an
    after-commit hook, takes no data manager: `joined` is then false, and
    the end of the transaction does not reach it.

    Before each savepoint, it calls `write_back`, which stages what changed
    in place. A rollback to a savepoint calls `rollback`, and the end of the
    transaction calls `end`. A subclass gives the three, and `sort_prefix`,
    the start of its sort key.
    """

    sort_prefix = "zoe.plone"

    def __init__(self, jar, txn):
        self.transaction_manager = jar.transaction_manager
        self.transaction = txn
        self._jar = jar
        try:
            txn.join(self)
        except ValueError:
            self.joined = False
        else:
            self.joined = True

    def flush_before_savepoint(self, namespace):
        """Call `write_back` before each savepoint of the writes of the
        `zoe.kv.Namespace` `namespace`, so that the savepoint keeps what it
        stages, whatever the order in which the two joined the
        transaction."""
        writes = namespace._staged(create=True)
        writes.flush_before_savepoint(self.write_back)

    def write_back(self):
        """Stage what changed in place."""

    def rollback(self):
        """Drop what the transaction decoded."""

    def end(self):
        """Forget the transaction."""

    # IDataManager

    def abort(self, txn):
        self.end()

    def tpc_begin(self, txn):
        pass

    def commit(self, txn):
        pass

    def tpc_vote(self, txn):
        pass

    def tpc_finish(self, txn):
        self.end()

    def tpc_abort(self, txn):
        self.end()

    def sortKey(self):
        return f"{self.sort_prefix}:{id(self)}"

    def savepoint(self):
        self.write_back()
        return _Savepoint(self)


@zope.interface.implementer(transaction.interfaces.IDataManagerSavepoint)
class _Savepoint:
    """A savepoint of an `Observer`: its rollback calls `rollback` of the
    observer."""

    def __init__(self, observer):
        self._observer = observer

    def rollback(self):
        self._observer.rollback()


class _Guard(Observer):
    """The check of `guarded_commit`. Its sort key makes it vote last."""

    sort_prefix = "~zoe.plone"

    def tpc_vote(self, txn):
        if has_ended(self._jar):
            raise StorageError("a database closed during the transaction")


def guarded_commit(connection):
    """Commit the current transaction of `connection`, for a caller that
    deletes the key of a queue with the work of the key. Raise an error, and
    commit nothing, when `connection` ends before the end of the votes.

    The close of a database aborts the transaction of each connection that it
    ends, also in another thread. A write after the abort goes to the next
    transaction of the manager. So without this check, a commit can delete
    the key without the work."""
    txn = connection.transaction_manager.get()
    _Guard(connection, txn)
    txn.commit()
