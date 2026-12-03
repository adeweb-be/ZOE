"""The outbox of a ZOE store (prototype of ADR 0064).

`put(connection, topic, payload)` stages a message in the current
transaction of `connection`. The message commits with the transaction and
goes with its abort. `Consumer(storage, topic, name)` reads the messages of
`topic` after its position, and `acknowledge(tid)` moves its position.

The storage is a `zoe.Storage`: `outbox_supported()` of the storage tells.
Another storage raises `ZODB.POSException.Unsupported`.
"""

import weakref

import transaction.interfaces
import zope.interface
from ZODB.Connection import TransactionMetaData
from ZODB.POSException import Unsupported

__all__ = ["Consumer", "put", "supported"]

# The data manager of the messages of the current transaction of each
# connection.
_managers = weakref.WeakKeyDictionary()


def _bytes(value, what):
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bytes):
        return value
    raise TypeError(f"a {what} is bytes or a str, not {type(value).__name__}")


def supported(storage):
    """Tell if `storage` has the outbox."""
    check = getattr(storage, "outbox_supported", None)
    return check is not None and bool(check())


def _storage_of(connection):
    storage = connection.db().storage
    if not supported(storage):
        raise Unsupported(f"{type(storage).__name__} has no outbox")
    return storage


def put(connection, topic, payload):
    """Stage the message `payload` on `topic` in the current transaction of
    `connection`."""
    topic = _bytes(topic, "topic")
    payload = _bytes(payload, "payload")
    storage = _storage_of(connection)
    txn = connection.transaction_manager.get()
    manager = _managers.get(connection)
    if manager is None or manager.transaction is not txn:
        manager = _Manager(storage, connection, txn)
        txn.join(manager)
        _managers[connection] = manager
    manager.messages.append((topic, payload))


@zope.interface.implementer(transaction.interfaces.IDataManager)
class _Manager:
    """The data manager of the messages of one transaction of a
    connection. At the commit it stages them in the storage transaction of
    the connection, or in one of its own."""

    def __init__(self, storage, connection, txn):
        self.transaction_manager = connection.transaction_manager
        self.transaction = txn
        self._storage = storage
        self._connection = connection
        self._meta = None
        self.messages = []

    def _end(self):
        if _managers.get(self._connection) is self:
            del _managers[self._connection]

    def abort(self, txn):
        self.messages.clear()
        self._end()

    def tpc_begin(self, txn):
        pass

    def commit(self, txn):
        if not self.messages:
            return
        try:
            meta = txn.data(self._connection)
        except KeyError:
            meta = None
        if meta is None:
            meta = TransactionMetaData(txn.user, txn.description, txn.extension)
            self._storage.tpc_begin(meta)
            self._meta = meta
        for topic, payload in self.messages:
            self._storage.outbox_put(topic, payload, meta)

    def tpc_vote(self, txn):
        if self._meta is not None:
            self._storage.tpc_vote(self._meta)

    def tpc_finish(self, txn):
        try:
            if self._meta is not None:
                self._storage.tpc_finish(self._meta)
        finally:
            self._meta = None
            self._end()

    def tpc_abort(self, txn):
        try:
            if self._meta is not None:
                self._storage.tpc_abort(self._meta)
        finally:
            self._meta = None
            self.messages.clear()
            self._end()

    def sortKey(self):
        # After the connection, whose key is the key of its storage.
        return f"{self._storage.sortKey()}:zoe.outbox:{id(self)}"

    def savepoint(self):
        return _Savepoint(self, len(self.messages))


@zope.interface.implementer(transaction.interfaces.IDataManagerSavepoint)
class _Savepoint:
    def __init__(self, manager, count):
        self._manager = manager
        self._count = count

    def rollback(self):
        del self._manager.messages[self._count :]


class Consumer:
    """The consumer `name` of `topic` on `storage`. The constructor
    subscribes it: a new consumer starts at the last published tid."""

    def __init__(self, storage, topic, name):
        if not supported(storage):
            raise Unsupported(f"{type(storage).__name__} has no outbox")
        self.storage = storage
        self.topic = _bytes(topic, "topic")
        self.name = _bytes(name, "name")
        self.position = storage.outbox_subscribe(self.topic, self.name)

    def read(self, limit=1000):
        """Return the messages after the position: a list of `(tid, index,
        payload)`, in commit order."""
        return self.storage.outbox_read(self.topic, self.name, None, limit)

    def acknowledge(self, tid):
        """Move the position to `tid`."""
        self.position = self.storage.outbox_acknowledge(self.topic, self.name, tid)
        return self.position
