"""The transactional outbox of a ZOE store (ADR 0064).

A message is a topic and a payload. `put(connection, topic, payload)`
stages a message in the current transaction of the connection: the
message commits or aborts with the transaction. It names work for
another process, such as a mail to send or a document to index, and
carries no data: its payload is at most 1 MiB. A transaction holds at most
1,000 messages and 1 MiB of payloads in all.

`Consumer(storage, topic, name)` is a named consumer of one topic. It
subscribes once, then reads the messages after its position, handles them,
and acknowledges the tid of the last message that it handled. After a
crash it reads from its position again. So it gets each message at least
once, in commit order. A read gives whole transactions only, so an
acknowledgement passes no message that the consumer did not read. A
message goes when every live consumer of its topic passed it.

The storage is a `zoe.Storage`, or a `zoe.zeo.ClientStorage` whose server
accepted the extension `outbox`: `outbox_supported()` of the storage
tells. Another storage, a `DemoStorage` too, raises
`ZODB.POSException.Unsupported`.

A topic and the name of a consumer are a str, or the bytes of its UTF-8
text, of 1 to 255 bytes. A payload is bytes. A tid is 8 bytes.

`put` runs on the thread that uses the connection, as a write of `zoe.kv`
does. Its data manager stages the messages at the commit, in the storage
transaction of the connection, so they commit in one write with the
objects of the transaction. When the connection began none, because it
changed no object, the messages go to the storage transaction of the
namespace writes of `zoe.kv`, or else to a storage transaction of their
own. The data manager supports savepoints.

The methods of `Consumer` run on any thread. Each one is one call of the
storage. Two threads that read one consumer at once can get the same
messages, which a delivery at least once allows.
"""

import weakref

import transaction.interfaces
import zope.interface
from ZODB.Connection import TransactionMetaData
from ZODB.DemoStorage import DemoStorage
from ZODB.POSException import Unsupported

from zoe import kv

__all__ = ["MAX_NAME", "MAX_PAYLOAD", "READ_LIMIT", "Consumer", "put"]

#: The longest topic or name of a consumer, in bytes.
MAX_NAME = 255

#: The longest payload of a message, in bytes.
MAX_PAYLOAD = 1 << 20

#: The highest `limit` of a read.
READ_LIMIT = 1000

# The data manager of the messages of the current transaction of each
# connection.
_managers = weakref.WeakKeyDictionary()


def _storage(storage):
    """Return `storage` when it has the outbox, else raise `Unsupported`."""
    supported = getattr(storage, "outbox_supported", None)
    if isinstance(storage, DemoStorage) or supported is None or not supported():
        raise Unsupported(
            f"{type(storage).__name__} has no outbox: use zoe.Storage,"
            " or zoe.zeo.ClientStorage with a server that accepts outbox"
        )
    return storage


def _name(value, what):
    """Return a topic or the name of a consumer as bytes: a str gives its
    UTF-8 bytes. Raise `TypeError` for another type, and `ValueError` for
    0 or more than `MAX_NAME` bytes."""
    if isinstance(value, str):
        value = value.encode("utf-8")
    elif not isinstance(value, bytes):
        raise TypeError(f"{what} is a str or bytes, not {type(value).__name__}")
    if not 1 <= len(value) <= MAX_NAME:
        raise ValueError(f"{what} is 1 to {MAX_NAME} bytes")
    return value


def put(connection, topic, payload):
    """Stage the message `payload` on `topic` in the current transaction of
    `connection`. The message commits or aborts with the transaction, and
    the messages of a transaction keep the order of the calls. A payload
    that is not bytes raises `TypeError`, and one longer than
    `MAX_PAYLOAD` raises `ValueError`. A transaction holds at most 1,000
    messages and 1 MiB of payloads in all: the commit of a transaction
    past either bound raises `StorageError`, and nothing of it commits."""
    storage = _storage(connection.db().storage)
    topic = _name(topic, "a topic")
    if not isinstance(payload, bytes):
        raise TypeError(f"a payload is bytes, not {type(payload).__name__}")
    if len(payload) > MAX_PAYLOAD:
        raise ValueError(f"a payload is at most {MAX_PAYLOAD} bytes")
    txn = connection.transaction_manager.get()
    messages = _managers.get(connection)
    if messages is None or messages.transaction is not txn:
        messages = _Messages(storage, connection, txn)
        _managers[connection] = messages
        txn.join(messages)
    messages.add(topic, payload)


class Consumer:
    """The consumer `name` of `topic` of the outbox of `storage`."""

    def __init__(self, storage, topic, name):
        self._storage = _storage(storage)
        self.topic = _name(topic, "a topic")
        self.name = _name(name, "the name of a consumer")

    def __repr__(self):
        return f"<Consumer {self.name!r} of {self.topic!r}>"

    def subscribe(self):
        """Subscribe the consumer, and return its position: the tid of the
        last transaction whose messages it passed. A new consumer starts at
        the last commit, so it gets the messages of the later commits. A
        live consumer keeps its position. A dropped consumer becomes live
        again at the last commit, and the storage logs a warning."""
        return self._storage.outbox_subscribe(self.topic, self.name)

    def read(self, after=None, limit=READ_LIMIT):
        """Return the messages after `after`, a tid, or after the position
        of the consumer: a list of `(tid, index, payload)`, in commit order,
        in whole transactions only. It gives the messages of the first
        transaction whole, also when they pass `limit`, then the messages of
        each next transaction while the count stays at or below `limit` and
        `READ_LIMIT`, and the payloads at or below 1 MiB. A read does not
        wait and does not move the position. A consumer that does not exist
        raises `ValueError`, and a dropped one
        `zoe.storage.ConsumerDropped`."""
        return self._storage.outbox_read(self.topic, self.name, after, limit)

    def acknowledge(self, tid):
        """Move the position of the consumer to `tid`, the tid of the last
        message that it handled, and return the position. The position
        never goes back. The position is durable when the call returns."""
        return self._storage.outbox_acknowledge(self.topic, self.name, tid)

    def unsubscribe(self):
        """Remove the consumer. Its messages go when no other live consumer
        of the topic holds them."""
        self._storage.outbox_unsubscribe(self.topic, self.name)


@zope.interface.implementer(transaction.interfaces.IDataManager)
class _Messages:
    """The messages of one transaction of one connection.

    It is a data manager of the transaction. Its messages go to the storage
    transaction of the connection, to the one of the namespace writes of
    `zoe.kv`, or to a storage transaction of its own.
    """

    def __init__(self, storage, connection, txn):
        self.transaction_manager = connection.transaction_manager
        self.transaction = txn
        self._storage = storage
        self._connection = connection
        # The topic and the payload of each message, in the order of the
        # calls.
        self._messages = []
        # The storage transaction that this data manager began, or None.
        self._meta = None

    def add(self, topic, payload):
        self._messages.append((topic, payload))

    def _end(self):
        if _managers.get(self._connection) is self:
            del _managers[self._connection]

    def _shared_meta(self, txn):
        """Return the storage transaction of the connection, or the one
        that the namespace writes of the connection began, or None."""
        try:
            meta = txn.data(self._connection)
        except KeyError:
            meta = None
        if meta is None:
            # The sort key of the namespace writes comes before ours, so
            # their commit ran first.
            writes = kv._managers.get(self._connection)
            if writes is not None and writes.transaction is txn:
                meta = writes._meta
        return meta

    # IDataManager

    def abort(self, txn):
        self._messages.clear()
        self._end()

    def tpc_begin(self, txn):
        pass

    def commit(self, txn):
        if not self._messages:
            # A rollback left no message: begin no transaction.
            return
        meta = self._shared_meta(txn)
        if meta is None:
            meta = TransactionMetaData(txn.user, txn.description, txn.extension)
            self._storage.tpc_begin(meta)
            self._meta = meta
        for topic, payload in self._messages:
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
            self._messages.clear()
            self._end()

    def sortKey(self):
        # After the connection, whose key is the key of its storage, and
        # after the namespace writes of `zoe.kv`.
        return f"{self._storage.sortKey()}:zoe.outbox:{id(self)}"

    def savepoint(self):
        return _Savepoint(self, len(self._messages))


@zope.interface.implementer(transaction.interfaces.IDataManagerSavepoint)
class _Savepoint:
    """A savepoint of the messages: its rollback drops the later ones."""

    def __init__(self, messages, count):
        self._messages = messages
        self._count = count

    def rollback(self):
        del self._messages._messages[self._count :]
