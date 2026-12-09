"""The derivations of a ZOE store (ADR 0064).

A derivation is a value that the store keeps for one record: the record of
`oid` at `tid`, under a `kind` and a `name`. A scale of an image is one. The
store writes it outside any transaction, and removes it with its record at
the pack, or by the retention of its kind.

`put`, `get`, `list`, `delete` and `drop` take a storage: a `zoe.Storage`,
or a `zoe.zeo.ClientStorage` whose server accepted the extension
`derivations`. `derivations_supported()` of the storage tells. Another
storage, a `DemoStorage` too, raises `ZODB.POSException.Unsupported`.

An oid and a tid are 8 bytes, a kind is a str, and a value is bytes. A name
is bytes, or a str, which the module gives as its UTF-8 bytes. The
replies are those of the methods of the storage.

The calls run on any thread, also during a transaction of that thread:
they are outside any transaction. A put takes no lock, sends no
invalidation and makes no commit fail.
"""

from ZODB.DemoStorage import DemoStorage
from ZODB.POSException import Unsupported

__all__ = ["delete", "drop", "get", "list", "put"]


def _storage(storage):
    """Return `storage` when it has derivations, else raise `Unsupported`."""
    supported = getattr(storage, "derivations_supported", None)
    if isinstance(storage, DemoStorage) or supported is None or not supported():
        raise Unsupported(
            f"{type(storage).__name__} has no derivations: use zoe.Storage,"
            " or zoe.zeo.ClientStorage with a server that accepts derivations"
        )
    return storage


def _name(name):
    """Return `name` as bytes: a str gives its UTF-8 bytes."""
    return name.encode() if isinstance(name, str) else name


def put(storage, oid, tid, kind, name, value, keep=None):
    """Put `value` under `(oid, tid, kind, name)`, in place of the value of
    the key. `keep` is the retention of the kind in seconds, or None: the
    put also removes the values of `oid` and `kind` that are dead for more
    than `keep` seconds. A record that the store does not hold, or holds as
    a deletion, raises `ValueError`."""
    _storage(storage).derivation_put(oid, tid, kind, _name(name), value, keep)


def get(storage, oid, tid, kind, name):
    """Return the value under `(oid, tid, kind, name)` as bytes, or None. A
    damaged value raises `zoe.storage.CorruptDerivation`."""
    return _storage(storage).derivation_get(oid, tid, kind, _name(name))


def list(storage, oid, kind):
    """Return the values of `oid` and `kind`, of all the records of `oid`:
    `(tid, name, length)` of each, newest tid first, at most 1,000."""
    return _storage(storage).derivation_list(oid, kind)


def delete(storage, oid, tid, kind, name):
    """Remove the value under `(oid, tid, kind, name)`."""
    _storage(storage).derivation_delete(oid, tid, kind, _name(name))


def drop(storage, kind, limit=1000):
    """Remove at most `limit` values of `kind` in the whole store, and
    return the number removed. Call it again until it returns 0."""
    return _storage(storage).derivation_drop(kind, limit)
