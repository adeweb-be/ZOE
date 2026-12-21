"""Unit tests of the locking backend of `zoe.plone`, without Plone.

The rows of the locks of a transaction join it as a data manager that
writes nothing itself. A transaction that is not active, as in an
after-commit hook, takes no data manager: a second data manager of a
transaction that already committed does not join it, and does not raise.

The other tests run the backend on the `LockableItem` and the `LockItem` of
Zope. Plone is not installed in the environment of these tests, so
`Lockable` stands in for `plone.locking.lockable.TTWLockable`: it makes the
calls of `wl_*` and of `_locks` in the order of plone.locking, and keeps the
types in the annotation `plone.locking`. The tests check:

- the lock of a checkout, whose type is not stealable, goes to the object:
  it counts with the backend and without it, and it leaves no row;
- a lock that the object holds from before the install counts, and each call
  that ends it leaves no lock in either place;
- an expired lock on the object does not count, and no read deletes it;
- when an object holds a valid lock and has a row, the lock on the object
  counts, and its end deletes the row;
- the lock of an edit form writes no object, and the read of an object
  without a lock loads nothing beside the object;
- a historical connection reads the lock of its tid;
- a storage without namespaces keeps the stock locks.
"""

import sys
import types

import pytest
import transaction
import ZODB
from OFS.Lockable import LockableItem
from OFS.LockItem import LockItem
from OFS.SimpleItem import SimpleItem
from persistent.mapping import PersistentMapping
from ZODB.utils import p64, u64
from zope.annotation.attribute import AttributeAnnotations
from zope.interface import Interface, implementer

import zoe
import zoe.kv
from zoe.plone import locking

# The key of the annotation of the types of the locks.
ANNOTATION = "plone.locking"
# A time far longer than the timeout of the lock of an edit form, in
# seconds.
LONG = 10**6


class LockType:
    """A type of lock. `timeout` is in seconds."""

    def __init__(self, name, stealable, timeout):
        self.__name__ = name
        self.stealable = stealable
        self.timeout = timeout


EDIT = LockType("plone.locking.stealable", True, 600)
CHECKOUT = LockType("iterate.lock", False, 2**32 - 1)


class ITTWLockable(Interface):
    """Stands in for `plone.locking.interfaces.ITTWLockable`."""


@implementer(ITTWLockable)
class Document(SimpleItem):
    """An object that takes locks."""

    def __init__(self, id):
        self.id = id


class User:
    """The creator of a lock."""

    def getUserName(self):
        return "editor"

    def getId(self):
        return None


class Lockable:
    """Stands in for `plone.locking.lockable.TTWLockable`."""

    def __init__(self, context):
        self.context = context

    def lock(self, lock_type=EDIT):
        if self.locked():
            return
        lock = LockItem(User(), timeout=lock_type.timeout)
        token = lock.getLockToken()
        self.context.wl_setLock(token, lock)
        self._locks()[lock_type.__name__] = {"type": lock_type, "token": token}

    def unlock(self, lock_type=EDIT):
        if not self.locked():
            return
        entry = self._locks().get(lock_type.__name__)
        if entry is not None:
            self.context.wl_delLock(entry["token"])
            del self._locks()[lock_type.__name__]

    def clear_locks(self):
        self.context.wl_clearLocks()
        self._locks().clear()

    def locked(self):
        return bool(self.names())

    def names(self):
        """Return the name of the type of each valid lock, None for a lock
        without a type."""
        found = {
            entry["token"]: entry["type"].__name__
            for entry in self._locks(False).values()
        }
        writable = not self.context._p_jar.isReadOnly()
        locks = self.context.wl_lockmapping(killinvalids=writable)
        return [found.get(token) for token, lock in locks.items() if lock.isValid()]

    def _locks(self, create=True):
        annotations = AttributeAnnotations(self.context)
        if create and annotations.get(ANNOTATION) is None:
            annotations[ANNOTATION] = PersistentMapping()
        return annotations.get(ANNOTATION, {})


@pytest.fixture
def stock(monkeypatch):
    """The stock locks. The end of the test gives the stock methods back."""
    interfaces = types.ModuleType("plone.locking.interfaces")
    interfaces.ITTWLockable = ITTWLockable
    lockable = types.ModuleType("plone.locking.lockable")
    lockable.TTWLockable = Lockable
    lockable.safeWrite = lambda obj: None
    for module in (interfaces, lockable):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    for cls, name in ((LockableItem, "wl_lockmapping"), (Lockable, "_locks")):
        monkeypatch.setattr(cls, name, cls.__dict__[name])
    monkeypatch.setattr(locking, "_stock", {})


def uninstall():
    """Give the stock methods back, as a process without the backend has
    them."""
    LockableItem.wl_lockmapping = locking._stock.pop("wl_lockmapping")
    Lockable._locks = locking._stock.pop("_locks")


@pytest.fixture
def db(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    add_document(db)
    yield db
    db.close()


def add_document(db):
    with db.transaction() as connection:
        connection.root()["document"] = Document("document")


class Session:
    """A connection of `db` with a transaction manager of its own, and its
    document."""

    def __init__(self, db, **options):
        self.manager = transaction.TransactionManager()
        self.connection = db.open(transaction_manager=self.manager, **options)
        self.document = self.connection.root()["document"]
        self.lockable = Lockable(self.document)

    def commit(self):
        self.manager.commit()

    def row(self):
        """Return the row of the document, None when it has none."""
        namespace = zoe.kv.Namespace(self.connection, "ephemeral", locking.NAMESPACE)
        return namespace.get(self.document._p_oid)

    def on_document(self):
        """Return the tokens of the locks on the document itself."""
        return list(getattr(self.document, "_dav_writelocks", None) or ())

    def types_on_document(self):
        """Return the names of the types of the locks on the document."""
        return list(AttributeAnnotations(self.document).get(ANNOTATION) or ())

    def is_free(self):
        """Tell if the document has a lock in neither place."""
        return not self.on_document() and self.row() is None

    def close(self):
        self.manager.abort()
        self.connection.close()


@pytest.fixture
def session(stock, db):
    """Open sessions on a database, `db` by default. The end of the test
    closes them."""
    sessions = []

    def open_session(database=db, **options):
        found = Session(database, **options)
        sessions.append(found)
        return found

    yield open_session
    for found in sessions:
        found.close()


def records_after(storage, tid):
    """Return the number of records that `storage` committed after `tid`."""
    start = p64(u64(tid) + 1)
    return sum(1 for txn in storage.iterator(start) for _record in txn)


def lock_before_the_install(session, lock_type, age=0):
    """Lock the document with the stock storage, `age` seconds ago."""
    editor = session()
    editor.lockable.lock(lock_type)
    for lock in editor.document.wl_lockValues():
        lock._modifiedtime -= age
    editor.commit()


# Each call that ends the lock of a checkout.
ENDS = {
    "unlock": lambda editor: editor.lockable.unlock(CHECKOUT),
    "clear_locks": lambda editor: editor.lockable.clear_locks(),
    "wl_delLock": lambda editor: editor.document.wl_delLock(
        editor.document.wl_lockTokens()[0]
    ),
    "wl_clearLocks": lambda editor: editor.document.wl_clearLocks(),
}


def test_a_locking_data_manager_joined_twice_to_a_transaction_does_not_raise(
    tmp_path,
):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    try:
        manager = transaction.TransactionManager()
        connection = db.open(transaction_manager=manager)
        txn = manager.begin()
        locking._Rows(connection, txn)
        # The transaction catches the errors of an after-commit hook, so the
        # hook keeps them.
        errors = []
        second = []

        def after_commit(status):
            try:
                second.append(locking._Rows(connection, txn))
            except Exception as error:
                errors.append(error)

        txn.addAfterCommitHook(after_commit)
        manager.commit()
        assert errors == []
        assert len(second) == 1
        assert not second[0].joined
        connection.close()
    finally:
        db.close()


def test_the_lock_of_a_checkout_stays_without_the_backend(session):
    locking.install()
    editor = session()
    editor.lockable.lock(CHECKOUT)
    assert editor.lockable.names() == ["iterate.lock"]
    editor.commit()
    assert editor.lockable.names() == ["iterate.lock"]
    # The namespace is in no backup, so it holds nothing of the lock.
    assert editor.row() is None
    uninstall()
    assert session().lockable.names() == ["iterate.lock"]


@pytest.mark.parametrize("end", ENDS)
def test_the_end_of_a_checkout_of_before_the_install_leaves_no_lock(session, end):
    lock_before_the_install(session, CHECKOUT)
    locking.install()
    editor = session()
    assert editor.lockable.names() == ["iterate.lock"]
    assert editor.document.wl_isLocked()
    ENDS[end](editor)
    editor.commit()
    assert not editor.lockable.locked()
    assert editor.is_free()
    uninstall()
    assert not session().lockable.locked()


@pytest.mark.parametrize("end", ["unlock", "clear_locks"])
def test_the_end_of_a_checkout_removes_the_type_from_the_object(session, end):
    locking.install()
    editor = session()
    editor.lockable.lock(CHECKOUT)
    editor.commit()
    assert editor.types_on_document() == ["iterate.lock"]
    ENDS[end](editor)
    editor.commit()
    assert editor.types_on_document() == []
    assert editor.is_free()


@pytest.mark.parametrize("end", ENDS)
def test_the_lock_on_the_object_counts_before_the_row(session, end):
    locking.install()
    form, checkout = session(), session()
    # The two transactions do not see each other. The checkout writes the
    # object and the form writes the row, so both commit.
    form.lockable.lock(EDIT)
    checkout.lockable.lock(CHECKOUT)
    checkout.commit()
    form.commit()
    editor = session()
    assert editor.row() is not None
    assert len(editor.on_document()) == 1
    assert editor.lockable.names() == ["iterate.lock"]
    # The form ends: the lock of the checkout stays.
    editor.lockable.unlock(EDIT)
    editor.commit()
    assert editor.lockable.names() == ["iterate.lock"]
    # The checkout ends: the lock of the form does not come back.
    ENDS[end](editor)
    editor.commit()
    assert not editor.lockable.locked()
    assert editor.is_free()


def test_a_rollback_to_a_savepoint_drops_the_lock_of_a_checkout(session):
    locking.install()
    editor = session()
    savepoint = editor.manager.savepoint()
    editor.lockable.lock(CHECKOUT)
    assert editor.lockable.locked()
    savepoint.rollback()
    assert not editor.lockable.locked()
    editor.commit()
    assert not editor.lockable.locked()
    assert editor.is_free()


@pytest.mark.parametrize("expired", [False, True])
def test_the_lock_of_an_edit_form_writes_no_object(session, db, expired):
    if expired:
        lock_before_the_install(session, EDIT, age=LONG)
    locking.install()
    editor = session()
    held = editor.on_document()
    assert len(held) == int(expired)
    before = db.storage.lastTransaction()
    # An expired lock on the object does not count, and no read deletes it.
    assert not editor.lockable.locked()
    assert not editor.document.wl_isLocked()
    editor.commit()
    editor.lockable.lock()
    editor.commit()
    assert editor.lockable.names() == ["plone.locking.stealable"]
    assert editor.row() is not None
    editor.lockable.unlock()
    editor.commit()
    assert not editor.lockable.locked()
    assert editor.row() is None
    assert editor.on_document() == held
    assert records_after(db.storage, before) == 0


def test_the_read_of_an_object_without_a_lock_loads_the_object_only(session, db):
    with db.transaction() as connection:
        document = connection.root()["document"]
        AttributeAnnotations(document)["other"] = PersistentMapping()
    locking.install()
    editor = session()
    editor.connection.cacheMinimize()
    editor.connection.getTransferCounts(clear=True)
    editor.document._p_activate()
    assert editor.connection.getTransferCounts()[0] == 1
    assert not editor.lockable.locked()
    assert not editor.document.wl_isLocked()
    assert editor.connection.getTransferCounts()[0] == 1


def test_a_historical_connection_reads_the_lock_of_its_tid(session, db):
    locking.install()
    editor = session()
    editor.lockable.lock(CHECKOUT)
    editor.commit()
    locked = db.storage.lastTransaction()
    editor.lockable.unlock(CHECKOUT)
    editor.commit()
    unlocked = db.storage.lastTransaction()
    past = session(at=locked)
    assert past.lockable.names() == ["iterate.lock"]
    past.commit()
    assert not session(at=unlocked).lockable.locked()
    assert db.storage.lastTransaction() == unlocked


def test_a_storage_without_namespaces_keeps_the_stock_locks(stock):
    locking.install()
    db = ZODB.DB(None)
    try:
        add_document(db)
        editor = Session(db)
        editor.lockable.lock()
        editor.commit()
        assert editor.lockable.names() == ["plone.locking.stealable"]
        assert len(editor.on_document()) == 1
        editor.lockable.unlock()
        editor.commit()
        assert not editor.lockable.locked()
        editor.close()
    finally:
        db.close()
