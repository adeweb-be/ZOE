"""Acceptance test of the versioning backend of `zoe.plone` without a Plone
site (ADR 0069).

The objects are persistent `Item`s in a `zoe.Storage`, each with a title
and a `PersistentMapping` of notes that it owns. The test saves versions
with the save of the backend, as `portal_repository.save` of the backend
does, and reads them as its tools do. Plone is not installed in the
environment of these tests, so the test calls the private functions of
`zoe.plone.versioning` that the tools call.

The test checks:

- the versions of an object are its records that a save marked: a write
  without a save, a copy of the state and an undo of a save make no
  version, and two saves in one transaction make one version;
- a version gives the state of the object and of the objects that it owns
  as of its save, before and after a pack with garbage collection, which
  keeps the marked records and removes the others;
- a purge writes a tombstone: the version keeps its number, and the next
  pack removes its record;
- a delete of the object releases the marks of its versions and removes
  its tombstones, so the next pack removes their records;
- a delete has one historical connection open at a time, whatever the
  number of versions, and a version that the caller read stays readable;
- a version answers at each of many uses of its historical connection;
- a purge after a read of the version releases every mark of it, also when
  the read gave it the order of the children of the working copy;
- an error while a historical connection closes keeps no connection open
  and does not replace the error that ended the transaction;
- the install of a site refuses a storage without marks, and a
  `DemoStorage` passes with a warning.
"""

import logging
import sys
import time
import types

import pytest
import transaction
import ZODB
from BTrees.OOBTree import OOBTree
from persistent import Persistent
from persistent.list import PersistentList
from persistent.mapping import PersistentMapping
from ZODB.Connection import Connection
from ZODB.DemoStorage import DemoStorage
from ZODB.MappingStorage import MappingStorage
from ZODB.POSException import POSKeyError

import zoe
import zoe.kv
from zoe.plone import versioning


class Item(Persistent):
    """An object with a title and the notes that it owns."""

    def __init__(self, title):
        self.title = title
        self.notes = PersistentMapping()


class Removed:
    """The event of the delete of an object: it has no new parent."""

    newParent = None


@pytest.fixture
def db(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    yield db
    db.close()


def edit(db, save=None, **changes):
    """Change the item of the root in a transaction of its own, then save
    a version with the comment `save` when it is not None. Return the tid
    of the commit."""
    with db.transaction() as connection:
        item = connection.root()["item"]
        for name, value in changes.items():
            if name == "note":
                item.notes["note"] = value
            else:
                setattr(item, name, value)
        if save is not None:
            versioning._save(item, save)
    return db.lastTransaction()


def create(db, title):
    """Put a new item with `title` in the root, and save its first version.
    Return the tid of the commit."""
    with db.transaction() as connection:
        connection.root()["item"] = item = Item(title)
        # In a site, the save finds the connection through the parent of
        # the object. Here the item has no parent.
        connection.add(item)
        versioning._save(item, "created")
    return db.lastTransaction()


def versions(db):
    """Return `(tid, title, note, purged)` of each version of the item."""
    with db.transaction() as connection:
        item = connection.root()["item"]
        found = []
        for entry in versioning._versions(item):
            if entry.purged:
                found.append((entry.tid, None, None, True))
                continue
            version = versioning._historical(item, entry)
            found.append((entry.tid, version.title, version.notes.get("note"), False))
        return found


def pack(db):
    """Pack the store with garbage collection at its last tid."""
    time.sleep(0.01)
    db.pack(time.time() + 3600)


def loads(db, tid):
    """Tell if the record of the item at `tid` loads."""
    with db.transaction() as connection:
        oid = connection.root()["item"]._p_oid
    try:
        db.storage.loadSerial(oid, tid)
    except POSKeyError:
        return False
    return True


def test_the_versions_of_an_object_are_the_records_that_a_save_marked(db):
    t0 = create(db, "zero")
    unsaved = edit(db, title="unsaved")
    t1 = edit(db, save="first", title="one", note="a")
    t2 = edit(db, save="second", title="two", note="b")
    assert versions(db) == [
        (t0, "zero", None, False),
        (t1, "one", "a", False),
        (t2, "two", "b", False),
    ]
    assert unsaved not in [tid for tid, *_ in versions(db)]
    with db.transaction() as connection:
        item = connection.root()["item"]
        history = versioning.History(item)
        assert history.getLength(True) == history.getLength(False) == 3
        sys_metadata = history.retrieve(1)["metadata"]["sys_metadata"]
        assert sys_metadata["comment"] == "first"
        assert set(sys_metadata) == {
            "comment",
            "timestamp",
            "originator",
            "principal",
            "review_state",
            "parent",
            "approxSize",
        }
        assert sys_metadata["approxSize"] > 0
        # The marker names the oid of the object.
        assert item._zoe_version["oid"] == item._p_oid


def test_two_saves_in_one_transaction_make_one_version(db):
    create(db, "zero")
    with db.transaction() as connection:
        item = connection.root()["item"]
        item.title = "once"
        versioning._save(item, "once")
        item.title = "twice"
        versioning._save(item, "twice")
        pending = [entry.pending for entry in versioning._versions(item)]
    assert pending == [False, True, True]
    assert [title for _tid, title, _note, _purged in versions(db)] == ["zero", "twice"]


def test_a_copy_of_the_state_and_an_undo_of_a_save_make_no_version(db):
    create(db, "zero")
    t1 = edit(db, save="first", title="one")
    with db.transaction() as connection:
        item = connection.root()["item"]
        copy = connection.root()["copy"] = Item("copy")
        copy.__setstate__(dict(item.__getstate__()))
    with db.transaction() as connection:
        # The marker of the copy names the oid of the item.
        assert versioning._versions(connection.root()["copy"]) == []
        copy = connection.root()["copy"]
        versioning.copied(copy, None)
        assert not hasattr(copy, "_zoe_version")
    # The undo of the save of version 1 writes the record of version 0
    # again, with its token. The undo id of zoe.Storage can be the 8 bytes
    # of the tid.
    db.undo(t1)
    transaction.commit()
    with db.transaction() as connection:
        assert connection.root()["item"].title == "zero"
    assert [(tid, title) for tid, title, _n, _p in versions(db)][1:] == [(t1, "one")]
    assert len(versions(db)) == 2


def test_a_version_holds_its_state_and_its_owned_objects_after_a_pack(db):
    t0 = create(db, "zero")
    t1 = edit(db, save="first", title="one", note="a")
    unsaved = [edit(db, title=f"unsaved {i}", note=f"n{i}") for i in range(3)]
    t2 = edit(db, save="second", title="two", note="b")
    before = versions(db)
    pack(db)
    assert (
        versions(db)
        == before
        == [
            (t0, "zero", None, False),
            (t1, "one", "a", False),
            (t2, "two", "b", False),
        ]
    )
    # The pack keeps the records of the versions and removes the others.
    assert [loads(db, tid) for tid in (t0, t1, t2)] == [True, True, True]
    assert [loads(db, tid) for tid in unsaved] == [False, False, False]


def test_a_purge_writes_a_tombstone_and_the_next_pack_removes_the_version(db):
    t0 = create(db, "zero")
    t1 = edit(db, save="first", title="one", note="a")
    t2 = edit(db, save="second", title="two", note="b")
    with db.transaction() as connection:
        item = connection.root()["item"]
        entry = versioning._versions(item)[1]
        versioning._purge(item, entry)
        # A second listing of the transaction holds the tombstone.
        assert [e.purged for e in versioning._versions(item)] == [False, True, False]
        # The transaction changes no object: the marks go in the storage
        # transaction of the tombstone.
    purged = [
        (t0, "zero", None, False),
        (t1, None, None, True),
        (t2, "two", "b", False),
    ]
    assert versions(db) == purged
    with db.transaction() as connection:
        history = versioning.History(connection.root()["item"])
        assert (history.getLength(True), history.getLength(False)) == (3, 2)
        assert history.getVersionId(1, countPurged=False) == 2
        comment = history.retrieve(1)["metadata"]["sys_metadata"]["comment"]
        assert comment == "first"
    pack(db)
    assert not loads(db, t1)
    # The tombstone keeps its number.
    assert versions(db) == purged


def test_a_delete_releases_the_marks_and_removes_the_tombstones(db):
    t0 = create(db, "zero")
    t1 = edit(db, save="first", title="one", note="a")
    t2 = edit(db, save="second", title="two", note="b")
    with db.transaction() as connection:
        item = connection.root()["item"]
        versioning._purge(item, versioning._versions(item)[0])
    with db.transaction() as connection:
        item = connection.root()["item"]
        oid = item._p_oid
        namespace = zoe.kv.Namespace(connection, "durable", versioning.NAMESPACE)
        assert len(versioning._tombstone_rows(namespace, oid)) == 1
        versioning.removed(item, Removed())
        del connection.root()["item"]
    with db.transaction() as connection:
        namespace = zoe.kv.Namespace(connection, "durable", versioning.NAMESPACE)
        assert versioning._tombstone_rows(namespace, oid) == []
    pack(db)
    for tid in (t0, t1, t2):
        with pytest.raises(POSKeyError):
            db.storage.loadSerial(oid, tid)


def test_a_delete_has_one_historical_connection_open_at_a_time(db, monkeypatch):
    create(db, "zero")
    for number in range(1, 10):
        edit(db, save=f"save {number}", title=f"title {number}", note=number)
    opened = []

    def count(db, *args, open=ZODB.DB.open, **kwargs):
        connection = open(db, *args, **kwargs)
        if connection.before is not None:
            opened.append(sum(1 for each in db.historical_pool if each.opened))
        return connection

    monkeypatch.setattr(ZODB.DB, "open", count)
    with db.transaction() as connection:
        versioning.removed(connection.root()["item"], Removed())
        assert opened == [1] * 10
        # The connections that the DB keeps hold no object.
        kept = [each._cache.cache_non_ghost_count for each in db.historical_pool]
        assert kept == [0] * 10
        del connection.root()["item"]


def test_a_purge_leaves_a_version_that_the_caller_read_as_it_is(db):
    create(db, "zero")
    edit(db, save="first", title="one", note="a")
    edit(db, title="now", note="z")
    with db.transaction() as connection:
        item = connection.root()["item"]
        entry = versioning._versions(item)[1]
        version = versioning._historical(item, entry)
        notes = version.notes
        versioning._purge(item, entry)
        # Free the states, so the reads load them again.
        version._p_jar.cacheMinimize()
        assert (version.title, notes["note"]) == ("one", "a")


def test_a_version_answers_at_each_use_of_its_historical_connection(db):
    create(db, "zero")
    edit(db, save="first", title="one", note="a")
    edit(db, title="now", note="z")
    connections = set()
    # More uses than the recursion limit of Python, each in a transaction
    # of its own.
    for _ in range(1100):
        with db.transaction() as connection:
            item = connection.root()["item"]
            _id, version, *_ = versioning.History(item).version(1)
            assert (version.title, version.notes["note"]) == ("one", "a")
            connections.add(id(version._p_jar))
            # The next use loads the records again.
            version._p_jar.cacheMinimize()
    # The DB gave the same connection for each use.
    assert len(connections) == 1


def test_a_purge_after_a_read_leaves_no_mark_of_the_version(db, monkeypatch):
    # The keys of the annotations where plone.folder keeps the order of the
    # children of a container.
    module = types.ModuleType("plone.folder.default")
    module.DefaultOrdering = types.SimpleNamespace(ORDER_KEY="order", POS_KEY="pos")
    monkeypatch.setitem(sys.modules, module.__name__, module)
    with db.transaction() as connection:
        connection.root()["item"] = item = Item("zero")
        connection.add(item)
        order = PersistentList(["a"])
        item.__annotations__ = annotations = OOBTree({"order": order})
        versioning._save(item, "created")
        owned = [item, item.notes, annotations, order]
    t0 = db.lastTransaction()
    oids = [value._p_oid for value in owned]
    # A later record of each object, so that only a mark keeps the first.
    with db.transaction() as connection:
        item = connection.root()["item"]
        item.title = "now"
        item.notes["note"] = "z"
        item.__annotations__["key"] = "now"
        item.__annotations__["order"].append("b")
    with db.transaction() as connection:
        item = connection.root()["item"]
        _id, version, *_ = versioning.History(item).version(0)
        assert version.title == "zero"
        assert "key" not in version.__annotations__
        # The order of the working copy.
        assert list(version.__annotations__["order"]) == ["a", "b"]
    pack(db)
    for oid in oids:
        assert db.storage.loadSerial(oid, t0)
    with db.transaction() as connection:
        item = connection.root()["item"]
        versioning._purge(item, versioning._versions(item)[0])
    pack(db)
    for oid in oids:
        with pytest.raises(POSKeyError):
            db.storage.loadSerial(oid, t0)


def test_an_error_at_the_close_of_a_version_does_not_replace_an_error(
    db, monkeypatch, caplog
):
    create(db, "zero")
    edit(db, save="first", title="one")

    def fail(connection):
        raise ValueError("the cache")

    with (
        pytest.raises(LookupError, match="the request"),
        db.transaction() as connection,
    ):
        item = connection.root()["item"]
        for entry in versioning._versions(item):
            versioning._historical(item, entry)
        assert all(each.opened for each in db.historical_pool)
        monkeypatch.setattr(Connection, "cacheMinimize", fail)
        raise LookupError("the request")
    assert [each.opened for each in db.historical_pool] == [None, None]
    errors = [str(record.exc_info[1]) for record in caplog.records if record.exc_info]
    assert errors == ["the cache", "the cache"]


def test_the_install_refuses_a_storage_without_marks(db, caplog):
    assert versioning._storage_refusal(db.storage) is None
    reason = versioning._storage_refusal(MappingStorage())
    assert reason == "the storage MappingStorage has no marks"
    with caplog.at_level(logging.WARNING, logger="zoe.plone"):
        assert versioning._storage_refusal(DemoStorage(base=db.storage)) is None
    assert "keeps no marks" in caplog.text
