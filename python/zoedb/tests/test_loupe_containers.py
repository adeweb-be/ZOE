"""Acceptance test: the container writes of the editor of Loupe leave
folders that Python finds sound.

Python builds folders with the data structures of `BTreeFolder2`: the
`OOBTree` `_tree` of the items by id, the `Length` `_count` and the
`OOBTree` `_mt_index` of an `OIBTree` of ids for each meta type. The
folders hold 5, 30, 31 and 2,000 items. The test binary `loupe_edit` of
zoe-loupe (`crates/zoe-loupe/examples/loupe_edit.rs`, with `--plan`) then
creates, deletes, unlinks, moves and copies items with the Plone-aware
writes of Loupe, each operation in one transaction.

Then Python checks each folder: `BTrees.check.check` passes for each tree,
each id is found or absent as it must be, `_count()` equals the number of
keys, and `_mt_index` holds each id under its meta type and no other id. An
insert into a full bucket splits it as BTrees does: the folder of 30 items
holds its bucket inline and gets two buckets, and the folders of 31 and
2,000 items get one bucket more. A removal that empties a bucket takes the
bucket out of the tree, also the first bucket.

`cargo test` builds the binary next to the `zoe` binary of `ZOE_BINARY`,
in `examples/`.
"""

import json
import pathlib
import subprocess

import pytest
import ZODB
from BTrees.check import check
from BTrees.Length import Length
from BTrees.OIBTree import OIBTree
from BTrees.OOBTree import OOBTree
from persistent import Persistent
from ZODB.POSException import POSKeyError
from ZODB.utils import oid_repr, p64, u64

import zoe
from zoe.testing import ZoeServer

SIZES = (5, 30, 31, 2000)

# The items that the test creates in each folder. Their ids sort after the
# ids of the items that Python wrote, so each goes into the last bucket.
CREATES = 15


class Folder(Persistent):
    """A folder with the data structures of `BTreeFolder2`."""

    meta_type = "Test Folder"

    def __init__(self, id):
        self.id = id
        self._tree = OOBTree()
        self._count = Length()
        self._mt_index = OOBTree()

    def _setOb(self, id, object):
        """Store `object` under `id`, as `BTreeFolder2Base._setOb` does."""
        if id in self._tree:
            raise KeyError(id)
        self._tree[id] = object
        self._count.change(1)
        meta_type = getattr(object, "meta_type", None)
        if meta_type is not None:
            ids = self._mt_index.get(meta_type, None)
            if ids is None:
                ids = OIBTree()
                self._mt_index[meta_type] = ids
            ids[id] = 1


class Item(Persistent):
    """An item of the first meta type."""

    meta_type = "Test Item"


class Other(Persistent):
    """An item of the second meta type."""

    meta_type = "Test Other"


def binary():
    """Return the path of the test binary `loupe_edit`."""
    path = pathlib.Path(ZoeServer.binary()).parent / "examples" / "loupe_edit"
    if not path.exists():
        pytest.fail(f"{path} does not exist: run `cargo test -p zoe-loupe` first")
    return path


def item_id(i):
    return f"item-{i:04d}"


def new_id(k):
    return f"new-{k:02d}"


def build(path):
    """Write the folders into a new store. Return the oids of the folders
    and of their items, by name and id."""
    db = ZODB.DB(zoe.Storage(str(path)))
    try:
        with db.transaction() as conn:
            root = conn.root()
            for size in (*SIZES, "target"):
                folder = Folder(f"f{size}")
                count = 2 if size == "target" else size
                for i in range(count):
                    item = Item() if i % 2 == 0 else Other()
                    item.id = item_id(i)
                    item.title = f"{folder.id} {i}"
                    folder._setOb(item.id, item)
                root[folder.id] = folder
        conn = db.open()
        root = conn.root()
        oids = {}
        for size in (*SIZES, "target"):
            folder = root[f"f{size}"]
            oids[folder.id] = u64(folder._p_oid)
            for id, item in folder._tree.items():
                oids[(folder.id, id)] = u64(item._p_oid)
        conn.close()
        return oids
    finally:
        db.close()


def run(path, operations, failure=False):
    """Run the test binary: commit each of `operations` in one transaction
    of the store `path`. Return its report, or its error for `failure`."""
    command = [
        str(binary()),
        "--plan",
        str(path),
        "a container write",
        json.dumps(operations),
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    if failure:
        assert result.returncode != 0, result.stdout
        return result.stderr
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def oid(n):
    """Return the oid `n` in ZODB form, as Loupe gives it."""
    return oid_repr(p64(n))


def item_link(folder, id, meta_type=None):
    """The link of the item `id` of the folder of oid `folder`."""
    place = {"kind": "item", "id": id}
    if meta_type is not None:
        place["meta_type"] = meta_type
    return {"container": oid(folder), "place": place}


def typed(value):
    return {"type": "str", "value": value}


def create(folder, id):
    """The operation that creates an `Item` with the id `id` in the folder
    of oid `folder`."""
    return {
        "op": "create",
        "class": f"{Item.__module__}.Item",
        "state": {
            "type": "dict",
            "value": [
                [typed("id"), typed(id)],
                [typed("title"), typed(f"new {id}")],
            ],
        },
        "link": item_link(folder, id, "Test Item"),
    }


def remove(oids, name, id, removal):
    """The operation that removes the item `id` of the folder `name`."""
    return {
        "op": "delete",
        "oid": oid(oids[(name, id)]),
        "link": item_link(oids[name], id),
        "removal": removal,
    }


def buckets(tree):
    """The keys of each bucket of `tree`, in order."""
    state = tree.__getstate__()
    if state is None:
        return []
    if len(state) == 1:
        return [list(tree.keys())]
    return [list(child.keys()) for child in state[0][::2]]


def read(path, call):
    """Run `call` with the root of a read-only `ZODB.DB` on the store."""
    db = ZODB.DB(zoe.Storage(str(path), read_only=True))
    try:
        conn = db.open()
        try:
            return call(conn.root(), db)
        finally:
            conn.close()
    finally:
        db.close()


def test_loupe_writes_folders_that_python_finds_sound(tmp_path):
    store = tmp_path / "store"
    oids = build(store)
    target = oids["ftarget"]
    before = read(
        store,
        lambda root, db: {size: buckets(root[f"f{size}"]._tree) for size in SIZES},
    )
    assert len(before[5]) == 1 and len(before[30]) == 1
    assert len(before[31]) == 2 and len(before[2000]) > 100

    # The ids that each folder must hold, with their meta types.
    expected = {}
    for size in SIZES:
        expected[f"f{size}"] = {
            item_id(i): "Test Item" if i % 2 == 0 else "Test Other" for i in range(size)
        }
    expected["ftarget"] = {item_id(0): "Test Item", item_id(1): "Test Other"}
    deleted = []
    unlinked = []

    # An insert of an id that the folder holds is refused, and writes
    # nothing.
    error = run(store, [create(oids["f5"], item_id(0))], failure=True)
    assert item_id(0) in error

    for size in SIZES:
        name = f"f{size}"
        operations = [create(oids[name], new_id(k)) for k in range(CREATES)]
        for k in range(CREATES):
            expected[name][new_id(k)] = "Test Item"
        # A delete: the folder is the one source of the item.
        operations.append(remove(oids, name, item_id(3), "delete"))
        deleted.append(oids[(name, item_id(3))])
        del expected[name][item_id(3)]
        # An unlink: the item stays as garbage.
        operations.append(remove(oids, name, item_id(1), "unlink"))
        unlinked.append(oids[(name, item_id(1))])
        del expected[name][item_id(1)]
        # A move into the target, with a new id: the meta type comes from
        # the `_mt_index` of the folder.
        operations.append(
            {
                "op": "move",
                "oid": oid(oids[(name, item_id(2))]),
                "from": item_link(oids[name], item_id(2)),
                "to": item_link(target, f"moved-{size}"),
            }
        )
        del expected[name][item_id(2)]
        expected["ftarget"][f"moved-{size}"] = "Test Item"
        # A copy into the target.
        operations.append(
            {
                "op": "copy",
                "oid": oid(oids[(name, item_id(4))]),
                "to": item_link(target, f"copy-{size}"),
            }
        )
        expected["ftarget"][f"copy-{size}"] = "Test Item"
        reports = run(store, operations)
        assert len(reports) == len(operations)
        tids = [report["tid"] for report in reports]
        assert len(set(tids)) == len(tids)
        assert reports[-4]["deleted"] == [oid(oids[(name, item_id(3))])]
        assert reports[-3]["deleted"] == []
        assert reports[-3]["garbage"] == [oid(oids[(name, item_id(1))])]
        assert len(reports[-1]["created"]) == 1

    # An insert into a full bucket splits it: the 30 items of one inline
    # bucket become two buckets, and the last bucket of the folders of 31
    # and 2,000 items splits once.
    after = read(
        store,
        lambda root, db: {size: buckets(root[f"f{size}"]._tree) for size in SIZES},
    )
    assert len(after[5]) == 1
    assert len(after[30]) == 2
    assert len(after[31]) == len(before[31]) + 1
    assert len(after[2000]) == len(before[2000]) + 1

    # Removals that empty a bucket: the second bucket, then the first
    # bucket of the folder of 2,000 items, then the first key of another
    # bucket; and the first bucket of the folder of 31 items.
    for size, emptied in ((2000, after[2000][1] + after[2000][0]), (31, after[31][0])):
        name = f"f{size}"
        ids = list(emptied)
        if size == 2000:
            ids.append(after[2000][3][0])
        operations = []
        for id in ids:
            if id in expected[name] and (name, id) in oids:
                operations.append(remove(oids, name, id, "unlink"))
                unlinked.append(oids[(name, id)])
                del expected[name][id]
        run(store, operations)
    final = read(
        store,
        lambda root, db: {size: buckets(root[f"f{size}"]._tree) for size in SIZES},
    )
    assert len(final[2000]) == len(after[2000]) - 2
    assert len(final[31]) == len(after[31]) - 1

    def verify(root, db):
        for name, ids in expected.items():
            folder = root[name]
            check(folder._tree)
            check(folder._mt_index)
            for meta_type, held in folder._mt_index.items():
                check(held)
                # A meta type without ids is not kept.
                assert len(held) > 0, (name, meta_type)
            keys = set(folder._tree.keys())
            assert keys == set(ids), name
            assert folder._count() == len(folder._tree) == len(ids), name
            for id, meta_type in ids.items():
                assert id in folder._tree, (name, id)
                item = folder._tree[id]
                assert item.id == id, (name, id)
                assert item.meta_type == meta_type, (name, id)
                assert folder._mt_index[meta_type][id] == 1, (name, id)
            held = {
                (meta_type, id)
                for meta_type, members in folder._mt_index.items()
                for id in members.keys()
            }
            assert held == {(meta_type, id) for id, meta_type in ids.items()}, name
        # The meta type of the removed items of the folder of 5 items is
        # gone from its index.
        assert "Test Other" not in root["f5"]._mt_index
        # A moved item is the same object; a copy is another object with
        # the state of its original.
        target = root["ftarget"]
        for size in SIZES:
            name = f"f{size}"
            moved = target._tree[f"moved-{size}"]
            assert u64(moved._p_oid) == oids[(name, item_id(2))]
            assert moved.title == f"{name} 2"
            copy = target._tree[f"copy-{size}"]
            # The removals of the second step can unlink the original.
            original = root._p_jar.get(p64(oids[(name, item_id(4))]))
            assert copy._p_oid != original._p_oid
            assert copy.title == original.title == f"{name} 4"
            assert type(copy) is type(original)
            new = root[name]._tree[new_id(0)]
            assert type(new) is Item
            assert new.title == f"new {new_id(0)}"
        # A deleted item has no current record; an unlinked one stays.
        for number in deleted:
            with pytest.raises(POSKeyError):
                db.storage.load(p64(number))
        for number in unlinked:
            db.storage.load(p64(number))
        # Each operation is one transaction of Loupe.
        log = db.storage.undoLog(0, 3)
        for entry in log:
            assert entry["user_name"].startswith(b"loupe:")
            assert entry["description"] == b"a container write"

    read(store, verify)
