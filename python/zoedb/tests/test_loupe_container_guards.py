"""Guards of the container writes of the editor of Loupe, on folders that
Python wrote.

The first test writes a folder of 8,000 sequential items, whose `OOBTree`
`_tree` has a depth of 2: a root of inner nodes, each of buckets. It also
writes a folder whose `_tree` has a root of 499 buckets, one less than
the size that splits the root. The test binary `loupe_edit` of zoe-loupe
(`crates/zoe-loupe/examples/loupe_edit.rs`, with `--plan`) then inserts and
removes items with the Plone-aware writes of Loupe: an insert that goes
down through an inner node, a split of a bucket below an inner node, an
insert that would split an inner node or the root (refused), removals that
change the keys of the root and of an inner node, a removal that empties a
bucket after the first of an inner node, and one that would empty the
first bucket of an inner node (refused). After each step, `BTrees.check`
passes, each id is found or absent as it must be, and `_count()` and
`_mt_index` agree with the ids.

The second test writes folders that keep an order of `plone.folder` in
their annotations, or by their `_ordering`. Loupe refuses each insert and
each removal there, and writes in a folder whose ordering is
`unordered`, or whose annotations hold no order.

The third test writes a folder A that holds a folder B, and an
`IOBTree` of key references that refer to A and B, as the `IntIds` of
Plone refer to each content object. Loupe refuses to move A into B, as an
item or as an attribute, though a path from the root reaches B without A.

`cargo test` builds the binary next to the `zoe` binary of `ZOE_BINARY`,
in `examples/`.
"""

import json
import pathlib
import subprocess

import pytest
import ZODB
from BTrees.check import check
from BTrees.IOBTree import IOBTree
from BTrees.Length import Length
from BTrees.OIBTree import OIBTree
from BTrees.OOBTree import OOBTree
from persistent import Persistent
from persistent.list import PersistentList
from persistent.mapping import PersistentMapping
from ZODB.utils import oid_repr, p64, u64

import zoe
from zoe.testing import ZoeServer

# The largest sizes of the nodes of an `OOBTree`.
MAX_LEAF = 30
MAX_INTERNAL = 250

# The items of the deep folder: enough for a root of inner nodes.
DEEP = 8000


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
        ids = self._mt_index.get(object.meta_type, None)
        if ids is None:
            ids = OIBTree()
            self._mt_index[object.meta_type] = ids
        ids[id] = 1

    def _delOb(self, id):
        """Remove the item `id`, as `BTreeFolder2Base._delOb` does."""
        object = self._tree[id]
        ids = self._mt_index[object.meta_type]
        del ids[id]
        if not ids:
            del self._mt_index[object.meta_type]
        del self._tree[id]
        self._count.change(-1)


class Item(Persistent):
    """An item of a folder."""

    meta_type = "Test Item"


class KeyReference:
    """A key reference of `five.intid`: a plain object, which the buckets
    of the `IntIds` keep inline, and which refers to a content object."""

    def __init__(self, object):
        self.object = object


def binary():
    """Return the path of the test binary `loupe_edit`."""
    path = pathlib.Path(ZoeServer.binary()).parent / "examples" / "loupe_edit"
    if not path.exists():
        pytest.fail(f"{path} does not exist: run `cargo test -p zoe-loupe` first")
    return path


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


def item_link(folder, id):
    """The link of the item `id` of the folder of oid `folder`."""
    return {
        "container": oid(folder),
        "place": {"kind": "item", "id": id, "meta_type": Item.meta_type},
    }


def typed(value):
    return {"type": "str", "value": value}


def create(folder, id):
    """The operation that creates an `Item` with the id `id` in the folder
    of oid `folder`."""
    return {
        "op": "create",
        "class": f"{Item.__module__}.Item",
        "state": {"type": "dict", "value": [[typed("id"), typed(id)]]},
        "link": item_link(folder, id),
    }


def unlink(folders, name, id):
    """The operation that removes the item `id` of the folder `name`."""
    return {
        "op": "delete",
        "oid": oid(folders[(name, id)]),
        "link": item_link(folders[name], id),
        "removal": "unlink",
    }


def item_id(i):
    return f"item-{i:05d}"


def open_db(path, read_only=False):
    return ZODB.DB(zoe.Storage(str(path), read_only=read_only))


def write(path, call):
    """Run `call` with the root of a `ZODB.DB` on the store, in one
    transaction, and return what it returns."""
    db = open_db(path)
    try:
        with db.transaction() as conn:
            return call(conn.root())
    finally:
        db.close()


def read(path, call):
    """Run `call` with the root of a read-only `ZODB.DB` on the store."""
    db = open_db(path, read_only=True)
    try:
        conn = db.open()
        try:
            return call(conn.root(), db)
        finally:
            conn.close()
    finally:
        db.close()


def last_tid(path):
    return read(path, lambda root, db: db.storage.lastTransaction())


def children(node):
    """Return the children and the keys of the BTree node `node`."""
    items = node.__getstate__()[0]
    return list(items[::2]), list(items[1::2])


def root_size(tree):
    """Return the number of children of the root of `tree`."""
    state = tree.__getstate__()
    if state is None or len(state) == 1:
        return 1
    return len(state[0]) // 2 + 1


def oids_of(folder):
    """The oid of the folder and of each of its items, by id."""
    found = {folder.id: u64(folder._p_oid)}
    for id, item in folder._tree.items():
        found[(folder.id, id)] = u64(item._p_oid)
    return found


def fill(path, folders, name, bucket_index, inner_index=None):
    """Fill a bucket of the folder `name` to the largest size, with Python.
    The bucket is the child `bucket_index` of the root, or of the inner
    node `inner_index` of the root. Return the first key of the bucket."""

    def call(root):
        folder = root[name]
        nodes, _ = children(folder._tree)
        if inner_index is not None:
            nodes, _ = children(nodes[inner_index])
        bucket = nodes[bucket_index]
        first = bucket.minKey()
        for j in range(MAX_LEAF - len(bucket)):
            item = Item()
            item.id = f"{first}-f{j:02d}"
            folder._setOb(item.id, item)
        assert len(bucket) == MAX_LEAF
        return first

    first = write(path, call)
    folders.update(read(path, lambda root, db: oids_of(root[name])))
    return first


def verify(path, expected):
    """Check each folder of `expected`: its trees are sound, and its ids,
    `_count()` and `_mt_index` agree with the ids of `expected`."""

    def call(root, db):
        for name, ids in expected.items():
            folder = root[name]
            check(folder._tree)
            check(folder._mt_index)
            # The keys come from the chain of the buckets.
            assert list(folder._tree.keys()) == sorted(ids), name
            assert folder._count() == len(ids), name
            for id in ids:
                assert folder._tree[id].id == id, (name, id)
            members = folder._mt_index.get(Item.meta_type, OIBTree())
            check(members)
            assert set(members.keys()) == ids, name
            assert set(folder._mt_index.keys()) == ({Item.meta_type} if ids else set())

    read(path, call)


def build_deep(path):
    """Write the deep folder and the wide folder. Return the oids of the
    folders and of their items, and the ids of each folder."""

    def call(root):
        deep = Folder("deep")
        for i in range(DEEP):
            item = Item()
            item.id = item_id(i)
            deep._setOb(item.id, item)
        root["deep"] = deep
        wide = Folder("wide")
        i = 0
        while root_size(wide._tree) < 2 * MAX_INTERNAL - 1:
            item = Item()
            item.id = item_id(i)
            wide._setOb(item.id, item)
            i += 1
        root["wide"] = wide

    write(path, call)
    folders = {}
    expected = {}
    for name in ("deep", "wide"):
        folders.update(read(path, lambda root, db, name=name: oids_of(root[name])))
        expected[name] = read(
            path, lambda root, db, name=name: set(root[name]._tree.keys())
        )
    return folders, expected


def test_loupe_writes_a_btree_of_depth_two_as_btrees_does(tmp_path):
    store = tmp_path / "store"
    folders, expected = build_deep(store)
    deep = folders["deep"]

    def shape(root, db):
        nodes, keys = children(root["deep"]._tree)
        sizes = [len(children(node)[0]) for node in nodes]
        return [type(node).__name__ for node in nodes], sizes, keys

    kinds, sizes, _ = read(store, shape)
    # A root of inner nodes: one full, one not.
    assert set(kinds) == {"OOBTree"}
    assert MAX_INTERNAL in sizes
    full = sizes.index(MAX_INTERNAL)
    room = next(i for i, size in enumerate(sizes) if 0 < i and size < MAX_INTERNAL)
    assert (
        read(store, lambda root, db: root_size(root["wide"]._tree))
        == 2 * MAX_INTERNAL - 1
    )
    verify(store, expected)

    # An insert that goes down through a full inner node, into a bucket
    # that is not full.
    new = f"{item_id(100)}-a"
    run(store, [create(deep, new)])
    expected["deep"].add(new)
    verify(store, expected)

    # An insert into a full bucket below an inner node with room splits
    # the bucket, and the inner node gets the new bucket.
    first = fill(store, folders, "deep", 1, room)
    expected["deep"] = read(store, lambda root, db: set(root["deep"]._tree.keys()))
    new = f"{first}-z"
    run(store, [create(deep, new)])
    expected["deep"].add(new)
    after = read(store, shape)[1]
    assert after[room] == sizes[room] + 1
    verify(store, expected)

    # An insert that splits a full inner node, or the root, is refused and
    # writes nothing.
    first = fill(store, folders, "deep", 3, full)
    expected["deep"] = read(store, lambda root, db: set(root["deep"]._tree.keys()))
    before = last_tid(store)
    error = run(store, [create(deep, f"{first}-z")], failure=True)
    assert "splits a node of the BTree" in error
    assert last_tid(store) == before
    first = fill(store, folders, "wide", 7)
    expected["wide"] = read(store, lambda root, db: set(root["wide"]._tree.keys()))
    before = last_tid(store)
    error = run(store, [create(folders["wide"], f"{first}-z")], failure=True)
    assert "splits the root of the BTree" in error
    assert last_tid(store) == before
    verify(store, expected)

    # The removal of the key that separates an inner node in the root: the
    # root takes the new first key of the inner node. The removal of the
    # key that separates a bucket in an inner node: the inner node takes
    # the new first key of the bucket.
    def separators(root, db):
        nodes, keys = children(root["deep"]._tree)
        inner_nodes, inner_keys = children(nodes[room])
        return keys[room - 1], inner_keys[1]

    upper, lower = read(store, separators)
    run(store, [unlink(folders, "deep", upper), unlink(folders, "deep", lower)])
    expected["deep"] -= {upper, lower}

    def updated(root, db):
        nodes, keys = children(root["deep"]._tree)
        inner_nodes, inner_keys = children(nodes[room])
        assert keys[room - 1] == nodes[room].minKey()
        assert inner_keys[1] == inner_nodes[2].minKey()

    read(store, updated)
    verify(store, expected)

    # A removal that empties a bucket after the first of an inner node
    # takes the bucket out of the node and out of the chain.
    def leave_one(index):
        def call(root):
            folder = root["deep"]
            nodes, _ = children(folder._tree)
            bucket = children(nodes[room])[0][index]
            ids = list(bucket.keys())
            for id in ids[1:]:
                folder._delOb(id)
            return ids[0], ids[1:]

        last, removed = write(store, call)
        expected["deep"] -= set(removed)
        return last

    count = read(store, shape)[1][room]
    last = leave_one(2)
    run(store, [unlink(folders, "deep", last)])
    expected["deep"].remove(last)
    assert read(store, shape)[1][room] == count - 1
    verify(store, expected)

    # A removal that would empty the first bucket of an inner node is
    # refused and writes nothing.
    last = leave_one(0)
    verify(store, expected)
    before = last_tid(store)
    error = run(store, [unlink(folders, "deep", last)], failure=True)
    assert "empties the first bucket of a node" in error
    assert last_tid(store) == before
    verify(store, expected)


def build_ordered(path):
    """Write the folders for the orders of `plone.folder`. Return the oids
    of the folders and of their items."""

    def call(root):
        made = {}
        for name in ("ordered", "defaulted", "unordered", "annotated", "plain"):
            folder = Folder(name)
            for i in range(3):
                item = Item()
                item.id = item_id(i)
                folder._setOb(item.id, item)
            root[name] = folder
            made[name] = folder
        ids = [item_id(i) for i in range(3)]
        # The annotations of the default ordering of `plone.folder`.
        annotations = OOBTree()
        annotations["plone.folder.ordered.order"] = PersistentList(ids)
        annotations["plone.folder.ordered.pos"] = OIBTree(
            {id: i for i, id in enumerate(ids)}
        )
        made["ordered"].__annotations__ = annotations
        # A folder whose ordering is the default one, and that has no
        # annotations yet.
        made["defaulted"]._ordering = ""
        # An unordered folder keeps no order, even with stale annotations.
        made["unordered"]._ordering = "unordered"
        stale = OOBTree()
        stale["plone.folder.ordered.order"] = PersistentList(ids)
        made["unordered"].__annotations__ = stale
        # Annotations without an order.
        other = OOBTree()
        other["some.other.key"] = PersistentMapping()
        made["annotated"].__annotations__ = other

    write(path, call)
    folders = {}
    for name in ("ordered", "defaulted", "unordered", "annotated", "plain"):
        folders.update(read(path, lambda root, db, name=name: oids_of(root[name])))
    return folders


def test_loupe_refuses_writes_in_a_folder_that_keeps_an_order(tmp_path):
    store = tmp_path / "store"
    folders = build_ordered(store)
    before = last_tid(store)
    refused = [
        create(folders["ordered"], "new"),
        create(folders["defaulted"], "new"),
        unlink(folders, "ordered", item_id(0)),
        {
            "op": "delete",
            "oid": oid(folders[("ordered", item_id(1))]),
            "link": item_link(folders["ordered"], item_id(1)),
            "removal": "delete",
        },
        {
            "op": "move",
            "oid": oid(folders[("ordered", item_id(2))]),
            "from": item_link(folders["ordered"], item_id(2)),
            "to": item_link(folders["plain"], "moved"),
        },
        {
            "op": "move",
            "oid": oid(folders[("plain", item_id(2))]),
            "from": item_link(folders["plain"], item_id(2)),
            "to": item_link(folders["ordered"], "moved"),
        },
        {
            "op": "copy",
            "oid": oid(folders[("plain", item_id(0))]),
            "to": item_link(folders["ordered"], "copied"),
        },
    ]
    for operation in refused:
        error = run(store, [operation], failure=True)
        assert "plone.folder" in error, error
    assert last_tid(store) == before

    # An unordered folder and a folder whose annotations hold no order
    # take writes.
    run(
        store,
        [
            create(folders["unordered"], "new"),
            create(folders["annotated"], "new"),
            unlink(folders, "annotated", item_id(0)),
        ],
    )
    ids = {item_id(i) for i in range(3)}
    verify(
        store,
        {
            "ordered": ids,
            "defaulted": ids,
            "unordered": ids | {"new"},
            "annotated": (ids - {item_id(0)}) | {"new"},
            "plain": ids,
        },
    )


def test_loupe_refuses_a_move_below_the_object_that_other_objects_refer_to(tmp_path):
    store = tmp_path / "store"

    def call(root):
        archive = Folder("archive")
        other = Folder("other")
        a = Folder("A")
        b = Folder("B")
        a._setOb("B", b)
        archive._setOb("A", a)
        root["archive"] = archive
        root["other"] = other
        ids = IOBTree()
        ids[1] = KeyReference(a)
        ids[2] = KeyReference(b)
        root["intids"] = ids

    write(store, call)
    folders = {}
    for name in ("archive", "other"):
        folders.update(read(store, lambda root, db, name=name: oids_of(root[name])))
    a = folders[("archive", "A")]
    b = read(store, lambda root, db: u64(root["archive"]._tree["A"]._tree["B"]._p_oid))

    def move(to):
        return {
            "op": "move",
            "oid": oid(a),
            "from": {
                "container": oid(folders["archive"]),
                "place": {"kind": "item", "id": "A", "meta_type": None},
            },
            "to": to,
        }

    before = last_tid(store)
    below = [
        {"container": oid(b), "place": {"kind": "item", "id": "a", "meta_type": None}},
        {"container": oid(b), "place": {"kind": "attribute", "at": "/inner"}},
    ]
    for to in below:
        error = run(store, [move(to)], failure=True)
        assert "lies below it" in error, error
    assert last_tid(store) == before

    # A move into another folder goes through.
    to = {
        "container": oid(folders["other"]),
        "place": {"kind": "item", "id": "A", "meta_type": None},
    }
    run(store, [move(to)])

    def moved(root, db):
        assert "A" not in root["archive"]._tree
        assert u64(root["other"]._tree["A"]._p_oid) == a
        assert root["other"]._tree["A"]._tree["B"]._p_oid == p64(b)
        for name in ("archive", "other"):
            check(root[name]._tree)
            check(root[name]._mt_index)
        assert root["archive"]._count() == 0
        assert root["other"]._count() == 1
        assert set(root["other"]._mt_index[Folder.meta_type].keys()) == {"A"}

    read(store, moved)
