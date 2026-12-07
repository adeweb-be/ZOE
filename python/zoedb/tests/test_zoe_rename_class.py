"""Acceptance test of `zoe rename-class` against zodbupdate.

One store that ZODB makes is copied twice. zodbupdate renames a class in
the first copy through `zoe.Storage`, with Python. The console script
`zoe rename-class` renames it in the second copy with the same map, without
Python. Then each current record of both copies names the same class and
holds the same references, and each object of the second copy loads with
the new class and the state of the first copy.
"""

import io
import json
import os
import pickle
import shutil
import subprocess
import sysconfig
from pathlib import Path

import persistent
import ZODB
from BTrees.OOBTree import OOBTree
from persistent.list import PersistentList

import zoe

# The records of items: enough for the BTree to split into buckets.
ITEMS = 100


class Item(persistent.Persistent):
    """The class that the map renames."""

    def __init__(self, number, previous=None):
        self.number = number
        self.title = f"item {number}"
        self.previous = previous
        self.kind = Item


class Renamed(persistent.Persistent):
    """The new name of `Item`."""


class Other(persistent.Persistent):
    """A class that the map does not name. It refers to items.

    It holds no weak reference: zodbupdate 3.0 writes the persistent id
    `['w', (oid,)]` of a weak reference as `['w', oid]`, which ZODB does
    not read.
    """

    def __init__(self, target, peer=None):
        self.target = target
        self.peer = peer


OLD = (Item.__module__, Item.__qualname__)
NEW = (Renamed.__module__, Renamed.__qualname__)


def script():
    """Return the path of the console script in the environment."""
    return Path(sysconfig.get_path("scripts")) / "zoe"


def build(path):
    """Make the store in `path` with ZODB: a BTree of items, objects of the
    other class that refer to items, the old class in the root, and a
    second revision of some items."""
    db = ZODB.DB(zoe.Storage(str(path)))
    try:
        with db.transaction() as conn:
            root = conn.root()
            items = root["items"] = OOBTree()
            previous = None
            for number in range(ITEMS):
                previous = items[f"item-{number:03}"] = Item(number, previous)
            others = root["others"] = PersistentList()
            for number in range(0, ITEMS, 10):
                peer = others[-1] if others else None
                others.append(Other(items[f"item-{number:03}"], peer))
            root["kind"] = Item
        with db.transaction() as conn:
            items = conn.root()["items"]
            for number in range(0, ITEMS, 7):
                items[f"item-{number:03}"].title = f"item {number}, changed"
    finally:
        db.close()


def zodbupdate(path):
    """Rename the old class in the store `path` with zodbupdate."""
    from zodbupdate.update import Updater

    storage = zoe.Storage(str(path))
    try:
        Updater(storage, renames={OLD: NEW})()
    finally:
        storage.close()


def rename_class(path, map_file):
    """Rename the classes of `map_file` in the store `path` with the
    console script. Return its JSON report."""
    environ = {k: v for k, v in os.environ.items() if not k.startswith("ZOE_")}
    result = subprocess.run(
        [str(script()), "rename-class", "--path", str(path), "--map", str(map_file)]
        + ["--format", "json"],
        env=environ,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)


class Reader(pickle.Unpickler):
    """An unpickler that imports no class: a global is its module and its
    name, and a persistent id is kept as it is."""

    def __init__(self, data):
        super().__init__(io.BytesIO(data))
        self.references = []

    def find_class(self, module, name):
        return ("global", module, name)

    def persistent_load(self, pid):
        self.references.append(pid)
        return ("persistent", pid)


def read(data):
    """Return the class and the persistent ids of the record `data`."""
    reader = Reader(data)
    klass = reader.load()
    reader.load()
    return klass, reader.references


def current_records(path):
    """Return the current record of each oid of the store `path`."""
    storage = zoe.Storage(str(path), read_only=True)
    try:
        records, next_oid = {}, None
        while True:
            oid, _, data, next_oid = storage.record_iternext(next_oid)
            records[oid] = data
            if next_oid is None:
                return records
    finally:
        storage.close()


def plain(value):
    """Return `value` with each persistent object as its oid and each class
    as its module and name, for a comparison across two databases."""
    if isinstance(value, persistent.Persistent):
        return ("persistent", value._p_oid)
    if isinstance(value, type):
        return ("class", value.__module__, value.__qualname__)
    if isinstance(value, dict):
        return {plain(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return tuple(plain(v) for v in value)
    return value


def test_rename_class_gives_the_records_of_zodbupdate(tmp_path):
    original, by_python, by_zoe = (tmp_path / n for n in ("store", "python", "zoe"))
    build(original)
    shutil.copytree(original, by_python)
    shutil.copytree(original, by_zoe)
    map_file = tmp_path / "classes.map"
    map_file.write_text(f"{'.'.join(OLD)} {'.'.join(NEW)}\n", encoding="utf-8")

    zodbupdate(by_python)
    report = rename_class(by_zoe, map_file)
    assert report["rewritten"] > ITEMS, report
    assert report["unchanged"] == [] and report["unreadable"] == [], report

    # Each current record names the same class and holds the same
    # references in both copies.
    python_records, zoe_records = current_records(by_python), current_records(by_zoe)
    assert python_records.keys() == zoe_records.keys()
    old, new = ("global", *OLD), ("global", *NEW)
    renamed = 0
    for oid, data in zoe_records.items():
        klass, references = read(data)
        assert (klass, references) == read(python_records[oid]), oid
        assert old not in (klass, *(r[1] for r in references if isinstance(r, tuple)))
        renamed += klass == new
    assert renamed == ITEMS

    # Each object of the second copy loads with the new class and the state
    # that zodbupdate gives.
    python_db = ZODB.DB(zoe.Storage(str(by_python), read_only=True))
    zoe_db = ZODB.DB(zoe.Storage(str(by_zoe), read_only=True))
    try:
        python_conn, zoe_conn = python_db.open(), zoe_db.open()
        assert zoe_conn.root()["kind"] is Renamed
        for oid in zoe_records:
            python_object, zoe_object = python_conn.get(oid), zoe_conn.get(oid)
            python_object._p_activate()
            zoe_object._p_activate()
            assert type(zoe_object) is type(python_object), oid
            assert type(zoe_object) is not Item, oid
            state = plain(zoe_object.__getstate__())
            assert state == plain(python_object.__getstate__()), oid
    finally:
        python_db.close()
        zoe_db.close()
