"""Acceptance test: ZODB loads the edits of the editor of Loupe.

Python writes objects into a ZOE store. The test binary `loupe_edit` of
zoe-loupe (`crates/zoe-loupe/examples/loupe_edit.rs`) then edits attributes
of them through the editor of Loupe, in expert mode: a str, an int, a
list, a `datetime`, a reference and an entry of a `PersistentMapping`.
Each run of the binary is one commit. A `ZODB.DB` on the store then loads
each object with the new value and the other attributes unchanged.

`cargo test` builds the binary next to the `zoe` binary of `ZOE_BINARY`,
in `examples/`.
"""

import datetime
import json
import pathlib
import subprocess

import pytest
import ZODB
from persistent import Persistent
from persistent.mapping import PersistentMapping
from ZODB.utils import p64, u64

import zoe
from zoe.testing import ZoeServer


class Item(Persistent):
    """The class that the test edits."""


class Other(Persistent):
    """The target of a reference."""


def binary():
    """Return the path of the test binary `loupe_edit`."""
    path = pathlib.Path(ZoeServer.binary()).parent / "examples" / "loupe_edit"
    if not path.exists():
        pytest.fail(f"{path} does not exist: run `cargo test -p zoe-loupe` first")
    return path


def build(path):
    """Write an item, two targets and a mapping into a new store. Return
    their oids."""
    db = ZODB.DB(zoe.Storage(str(path)))
    try:
        with db.transaction() as conn:
            first, second = Other(), Other()
            first.name, second.name = "first", "second"
            item = Item()
            item.title = "old title"
            item.count = 7
            item.tags = ["a", "b"]
            item.when = datetime.datetime(2024, 1, 2, 3, 4, 5, 6)
            item.target = first
            item.ratio = 0.5
            item.note = "keep"
            settings = PersistentMapping()
            settings["colour"] = "blue"
            settings["size"] = 3
            conn.root()["item"] = item
            conn.root()["targets"] = [first, second]
            conn.root()["settings"] = settings
        conn = db.open()
        root = conn.root()
        oids = {
            "item": u64(root["item"]._p_oid),
            "first": u64(root["targets"][0]._p_oid),
            "second": u64(root["targets"][1]._p_oid),
            "settings": u64(root["settings"]._p_oid),
        }
        conn.close()
        return oids
    finally:
        db.close()


def edit(path, oid, description, edits):
    """Run the test binary: commit `edits` to the object `oid` of the store
    `path`. Return its report."""
    command = [
        str(binary()),
        str(path),
        f"0x{oid:x}",
        description,
        json.dumps(edits),
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def value(kind, data):
    """Return a typed value of the editor."""
    return {"type": kind, "value": data}


def test_zodb_loads_the_edits_of_loupe(tmp_path):
    store = tmp_path / "store"
    oids = build(store)

    report = edit(
        store,
        oids["item"],
        "edit the item",
        [
            {"op": "set", "at": "/title", "value": value("str", "new title")},
            {"op": "set", "at": "/count", "value": value("int", "42")},
            {"op": "set", "at": "/tags/1", "value": value("str", "c")},
            {"op": "add", "at": "/tags/-", "value": value("int", "9")},
            {
                "op": "set",
                "at": "/when",
                "value": value("date", "2025-06-07T08:09:10.000011"),
            },
            {
                "op": "set",
                "at": "/target",
                "value": value("reference", f"0x{oids['second']:x}"),
            },
        ],
    )
    changed = sorted(change["path"] for change in report["changes"])
    assert changed == ["/count", "/tags/1", "/tags/2", "/target", "/title", "/when"]
    edit(
        store,
        oids["settings"],
        "edit the settings",
        [{"op": "set", "at": "/data/colour", "value": value("str", "green")}],
    )

    db = ZODB.DB(zoe.Storage(str(store), read_only=True))
    try:
        conn = db.open()
        item = conn.get(p64(oids["item"]))
        assert item.title == "new title"
        assert item.count == 42
        assert item.tags == ["a", "c", 9]
        assert item.when == datetime.datetime(2025, 6, 7, 8, 9, 10, 11)
        assert item.target is conn.get(p64(oids["second"]))
        assert item.target.name == "second"
        assert item.ratio == 0.5
        assert item.note == "keep"
        assert sorted(item.__dict__) == [
            "count",
            "note",
            "ratio",
            "tags",
            "target",
            "title",
            "when",
        ]
        settings = conn.get(p64(oids["settings"]))
        assert dict(settings) == {"colour": "green", "size": 3}

        # Each run is one transaction of Loupe.
        log = db.storage.undoLog(0, 2)
        assert [entry["description"] for entry in log] == [
            b"edit the settings",
            b"edit the item",
        ]
        for entry in log:
            assert entry["user_name"].startswith(b"loupe:")
        conn.close()
    finally:
        db.close()
