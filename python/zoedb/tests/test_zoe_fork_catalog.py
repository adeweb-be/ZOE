"""Acceptance test of the catalog mirror and the text index of a fork in
the process (ADR 0063, section 8).

A closed base holds a catalog of Products.ZCatalog with 6 objects, its
registration key, the settings of its text index `Title` and a text for
each object. A fork of the base at its last tid opens with `zoe.Storage`:

- before any write, `catalog_query` and `text_query` of the fork give the
  answers of the base at the fork tid;
- after the fork catalogs a new object, gives it a text and unindexes the
  text of another object, they give the answers of the fork, and the
  snapshot at the fork tid still gives the answers of the base;
- the fork builds its text index in its own folder, and no byte of the
  base changes.
"""

import hashlib
import json
import os
import time

import pytest
import transaction
import ZODB
from support import TIMEOUT
from ZODB.Connection import TransactionMetaData

import zoe
import zoe.kv
import zoe.storage

pytest.importorskip("Products.ZCatalog")

SETTINGS = {
    "indexes": {
        "Title": {
            "indexed_attrs": ["Title"],
            "mode": "enhanced",
            "language": ["en"],
            "boosts": {},
            "fuzzy": 0,
        }
    }
}

KINDS = ("Document", "Folder")
WORDS = ("kalo", "mite")


class Content:
    """An object to catalog."""

    def __init__(self, **attributes):
        self.__dict__.update(attributes)


def files(folder):
    """Return the hash of each file under `folder`, by path."""
    found = {}
    for top, _, names in os.walk(folder):
        for name in names:
            path = os.path.join(top, name)
            with open(path, "rb") as file:
                found[path] = hashlib.sha256(file.read()).hexdigest()
    return found


def after(tid):
    """The exclusive tid of the snapshot that holds `tid`."""
    return (int.from_bytes(tid, "big") + 1).to_bytes(8, "big")


def text_of(i):
    """The text of the object `i`."""
    return "kalo mite" if i % 3 == 0 else "kalo"


def clause(words):
    return {
        "i": "Title",
        "q": {"n": "atom", "w": list(words)},
        "lg": None,
        "cl": [],
        "st": [],
        "set": None,
    }


def kind_plan(kind):
    clause = {"k": "v", "i": "portal_type", "q": [kind], "and": False}
    clause.update({"r": None, "not": []})
    return {"c": [clause], "s": [], "l": None, "bs": 0, "bz": None}


def commit(storage, stage):
    """Commit a transaction of `storage` in which `stage(t)` stages its
    deltas. Return the tid."""
    t = TransactionMetaData()
    storage.tpc_begin(t)
    stage(t)
    storage.tpc_vote(t)
    return storage.tpc_finish(t)


def settled(call):
    """The result of `call` once the text index answers."""
    deadline = time.monotonic() + TIMEOUT
    while True:
        try:
            return call()
        except zoe.storage.Unavailable:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.05)


def answers(storage, oid, tid):
    """The rids of each kind through `catalog_query`, then the rids of
    each word through `text_query`, at the snapshot `tid`."""
    found = {}
    for kind in KINDS:
        plan = dict(kind_plan(kind), cols=None, rn=0)
        deadline = time.monotonic() + TIMEOUT
        while True:
            reply = storage.catalog_query(oid, tid, plan)
            if reply.get("f") is None:
                break
            assert time.monotonic() < deadline, reply
            time.sleep(0.05)
        found[kind] = sorted(reply["r"])
    for word in WORDS:
        reply = settled(lambda word=word: storage.text_query(oid, tid, clause([word])))
        found[word] = sorted(reply["r"])
    return found


def make_base(path):
    """Write a catalog of 6 objects, its registration key, the settings of
    its text index and the text of each object to a new store in `path`.
    Return the oid of the catalog, the rids by path and the answers at the
    last tid."""
    from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
    from Products.ZCatalog.Catalog import Catalog

    db = ZODB.DB(zoe.Storage(path))
    try:
        connection = db.open()
        catalog = Catalog()
        catalog.addIndex("portal_type", FieldIndex("portal_type"))
        connection.root()["catalog"] = catalog
        transaction.commit()
        for i in range(6):
            content = Content(portal_type=KINDS[i % 2])
            catalog.catalogObject(content, f"/site/item-{i}")
        oid = catalog._p_oid
        zoe.kv.Namespace(connection, "durable", "zoe.catalog").set(oid, b"")
        settings = json.dumps(SETTINGS).encode()
        zoe.kv.Namespace(connection, "durable", "zoe.text").set(oid, settings)
        transaction.commit()
        rids = dict(catalog.uids.items())
        connection.close()
    finally:
        db.close()
    storage = zoe.Storage(path)
    try:
        before = after(storage.lastTransaction())
        tid = commit(
            storage,
            lambda t: [
                storage.text_set(
                    oid, "Title", rids[f"/site/item-{i}"], "en", text_of(i), before, t
                )
                for i in range(6)
            ],
        )
        found = answers(storage, oid, after(tid))
    finally:
        storage.close()
    return oid, rids, found


def test_the_mirror_and_the_text_index_of_a_fork_follow_the_view_of_the_fork(
    tmp_path,
):
    base, fork = str(tmp_path / "base"), str(tmp_path / "fork")
    oid, rids, of_base = make_base(base)
    assert of_base["mite"] == sorted([rids["/site/item-0"], rids["/site/item-3"]])
    before = files(base)
    fork_tid = zoe.fork(base, fork)
    at_fork = after(fork_tid)

    storage = zoe.Storage(fork)
    db = ZODB.DB(storage)
    try:
        # Before any write, the fork gives the answers of the base.
        assert answers(storage, oid, at_fork) == of_base

        # The fork catalogs a new object, gives it a text, and unindexes
        # the text of another object.
        connection = db.open()
        catalog = connection.root()["catalog"]
        catalog.catalogObject(Content(portal_type="Document"), "/site/item-6")
        transaction.commit()
        new = catalog.uids["/site/item-6"]
        connection.close()
        gone = rids["/site/item-3"]
        now = after(storage.lastTransaction())
        tid = commit(
            storage,
            lambda t: (
                storage.text_set(oid, "Title", new, "en", "kalo mite", now, t),
                storage.text_unindex(oid, "Title", gone, now, t),
            ),
        )
        expected = {
            "Document": sorted(of_base["Document"] + [new]),
            "Folder": of_base["Folder"],
            "kalo": sorted([r for r in of_base["kalo"] if r != gone] + [new]),
            "mite": sorted([r for r in of_base["mite"] if r != gone] + [new]),
        }
        assert answers(storage, oid, after(tid)) == expected
        # The snapshot at the fork tid still gives the answers of the base.
        assert answers(storage, oid, at_fork) == of_base
        # The build of the index runs beside the queries, and a close stops
        # it.
        deadline = time.monotonic() + TIMEOUT
        while not os.path.isdir(os.path.join(fork, "text")):
            assert time.monotonic() < deadline, "the fork builds no text index"
            time.sleep(0.05)
    finally:
        db.close()

    # The fork builds its text index in its own folder.
    assert os.path.isdir(os.path.join(fork, "text"))
    assert files(base) == before
