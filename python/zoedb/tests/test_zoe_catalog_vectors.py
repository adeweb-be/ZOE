"""Acceptance test of the vector clause of `catalog_query` (ADR 0073,
section 6).

A store holds a catalog of Products.ZCatalog with a security index, its
registration key in `zoe.catalog`, the settings of its text index in
`zoe.text`, the policy of its vectors in `zoe.vectors` and a text of each
object in `SearchableText`. `zoe.Storage` with the stub provider answers
plans with a vector clause from the mirror of the process:

- the mode `vector` gives the allowed rids by the cosine of their best
  passage, with their passages: tuples `(index, number, start, end, score,
  text)`, each a slice of the live text;
- the mode `hybrid` fuses the text clause and the vectors, and gives the
  pending count;
- the mode `bm25` gives the reply of the text clause, with passages that
  have no score;
- a seed gives the documents near to it, never itself;
- a clause of a bad form gives the reason `plan`.

Then `zoe serve` serves the same store with the stub provider, and
`zoe.zeo.ClientStorage` with the native client inside gives the same
replies.
"""

import json
import time

import pytest
import transaction
import ZODB
from support import TIMEOUT, _begin, native

import zoe
import zoe.kv
import zoe.storage
from zoe.testing import ZoeServer

pytest.importorskip("Products.ZCatalog")

INDEX = "SearchableText"
STUB = {"embed_provider": "stub", "embed_dimension": 8}
SETTINGS = {
    "indexes": {
        INDEX: {
            "indexed_attrs": [INDEX],
            "mode": "enhanced",
            "language": ["en"],
            "boosts": {},
            "fuzzy": 0,
        }
    }
}
POLICY = {"models": ["stub-8"], "size": 60, "overlap": 10}
WORDS = ("kalo mite", "kalo", "mite ruso", "tavo pelo")
COUNT = 9


class Content:
    """An object to catalog."""

    def __init__(self, **attributes):
        self.__dict__.update(attributes)


def allowed(i):
    """Tell if Anonymous may view the object `i`."""
    return i % 3 != 0


def text(i):
    """The text of the object `i`: three sentences."""
    return (
        f"Item {i} opens with plain words. Then it holds {WORDS[i % 4]} in "
        f"its middle line. The last line of item {i} closes the text."
    )


def after(tid):
    """The exclusive tid of the snapshot that holds `tid`."""
    return (int.from_bytes(tid, "big") + 1).to_bytes(8, "big")


def make_catalog(path):
    """Write the catalog, its keys and the texts of its objects to a new
    store in `path`. Return the oid of the `Catalog` object and the text of
    each rid, and the rids that Anonymous may view."""
    from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
    from Products.PluginIndexes.KeywordIndex.KeywordIndex import KeywordIndex
    from Products.ZCatalog.Catalog import Catalog

    db = ZODB.DB(zoe.Storage(str(path)))
    try:
        connection = db.open()
        catalog = Catalog()
        catalog.addIndex("portal_type", FieldIndex("portal_type"))
        catalog.addIndex("allowedRolesAndUsers", KeywordIndex("allowedRolesAndUsers"))
        connection.root()["catalog"] = catalog
        transaction.commit()
        for i in range(COUNT):
            catalog.catalogObject(
                Content(
                    portal_type="Document" if i % 2 == 0 else "Folder",
                    allowedRolesAndUsers=["Anonymous" if allowed(i) else "Reader"],
                ),
                f"/site/item-{i}",
            )
        oid = catalog._p_oid
        zoe.kv.Namespace(connection, "durable", "zoe.catalog").set(oid, b"")
        zoe.kv.Namespace(connection, "durable", "zoe.text").set(
            oid, json.dumps(SETTINGS).encode()
        )
        zoe.kv.Namespace(connection, "durable", "zoe.vectors").set(
            oid, json.dumps(POLICY).encode()
        )
        transaction.commit()
        rids = {int(p.rsplit("-", 1)[1]): rid for p, rid in catalog.uids.items()}
        connection.close()
    finally:
        db.close()
    storage = zoe.Storage(str(path))
    try:
        before = after(storage.lastTransaction())
        txn = _begin(storage, "", "", None, None)
        for i, rid in rids.items():
            storage.text_set(oid, INDEX, rid, "en", text(i), before, txn)
        storage.tpc_vote(txn)
        storage.tpc_finish(txn)
    finally:
        storage.close()
    texts = {rid: text(i) for i, rid in rids.items()}
    viewable = {rid for i, rid in rids.items() if allowed(i)}
    return oid, texts, viewable


def keys(index, *values):
    return {"k": "v", "i": index, "q": list(values), "and": False, "r": None, "not": []}


def security():
    return keys("allowedRolesAndUsers", "Anonymous")


def text_clause(word):
    return {
        "k": "t",
        "i": INDEX,
        "q": {"n": "atom", "w": [word]},
        "lg": None,
        "cl": [],
        "st": [],
        "set": None,
    }


def vector(mode, **keys):
    return {"k": "e", "m": mode, **keys}


def plan(clauses, rn=20, b_size=None):
    return {
        "c": list(clauses),
        "s": [],
        "l": None,
        "bs": 0,
        "bz": b_size,
        "cols": None,
        "rn": rn,
    }


def plans(seed):
    """The plans of each mode, by name."""
    return {
        "vector": plan([security(), vector("vector", q="kalo mite", ps=2)]),
        "hybrid": plan(
            [security(), text_clause("kalo"), vector("hybrid", q="kalo", ps=3, n=5)],
            b_size=4,
        ),
        "bm25": plan([security(), text_clause("mite"), vector("bm25", ps=2)]),
        "text": plan([security(), text_clause("mite")]),
        "seed": plan([keys("portal_type", "Document"), vector("vector", seed=seed)]),
    }


BAD = [
    plan([vector("vector", q="kalo"), vector("vector", q="mite")]),
    plan([text_clause("kalo"), vector("vector", q="kalo")]),
    plan([vector("hybrid", q="kalo")]),
    plan([vector("vector", q="kalo", n=0)]),
    plan([vector("vector", q="kalo", ps=17)]),
    plan([vector("vector", q="kalo", seed=1)]),
    plan([vector("bm25", seed=1)]),
]


def settled(storage, oid, tid, query, count):
    """The reply of `query` once the mirror, the text index and the vectors
    answer it with `count` rids and no pending text."""
    deadline = time.monotonic() + TIMEOUT
    while True:
        try:
            reply = storage.catalog_query(oid, tid, query)
        except zoe.storage.Unavailable:
            reply = None
        if (
            reply is not None
            and reply.get("f") is None
            and reply.get("pd") == 0
            and len(reply["r"]) == count
        ):
            return reply
        assert time.monotonic() < deadline, reply
        time.sleep(0.05)


def check_passages(reply, texts, scored):
    """Each passage of `reply` is a slice of the live text of its rid."""
    assert len(reply["ps"]) == len(reply["r"])
    for rid, found in zip(reply["r"], reply["ps"], strict=True):
        live = texts[rid].encode()
        for passage in found:
            assert isinstance(passage, tuple)
            index, number, start, end, score, value = passage
            assert index == INDEX
            assert number >= 0
            assert live[start:end].decode() == value
            assert (score is not None) == scored


def answer(storage, oid, texts, viewable):
    """Run each plan on `storage` and check the replies. Return them by
    name."""
    tid = after(storage.lastTransaction())
    seed = sorted(viewable)[0]
    queries = plans(seed)
    out = {"vector": settled(storage, oid, tid, queries["vector"], len(viewable))}
    for name, query in queries.items():
        if name != "vector":
            out[name] = storage.catalog_query(oid, tid, query)
    found = out["vector"]
    assert set(found["r"]) == viewable
    assert len(found["sc"]) == len(found["r"])
    assert found["sc"] == sorted(found["sc"], reverse=True)
    assert found.get("vx") is None
    check_passages(found, texts, scored=True)
    assert all(1 <= len(p) <= 2 for p in found["ps"])

    hybrid = out["hybrid"]
    assert len(hybrid["r"]) == 4
    assert set(hybrid["r"]) <= viewable
    assert hybrid["pd"] == 0
    assert hybrid["sc"] == sorted(hybrid["sc"], reverse=True)
    check_passages(hybrid, texts, scored=True)

    bm25 = out["bm25"]
    assert bm25["r"] == out["text"]["r"]
    assert bm25["sc"] == out["text"]["sc"]
    assert "pd" not in bm25
    check_passages(bm25, texts, scored=False)

    near = out["seed"]
    assert near["r"] and seed not in near["r"]
    assert "ps" not in near

    for query in BAD:
        assert storage.catalog_query(oid, tid, query)["f"] == "plan", query
    return tid, out


def test_zoe_storage_answers_the_vector_clause(tmp_path):
    path = tmp_path / "store"
    oid, texts, viewable = make_catalog(path)
    storage = zoe.Storage(str(path), **STUB)
    try:
        answer(storage, oid, texts, viewable)
    finally:
        storage.close()


def test_the_native_client_gives_the_replies_of_the_process(tmp_path):
    path = tmp_path / "store"
    oid, texts, viewable = make_catalog(path)
    storage = zoe.Storage(str(path), **STUB)
    try:
        tid, local = answer(storage, oid, texts, viewable)
    finally:
        storage.close()
    seed = sorted(viewable)[0]
    args = ["--embed-provider", "stub", "--embed-dimension", "8"]
    with ZoeServer(str(path), args=args) as server:
        remote = native(server)
        try:
            queries = plans(seed)
            settled(remote, oid, tid, queries["vector"], len(viewable))
            for name, query in queries.items():
                assert remote.catalog_query(oid, tid, query) == local[name], name
            for query in BAD:
                assert remote.catalog_query(oid, tid, query)["f"] == "plan"
        finally:
            remote.close()
