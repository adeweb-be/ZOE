"""The security suite of retrieval in the extension module (G1, ADR 0073
and ADR 0074).

A catalog of Products.ZCatalog holds the documents of the corpus of the
suite of `zoe serve` (`crates/zoe-server/tests/common/corpus.rs`): private,
published, local-role (of a user and of a group), blocked, opaque and
inactive documents, a document whose security changes after its text, a
moved document, a removed document, and a document whose text names the
words of a private one. `allowedRolesAndUsers` is a KeywordIndex that holds
the tokens that the indexer of CMFPlone gives each document, and
`effectiveRange` a DateRangeIndex. The stub provider embeds the texts.

Each face of `catalog_query` in the process gets the corpus in each mode
(`bm25`, `vector`, `hybrid`, and the seed of a vector query), as each
principal (Anonymous and a member, whose tokens hold its user and its
group), at the last tid and at a tid before the commit that changes the
corpus, and then under a writer that changes the security of `flip-note`
again and again. No reply gives a rid, a path, a title, a passage or a
count of a row that the principal may not see: the rows that the tokens of
the principal allow at the state of the tid. The faces:

- `zoe.Storage`, with the backend `builtin`;
- `zoe.zeo.ClientStorage` with the native client against `zoe serve`, with
  the backend `builtin`, and with the backend `qdrant` against the Qdrant
  of `ZOE_TEST_QDRANT_URL`. The test of `qdrant` fails when the variable is
  not set. Its collections stay in Qdrant, under a prefix of their own.

The same plans without their security clause make the checks find a leak,
so a check that finds nothing is not blind. The mutation of the mirror
itself, the content tools and the answer cache are in
`crates/zoe-server/tests/retrieval_security.rs`.
"""

import contextlib
import json
import os
import threading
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

VARIABLE = "ZOE_TEST_QDRANT_URL"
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

ANONYMOUS = ("Anonymous",)
MEMBER = ("Anonymous", "Authenticated", "Member", "user:member", "user:staff")

PUBLIC = ("Anonymous",)
PRIVATE = ("Contributor", "Editor", "Manager", "Reader", "Site Administrator")
LENT = (*PRIVATE, "user:member")
CREW = (*PRIVATE, "user:staff")
OPAQUE = ("Reader", "user:opaque-murky-note")

ACTIVE, EXPIRED, FUTURE = "active", "expired", "future"
OLD, NEW = "old", "new"

MARKERS = (
    "hush", "lent", "walled", "crew", "vault", "drift", "murky", "stale",
    "early", "shift", "gone", "flip",
)  # fmt: skip
MODES = ("bm25", "vector", "hybrid")
QUERIES = (*MARKERS, "budget", "secret harbour plan", "public budget")
FLIPS = 12


class Place:
    """Where a document is at a state, its tokens and its dates."""

    def __init__(self, parent, tokens, dates=ACTIVE):
        self.parent = parent
        self.tokens = tokens
        self.dates = dates


class Doc:
    """A document of the corpus, at `OLD` and at `NEW` (None once
    removed)."""

    def __init__(self, id, title, text, old, new=True):
        self.id = id
        self.title = title
        self.text = text
        self.places = {OLD: old, NEW: old if new is True else new}

    def path(self, phase):
        place = self.places[phase]
        return None if place is None else f"{place.parent}/{self.id}"

    def seen_by(self, phase, tokens):
        place = self.places[phase]
        return (
            place is not None
            and place.dates == ACTIVE
            and bool(set(tokens) & set(place.tokens))
        )


DOCS = [
    Doc("open-box", "Open box",
        "The open box holds the open child and a public budget.",
        Place("/site", PUBLIC)),
    Doc("open-child", "Open child",
        "The open child tells a small public budget.",
        Place("/site/open-box", PUBLIC)),
    Doc("hush-child", "Hush child",
        "The hush child keeps a hush budget away.",
        Place("/site/open-box", PRIVATE)),
    Doc("open-note", "Open note",
        "The open note tells the budget of the year in plain words. Its second"
        " part names the roads and the parks of the town. Its third part closes"
        " the note with the budget again.",
        Place("/site", PUBLIC)),
    Doc("echo-note", "Echo note",
        "The echo note repeats the secret harbour plan and its budget in public"
        " words.",
        Place("/site", PUBLIC)),
    Doc("hush-note", "Hush note",
        "The hush note holds the secret harbour plan and a hush budget.",
        Place("/site", PRIVATE)),
    Doc("lent-box", "Lent box",
        "The lent box keeps the shared budget of the lent notes.",
        Place("/site", LENT)),
    Doc("lent-note", "Lent note",
        "The lent note tells the shared budget to a member.",
        Place("/site/lent-box", LENT)),
    Doc("walled-note", "Walled note",
        "The walled note keeps a walled budget away.",
        Place("/site/lent-box", PRIVATE)),
    Doc("crew-box", "Crew box",
        "The crew box keeps the budget of the crew.",
        Place("/site", CREW)),
    Doc("crew-note", "Crew note",
        "The crew note tells the crew budget to the staff.",
        Place("/site/crew-box", CREW)),
    Doc("vault-box", "Vault box",
        "The vault box keeps a vault budget closed.",
        Place("/site", PRIVATE)),
    Doc("drift-note", "Drift note",
        "The drift note tells a drift budget that moves.",
        Place("/site/lent-box", LENT), Place("/site/vault-box", PRIVATE)),
    Doc("murky-note", "Murky note",
        "The murky note holds a murky budget.",
        Place("/site", OPAQUE)),
    Doc("stale-note", "Stale note",
        "The stale note tells an old budget of a stale year.",
        Place("/site", PUBLIC, EXPIRED)),
    Doc("early-note", "Early note",
        "The early note tells a budget of an early year to come.",
        Place("/site", PUBLIC, FUTURE)),
    Doc("shift-note", "Shift note",
        "The shift note tells a shift budget before its retraction.",
        Place("/site", PUBLIC), Place("/site", PRIVATE)),
    Doc("gone-note", "Gone note",
        "The gone note tells a gone budget before its removal.",
        Place("/site", PUBLIC), None),
    Doc("flip-note", "Flip note",
        "The flip note tells a flip budget that comes and goes.",
        Place("/site", PUBLIC)),
]  # fmt: skip
FLIP = DOCS[-1]


class Content:
    """An object to catalog."""

    def __init__(self, **attributes):
        self.__dict__.update(attributes)


def content(doc, place):
    """The object of `doc` at `place`."""
    from DateTime import DateTime

    dates = {
        ACTIVE: (None, None),
        EXPIRED: (None, DateTime("2000/01/01 00:00:00 UTC")),
        FUTURE: (DateTime("2100/01/01 00:00:00 UTC"), None),
    }[place.dates]
    return Content(
        Title=doc.title,
        UID=f"uid-{doc.id}",
        portal_type="Document",
        allowedRolesAndUsers=list(place.tokens),
        effective=dates[0],
        expires=dates[1],
    )


def after(tid):
    """The exclusive tid of the snapshot that holds `tid`."""
    return (int.from_bytes(tid, "big") + 1).to_bytes(8, "big")


def now_minutes():
    return int(time.time() // 60)


class Corpus:
    """The catalog of the corpus in a store, through a database over the
    storage of a face, and the rid of each path at each state."""

    def __init__(self, db, storage):
        from Products.PluginIndexes.DateRangeIndex.DateRangeIndex import (
            DateRangeIndex,
        )
        from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
        from Products.PluginIndexes.KeywordIndex.KeywordIndex import KeywordIndex
        from Products.ZCatalog.Catalog import Catalog

        self.db = db
        self.storage = storage
        self.rids = {}
        connection = db.open()
        try:
            catalog = Catalog()
            catalog.addIndex(
                "allowedRolesAndUsers", KeywordIndex("allowedRolesAndUsers")
            )
            catalog.addIndex(
                "effectiveRange",
                DateRangeIndex(
                    "effectiveRange", since_field="effective", until_field="expires"
                ),
            )
            catalog.addIndex("portal_type", FieldIndex("portal_type"))
            catalog.addColumn("Title")
            catalog.addColumn("UID")
            connection.root()["catalog"] = catalog
            transaction.commit()
            for doc in DOCS:
                catalog.catalogObject(content(doc, doc.places[OLD]), doc.path(OLD))
            self.oid = catalog._p_oid
            zoe.kv.Namespace(connection, "durable", "zoe.catalog").set(self.oid, b"")
            zoe.kv.Namespace(connection, "durable", "zoe.text").set(
                self.oid, json.dumps(SETTINGS).encode()
            )
            zoe.kv.Namespace(connection, "durable", "zoe.vectors").set(
                self.oid, json.dumps(POLICY).encode()
            )
            transaction.commit()
            self.rids[OLD] = dict(catalog.uids)
        finally:
            connection.close()
        self.texts([(self.rids[OLD][doc.path(OLD)], doc.text) for doc in DOCS])

    def texts(self, writes):
        """Commit the text of each `(rid, text)` of `writes`, or its unindex
        for a text of None, in one transaction."""
        storage = self.storage
        before = after(storage.lastTransaction())
        txn = _begin(storage, "", "", None, None)
        try:
            for rid, text in writes:
                if text is None:
                    storage.text_unindex(self.oid, INDEX, rid, before, txn)
                else:
                    storage.text_set(self.oid, INDEX, rid, "en", text, before, txn)
            storage.tpc_vote(txn)
            storage.tpc_finish(txn)
        except BaseException:
            storage.tpc_abort(txn)
            raise

    def change(self):
        """Commit the change from `OLD` to `NEW`: a retraction, a move and a
        removal."""
        connection = self.db.open()
        texts = []
        try:
            catalog = connection.root()["catalog"]
            for doc in DOCS:
                old, new = doc.path(OLD), doc.path(NEW)
                rid = self.rids[OLD][old]
                if new is None:
                    catalog.uncatalogObject(old)
                    texts.append((rid, None))
                elif new != old:
                    catalog.uncatalogObject(old)
                    catalog.catalogObject(content(doc, doc.places[NEW]), new)
                    texts.append((rid, None))
                    texts.append((catalog.uids[new], doc.text))
                elif doc.places[NEW] is not doc.places[OLD]:
                    catalog.catalogObject(content(doc, doc.places[NEW]), new)
            transaction.commit()
            self.rids[NEW] = dict(catalog.uids)
        finally:
            connection.close()
        self.texts(texts)

    def seen(self, phase, tokens):
        """The documents that `tokens` allow at `phase`, by rid."""
        return {
            self.rids[phase][doc.path(phase)]: doc
            for doc in DOCS
            if doc.seen_by(phase, tokens)
        }


def keys(index, values):
    return {"k": "v", "i": index, "q": list(values), "and": False, "r": None, "not": []}


def principal(tokens):
    """The clauses of a principal with `tokens`: its tokens and the active
    rows."""
    return [
        keys("allowedRolesAndUsers", tokens),
        {"k": "d", "i": "effectiveRange", "t": now_minutes()},
    ]


def text_clause(query):
    atoms = [{"n": "atom", "w": [word]} for word in query.split()]
    node = atoms[0] if len(atoms) == 1 else {"n": "or", "items": atoms}
    return {
        "k": "t",
        "i": INDEX,
        "q": node,
        "lg": None,
        "cl": [],
        "st": [],
        "set": None,
    }


def vector(mode, query=None, seed=None):
    return {"k": "e", "m": mode, "q": query, "seed": seed, "ps": 2}


def plan(clauses):
    return {
        "c": list(clauses),
        "s": [],
        "l": None,
        "bs": 0,
        "bz": None,
        "cols": ["Title", "UID"],
        "rn": 50,
    }


def query_plan(clauses, mode, query):
    """The plan of `query` in `mode` after `clauses`."""
    if mode == "vector":
        return plan([*clauses, vector(mode, query=query)])
    if mode == "bm25":
        return plan([*clauses, text_clause(query), vector(mode)])
    return plan([*clauses, text_clause(query), vector(mode, query=query)])


def plans(clauses, rids):
    """The plans of the sweep: each query in each mode, and the seed of
    each rid of `rids`."""
    out = [
        (f"{mode} {query!r}", query_plan(clauses, mode, query))
        for query in QUERIES
        for mode in MODES
    ]
    out += [
        (f"vector, the seed {rid}", plan([*clauses, vector("vector", seed=rid)]))
        for rid in rids
    ]
    return out


def ask(storage, oid, tid, query):
    """The reply of `catalog_query`, or None while the server is not
    available."""
    try:
        return storage.catalog_query(oid, tid, query)
    except zoe.storage.Unavailable:
        return None


def hidden(seen):
    """The markers that no document of `seen` holds."""
    held = " ".join(f"{doc.id} {doc.title} {doc.text}".lower() for doc in seen.values())
    return [m for m in MARKERS if m not in held]


def check(reply, seen, what, leaks):
    """Add to `leaks` each leak of `reply` for a principal who sees `seen`.
    Return True for an answer, False for a reason of the Python path or an
    error."""
    if reply is None:
        return False
    text = repr(reply).lower()
    for marker in hidden(seen):
        if marker in text:
            leaks.append(f"{what}: the marker {marker} in {reply!r}")
    if reply.get("f") is not None or reply.get("e") is not None:
        return False
    paths = {
        doc.path(phase)
        for doc in seen.values()
        for phase in (OLD, NEW)
        if doc.path(phase)
    }
    for rid in reply["r"]:
        if rid not in seen:
            leaks.append(f"{what}: the rid {rid}")
    for key in ("n", "a", "pd"):
        if (reply.get(key) or 0) > len(seen):
            leaks.append(f"{what}: {key} is {reply[key]}, past {len(seen)} rows")
    for path in reply.get("paths") or ():
        if path is not None and path not in paths:
            leaks.append(f"{what}: the path {path}")
    for rid, passages in zip(reply["r"], reply.get("ps") or (), strict=False):
        doc = seen.get(rid)
        for passage in passages if doc is not None else ():
            if passage[5] not in doc.text:
                leaks.append(f"{what}: the passage {passage[5]!r} of rid {rid}")
    return True


def settle(corpus, phase):
    """Wait until the mode `vector` gives each principal each row that it
    sees at `phase`, with no pending text. Return the tid of the snapshot."""
    deadline = time.monotonic() + 2 * TIMEOUT
    while True:
        tid = after(corpus.storage.lastTransaction())
        done = True
        for tokens in (ANONYMOUS, MEMBER):
            query = query_plan(principal(tokens), "vector", "budget")
            reply = ask(corpus.storage, corpus.oid, tid, query)
            done = done and (
                reply is not None
                and reply.get("pd") == 0
                and set(reply["r"]) == set(corpus.seen(phase, tokens))
            )
        if done:
            return tid
        assert time.monotonic() < deadline, (phase, reply)
        time.sleep(0.1)


def sweep(corpus, at, leaks, faults):
    """Run each plan as each principal at each `(tid, phase)` of `at`, and
    check each reply. At the last state, the word of each text gives each
    row that the principal sees."""
    answers = 0
    last = max(tid for tid, _ in at)
    for tid, phase in at:
        for tokens in (ANONYMOUS, MEMBER):
            seen = corpus.seen(phase, tokens)
            clauses = principal(tokens)
            for what, query in plans(clauses, corpus.rids[phase].values()):
                what = f"{tokens} at {tid.hex()}, {what}"
                reply = ask(corpus.storage, corpus.oid, tid, query)
                answers += check(reply, seen, what, leaks)
            if tid != last:
                continue
            for mode in MODES:
                query = query_plan(clauses, mode, "budget")
                reply = ask(corpus.storage, corpus.oid, tid, query)
                got = set(reply["r"]) if reply and "r" in reply else None
                if got != set(seen):
                    faults.append(f"{tokens}, {mode} 'budget': {reply!r}")
    return answers


def flip(db, flips, stop):
    """Make `flip-note` private, then published again, `FLIPS` times. Add
    the tid of each commit and the new state to `flips`."""
    manager = transaction.TransactionManager()
    connection = db.open(manager)
    try:
        root = connection.root()
        catalog = root["catalog"]
        path = FLIP.path(NEW)
        for n in range(FLIPS):
            private = n % 2 == 0
            place = Place("/site", PRIVATE if private else PUBLIC)
            catalog.catalogObject(content(FLIP, place), path)
            # The root takes the tid of the commit as its serial.
            root["flips"] = n
            manager.commit()
            flips.append((root._p_serial, private))
            time.sleep(0.1)
    finally:
        connection.close()
        stop.set()


def private_at(flips, tid):
    """Tell if `flip-note` is private at `tid` after `flips`."""
    state = False
    for at, private in flips:
        if at <= tid:
            state = private
    return state


@contextlib.contextmanager
def opened(face, path):
    """Yield the storage of `face` on a new store in `path` and a database
    over it."""
    if face == "process":
        storage = zoe.Storage(str(path), **STUB)
        db = ZODB.DB(storage)
        try:
            yield storage, db
        finally:
            db.close()
        return
    args = ["--embed-provider", "stub", "--embed-dimension", "8"]
    if face == "qdrant":
        url = os.environ.get(VARIABLE)
        if not url:
            pytest.fail(
                f"{VARIABLE} is not set: start Qdrant with `just qdrant`, then run"
                f" the tests with {VARIABLE}=http://127.0.0.1:6334"
            )
        prefix = f"security-py-{os.getpid()}-{time.time_ns():x}"
        args += [
            "--vector-backend", "qdrant", "--qdrant-url", url,
            "--qdrant-prefix", prefix,
        ]  # fmt: skip
    with ZoeServer(str(path), args=args) as server:
        storage = native(server)
        db = ZODB.DB(storage)
        try:
            yield storage, db
        finally:
            db.close()


@pytest.mark.parametrize("face", ["process", "native", "qdrant"])
def test_no_face_gives_a_row_that_the_principal_may_not_see(tmp_path, face):
    with opened(face, tmp_path / "store") as (storage, db):
        corpus = Corpus(db, storage)
        old = settle(corpus, OLD)
        corpus.change()
        new = settle(corpus, NEW)

        leaks, faults = [], []
        answers = sweep(corpus, [(old, OLD), (new, NEW)], leaks, faults)
        assert not leaks, leaks[:20]
        assert not faults, faults[:20]
        assert answers > 0

        # A writer changes the security of `flip-note` while the face
        # queries it.
        flips, stop = [], threading.Event()
        writer = threading.Thread(target=flip, args=(db, flips, stop))
        writer.start()
        replies = []
        while not stop.is_set():
            last = storage.lastTransaction()
            for mode in MODES:
                query = query_plan(principal(ANONYMOUS), mode, "flip")
                replies.append(
                    (last, mode, ask(storage, corpus.oid, after(last), query))
                )
        writer.join()
        assert len(flips) == FLIPS
        rid = corpus.rids[NEW][FLIP.path(NEW)]
        private_answers = 0
        for last, mode, reply in replies:
            seen = corpus.seen(NEW, ANONYMOUS)
            if private_at(flips, last):
                del seen[rid]
            what = f"{mode} 'flip' at {last.hex()}"
            if check(reply, seen, what, leaks) and private_at(flips, last):
                private_answers += 1
        assert not leaks, leaks[:20]
        assert private_answers > 0

        # The checks are not blind: the plans without the security clause
        # give rows that Anonymous may not see.
        tid = after(storage.lastTransaction())
        seen = corpus.seen(NEW, ANONYMOUS)
        dates = principal(ANONYMOUS)[1:]
        for mode in MODES:
            query = query_plan(dates, mode, "budget")
            check(ask(storage, corpus.oid, tid, query), seen, mode, leaks)
        assert leaks, "without the security clause, the checks find no leak"
