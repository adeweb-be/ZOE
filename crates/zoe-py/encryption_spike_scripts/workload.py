"""Spike workload: write marked pickles, users, descriptions, extensions,
namespace values and blobs into a store, then scan every file of the store
folder for each marker. Run with and without SPIKE_ENCRYPTION_KEY_FILE."""
import os
import secrets
import sys
import time

import transaction
import ZODB
from persistent.mapping import PersistentMapping
from ZODB.blob import Blob
from ZODB.Connection import TransactionMetaData

import zoe

root_dir = sys.argv[1]
tag = secrets.token_hex(6)
markers = {}


def mark(kind, i):
    m = f"MARK-{kind}-{i}-{tag}"
    markers[m] = kind
    return m


def commit_kv(storage, *writes):
    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    for w in writes:
        storage.kv_set(*w, txn)
    storage.tpc_vote(txn)
    return storage.tpc_finish(txn)


store_a = os.path.join(root_dir, "a")
store_b = os.path.join(root_dir, "b")
t0 = time.time()
storage = zoe.Storage(store_a)
db = ZODB.DB(storage)
conn = db.open()
root = conn.root()
blob_bytes = {}
for t in range(20):
    txn = transaction.get()
    txn.setUser(mark("USER", t))
    txn.note(mark("DESC", t))
    txn.setExtendedInfo("note", mark("EXT", t))
    for i in range(10):
        n = t * 10 + i
        root[n] = PersistentMapping({"title": mark("PICKLE", n), "body": "x" * (n * 37 % 3000)})
    if t % 4 == 0:
        size = [10, 100_000, 1_000_000, 200_000][t // 4 % 4]
        m = mark("BLOB", t)
        content = (m.encode() + b"|") * (size // (len(m) + 1) + 1)
        b = Blob()
        with b.open("w") as f:
            f.write(content)
        root[f"blob{t}"] = b
        blob_bytes[f"blob{t}"] = content
    transaction.commit()

# A rewritten durable row, ephemeral rows, a sequence.
for j in range(50):
    commit_kv(storage, ("durable", "registry", b"title", mark("KVD", j).encode(), None))
for j in range(20):
    commit_kv(storage, ("ephemeral", "sessions", f"s{j}".encode(), mark("KVE", j).encode(), 3600))
seq = storage.sequence("intids")
for _ in range(500):
    seq.next()

# An undo and a pack.
log = db.undoLog(0, 5)
db.undo(log[2]["id"])
transaction.commit()
root["late"] = PersistentMapping({"title": mark("PICKLE", "late")})
transaction.commit()
db.pack()
conn.close()
db.close()

# Reopen and read back.
storage = zoe.Storage(store_a)
db = ZODB.DB(storage)
conn = db.open()
root = conn.root()
ok = 0
for n in range(200):
    if n in root:
        assert root[n]["title"].startswith("MARK-PICKLE-")
        ok += 1
for name, content in blob_bytes.items():
    with root[name].open("r") as f:
        assert f.read() == content, name
assert storage.kv_get("durable", "registry", b"title").startswith(b"MARK-KVD-49")
conn.close()

# A restore copy into a second store.
target = zoe.Storage(store_b)
target.copyTransactionsFrom(storage)
target.close()
db.close()
print(f"workload done in {time.time() - t0:.1f}s: {ok} objects read back, "
      f"{len(blob_bytes)} blobs, {len(markers)} markers")
try:
    from zoe._zoe import _spike_seal_count as count  # noqa
except Exception:
    count = None


def scan(top):
    found = {}
    files = 0
    total = 0
    for dirpath, _, names in os.walk(top):
        for name in names:
            path = os.path.join(dirpath, name)
            try:
                data = open(path, "rb").read()
            except OSError:
                continue
            files += 1
            total += len(data)
            for m, kind in markers.items():
                if m.encode() in data:
                    found.setdefault(kind, set()).add(os.path.relpath(path, top))
    return files, total, found


for top in (store_a, store_b):
    files, total, found = scan(top)
    kinds = sorted(set(markers.values()))
    print(f"scan {os.path.basename(top)}: {files} files, {total} bytes")
    for kind in kinds:
        n = sum(1 for m, k in markers.items() if k == kind)
        where = sorted(found.get(kind, ()))
        print(f"  {kind:7} {n:4} markers: found in {len(where)} files {where[:6]}")
