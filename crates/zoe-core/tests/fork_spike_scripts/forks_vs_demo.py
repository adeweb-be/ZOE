"""Probe: forks through zoe.Storage against stacked DemoStorages.

Synthetic store only. Everything goes to a new directory under TMPDIR and
is removed at the end.
"""

import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import time

import transaction
from persistent.mapping import PersistentMapping
from ZODB.DB import DB
from ZODB.DemoStorage import DemoStorage

import zoe

N = int(os.environ.get("OBJECTS", "10000"))
ROUNDS = int(os.environ.get("ROUNDS", "200"))
READS = int(os.environ.get("READS", "200"))


def hashes(path):
    out = {}
    for d, _, files in os.walk(path):
        for f in files:
            p = os.path.join(d, f)
            if os.path.basename(p) == "lock":
                continue
            with open(p, "rb") as fh:
                out[p] = hashlib.blake2b(fh.read()).hexdigest()
    return out


def build_base(path):
    db = DB(zoe.Storage(path))
    c = db.open()
    root = c.root()
    root["items"] = items = PersistentMapping()
    transaction.commit()
    for start in range(0, N, 1000):
        for i in range(start, min(start + 1000, N)):
            items[i] = PersistentMapping(v=i)
        transaction.commit()
    c.close()
    db.close()


def one_test(storage_of, cleanup, reads):
    """The cycle of one functional test of plone.testing: a stacked
    storage, a database, one commit, reads of base objects, close."""
    storage = storage_of()
    db = DB(storage)
    c = db.open()
    root = c.root()
    items = root["items"]
    for i in range(reads):
        items[(i * 37) % N]["v"]
    root["x"] = time.time()
    transaction.commit()
    c.close()
    db.close()
    cleanup()


def measure(name, make, rounds, reads):
    t0 = time.perf_counter()
    for i in range(rounds):
        make(i, reads)
    dt = time.perf_counter() - t0
    print(f"{name}: {rounds} tests in {dt:.3f}s, {dt / rounds * 1000:.3f} ms each ({reads} reads)")
    return dt / rounds


def child(path, seconds):
    s = zoe.Storage(path)
    db = DB(s)
    c = db.open()
    v = c.root()["items"][7]["v"]
    time.sleep(seconds)
    c.close()
    db.close()
    print(f"child {os.getpid()} read {v} through {os.path.basename(path)}")


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "child":
        child(sys.argv[2], float(sys.argv[3]))
        return
    work = tempfile.mkdtemp(prefix="forkprobe-")
    try:
        base_dir = os.path.join(work, "base")
        build_base(base_dir)
        # A writer open and close of the base writes its own bytes (the
        # header of the database). Two empty cycles show what it writes.
        zoe.Storage(base_dir).close()
        before = hashes(base_dir)
        zoe.Storage(base_dir).close()
        idle = hashes(base_dir)
        print("an idle writer open and close leaves the same bytes:", idle == before)
        if os.environ.get("ONLY_CHECKS"):
            global ROUNDS
            ROUNDS = 5
        base = zoe.Storage(base_dir)
        # Two durable forks of the base, kept for the check of processes.
        keep = [base.fork(os.path.join(work, f"kept{i}")) for i in range(2)]
        for k in keep:
            k.close()

        # One level: the per-test layer straight on the base.
        def demo(i, reads):
            one_test(lambda: DemoStorage(base=base, close_base_on_close=False), lambda: None, reads)

        def fork(durable):
            def run(i, reads):
                d = os.path.join(work, f"f{i}")
                one_test(lambda: base.fork(d, durable=durable), lambda: shutil.rmtree(d), reads)

            return run

        for reads in (0, READS):
            measure("depth 1, DemoStorage", demo, ROUNDS, reads)
            measure("depth 1, fork durable", fork(True), ROUNDS, reads)
            measure("depth 1, fork unsynced", fork(False), ROUNDS, reads)

        # Three levels, as Startup, PloneFixture and the test of
        # plone.testing: two levels stay, the third comes and goes.
        def stack(kind):
            levels = []
            dbs = []
            below = base
            for level in range(2):
                if kind == "demo":
                    s = DemoStorage(base=below, close_base_on_close=False)
                else:
                    s = below.fork(os.path.join(work, f"{kind}-l{level}"), durable=(kind == "durable"))
                db = DB(s)
                c = db.open()
                c.root()[f"level{level}"] = PersistentMapping(n=level)
                transaction.commit()
                c.close()
                levels.append(s)
                dbs.append(db)
                below = s
            return below, dbs

        for kind in ("demo", "durable", "unsynced"):
            top, dbs = stack(kind)

            def run(i, reads, top=top, kind=kind):
                if kind == "demo":
                    one_test(lambda: DemoStorage(base=top, close_base_on_close=False), lambda: None, reads)
                else:
                    d = os.path.join(work, f"t{i}")
                    one_test(lambda: top.fork(d, durable=(kind == "durable")), lambda: shutil.rmtree(d), reads)

            for reads in (0, READS):
                measure(f"depth 3, {kind}", run, ROUNDS, reads)
            for db in reversed(dbs):
                db.close()
        base.close()
        after = hashes(base_dir)
        changed = sorted(os.path.relpath(p, base_dir) for p in after if after[p] != before.get(p))
        print("files of the base changed by the writer open that held the forks:", changed or "none")
        before = after

        # Two processes read two forks of one base at the same time.
        procs = [
            subprocess.Popen([sys.executable, __file__, "child", os.path.join(work, f"kept{i}"), "2"])
            for i in range(2)
        ]
        time.sleep(1.0)
        try:
            zoe.Storage(base_dir)
            print("a writer opened the base while forks read it")
        except Exception as e:  # noqa: BLE001
            print(f"a writer open of the base while two forks read it: {type(e).__name__}: {e}")
        for p in procs:
            p.wait()
        assert hashes(base_dir) == before, "the base changed"
        print("base files unchanged after the processes")
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
