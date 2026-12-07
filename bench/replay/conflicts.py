"""The replay of the records of conflicts on a DemoStorage, and its B5 run.

    python conflicts.py b5 --read-sets RATE [plonebench run options]
    python conflicts.py check RUN [--out FILE]

`b5` runs in the environment of bench/plone. It runs one B5 run, as
`python -m plonebench run` does, and gives the instances and `zoe serve`
the variables of the read sets and of the records of conflicts:
`ZOE_READ_SETS`, `ZOE_READ_SETS_TRACE` and `ZOE_CONFLICT_LOG`. plonebench
removes the `ZOE_*` variables of a child, so the command adds them to the
environment of each child. With a rate of 0, it adds none. After the run,
the files go to `conflicts/` of the run directory.

`check` runs in the interpreter of the zoeclient instance, so that the
resolver of ZODB has the classes of the site. For each record of
`conflicts/conflicts.jsonl` of RUN, it opens a DemoStorage over the kept
store at the fork tid of the record, stores the pickles of the record again
with their serials, and votes. It compares the conflict that the replay
raises with the conflict of the record, and with the conflicts that the
probe of the run saw. It also measures the read sets in the transaction
rows of the kept store, and the records.
"""

import argparse
import collections
import json
import pickle
import shutil
import statistics
import sys
import time
import zlib
from base64 import b64decode
from pathlib import Path

READ_SET = "zoe.read_set"


# The B5 run.


def b5(argv):
    parser = argparse.ArgumentParser(prog="conflicts.py b5")
    parser.add_argument("--read-sets", type=float, required=True)
    args, rest = parser.parse_known_args(argv)

    from plonebench import __main__ as plonebench
    from plonebench.stack import config, processes

    runs = config.WORK / "runs"
    before = set(runs.iterdir()) if runs.exists() else set()
    records = config.WORK / "conflicts-work"
    shutil.rmtree(records, ignore_errors=True)
    records.mkdir(parents=True)
    extra = {}
    if args.read_sets > 0:
        extra = {
            "ZOE_READ_SETS": str(args.read_sets),
            "ZOE_READ_SETS_TRACE": str(records / "read-sets.jsonl"),
            "ZOE_CONFLICT_LOG": str(records / "conflicts.jsonl"),
        }
    clean = processes.clean_environment

    def clean_environment(**more):
        env = clean(**more)
        env.update(extra)
        return env

    processes.clean_environment = clean_environment
    code = 1
    try:
        code = plonebench.main(["run", *rest])
    finally:
        after = set(runs.iterdir()) if runs.exists() else set()
        new = sorted(after - before)
        if new:
            target = new[-1] / "conflicts"
            target.mkdir(exist_ok=True)
            for path in records.iterdir():
                shutil.move(str(path), target / path.name)
            (target / "settings.json").write_text(
                json.dumps({"read_sets": args.read_sets}, indent=1)
            )
            print(f"conflicts: records of the run in {target}", flush=True)
        shutil.rmtree(records, ignore_errors=True)
    return code


# The replay.


class AtTid:
    """A read-only view of `storage`: the state after the commit `tid`."""

    def __init__(self, storage, tid):
        from ZODB.utils import p64, u64

        self.storage = storage
        self.tid = tid
        self.before = p64(u64(tid) + 1)

    def getName(self):
        return f"{self.storage.getName()} at {self.tid.hex()}"

    def sortKey(self):
        return self.getName()

    def isReadOnly(self):
        return True

    def lastTransaction(self):
        return self.tid

    def __len__(self):
        return len(self.storage)

    def getSize(self):
        return 0

    def close(self):
        pass

    def loadBefore(self, oid, tid):
        from ZODB.POSException import POSKeyError

        found = self.storage.loadBefore(oid, min(tid, self.before))
        if found is None:
            if tid >= self.before:
                # The oid has records only after the view.
                raise POSKeyError(oid)
            return None
        data, serial, end = found
        if end is not None and end >= self.before:
            end = None
        return data, serial, end

    def loadSerial(self, oid, serial):
        return self.storage.loadSerial(oid, serial)

    def getTid(self, oid):
        from ZODB.utils import maxtid

        return self.loadBefore(oid, maxtid)[1]

    def history(self, oid, size=1):
        return self.storage.history(oid, size)


def replay(storage, record):
    """Replay `record` on a DemoStorage over `storage` at its fork tid.
    Return the conflict that the vote raises, or None."""
    from ZODB.DemoStorage import DemoStorage
    from ZODB.POSException import ConflictError, POSKeyError
    from ZODB.Connection import TransactionMetaData

    fork = bytes.fromhex(record["fork_tid"])
    demo = DemoStorage(base=AtTid(storage, fork), close_base_on_close=False)
    txn = TransactionMetaData()
    stores = {item["oid"]: item for item in record["stores"]}
    # The server runs tiers 1 and 2 first, then checks the read-current
    # oids, then lists the other conflicts in oid order. An oid that a tier
    # left undecided goes to the client, so it comes with the others.
    decided = {
        item["oid"]
        for item in record["merged"]
        if not item["outcome"].startswith("undecided")
    }
    tiers = sorted(decided & stores.keys())
    rest = sorted(stores.keys() - set(tiers))
    # The vote keeps one serial for each read-current oid, the last that
    # the client gave, and checks them in oid order.
    read_current = {item["oid"]: item["serial"] for item in record["read_current"]}

    def store(hexoid):
        item = stores[hexoid]
        oid, serial = bytes.fromhex(hexoid), bytes.fromhex(item["serial"])
        data = b64decode(item["data"])
        if not data:
            # A deletion: a check of the serial, as the vote does.
            try:
                current = demo.getTid(oid)
            except POSKeyError:
                current = serial
            if current != serial:
                raise ConflictError(oid=oid, serials=(current, serial))
            return
        demo.store(oid, serial, data, "", txn)

    demo.tpc_begin(txn)
    try:
        for hexoid in tiers:
            store(hexoid)
        for hexoid in sorted(read_current):
            demo.checkCurrentSerialInTransaction(
                bytes.fromhex(hexoid), bytes.fromhex(read_current[hexoid]), txn
            )
        for hexoid in rest:
            store(hexoid)
        demo.tpc_vote(txn)
        return None
    except ConflictError as error:
        oid = getattr(error, "oid", None)
        return {
            "error": type(error).__name__,
            "oid": oid.hex() if isinstance(oid, bytes) else None,
            "class": getattr(error, "class_name", None),
        }
    finally:
        demo.tpc_abort(txn)
        demo.close()


def _conflict_class(error):
    """The class of the conflict of the probe or of a record, as a ZODB
    exception class: a ConflictError or a ReadConflictError."""
    return "ReadConflictError" if "ReadConflict" in (error or "") else "ConflictError"


def _probe_conflicts(run):
    """Return each conflict that the probe of `run` saw, in the measured
    window or not, as (oid, class of the object)."""
    seen = []
    for path in sorted((run / "probe").glob("instance*.jsonl")):
        for line in path.read_text().splitlines():
            try:
                request = json.loads(line)
            except ValueError:
                continue
            for error in request.get("errors") or ():
                if "conflict" in error:
                    seen.append((error.get("oid"), error.get("class")))
    return seen


def _read_sets_in_rows(storage, first):
    """Measure the read sets in the transaction rows after the tid `first`:
    the pairs, and the bytes of the extension with and without the read
    set."""
    rows = 0
    sampled = []
    for txn in storage.iterator(first):
        rows += 1
        extension = dict(txn.extension or {})
        read_set = extension.get(READ_SET)
        if read_set is None:
            continue
        without = dict(extension)
        del without[READ_SET]
        sampled.append(
            {
                "records": sum(len(record.data or b"") for record in txn),
                "pairs": len(read_set) // 16,
                "bytes": len(read_set),
                "zlib": len(zlib.compress(read_set)),
                "extension": len(pickle.dumps(extension, 3)),
                "extension_without": len(pickle.dumps(without, 3)),
            }
        )
    return rows, sampled


def _tid_of(seconds):
    """Return the tid of the time `seconds`, as ZODB makes it."""
    from persistent.TimeStamp import TimeStamp

    return TimeStamp(*time.gmtime(seconds)[:5] + (seconds % 60,)).raw()


def _spread(values):
    if not values:
        return None
    values = sorted(values)

    def at(share):
        return values[min(len(values) - 1, int(share * len(values)))]

    return {
        "count": len(values),
        "mean": round(statistics.fmean(values), 6),
        "p50": at(0.5),
        "p95": at(0.95),
        "max": values[-1],
    }


def check(argv):
    parser = argparse.ArgumentParser(prog="conflicts.py check")
    parser.add_argument("run", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)

    import zoe

    run = args.run
    records_path = run / "conflicts" / "conflicts.jsonl"
    lines = records_path.read_text().splitlines() if records_path.exists() else []
    records = [json.loads(line) for line in lines]
    storage = zoe.Storage(
        str(run / "store" / "zoe"),
        blob_dir=str(run / "store" / "zoe" / "blobs"),
        read_only=True,
    )
    try:
        started = time.perf_counter()
        results = []
        for record in records:
            raised = replay(storage, record)
            expected = record.get("raised")
            same = None
            if expected is not None:
                same = (
                    raised is not None
                    and raised["oid"] == expected["oid"]
                    and raised["class"] == expected["class"]
                    and _conflict_class(raised["error"])
                    == _conflict_class(expected["error"])
                )
            results.append(
                {
                    "id": record["id"],
                    "side": record["side"],
                    "recorded": expected,
                    "replayed": raised,
                    "same": same,
                }
            )
        replay_seconds = time.perf_counter() - started

        # The conflicts of the probe against the conflicts that the replays
        # raise, by oid and class of the object.
        probe = collections.Counter(_probe_conflicts(run))
        replayed = collections.Counter(
            (item["replayed"]["oid"], item["replayed"]["class"])
            for item in results
            if item["replayed"] is not None
        )
        matched = sum((probe & replayed).values())

        # The read sets in the rows of the run: the transactions after the
        # start of the run.
        result = json.loads((run / "result.json").read_text())
        fixture = result.get("fixture", {})
        rows, sampled = _read_sets_in_rows(storage, _tid_of(result["started"]))
    finally:
        storage.close()

    trace = []
    trace_path = run / "conflicts" / "read-sets.jsonl"
    if trace_path.exists():
        trace = [json.loads(line) for line in trace_path.read_text().splitlines()]
    traced = [item for item in trace if "pairs" in item]

    # Two records that share the oid and the committed serial of their
    # conflict: an operator who names a conflict by these two cannot tell
    # them apart.
    keys = collections.Counter()
    for record in records:
        raised = record.get("raised") or {}
        if raised.get("oid") and raised.get("serials"):
            keys[(raised["oid"], raised["serials"][0])] += 1
        for listed in record["listed"]:
            keys[(listed["oid"], listed["committed"])] += 1
    shared = {key: count for key, count in keys.items() if count > 1}
    # Two records with one fork tid: the commit that won beat both.
    forks = collections.Counter(record["fork_tid"] for record in records)
    # Two records with one fork tid and one oid of the conflict raised
    # again: an operator who names a conflict by the commit that won and
    # the oid of the Zope log cannot tell them apart.
    named = collections.Counter(
        (record["fork_tid"], item["replayed"]["oid"])
        for record, item in zip(records, results, strict=True)
        if item["replayed"] is not None
    )

    summary = {
        "run": str(run),
        "fixture": fixture.get("name") if isinstance(fixture, dict) else fixture,
        "records": len(records),
        "by_side": dict(collections.Counter(r["side"] for r in records)),
        "server_side_same": sum(1 for r in results if r["same"] is True),
        "server_side_differ": [r for r in results if r["same"] is False],
        "client_side_raised": sum(
            1 for r in results if r["side"] == "client" and r["replayed"] is not None
        ),
        "client_side_silent": [
            r["id"] for r in results if r["side"] == "client" and r["replayed"] is None
        ],
        "probe_conflicts": sum(probe.values()),
        "probe_matched": matched,
        "probe_unmatched": [
            {"oid": oid, "class": klass, "count": count}
            for (oid, klass), count in (probe - replayed).items()
        ],
        "replayed_not_in_probe": [
            {"oid": oid, "class": klass, "count": count}
            for (oid, klass), count in (replayed - probe).items()
        ],
        "replay_seconds": round(replay_seconds, 3),
        "record_bytes": _spread([len(line) + 1 for line in lines]),
        "record_stores": _spread([len(r["stores"]) for r in records]),
        "record_read_set_bytes": _spread(
            [len(b64decode(r["read_set"])) for r in records]
        ),
        "rows": rows,
        "rows_with_read_set": len(sampled),
        "row_record_bytes": _spread([s["records"] for s in sampled]),
        "row_read_set_pairs": _spread([s["pairs"] for s in sampled]),
        "row_read_set_bytes": _spread([s["bytes"] for s in sampled]),
        "row_read_set_zlib": _spread([s["zlib"] for s in sampled]),
        "row_extension_bytes": _spread([s["extension"] for s in sampled]),
        "row_extension_bytes_without": _spread(
            [s["extension_without"] for s in sampled]
        ),
        "trace_sampled": len(traced),
        "trace_lost": sum(1 for item in trace if item.get("lost")),
        "trace_over": sum(1 for item in trace if "over" in item),
        "trace_seconds": _spread([item["seconds"] for item in traced]),
        "trace_pairs": _spread([item["pairs"] for item in traced]),
        "trace_live": _spread([item["live"] for item in traced]),
        "shared_conflict_keys": len(shared),
        "conflict_keys": len(keys),
        "fork_tids": len(forks),
        "records_on_a_shared_fork_tid": sum(c for c in forks.values() if c > 1),
        "records_on_a_shared_fork_tid_and_oid": sum(
            c for c in named.values() if c > 1
        ),
    }
    text = json.dumps(summary, indent=1)
    print(text)
    if args.out is not None:
        args.out.write_text(text + "\n")
    return 0


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if not argv or argv[0] not in ("b5", "check"):
        print(__doc__, file=sys.stderr)
        return 2
    command, rest = argv[0], argv[1:]
    return b5(rest) if command == "b5" else check(rest)


if __name__ == "__main__":
    sys.exit(main())
