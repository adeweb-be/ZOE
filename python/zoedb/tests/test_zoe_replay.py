"""Acceptance test of the read sets, of the record of a conflict in
`zoe.Storage` and of `zoe replay` (ADR 0068).

Two Connections on one `zoe.Storage` with `read_sets=1` change one object
from one snapshot. The second commit raises `ConflictError`, and the store
writes one record of the conflict with the read set of the second
transaction. The console script `zoe replay` makes a fork at the fork tid
of the record, raises the conflict again there and exits with 0; its report
names the oid, the class and the two serials of the error. With the flag at
0, a transaction sends nothing more, and a conflict that tier 1 resolved
leaves a read set and no record.
"""

import base64
import json
import os
import subprocess
import sysconfig
from pathlib import Path

import pytest
import transaction
import ZODB
from BTrees.OOBTree import OOBTree
from persistent.mapping import PersistentMapping
from ZODB.POSException import ConflictError
from ZODB.utils import u64

import zoe
from zoe.zodb import READ_SET

MAPPING = "persistent.mapping.PersistentMapping"


def script():
    """Return the path of the console script in the environment."""
    return Path(sysconfig.get_path("scripts")) / "zoe"


def hex16(value):
    """Return an oid or a tid as a record writes it."""
    return f"0x{u64(value):016x}"


def records(path):
    """Return the records of the conflict log in path."""
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def pairs(read_set):
    """Return the oids and serials of a read set, as a dict."""
    assert len(read_set) % 16 == 0
    found = {}
    for start in range(0, len(read_set), 16):
        found[read_set[start : start + 8]] = read_set[start + 8 : start + 16]
    assert list(found) == sorted(found), "the pairs are in oid order"
    return found


def extensions(storage):
    """Return the extension of each committed transaction, oldest first."""
    found = []
    for txn in storage.iterator():
        found.append(dict(txn.extension))
    return found


def two_connections(db):
    """Open two Connections, each with its own transaction manager."""
    first = transaction.TransactionManager()
    second = transaction.TransactionManager()
    return (
        db.open(transaction_manager=first),
        first,
        db.open(transaction_manager=second),
        second,
    )


def test_a_refused_conflict_is_recorded_and_raised_again_on_a_fork(tmp_path):
    store = tmp_path / "store"
    log = tmp_path / "conflicts.log"
    storage = zoe.Storage(str(store), read_sets=1, conflict_log=str(log))
    db = ZODB.DB(storage)
    try:
        with db.transaction() as conn:
            conn.root()["mapping"] = PersistentMapping()
            conn.root()["other"] = PersistentMapping({"x": 1})
        one, first, two, second = two_connections(db)
        # Both transactions read the mapping from one snapshot. The second
        # also reads another object.
        mine = one.root()["mapping"]
        theirs = two.root()["mapping"]
        theirs.keys()
        other = two.root()["other"]
        other["x"]
        oid, read = theirs._p_oid, theirs._p_serial
        mine["a"] = 1
        first.commit()
        theirs["b"] = 2
        with pytest.raises(ConflictError) as raised:
            second.commit()
        second.abort()
        error = raised.value
        assert error.oid == oid
        committed = error.serials[0]
        assert error.serials == (committed, read)
        one.close()
        two.close()
    finally:
        db.close()

    found = records(log)
    assert len(found) == 1, found
    (record,) = found
    assert record["side"] == "client"
    assert record["raised"]["oid"] == hex16(oid)
    assert record["raised"]["class"] == MAPPING
    assert record["raised"]["serials"] == [hex16(committed), hex16(read)]
    assert record["unresolved"] == [hex16(oid)]
    assert record["fork_tid"] == hex16(committed)
    read_set = pairs(base64.b64decode(record["read_set"]))
    assert read_set[oid] == read
    assert read_set[other._p_oid] == other._p_serial
    assert [store["oid"] for store in record["stores"]] == [hex16(oid)]
    assert record["stores"][0]["class"] == MAPPING
    assert "user" not in record and "description" not in record

    fork = tmp_path / "fork"
    done = subprocess.run(
        [
            str(script()),
            "replay",
            "--path",
            str(store),
            "--fork",
            str(fork),
            "--conflict",
            record["id"],
            "--conflict-log",
            str(log),
        ],
        capture_output=True,
        env={k: v for k, v in os.environ.items() if not k.startswith("ZOE_")},
    )
    assert done.returncode == 0, done.stderr.decode()
    report = done.stdout.decode()
    assert hex16(oid) in report
    assert MAPPING in report
    assert hex16(committed) in report
    assert hex16(read) in report
    assert record["stores"][0]["data"] not in report
    assert (fork / "zoe.redb").exists()


def test_with_the_flag_at_0_a_transaction_sends_nothing_more(tmp_path):
    store = tmp_path / "store"
    db = ZODB.DB(zoe.Storage(str(store)))
    try:
        with db.transaction() as conn:
            conn.root()["mapping"] = PersistentMapping()
        one, first, two, second = two_connections(db)
        mine = one.root()["mapping"]
        theirs = two.root()["mapping"]
        theirs.keys()
        mine["a"] = 1
        first.commit()
        theirs["b"] = 2
        with pytest.raises(ConflictError):
            second.commit()
        second.abort()
        one.close()
        two.close()
        assert all(READ_SET not in ext for ext in extensions(db.storage))
    finally:
        db.close()
    # No file but the store.
    assert sorted(path.name for path in tmp_path.iterdir()) == ["store"]


def test_a_conflict_that_tier_1_resolved_leaves_a_read_set_and_no_record(tmp_path):
    store = tmp_path / "store"
    log = tmp_path / "conflicts.log"
    storage = zoe.Storage(str(store), read_sets=1, conflict_log=str(log))
    db = ZODB.DB(storage)
    try:
        with db.transaction() as conn:
            conn.root()["tree"] = OOBTree()
        one, first, two, second = two_connections(db)
        mine = one.root()["tree"]
        theirs = two.root()["tree"]
        len(theirs)
        tree, read = theirs._p_oid, theirs._p_serial
        mine["a"] = 1
        first.commit()
        theirs["b"] = 2
        second.commit()
        one.close()
        two.close()
        last = extensions(storage)[-1]
        assert tree in pairs(last[READ_SET])
        assert pairs(last[READ_SET])[tree] == read
    finally:
        db.close()
    assert records(log) == []


def test_the_limits_of_the_arguments(tmp_path):
    with pytest.raises(ValueError):
        zoe.Storage(str(tmp_path / "rate"), read_sets=1.5)
    with pytest.raises(ValueError):
        zoe.Storage(str(tmp_path / "limit"), read_sets_limit=4001)
    with pytest.raises(ValueError):
        zoe.Storage(str(tmp_path / "none"), read_sets_limit=0)
    key = tmp_path / "key"
    key.write_text("11" * 32)
    with pytest.raises(ValueError) as raised:
        zoe.Storage(
            str(tmp_path / "sealed"),
            conflict_log=str(tmp_path / "conflicts.log"),
            encryption_key_file=str(key),
        )
    assert "conflict_log" in str(raised.value)
    assert not (tmp_path / "sealed").exists()
