"""Unit tests of the read sets, of the record of a conflict in `zoe.Storage`
and of `zoe replay` in the console script (ADR 0068).

`test_zoe_replay.py` is the acceptance test. These tests cover the rest: a
read-only storage, the limit of a read set, the bound of the conflict log,
a conflict of the side `server`, `--python` with `--python-script`, and the
arguments and the twins of `zoe.zeo.ClientStorage` and `<zoeclient>`.
"""

import json
import logging
import os
import subprocess
import sysconfig
from pathlib import Path

import pytest
import transaction
import ZODB
import ZODB.config
from persistent.mapping import PersistentMapping
from ZODB.POSException import ConflictError, ReadConflictError

import zoe
from zoe.zodb import READ_SET

pytestmark = pytest.mark.usefixtures("no_zoe_environment")

MAPPING = "persistent.mapping.PersistentMapping"


def script():
    """Return the path of the console script in the environment."""
    return Path(sysconfig.get_path("scripts")) / "zoe"


def records(path):
    """Return the records of the conflict log in path."""
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def zoe_command(*args):
    """Run the console script with args, without the ZOE_* variables."""
    return subprocess.run(
        [str(script()), *args],
        capture_output=True,
        env={k: v for k, v in os.environ.items() if not k.startswith("ZOE_")},
    )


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


def refused_conflict(db):
    """Make the second of two transactions on one snapshot raise
    `ConflictError` on a `PersistentMapping`, which does not resolve."""
    with db.transaction() as conn:
        conn.root()["mapping"] = PersistentMapping()
    one, first, two, second = two_connections(db)
    try:
        theirs = two.root()["mapping"]
        theirs.keys()
        one.root()["mapping"]["a"] = 1
        first.commit()
        theirs["b"] = 2
        with pytest.raises(ConflictError):
            second.commit()
        second.abort()
    finally:
        one.close()
        two.close()


def test_a_read_only_storage_samples_nothing_and_opens_no_conflict_log(tmp_path):
    store = str(tmp_path / "store")
    zoe.Storage(store).close()
    log = tmp_path / "conflicts.log"
    storage = zoe.Storage(store, read_only=True, read_sets=1, conflict_log=str(log))
    try:
        assert storage.read_sets == 0.0
        assert storage.read_sets_limit == 4000
    finally:
        storage.close()
    assert not log.exists()


def test_a_read_set_past_the_limit_is_not_sent(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store"), read_sets=1, read_sets_limit=1))
    try:
        with db.transaction() as conn:
            conn.root()["a"] = PersistentMapping()
            conn.root()["b"] = PersistentMapping()
        with db.transaction() as conn:
            conn.root()["a"]["x"] = 1
            conn.root()["b"].keys()
        last = list(db.storage.iterator())[-1]
        assert READ_SET not in last.extension
        # The extension of the transaction stays as it was.
        with db.transaction() as conn:
            conn.transaction_manager.get().setExtendedInfo("kept", 1)
            conn.root()["a"]["y"] = 2
        last = list(db.storage.iterator())[-1]
        assert READ_SET not in last.extension
        assert last.extension["kept"] == 1
    finally:
        db.close()


def test_a_record_past_the_bound_of_the_log_is_not_written(tmp_path, caplog):
    log = tmp_path / "conflicts.log"
    storage = zoe.Storage(
        str(tmp_path / "store"), conflict_log=str(log), conflict_log_size=64
    )
    db = ZODB.DB(storage)
    try:
        with caplog.at_level(logging.WARNING, logger="zoe.storage"):
            refused_conflict(db)
    finally:
        db.close()
    assert records(log) == []
    warnings = [r.getMessage() for r in caplog.records if r.name == "zoe.storage"]
    assert len(warnings) == 1
    assert "bound" in warnings[0]


def test_a_stale_read_current_oid_is_a_record_of_the_side_server(tmp_path):
    store = tmp_path / "store"
    log = tmp_path / "conflicts.log"
    db = ZODB.DB(zoe.Storage(str(store), read_sets=1, conflict_log=str(log)))
    try:
        with db.transaction() as conn:
            conn.root()["read"] = PersistentMapping()
            conn.root()["written"] = PersistentMapping()
        one, first, two, second = two_connections(db)
        read = two.root()["read"]
        # A ghost has no serial to read as current.
        read._p_activate()
        two.readCurrent(read)
        oid, serial = read._p_oid, read._p_serial
        one.root()["read"]["a"] = 1
        first.commit()
        two.root()["written"]["b"] = 2
        with pytest.raises(ReadConflictError):
            second.commit()
        second.abort()
        one.close()
        two.close()
    finally:
        db.close()
    (record,) = records(log)
    assert record["side"] == "server"
    assert record["raised"]["error"] == "ZODB.POSException.ReadConflictError"
    assert record["raised"]["oid"] == f"0x{int.from_bytes(oid, 'big'):016x}"
    assert record["unresolved"] == []
    assert record["read_current"] == [
        {
            "oid": f"0x{int.from_bytes(oid, 'big'):016x}",
            "serial": f"0x{int.from_bytes(serial, 'big'):016x}",
        }
    ]
    done = zoe_command(
        "replay",
        "--path",
        str(store),
        "--fork",
        str(tmp_path / "fork"),
        "--conflict",
        record["id"],
        "--conflict-log",
        str(log),
    )
    assert done.returncode == 0, done.stderr.decode()
    assert "outcome: the recorded conflict" in done.stdout.decode()


def test_python_runs_the_resolver_of_zodb_and_the_script(tmp_path):
    store = tmp_path / "store"
    log = tmp_path / "conflicts.log"
    db = ZODB.DB(zoe.Storage(str(store), conflict_log=str(log)))
    try:
        refused_conflict(db)
    finally:
        db.close()
    (record,) = records(log)
    script_file = tmp_path / "script.py"
    script_file.write_text(
        "conn = db.open()\n"
        "print('script', type(raised).__name__, sorted(conn.root()), record['side'])\n"
        "conn.close()\n"
    )
    done = zoe_command(
        "replay",
        "--path",
        str(store),
        "--fork",
        str(tmp_path / "fork"),
        "--conflict",
        record["id"],
        "--conflict-log",
        str(log),
        "--python",
        "--python-script",
        str(script_file),
    )
    assert done.returncode == 0, done.stderr.decode()
    report = done.stdout.decode()
    assert "script ConflictError ['mapping'] client" in report
    replayed = [line for line in report.splitlines() if line.startswith("replayed:")]
    assert replayed == [
        f"replayed: ZODB.POSException.ConflictError oid "
        f"{record['raised']['oid']} class {MAPPING} serials "
        f"{record['raised']['serials'][0]} {record['raised']['serials'][1]}"
    ]
    # The script prints before the outcome.
    assert report.index("script ") < report.index("replayed:")
    # The replay aborts: the fork keeps no commit of it.
    fork = zoe.Storage(str(tmp_path / "fork"), read_only=True)
    try:
        assert all(txn.description != b"zoe replay" for txn in fork.iterator())
    finally:
        fork.close()


def test_python_needs_conflict(tmp_path):
    done = zoe_command(
        "replay",
        "--path",
        str(tmp_path / "store"),
        "--fork",
        str(tmp_path / "fork"),
        "0x0100",
        "--python",
    )
    assert done.returncode == 2
    assert "--python needs --conflict" in done.stderr.decode()


def test_a_client_takes_its_arguments_and_their_twins(monkeypatch):
    from zoe.zeo import ClientStorage

    address = ("127.0.0.1", 1)
    for native in (True, False):
        client = ClientStorage(address, wait=False, native=native, read_sets=0.5)
        try:
            assert client.read_sets == 0.5
            assert client.read_sets_limit == 4000
        finally:
            client.close()
        client = ClientStorage(
            address, wait=False, native=native, read_only=True, read_sets=1
        )
        try:
            assert client.read_sets == 0.0
        finally:
            client.close()
        with pytest.raises(ValueError, match="read_sets"):
            ClientStorage(address, wait=False, native=native, read_sets=2)
    monkeypatch.setenv("ZOE_READ_SETS", "0.25")
    monkeypatch.setenv("ZOE_READ_SETS_LIMIT", "10")
    client = ClientStorage(address, wait=False)
    try:
        assert (client.read_sets, client.read_sets_limit) == (0.25, 10)
    finally:
        client.close()


def test_the_zoeclient_section_gives_the_read_sets(monkeypatch):
    monkeypatch.setenv("ZOE_READ_SETS", "0.25")
    text = "\n".join(
        [
            "%import zoe",
            "<zoeclient>",
            "server 127.0.0.1:1",
            "wait false",
            "read-sets 0.5",
            "read-sets-limit 20",
            "</zoeclient>",
        ]
    )
    client = ZODB.config.storageFromString(text)
    try:
        assert (client.read_sets, client.read_sets_limit) == (0.5, 20)
    finally:
        client.close()
    # Without the keys, the twins give the values.
    text = text.replace("read-sets 0.5\n", "").replace("read-sets-limit 20\n", "")
    client = ZODB.config.storageFromString(text)
    try:
        assert (client.read_sets, client.read_sets_limit) == (0.25, 4000)
    finally:
        client.close()
