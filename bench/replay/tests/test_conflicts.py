"""Unit tests of the stand-in of G6 (`replay.conflicts`): each record of a
conflict log goes to `zoe replay`, and the count of the records that raised
again. The B5 run itself needs a Plone instance: `just bench replay
conflicts` runs it. This test needs the `zoe` binary of `ZOE_BINARY`, else
`target/release/zoe` of the repository."""

import json

import pytest
import transaction
import ZODB
from benchcommon import servers as common
from persistent.mapping import PersistentMapping
from ZODB.POSException import ConflictError

import zoe
from replay import conflicts


def refused_conflict(db):
    """Make the second of two transactions on one snapshot raise
    `ConflictError` on a `PersistentMapping`, which does not resolve."""
    with db.transaction() as conn:
        conn.root()["mapping"] = PersistentMapping()
    first, second = transaction.TransactionManager(), transaction.TransactionManager()
    one, two = db.open(transaction_manager=first), db.open(transaction_manager=second)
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


def test_each_record_goes_to_zoe_replay_and_raises_again(tmp_path):
    try:
        binary = common.zoe_binary()
    except FileNotFoundError as error:
        pytest.skip(str(error))
    store = tmp_path / "store"
    log = tmp_path / "conflicts.log"
    db = ZODB.DB(zoe.Storage(str(store), read_sets=1, conflict_log=str(log)))
    try:
        refused_conflict(db)
    finally:
        db.close()
    (line,) = log.read_text().splitlines()
    record = json.loads(line)
    found = conflicts.replay_all(binary, store, log, tmp_path / "work")
    assert found == [
        {
            "id": record["id"],
            "side": "client",
            "oid": record["raised"]["oid"],
            "class": "persistent.mapping.PersistentMapping",
            "error": "ZODB.POSException.ConflictError",
            "exit": 0,
        }
    ]
    report = (tmp_path / "work" / "reports" / f"{record['id']}.txt").read_text()
    assert "outcome: the recorded conflict" in report
    # The fork goes once its report is written.
    assert list((tmp_path / "work" / "forks").iterdir()) == []
