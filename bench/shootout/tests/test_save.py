"""Tests of `just bench save`: commits like those of a Plone site.

One test runs both kinds of save on `filestorage` and `zoe` with small
settings, one looks at the transactions that a run leaves in a store. The
others use synthetic runs. No test needs PostgreSQL.
"""

import contextlib
import io
import json
import os
import time

import jsonschema
import pytest
import ZODB.config
from ZODB.TimeStamp import TimeStamp

from shootout import KB, environment, native, save, saveworker
from shootout.__main__ import main
from shootout.storages import STORAGES, zconfig

SCHEMA = json.loads(save.SCHEMA.read_text())
SMALL = save.Settings(objects=2000, commits=4, pause_seconds=0.02, pairs=2)


def seconds_since_epoch(tid: bytes) -> float:
    return TimeStamp(tid).timeTime()


def document(rival="filestorage", ratios=(2.0, 2.0), cells=save.CELLS):
    """Return a document in which the median and the mean of the rival are
    ratios times those of ZOE, in each pair."""
    storages = (rival, save.RIVALS[rival])
    zoe = {
        "commits": 120,
        "median": 0.01,
        "mean": 0.02,
        "p95": 0.04,
        "p99": 0.05,
        "longest": 0.1,
        "shortest_pause": 0.1,
        "bytes": 1e6,
        "flushes": 2.0,
    }
    slow = zoe | {"median": 0.01 * ratios[0], "mean": 0.02 * ratios[1]}
    pairs = [
        {
            "first": native.order(number, storages)[0],
            "runs": {
                storages[0]: slow | {"mean": slow["mean"] * (1 + number / 100)},
                storages[1]: zoe,
            },
        }
        for number in range(5)
    ]
    entries = [
        {
            "name": cell.name,
            "threads": cell.threads,
            "objects_per_commit": cell.changed,
            "workers": {
                name: [{"gil_enabled": True, "gil_enabled_by": []}] for name in storages
            },
            "pairs": pairs,
            "median": save.outcome(pairs, "median", storages),
            "mean": save.outcome(pairs, "mean", storages),
        }
        for cell in cells
    ]
    return {
        "python": {"implementation": "cpython", "version": "3.14.0"}
        | {"free_threaded": True, "compiler": ""},
        "machine": {"name": "reference"},
        "run": {"commit": None, "seconds": 1.0},
        "save": {
            "rival": rival,
            "storage": storages[1],
            "keep_awake": False,
            "cells": entries,
        },
    }


def reported(result):
    out = io.StringIO()
    return save.report(result, out), out.getvalue().splitlines()


def test_both_saves_run_on_filestorage_and_zoe(tmp_path):
    out = io.StringIO()
    cells = [save.Cell("save", 1), save.Cell("save-queued", 2)]

    result = save.run("filestorage", cells, SMALL, workdir=tmp_path, out=out)

    jsonschema.validate(result, SCHEMA)
    entries = result["save"]["cells"]
    assert [entry["objects_per_commit"] for entry in entries] == [135, 30]
    for entry in entries:
        assert [pair["first"] for pair in entry["pairs"]] == ["filestorage", "zoe"]
        for pair in entry["pairs"]:
            for run in pair["runs"].values():
                assert run["commits"] == SMALL.commits * entry["threads"]
                assert run["shortest_pause"] >= SMALL.pause_seconds / 2
                assert run["median"] <= run["p95"] <= run["p99"] <= run["longest"]
    assert "filestorage / zoe: median" in out.getvalue()
    # The run leaves nothing in the work directory.
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("name", ("filestorage", "zoe"))
@pytest.mark.parametrize("changed", save.CHANGED.values())
def test_a_commit_changes_the_objects_of_its_cell_and_a_pause_follows(
    tmp_path, name, changed
):
    commits, pause = 5, 0.05
    with zconfig(STORAGES[name], tmp_path, None) as config:
        saveworker.populate(config, 2000, KB)
        saveworker.commit(config, changed, commits, 2000, pause, name == "zoe", 0, 1)
        with contextlib.closing(ZODB.config.databaseFromString(config)) as db:
            found = [
                (
                    seconds_since_epoch(txn.tid),
                    {record.oid: len(record.data) for record in txn},
                )
                for txn in db.storage.iterator()
            ][-commits:]

    assert [len(oids) for _, oids in found] == [changed] * commits
    # Each object has about 1 KB.
    assert all(1000 <= size <= 1050 for _, oids in found for size in oids.values())
    times = [time for time, _ in found]
    pauses = [b - a for a, b in zip(times, times[1:], strict=False)]
    # A tid holds its time to less than a millisecond.
    assert min(pauses) > pause / 2 - 0.001
    # The pauses are not equal.
    assert max(pauses) - min(pauses) > pause / 10
    # The objects are at many places of the store, others in each commit.
    assert len({oid for _, oids in found for oid in oids}) > 3 * changed
    (first, *_) = found
    places = sorted(int.from_bytes(oid) for oid in first[1])
    assert places[-1] - places[0] > 1000


def test_the_threads_change_other_objects(tmp_path):
    with zconfig(STORAGES["zoe"], tmp_path, None) as config:
        saveworker.populate(config, 2000, KB)
        done = saveworker.commit(config, 30, 10, 2000, 0.0, True, 0, 4)
    # A conflict would stop the run.
    assert len(done["seconds"]) == 40


def test_the_mean_and_the_median_decide_a_cell():
    for ratios, code, word in (
        ((2.0, 2.0), 0, "4 of 4 cells faster, 0 slower, 0 undecided, 0 missing"),
        ((2.0, 0.5), 1, "0 of 4 cells faster, 4 slower"),
        ((0.5, 2.0), 1, "0 of 4 cells faster, 4 slower"),
        ((2.0, 0.98), 1, "0 of 4 cells faster, 0 slower, 4 undecided"),
    ):
        got, lines = reported(document(ratios=ratios))
        assert (got, word in lines[-1]) == (code, True), lines[-1]


def test_a_missing_cell_does_not_pass():
    code, lines = reported(document(cells=save.CELLS[:1]))

    assert code == 1
    assert lines[-1].endswith("1 of 4 cells faster, 0 slower, 0 undecided, 3 missing")


def test_each_rival_meets_the_form_of_zoe_in_its_place():
    assert save.RIVALS == {
        "filestorage": "zoe",
        "relstorage": "zoe-native",
        "relstorage-hf": "zoe-native",
        "zeo": "zoe-native",
    }


def test_the_disk_counters_grow_with_a_synced_write(tmp_path):
    before = environment.disk_writes(tmp_path)
    if before is None:
        pytest.skip("this system shows no counters of the disk")
    with (tmp_path / "data").open("wb", buffering=0) as file:
        file.write(b"x" * (1 << 20))
        os.fsync(file.fileno())
    after = environment.disk_writes(tmp_path)
    assert after[0] - before[0] >= 1 << 20


@pytest.mark.skipif(
    not hasattr(os, "O_DIRECT"), reason="only Linux reads past the cache"
)
def test_the_disk_stays_awake_during_a_run_only(monkeypatch, tmp_path):
    reads = []
    preadv = os.preadv
    monkeypatch.setattr(
        save.os, "preadv", lambda *args: reads.append(1) or preadv(*args)
    )

    with save.disk.awake(tmp_path):
        time.sleep(0.2)
    count = len(reads)
    time.sleep(0.05)

    assert count > 10
    assert len(reads) == count


def test_a_rival_without_its_database_is_a_usage_error(monkeypatch, capsys):
    monkeypatch.delenv("ZOE_BENCH_PG_DSN", raising=False)
    with pytest.raises(SystemExit) as stopped:
        main(["save", "run", "--rival", "relstorage"])
    assert stopped.value.code == 2
    assert "ZOE_BENCH_PG_DSN" in capsys.readouterr().err


def test_an_unknown_cell_is_a_usage_error(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["save", "run", "--rival", "filestorage", "--cell", "save:3"])
    assert stopped.value.code == 2
    assert "save:3" in capsys.readouterr().err
