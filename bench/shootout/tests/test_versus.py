"""Tests of `just bench versus`: ZOE against FileStorage and RelStorage.

`shootout.versus` runs a rival of goal 2 against the storage of ZOE that
takes its place, with the driver and the rule of the native gate. Its
document names its family with the key `versus` (ADR 0054).

One test runs one small cell of `filestorage` against `zoe`. The others use
synthetic pairs. No test needs PostgreSQL.
"""

import io
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time

import jsonschema
import pytest
from zoe.reader import Reader

from shootout import KB, layout, native, nativeworker, versus
from shootout.__main__ import main
from shootout.storages import zconfig

TESTS = pathlib.Path(__file__).parent
GATE = TESTS / "data" / "publish" / "native.json"
SCHEMA = json.loads(versus.SCHEMA.read_text())


def document(rival="filestorage", ratio=2.0, cells=None):
    """Return a result whose pairs all have the ratio `ratio`."""
    storages = (rival, versus.RIVALS[rival])
    pairs = [
        {
            "first": native.order(number, storages)[0],
            "seconds": {storages[0]: 0.01 * ratio, storages[1]: 0.01},
        }
        for number in range(native.MIN_PAIRS)
    ]
    workers = [{"gil_enabled": True, "gil_enabled_by": []}]
    entries = [
        {
            "mode": cell.mode,
            "concurrency": cell.concurrency,
            "object_size": cell.object_size,
            "objects_per_transaction": cell.objects,
            "workers": dict.fromkeys(storages, workers),
            "scenarios": [
                {"name": name, "transactions": 1, "pairs": pairs}
                | native.outcome(pairs, storages)
                for name in native.SCENARIOS
            ],
        }
        for cell in cells or versus.cells_of(rival)
    ]
    head = json.loads(GATE.read_text())
    del head["cells"]
    found = {
        "rival": rival,
        "rival_settings": {} if rival == "filestorage" else versus.CACHE,
        "storage": storages[1],
        "reader": "zoe",
        "worker_environment": versus.ALLOCATOR,
        "cells": entries,
    }
    return head | {"versus": found}


class Stopped:
    def stop(self):
        pass


class Pipe:
    """The end of a worker process: it gives commands and keeps answers."""

    def __init__(self, commands):
        self.commands = list(commands)
        self.sent = []

    def recv(self):
        return self.commands.pop(0)

    def send(self, answer):
        self.sent.append(answer)

    def close(self):
        pass


def reported(result):
    out = io.StringIO()
    code = versus.report(result, out)
    return code, out.getvalue().splitlines()


def test_filestorage_runs_only_the_cells_of_one_process():
    assert {cell.mode for cell in versus.cells_of("filestorage")} == {"threads"}
    assert len(versus.cells_of("filestorage")) == 4
    assert versus.cells_of("relstorage") == native.CELLS
    assert versus.cells_of("relstorage-hf") == native.CELLS


@pytest.mark.parametrize("rival", versus.RIVALS)
def test_a_result_is_valid_and_its_report_counts_each_cell(rival):
    total = len(versus.cells_of(rival)) * len(native.SCENARIOS)

    for ratio, code, count in (
        (2.0, 0, f"{total} of {total} cells faster, 0 slower"),
        (0.5, 1, f"0 of {total} cells faster, {total} slower"),
    ):
        result = document(rival, ratio)
        jsonschema.validate(result, SCHEMA)
        got, lines = reported(result)
        assert got == code
        assert count in lines[-1]
        # The line of the run, the head, the rows and the counts.
        assert len(lines) == total + 3


def test_a_missing_cell_does_not_pass():
    code, lines = reported(document(cells=versus.cells_of("filestorage")[:1]))

    assert code == 1
    assert lines[-1].endswith("5 of 20 cells faster, 0 slower, 0 undecided, 15 missing")


def test_a_small_run_of_filestorage_against_zoe(tmp_path):
    out = io.StringIO()

    result = versus.run(
        "filestorage",
        cells=[native.Cell("threads", 1, KB)],
        scenarios=("add", "read_cold"),
        workdir=tmp_path,
        out=out,
    )

    jsonschema.validate(result, SCHEMA)
    (cell,) = result["versus"]["cells"]
    assert set(cell["workers"]) == {"filestorage", "zoe"}
    for scenario in cell["scenarios"]:
        first = [pair["first"] for pair in scenario["pairs"]]
        assert first[:2] == ["filestorage", "zoe"]
        assert len(first) >= native.MIN_PAIRS
    assert "zoedb" in result["software"]
    assert "fs us" in out.getvalue().splitlines()[0]
    # The run leaves nothing in the work directory.
    assert list(tmp_path.iterdir()) == []


def test_a_batch_counts_the_wait_of_a_thread_before_it_runs(monkeypatch):
    # Each thread gives a short time of its own, and the second thread ends
    # late, as a thread that waits for the GIL does.
    def batch(threads, scenario):
        time.sleep(0.05)
        return [0.001, 0.001]

    monkeypatch.setattr(nativeworker, "_batch", batch)
    monkeypatch.setattr(nativeworker, "_Worker", lambda *args: Stopped())
    config = "<zodb>\n  <mappingstorage>\n  </mappingstorage>\n</zodb>\n"
    times = {}
    for wall in (False, True):
        pipe = Pipe([("open",), ("batch", "read_hot", 2, wall), ("stop",)])
        nativeworker.main(pipe, config, [0, 1], 2, 1, KB)
        assert {status for status, _ in pipe.sent} == {"ok"}
        times[wall] = pipe.sent[-1][1]

    assert times[False] == [0.002, 0.002]
    assert min(times[True]) >= 0.1


@pytest.mark.parametrize("reader", versus.READERS)
def test_only_zoe_runs_with_its_reader(monkeypatch, tmp_path, reader):
    given = []

    class Group(native._Group):
        def __init__(self, config, cell, records, **options):
            given.append((records.name, options))
            super().__init__(config, cell, records, **options)

    monkeypatch.setattr(native, "_Group", Group)
    result = versus.run(
        "filestorage",
        cells=[native.Cell("threads", 1, KB)],
        scenarios=("read_hot",),
        workdir=tmp_path,
        reader=reader,
        out=io.StringIO(),
    )

    jsonschema.validate(result, SCHEMA)
    assert result["versus"]["reader"] == reader
    assert result["versus"]["rival_settings"] == {}
    both = {"wall": True, "environ": versus.ALLOCATOR}
    assert given == [
        ("gil-filestorage", both),
        ("gil-zoe", both | {"reader": reader == "zoe"}),
    ]


def test_the_workers_get_the_environment_of_their_group(monkeypatch, tmp_path):
    seen = []

    class Process:
        def __init__(self, target, args, daemon):
            self.args = args

        def start(self):
            seen.append(dict(os.environ))
            self.args[0].send(("ok", None))

        def join(self, timeout=None):
            pass

        def is_alive(self):
            return False

    context = native.multiprocessing.get_context("spawn")
    monkeypatch.setattr(type(context), "Process", Process)
    before = dict(os.environ)
    cell = native.Cell("threads", 1, KB)
    with native._Group("", cell, tmp_path, environ={"BENCH_KEY": "1"}):
        assert dict(os.environ) == before

    assert [environ["BENCH_KEY"] for environ in seen] == ["1"]


@pytest.mark.parametrize("name", ("relstorage", "relstorage-hf"))
def test_the_cache_of_relstorage_is_in_its_section(tmp_path, name):
    storage = native.STORAGES[name]
    with zconfig(storage, tmp_path, "dbname=bench", versus.CACHE) as text:
        section = text[text.index("<relstorage>") : text.index("<postgresql>")]
    with zconfig(storage, tmp_path, "dbname=bench") as text:
        assert "cache-local" not in text

    assert "cache-local-mb 500" in section
    assert "cache-local-object-max 1MB" in section


@pytest.mark.parametrize("reader", (True, False))
def test_a_worker_reads_with_the_reader_that_it_gets(monkeypatch, reader):
    seen = []

    class Worker(Stopped):
        def __init__(self, db, data, number):
            conn = db.open()
            seen.append(isinstance(conn._reader, Reader))
            conn.close()

    monkeypatch.setattr(nativeworker, "_Worker", Worker)
    config = "<zodb>\n  <mappingstorage>\n  </mappingstorage>\n</zodb>\n"
    pipe = Pipe([("open",), ("stop",)])
    nativeworker.main(pipe, config, [0], 1, 1, KB, reader)

    assert {status for status, _ in pipe.sent} == {"ok"}
    assert seen == [reader]


def test_a_rival_without_its_database_is_a_usage_error(monkeypatch, capsys):
    monkeypatch.delenv("ZOE_BENCH_PG_DSN", raising=False)
    with pytest.raises(SystemExit) as stopped:
        main(["versus", "run", "--rival", "relstorage"])
    assert stopped.value.code == 2
    assert "ZOE_BENCH_PG_DSN" in capsys.readouterr().err


def test_a_cell_that_the_rival_cannot_run_is_a_usage_error(capsys):
    cell = "processes:16:1024"
    with pytest.raises(SystemExit) as stopped:
        main(["versus", "run", "--rival", "filestorage", "--cell", cell])
    assert stopped.value.code == 2
    assert f"filestorage cannot run the cell {cell}" in capsys.readouterr().err


def test_a_comparison_publishes_with_one_table_for_each_rival(tmp_path):
    sources, checkout = tmp_path / "sources", tmp_path / "checkout"
    sources.mkdir()
    checkout.mkdir()
    for rival in versus.RIVALS:
        (sources / f"{rival}.json").write_text(json.dumps(document(rival)))

    code = main(["publish", "--main", "HEAD", str(sources), str(checkout)])

    assert code == 0
    index = json.loads((checkout / "index.json").read_text())["results"]
    name = "20260101T010000Z-d939b3f58063.json"
    assert {entry["path"]: entry["stacks"] for entry in index} == {
        f"results/versus/reference/cp314t/{rival}/{name}": [rival, storage]
        for rival, storage in versus.RIVALS.items()
    }
    assert {entry["family"] for entry in index} == {"versus"}
    assert layout.family(document()) == "versus"

    node = shutil.which("node")
    assert node, "node is missing: run the test inside devenv shell"
    done = subprocess.run(
        [node, TESTS / "dashboard_model.mjs", checkout],
        capture_output=True,
        text=True,
        check=True,
    )
    model = json.loads(done.stdout)["model"]
    assert {group["rival"] for group in model["selection"]} == set(versus.RIVALS)
    for shown in model["documents"]:
        cells = versus.cells_of(shown["stacks"][0])
        assert len(shown["cells"]) == len(cells) * len(native.SCENARIOS)
        assert all(cell["ratio"] == pytest.approx(2.0) for cell in shown["cells"])


def test_the_recipe_runs_the_module():
    done = subprocess.run(
        [sys.executable, "-m", "shootout", "versus", "run", "--help"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "--rival" in done.stdout
