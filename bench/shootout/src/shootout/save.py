"""The commits of a Plone site: `just bench save`.

The commits of the other benchmarks change neighbouring objects of a small
store, back to back. A save of a Plone site changes small objects at many
places of a large store, and there is time before the next one. This module
measures such commits.

A cell is a kind of save with 1 or 16 threads. `save` changes 135 objects, as
a save that updates the catalog itself. `save-queued` changes 30, as one that
leaves the catalog to a queue. The store holds 100,000 objects of 1 KB, and
each thread waits after each commit, 50 to 150 ms. The pause is random because
ZOE folds a commit a fixed time after it: with equal pauses, the slices of the
fold meet all the commits of a run or none, by chance.

A run is one storage alone: its server when it has one, and one process
(`shootout.saveworker`). It ends when the storage is closed, so the work that
a storage does after its commits never slows the other one. A pair is one run
of each storage, and the first storage changes from one pair to the next.
Both storages of a pair change the same objects. The number of pairs is fixed
before the run.

The ratio of a pair is the time of the rival divided by the time of ZOE. ZOE
wins a cell when the interval of the mean of the log of the ratios is above 0
for the median of the commits and for their mean. The mean counts the few
commits that take long.

The SSD of a laptop goes into a power saving state in the pauses, and then
each commit also waits until it wakes up. The disk of a busy server does not.
With `keep_awake`, this process reads 4 KB from the disk each millisecond
during the runs of both storages, so that it stays awake.

The bytes and the flushes are those of the whole disk of the work directory,
from the start of a run to the end of its storage. So the writes of another
program count too.

`run` returns one document for one rival, valid against
`bench/schema/save.schema.json`. `report` prints it.
"""

import contextlib
import datetime
import json
import mmap
import os
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TextIO

from shootout import KB, environment, gil, native, publish, versus
from shootout.storages import STORAGES, reset_database, server_versions, zconfig

SCHEMA_VERSION = 1
SCHEMA = publish.SCHEMAS / "save.schema.json"
# The storage of ZOE that each rival meets.
RIVALS = versus.RIVALS | {"zeo": "zoe-native"}
# The objects that a commit of each kind changes.
CHANGED = {"save": 135, "save-queued": 30}
OBJECT_SIZE = KB
LEVEL = 0.95
# The times that decide a cell.
DECIDES = ("median", "mean")


@dataclass(frozen=True)
class Cell:
    """A kind of save, and the threads that commit."""

    name: str
    threads: int

    @property
    def changed(self) -> int:
        return CHANGED[self.name]

    def __str__(self) -> str:
        return f"{self.name}:{self.threads}"


CELLS = tuple(Cell(name, threads) for threads in (1, 16) for name in CHANGED)


@dataclass(frozen=True)
class Settings:
    """The size of a run."""

    # The objects of the store.
    objects: int = 100_000
    # The commits of each thread in a run. With the pauses, a run is longer
    # than the time after which ZOE folds its log (5 s).
    commits: int = 120
    # The mean pause after a commit. A pause has half of it to one and a half
    # times it.
    pause_seconds: float = 0.1
    pairs: int = 10
    keep_awake: bool = False


def run(
    rival: str,
    cells=CELLS,
    settings: Settings | None = None,
    workdir: Path | None = None,
    machine: str | None = None,
    dsn: str | None = None,
    out: TextIO = sys.stdout,
) -> dict:
    """Run rival against ZOE, and return the document.

    RelStorage needs dsn, a database that the run empties. The function
    prints the rows of each cell when it ends.
    """
    settings = settings or Settings()
    storages = (rival, RIVALS[rival])
    workdir = Path(workdir or tempfile.gettempdir())
    workdir.mkdir(parents=True, exist_ok=True)
    started = datetime.datetime.now(datetime.UTC)
    clock = time.monotonic()
    root = Path(tempfile.mkdtemp(prefix="save-", dir=workdir))
    entries = []
    for cell in cells:
        directory = root / str(cell).replace(":", "-")
        entries.append(_cell(cell, storages, settings, directory, dsn))
        _rows(entries[-1], storages, out)
    shutil.rmtree(root)
    needs_dsn = STORAGES[rival].needs_dsn
    versions = environment.software(
        native.SOFTWARE + (environment.RELSTORAGE_SOFTWARE if needs_dsn else ())
    )
    for name in storages:
        versions |= server_versions(STORAGES[name], dsn)
    seconds = round(time.monotonic() - clock, 3)
    head = environment.header(
        SCHEMA_VERSION, workdir, machine, versions, started, seconds=seconds
    )
    saves = {
        "rival": rival,
        "rival_settings": _settings_of(rival),
        "storage": storages[1],
        "worker_environment": versus.ALLOCATOR,
        "object_size": OBJECT_SIZE,
        **asdict(settings),
        "level": LEVEL,
        "cells": entries,
    }
    return head | {"save": saves}


def _settings_of(name: str) -> dict[str, str]:
    """Return the settings of the section of a storage."""
    return versus.CACHE if STORAGES[name].needs_dsn else {}


def _cell(cell: Cell, storages, settings: Settings, directory: Path, dsn) -> dict:
    """Fill the store of each storage, run the pairs, and return the entry."""
    records = {name: directory / f"gil-{name}" for name in storages}
    for name in storages:
        records[name].mkdir(parents=True)
        (directory / name).mkdir()
        reset_database(STORAGES[name], dsn)
        with zconfig(STORAGES[name], directory / name, dsn, _settings_of(name)) as text:
            job = {"objects": settings.objects, "size": OBJECT_SIZE}
            _worker("populate", text, job, records[name])
    pairs = []
    for number in range(settings.pairs):
        names = native.order(number, storages)
        runs = {
            name: _run(cell, name, settings, number, directory, records[name], dsn)
            for name in names
        }
        pairs.append({"first": names[0], "runs": runs})
    return {
        "name": cell.name,
        "threads": cell.threads,
        "objects_per_commit": cell.changed,
        "workers": {name: gil.read(records[name]) for name in storages},
        "pairs": pairs,
        **{time_: outcome(pairs, time_, storages) for time_ in DECIDES},
    }


def _run(cell, name, settings: Settings, number, directory, records, dsn) -> dict:
    """Run the commits of one storage, and return the numbers of the run."""
    job = {
        "changed": cell.changed,
        "commits": settings.commits,
        "objects": settings.objects,
        "pause": settings.pause_seconds,
        "reader": name in ("zoe", "zoe-native"),
        "seed": number,
        "threads": cell.threads,
    }
    awake = _awake(directory) if settings.keep_awake else contextlib.nullcontext()
    os.sync()
    before = environment.disk_writes(directory)
    with (
        awake,
        zconfig(STORAGES[name], directory / name, dsn, _settings_of(name)) as text,
    ):
        done = _worker("commit", text, job, records)
    os.sync()
    after = environment.disk_writes(directory)
    times = sorted(done["seconds"])
    written = flushes = None
    if before and after:
        written, flushes = (
            (b - a) / len(times) for a, b in zip(before, after, strict=True)
        )
    return {
        "commits": len(times),
        "median": statistics.median(times),
        "mean": statistics.fmean(times),
        "p95": times[int(len(times) * 0.95)],
        "p99": times[int(len(times) * 0.99)],
        "longest": times[-1],
        "shortest_pause": done["shortest_pause"],
        "bytes": written,
        "flushes": flushes,
    }


@contextlib.contextmanager
def _awake(directory: Path):
    """Read 4 KB from the disk of directory each millisecond, past the cache
    of the system. Only Linux has such reads."""
    path = directory / "awake"
    if not path.exists():
        with path.open("wb") as file:
            file.write(os.urandom(16 * 1024 * KB))
            os.fsync(file.fileno())
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECT)
    stop = threading.Event()

    def read():
        # A direct read needs memory that starts at a page.
        page = mmap.mmap(-1, 4 * KB)
        while not stop.wait(0.001):
            os.preadv(descriptor, [page], random.randrange(4096) * len(page))

    thread = threading.Thread(target=read)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        os.close(descriptor)


def _worker(command: str, config: str, job: dict, records: Path) -> dict:
    """Run a command of `shootout.saveworker` in a process of its own."""
    done = subprocess.run(
        [sys.executable, "-m", "shootout.saveworker", command],
        input=json.dumps(job | {"config": config}),
        env=gil.environ(records) | versus.ALLOCATOR,
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    return json.loads(done.stdout)


def outcome(pairs: list[dict], time_: str, storages) -> dict:
    """Return the ratio of a time of the commits over the pairs, its
    interval, and the verdict: pass, fail, or None when undecided."""
    rival, storage = storages
    ratios = [p["runs"][rival][time_] / p["runs"][storage][time_] for p in pairs]
    found = native.decide(ratios, LEVEL, least=2)
    # One pair has no interval.
    bounds = (found.low, found.high) if len(ratios) > 1 else (None, None)
    return {
        "ratio": found.ratio,
        "low": bounds[0],
        "high": bounds[1],
        "verdict": found.verdict,
    }


def verdict(entry: dict) -> str:
    """Return the verdict of a cell: pass when ZOE wins each time that
    decides, FAIL when it loses one, else UNDECIDED."""
    found = [entry[time_]["verdict"] for time_ in DECIDES]
    if "fail" in found:
        return "FAIL"
    return "pass" if set(found) == {"pass"} else "UNDECIDED"


ROW = "{:<12} {:>7} {:<13} {:>9} {:>8} {:>8} {:>8} {:>8} {:>8} {:>7}"


def _rows(entry: dict, storages, out: TextIO) -> None:
    """Print the rows of a cell: one for each storage, with the medians over
    the pairs, then the ratios."""

    def middle(name, key):
        values = [pair["runs"][name][key] for pair in entry["pairs"]]
        return None if None in values else statistics.median(values)

    heads = ("median ms", "mean ms", "p95 ms", "p99 ms", "longest", "KB", "flushes")
    print(ROW.format("cell", "threads", "storage", *heads), file=out)
    for name in storages:
        times = [
            f"{middle(name, key) * 1e3:.1f}"
            for key in ("median", "mean", "p95", "p99", "longest")
        ]
        written, flushes = middle(name, "bytes"), middle(name, "flushes")
        disk = ("-", "-")
        if written is not None:
            disk = (f"{written / 1000:.0f}", f"{flushes:.1f}")
        print(
            ROW.format(entry["name"], entry["threads"], name, *times, *disk),
            file=out,
        )
    ratios = []
    for time_ in DECIDES:
        found = entry[time_]
        bounds = ""
        if found["low"] is not None:
            bounds = f" [{found['low']:.2f} {found['high']:.2f}]"
        ratios.append(f"{time_} {found['ratio']:.2f}{bounds}")
    print(
        f"  {storages[0]} / {storages[1]}: {', '.join(ratios)}, "
        f"{len(entry['pairs'])} pairs: {verdict(entry)}",
        file=out,
        flush=True,
    )


def report(result: dict, out: TextIO) -> int:
    """Print the cells of a document. Return 0 when ZOE wins each cell."""
    saves, run_ = result["save"], result["run"]
    storages = (saves["rival"], saves["storage"])
    python = environment.python_tag(result["python"])
    print(
        f"{storages[1]} against {storages[0]} on {python}, "
        f"{result['machine']['name']}, commit {run_['commit'] or 'unknown'}, "
        f"{run_['seconds']:.0f} s"
        f"{', the disk kept awake' if saves['keep_awake'] else ''}",
        file=out,
    )
    for entry in saves["cells"]:
        _rows(entry, storages, out)
    found = {(e["name"], e["threads"]): verdict(e) for e in saves["cells"]}
    counts = [found.get((cell.name, cell.threads), "missing") for cell in CELLS]
    print(
        f"{storages[1]} against {storages[0]} on {python}: "
        f"{counts.count('pass')} of {len(CELLS)} cells faster, "
        f"{counts.count('FAIL')} slower, {counts.count('UNDECIDED')} undecided, "
        f"{counts.count('missing')} missing",
        file=out,
    )
    return 0 if counts.count("pass") == len(CELLS) else 1
