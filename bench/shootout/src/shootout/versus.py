"""The comparison with the other storages: `just bench versus`.

Goal 2 of the specification names three rivals: `FileStorage`, ZEO and
RelStorage. The native gate (`shootout.native`) compares ZOE with ZEO. This
module compares ZOE with the other two, with the method, the scenarios and
the rule of the gate.

A rival meets the form of ZOE that takes its place:

- `filestorage` meets `zoe`, in the process of the application. One process
  opens each of them, so the cells in the processes mode do not run.
- `relstorage` and `relstorage-hf` (RelStorage on PostgreSQL, with history
  and without) meet `zoe-native`, the native client of `zoe serve`.

The time of a transaction is its wall time: from the start of the workers to
the end of the last one. The gate takes the time of the slowest worker, whose
clock starts when its thread runs. On a free-threaded build, `psycopg2`, the
driver of RelStorage, turns the GIL on, and ZOE runs without it. So the
threads of RelStorage would wait for the GIL before their clocks start, and
that wait would not count.

ZOE and FileStorage run with their default settings, as in a Plone site. There
`zoe.plone` gives the reader of ZOE to the database when its storage is one of
ZOE, and a database on a rival keeps the reader of ZODB. The reader decodes a
record in Rust. `reader="zodb"` runs ZOE as an application without `zoe.plone`
does.

RelStorage alone gets settings, in `CACHE`. Its cache holds 10 MB and no
record above 16 KB by default, so many of its hot reads would go to
PostgreSQL. A site on it raises both limits.

The workers of both storages run with the settings of glibc in `ALLOCATOR`.
By default, glibc gives the end of its heap back to the kernel when it is
free, and the next allocation takes page faults to get it again. If a cell of
100 KB meets this depends on the layout of its heap, and the time of a hot read
is then two to three times as long.

The two storages take turns, so work of one storage in the background can
slow a batch of the other.

`run` returns one result document for one rival. The document validates
against `bench/schema/versus.schema.json`. `report` prints its rows.
"""

import sys
from pathlib import Path
from typing import TextIO

from shootout import KB, environment, native, publish

SCHEMA_VERSION = native.SCHEMA_VERSION
SCHEMA = publish.SCHEMAS / publish.SCHEMA_OF["versus"]
# The storage of ZOE that each rival meets.
RIVALS = {
    "filestorage": "zoe",
    "relstorage": "zoe-native",
    "relstorage-hf": "zoe-native",
}
# The cache of RelStorage in each process: it holds every record of a cell, so
# each hot read is a hit.
CACHE = {"cache-local-mb": "500", "cache-local-object-max": "1MB"}
# The environment of the workers: the heap of glibc keeps its free memory.
ALLOCATOR = {
    "MALLOC_TRIM_THRESHOLD_": str(256 * 1024 * KB),
    "MALLOC_TOP_PAD_": str(64 * 1024 * KB),
    "MALLOC_MMAP_THRESHOLD_": str(32 * 1024 * KB),
}
# The reader of the records in ZOE: its own, or the one of ZODB.
READERS = ("zoe", "zodb")


def cells_of(rival: str) -> tuple[native.Cell, ...]:
    """Return the cells that rival can run."""
    storages = (rival, RIVALS[rival])
    if all(native.STORAGES[name].multi_process for name in storages):
        return native.CELLS
    return tuple(cell for cell in native.CELLS if cell.mode == "threads")


def run(
    rival: str,
    cells=None,
    scenarios=native.SCENARIOS,
    workdir: Path | None = None,
    machine: str | None = None,
    dsn: str | None = None,
    reader: str = "zoe",
    out: TextIO = sys.stdout,
) -> dict:
    """Run rival against ZOE, and return the result document.

    Without cells, run each cell that rival can run. RelStorage needs dsn, a
    database that the run empties. reader is the one that ZOE runs with.
    """
    storage = RIVALS[rival]
    software = native.SOFTWARE
    settings = {}
    if native.STORAGES[rival].needs_dsn:
        software += environment.RELSTORAGE_SOFTWARE
        settings = CACHE
    head, entries = native.measure(
        (rival, storage),
        cells or cells_of(rival),
        scenarios,
        software,
        workdir,
        machine,
        out,
        dsn,
        {
            rival: {"wall": True, "environ": ALLOCATOR},
            storage: {"wall": True, "environ": ALLOCATOR, "reader": reader == "zoe"},
        },
        settings,
    )
    versus = {
        "rival": rival,
        "rival_settings": settings,
        "storage": storage,
        "reader": reader,
        "worker_environment": ALLOCATOR,
        "cells": entries,
    }
    return head | {"versus": versus}


def report(result: dict, out: TextIO) -> int:
    """Print the rows of a result and their counts. Return 0 when ZOE is
    faster in each cell that the rival can run."""
    versus, run_ = result["versus"], result["run"]
    rival, storage = versus["rival"], versus["storage"]
    python = environment.python_tag(result["python"])
    print(
        f"{storage} with the reader of {versus['reader']} against {rival} on "
        f"{python}, {result['machine']['name']}, "
        f"commit {run_['commit'] or 'unknown'}, {run_['seconds']:.0f} s",
        file=out,
    )
    cells = cells_of(rival)
    counts = native.rows(versus["cells"], result["rule"], cells, out, (rival, storage))
    total = len(cells) * len(native.SCENARIOS)
    print(
        f"{storage} against {rival} on {python}: {counts['pass']} of {total} cells "
        f"faster, {counts['FAIL']} slower, {counts['UNDECIDED']} undecided, "
        f"{counts['missing']} missing",
        file=out,
    )
    return 0 if counts["pass"] == total else 1
