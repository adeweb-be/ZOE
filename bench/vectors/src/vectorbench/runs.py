"""The scenarios of the retrieval benchmark, and their documents.

- `agree` starts three `zoe serve` on copies of the store of a fixture of
  a set: the truth, `builtin` with `vector-graph-rows` above any count of
  rows, so it takes its exact way; `builtin` with its defaults; and
  `qdrant`. Then it runs `zoe-bench vectors agree` against them (G2).
- `lag` and `asof` run the B5 scenario `edit` (plonebench) on a fixture of
  B5 with the vectors, on the stack `zoe-native` with the backend `catalog`
  in each instance, as `ZoeTextIndex` needs. `zoe serve` runs with the
  provider of the fixture, so its follower embeds the texts of the edits.
  `zoe-bench vectors lag` (G4) or `asof` (G5) runs for the time of the
  steps of B5, from the start of their Locust.

Each run writes one document of the family `vectors`, valid against
`bench/schema/vectors.schema.json`, to `target/bench/vectors/results/`.
The document holds numbers only.
"""

import contextlib
import dataclasses
import json
import os
import platform
import re
import shutil
import subprocess
import time
from pathlib import Path

import jsonschema
from benchcommon import provenance, servers
from benchcommon.files import write_json
from plonebench import environment, runner, stack
from plonebench import fixture as b5fixture
from plonebench.catalog import plans
from plonebench.stack import processes

from vectorbench import fixtures

SCHEMA = servers.REPO / "bench" / "schema" / "vectors.schema.json"
RESULTS = fixtures.ROOT / "results"
WORK = fixtures.ROOT / "work"
# A vector-graph-rows above the rows of any store: the exact search only.
EXACT_ROWS = 1_000_000_000
# The B5 scenario and stack of `lag` and `asof`.
SCENARIO = "edit"
STACK = "zoe-native"


def stamp() -> str:
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())


def machine() -> dict:
    """The machine of the run, as in the family `catalog`."""
    cpu = provenance.cpu_model()
    return {
        "name": provenance.machine_name(cpu),
        "cpu": cpu,
        "logical_cpus": os.cpu_count() or 1,
        "memory_bytes": environment.memory_bytes() or 0,
        "os": platform.system(),
        "kernel": platform.release(),
        "arch": platform.machine(),
    }


def document(meta: dict, entry: dict, started: str) -> dict:
    """The document of the run of `entry` on the fixture `meta`, checked
    against the schema of the family."""
    doc = {
        "schema_version": 1,
        "machine": machine(),
        "run": {
            "started": started,
            "commit": provenance.commit(),
            "dirty": provenance.dirty(),
        },
        "vectors": {
            "name": meta["name"],
            "preset": meta["preset"],
            "counts": {"documents": meta["documents"]},
        },
        "server": {"provider": meta["provider"], "model": meta["model"]},
        "scenarios": [entry],
    }
    jsonschema.validate(doc, json.loads(SCHEMA.read_text()))
    return doc


def write(doc: dict, scenario: str, out: Path | None) -> Path:
    """Write `doc` to `out`, by default a new file of RESULTS, and return
    its path."""
    started = re.sub(r"[-:]", "", doc["run"]["started"])
    path = out or RESULTS / f"{started}-{scenario}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    write_json(path, doc)
    print(f"vectorbench: {scenario}: {path}", flush=True)
    return path


def utc() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def zoe_bench(args: list[str]) -> dict:
    """Run `zoe-bench vectors` with `args`, and return the entry that it
    prints. Raise RuntimeError when it fails: a failed run gives no
    number."""
    done = subprocess.run(
        [str(plans.zoe_bench_binary()), "vectors", *args],
        capture_output=True,
        text=True,
        env=servers.scrubbed(),
    )
    if done.returncode != 0:
        raise RuntimeError(f"zoe-bench vectors {args[0]}: {done.stderr.strip()}")
    return json.loads(done.stdout)


def agree_options(meta: dict, qdrant_url: str, prefix: str) -> dict[str, list[str]]:
    """The options of `zoe serve` of each backend of `agree`, on the
    fixture `meta`. Qdrant keeps the collections of the run under
    `prefix`."""
    provider = fixtures.serve_args(meta)
    return {
        "truth": [*provider, "--vector-graph-rows", str(EXACT_ROWS)],
        "builtin": provider,
        "qdrant": [
            *provider,
            "--vector-backend",
            "qdrant",
            "--qdrant-url",
            qdrant_url,
            "--qdrant-prefix",
            prefix,
        ],
    }


def agree(
    name: str,
    qdrant_url: str,
    k: int = 10,
    ready_timeout: float = 3600.0,
    out: Path | None = None,
) -> Path:
    """Run `agree` on the fixture of a set `name`."""
    directory = fixtures.set_dir(name)
    meta = fixtures.read(directory)
    started = utc()
    work = WORK / "agree"
    if work.exists():
        shutil.rmtree(work)
    for backend in ("truth", "builtin", "qdrant"):
        shutil.copytree(directory / meta["store"], work / backend / "store")
    options = agree_options(meta, qdrant_url, f"vectors-{stamp().lower()}")
    with contextlib.ExitStack() as running:
        addresses = {
            backend: running.enter_context(
                fixtures.serve(work / backend / "store", work / backend, args)
            )[0]
            for backend, args in options.items()
        }
        args = ["agree"]
        for backend, address in addresses.items():
            args += [f"--{backend}", address]
        args += ["--queries", str(directory / fixtures.QUERIES), "--k", str(k)]
        for prefilter in fixtures.PREFILTERS:
            args += ["--prefilter", prefilter]
        args += ["--ready-timeout", str(ready_timeout)]
        entry = zoe_bench(args)
    shutil.rmtree(work, ignore_errors=True)
    return write(document(meta, entry, started), "agree", out)


def with_catalog(text: str) -> str:
    """The zope.conf `text` of an instance of B5, with the backend
    `catalog` of zoe.plone among its backends."""
    if "ZOE_PLONE_BACKENDS " in text:
        return re.sub(r"(ZOE_PLONE_BACKENDS \S+)", r"\1,catalog", text, count=1)
    return text.replace(
        "</environment>", "    ZOE_PLONE_BACKENDS catalog\n</environment>", 1
    )


@dataclasses.dataclass
class Load:
    """The B5 run of `lag` and `asof`."""

    fixture: str
    steps: list[tuple[int, float]]
    warmup: float = 60.0
    port_offset: int = 0
    verify: bool = True

    def seconds(self) -> float:
        return sum(seconds for _, seconds in self.steps)

    def entry(self) -> dict:
        return {
            "scenario": SCENARIO,
            "stack": STACK,
            "steps": [[users, seconds] for users, seconds in self.steps],
            "warmup_seconds": self.warmup,
        }


def under_load(load: Load, meta: dict, scenario: str, args) -> dict:
    """Run B5 with `load`, and `zoe-bench vectors SCENARIO` beside its
    steps: `args(settings)` gives its options. Return its entry."""
    defaults = stack.Settings()
    settings = dataclasses.replace(
        defaults,
        base_port=defaults.base_port + load.port_offset,
        server_port=defaults.server_port + load.port_offset,
        admin_port=defaults.admin_port + load.port_offset,
    )
    serve_options = processes.serve_options
    zope_conf = processes.zope_conf
    run_locust = runner.run_locust
    found: dict = {}

    def with_provider(settings):
        return [*serve_options(settings), *fixtures.serve_args(meta)]

    def with_backend(config, settings, home, name):
        return with_catalog(zope_conf(config, settings, home, name))

    def measured(command, env, log, sample):
        if log.name != "locust.log":
            return run_locust(command, env, log, sample)
        bench = subprocess.Popen(
            [
                str(plans.zoe_bench_binary()),
                "vectors",
                scenario,
                *args(settings),
                "--seconds",
                str(load.seconds()),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=servers.scrubbed(),
        )
        try:
            result = run_locust(command, env, log, sample)
        finally:
            stdout, stderr = bench.communicate()
        if bench.returncode != 0:
            raise RuntimeError(f"zoe-bench vectors {scenario}: {stderr.strip()}")
        found["entry"] = json.loads(stdout)
        return result

    processes.serve_options = with_provider
    processes.zope_conf = with_backend
    runner.run_locust = measured
    try:
        runner.run(
            runner.RunOptions(
                stack=STACK,
                scenario=SCENARIO,
                fixture=load.fixture,
                steps=load.steps,
                warmup=load.warmup,
                verify=load.verify,
                settings=settings,
                out=WORK / f"{stamp()}-{scenario}",
            )
        )
    finally:
        processes.serve_options = serve_options
        processes.zope_conf = zope_conf
        runner.run_locust = run_locust
    entry = found["entry"]
    entry["load"] = load.entry()
    return entry


def b5_meta(load: Load) -> dict:
    return fixtures.read(b5fixture.fixture_dir(load.fixture))


def lag(load: Load, out: Path | None = None) -> Path:
    """Run `lag` on the fixture of B5 of `load`."""
    meta = b5_meta(load)
    started = utc()
    entry = under_load(
        load,
        meta,
        "lag",
        lambda settings: ["--admin", f"127.0.0.1:{settings.admin_port}"],
    )
    return write(document(meta, entry, started), "lag", out)


def asof(load: Load, readers: int = 4, out: Path | None = None) -> Path:
    """Run `asof` on the fixture of B5 of `load`, with `readers` readers.
    Raise RuntimeError when a passage is dead, after the document is
    written."""
    meta = b5_meta(load)
    started = utc()
    queries = b5fixture.fixture_dir(load.fixture) / fixtures.QUERIES
    entry = under_load(
        load,
        meta,
        "asof",
        lambda settings: [
            "--server",
            f"127.0.0.1:{settings.server_port}",
            "--queries",
            str(queries),
            "--readers",
            str(readers),
        ],
    )
    path = write(document(meta, entry, started), "asof", out)
    if entry["dead_passages"]:
        raise RuntimeError(
            f"asof: {entry['dead_passages']} dead passages of {entry['passages']}"
        )
    return path
