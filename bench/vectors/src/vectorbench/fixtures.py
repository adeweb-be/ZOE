"""The fixtures of the retrieval benchmark, and `zoe serve` on them.

- The fixture of a set, for `agree`: a Plone site with `ZoeTextIndex`, one
  Document for each document of the set, the policy of the vectors, and
  the vectors of each passage, under `target/bench/vectors/fixtures/NAME`.
  The set is the stand-in of ADR 0073 by default, which `prepare`
  downloads, or a directory in the form of BEIR.
- The fixture of B5, for `lag` and `asof`: a copy of a fixture of B5 under
  `target/bench/plone/fixtures/NAME-vectors-PROVIDER`, whose sites get
  `ZoeTextIndex`, the policy of the vectors and the vectors.

`vectors.json` of a fixture names the provider and the model that made its
vectors. Each `zoe serve` of a scenario takes the same. `ids.txt` of the
fixture of a set holds the id of each document of the set, in the order of
its Documents (`/Plone/set/d<i>` for the line i), so a labelled set can
name a document by its id.
"""

import contextlib
import json
import shutil
import subprocess
import time
import urllib.request
from collections.abc import Iterator
from pathlib import Path

from benchcommon import servers
from plonebench import corpus, stack
from plonebench import fixture as b5fixture
from plonebench.catalog import plans

from vectorbench import sources

ROOT = servers.REPO / "target" / "bench" / "vectors"
FIXTURES = ROOT / "fixtures"
META = "vectors.json"
QUERIES = "queries.txt"
IDS = "ids.txt"
# The path of the Document of the line i of the corpus of a set, as
# inzope/standin.py makes it.
SET_PATH = "/Plone/set/d{}"
INZOPE = Path(__file__).resolve().parent / "inzope"

# The prefilters of `agree` (ADR 0073, section 9) on the creators of the
# Documents of a set (inzope/standin.py).
PREFILTERS = ("none", "30%=Creator:c30,c1", "1%=Creator:c1")
# The queries of the fixture of B5: the titles of its first Documents.
B5_QUERIES = 64
# The longest time of the first pass of the follower.
EMBED_TIMEOUT = 4 * 3600.0
# The time between two reads of the metrics of a server that embeds.
POLL = 2.0


def provider(kind: str, model_dir: Path | None, dimension: int) -> dict:
    """The provider of a fixture: `onnx` with the model of the runs in
    `model_dir`, or `stub` of the dimension `dimension`."""
    if kind == "onnx":
        return {
            "provider": "onnx",
            "model": sources.MODEL_ID,
            "model_dir": str(model_dir),
            "dimension": None,
        }
    if kind == "stub":
        return {
            "provider": "stub",
            "model": f"stub-{dimension}",
            "model_dir": None,
            "dimension": dimension,
        }
    raise ValueError(f"{kind}: not onnx or stub")


def serve_args(meta: dict) -> list[str]:
    """The options of `zoe serve` for the provider of the fixture `meta`.
    The runs of the model of the runs set the pooling `cls` (ADR 0072,
    section 7)."""
    if meta["provider"] == "onnx":
        return [
            "--embed-provider",
            "onnx",
            "--embed-model",
            meta["model"],
            "--embed-model-dir",
            meta["model_dir"],
            "--embed-pooling",
            "cls",
        ]
    return ["--embed-provider", "stub", "--embed-dimension", str(meta["dimension"])]


def serve_command(path: Path, admin: int, args: list[str]) -> list[str]:
    """The command of `zoe serve` on the store `path`, with its admin port
    on `admin` and the options `args`."""
    return [
        str(servers.zoe_binary()),
        "serve",
        "--path",
        str(path),
        "--listen",
        "127.0.0.1:0",
        "--admin-listen",
        f"127.0.0.1:{admin}",
        *args,
    ]


@contextlib.contextmanager
def serve(path: Path, logs: Path, args: list[str]) -> Iterator[tuple[str, str]]:
    """Run `zoe serve` on the store `path` with the options `args`. Yield
    its address and its admin address. Its stdout and its stderr go to
    `logs`, with no `ZOE_*` variable of the caller."""
    logs.mkdir(parents=True, exist_ok=True)
    out = logs / "zoe-serve.out"
    log = logs / "zoe-serve.log"
    admin = servers.free_port()
    with out.open("wb") as stdout, log.open("wb") as stderr:
        process = subprocess.Popen(
            serve_command(path, admin, args),
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
            env=servers.scrubbed(),
        )
    try:
        address = servers.wait_for_listening(out, process, log, 300.0)
        yield address, f"127.0.0.1:{admin}"
    finally:
        servers.stop(process)


def metrics(admin: str) -> str:
    with urllib.request.urlopen(f"http://{admin}/metrics", timeout=30) as response:
        return response.read().decode()


def values(text: str, name: str, label: str = "") -> list[float]:
    """The values of the samples of the metric `name` in `text` whose
    labels hold `label`."""
    found = []
    for line in text.splitlines():
        rest = line[len(name) :] if line.startswith(name) else None
        if rest is None or not rest.startswith(("{", " ")) or label not in rest:
            continue
        found.append(float(rest.rsplit(" ", 1)[1]))
    return found


def wait_follower(admin: str, timeout: float = EMBED_TIMEOUT) -> None:
    """Wait until the follower of the vectors has put vectors and follows
    each transaction. Raise RuntimeError after `timeout`: a provider that
    does not answer keeps the follower behind."""
    deadline = time.monotonic() + timeout
    while True:
        text = metrics(admin)
        behind = values(text, "zoe_vectors_lag_tids")
        puts = sum(values(text, "zoe_vectors_puts_total", 'outcome="put"'))
        if behind and max(behind) == 0 and puts > 0:
            print(f"vectorbench: the follower put {puts:.0f} texts", flush=True)
            return
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"the follower of the vectors is not done after {timeout:.0f} s: "
                f"{max(behind, default=0):.0f} transactions behind, {puts:.0f} puts"
            )
        time.sleep(POLL)


def embed(path: Path, logs: Path, meta: dict) -> None:
    """Run `zoe serve` with the provider of `meta` on the store `path` until
    its follower has the vectors of each text."""
    started = time.time()
    with serve(path, logs, serve_args(meta)) as (_, admin):
        wait_follower(admin)
    print(f"vectorbench: vectors in {time.time() - started:.0f} s", flush=True)


def zope(script: str, store: Path, home: Path, *args: str) -> dict:
    """Run the Zope script `script` of inzope/ on the store `store` in the
    process, with the backend `catalog`. Return the JSON of its last line
    of output."""
    for sub in ("var/cache", "log"):
        (home / sub).mkdir(parents=True, exist_ok=True)
    conf = home / "zope.conf"
    conf.write_text(plans.zope_conf(home, store, None))
    log = home / "log" / f"{Path(script).stem}.txt"
    command = [
        str(stack.interpreter(stack.STACKS["zoe-native"])),
        str(stack.INZOPE / "run.py"),
        str(conf),
        str(INZOPE / script),
        *args,
    ]
    with log.open("w") as out:
        code = subprocess.run(
            command, env=stack.clean_environment(), stdout=out, stderr=subprocess.STDOUT
        ).returncode
    lines = log.read_text().splitlines()
    if code != 0:
        tail = "\n".join(lines[-30:])
        raise RuntimeError(f"{script} failed with {code}:\n{tail}")
    return json.loads(lines[-1])


def read(directory: Path) -> dict:
    """The record `vectors.json` of the fixture in `directory`."""
    path = directory / META
    if not path.is_file():
        raise SystemExit(f"vectorbench: no fixture in {directory}: run prepare")
    return json.loads(path.read_text())


def set_dir(name: str) -> Path:
    return FIXTURES / name


def check_set(directory: Path, counts: tuple[int, int] | None) -> list[str]:
    """Return the texts of the queries of the set in `directory`. With
    `counts`, check the documents and the queries of the set."""
    texts = []
    with (directory / "queries.jsonl").open() as file:
        for line in file:
            texts.append(" ".join(json.loads(line)["text"].split()))
    if counts is not None:
        with (directory / "corpus.jsonl").open() as file:
            documents = sum(1 for line in file if line.strip())
        if (documents, len(texts)) != counts:
            raise RuntimeError(
                f"the set has {documents} documents and {len(texts)} queries, "
                f"not {counts[0]} and {counts[1]}"
            )
    return texts


def corpus_ids(corpus: Path) -> list[str]:
    """The `_id` of each line of the file `corpus` of a set."""
    with corpus.open() as file:
        return [str(json.loads(line)["_id"]) for line in file if line.strip()]


def ids(directory: Path, meta: dict) -> list[str]:
    """The id of each document of the fixture of a set in `directory`, by
    the number of its Document. A fixture of the stand-in without
    `ids.txt` takes them from the corpus of the stand-in."""
    path = directory / IDS
    if path.is_file():
        return path.read_text().splitlines()
    if meta["preset"] == "standin":
        corpus = sources.standin(ROOT / "standin") / "corpus.jsonl"
        return corpus_ids(corpus)
    raise RuntimeError(f"the fixture {meta['name']} has no {IDS}: run prepare again")


def prepare_set(source: Path, meta: dict, name: str, preset: str) -> Path:
    """Make the fixture `name` of the set in `source`, with the provider of
    `meta`. A fixture of the same name goes first."""
    target = set_dir(name)
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)
    counts = sources.SET_COUNTS if preset == "standin" else None
    texts = check_set(source, counts)
    (target / QUERIES).write_text("\n".join(texts) + "\n")
    (target / IDS).write_text("\n".join(corpus_ids(source / "corpus.jsonl")) + "\n")
    store = target / "store"
    found = zope(
        "standin.py",
        store,
        target / "zope",
        str(source / "corpus.jsonl"),
        meta["model"],
    )
    embed(store, target / "log", meta)
    record = {
        "name": name,
        "preset": preset,
        "documents": found["documents"],
        "rows": found["rows"],
        "store": "store",
        **meta,
    }
    (target / META).write_text(json.dumps(record, indent=1))
    return target


def preset_of(spec: dict) -> str:
    """The preset of B5 whose spec is `spec`, else `custom`."""
    for name, preset in corpus.PRESETS.items():
        if preset.to_json() == spec:
            return name
    return "custom"


def b5_name(source: str, meta: dict) -> str:
    return f"{source}-vectors-{meta['provider']}"


def prepare_b5(source: str, meta: dict) -> Path:
    """Make the fixture of B5 with the vectors from the fixture of B5
    `source`, with the provider of `meta`: a copy of its files and of its
    store of ZOE, whose sites get the profiles `zoe.plone:text` and
    `zoe.plone:vectors`. A fixture of the same name goes first."""
    origin = b5fixture.fixture_dir(source)
    if not (origin / "equivalence.json").is_file():
        raise SystemExit(
            f"vectorbench: no fixture {source} of B5: run `just bench plone prepare`"
        )
    target = b5fixture.fixture_dir(b5_name(source, meta))
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(
        origin,
        target,
        ignore=lambda directory, names: [
            n for n in names if n in ("filestorage", "blobstorage")
        ],
    )
    store = target / "store" / "zoe"
    b5fixture.migrate(store)
    found = zope("vectors.py", store, target / "vectors", meta["model"])
    embed(store, target / "vectors" / "log", meta)
    spec = json.loads((target / "spec.json").read_text())
    plan = corpus.plan_site(corpus.SiteSpec.from_json(spec))
    titles = [item.title for item in plan.items if item.portal_type == "Document"]
    (target / QUERIES).write_text("\n".join(titles[:B5_QUERIES]) + "\n")
    record = {
        "name": target.name,
        "preset": preset_of(spec),
        "documents": found["documents"],
        "store": "store/zoe",
        **meta,
    }
    (target / META).write_text(json.dumps(record, indent=1))
    return target
