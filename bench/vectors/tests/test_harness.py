"""Acceptance test of the harness of the retrieval benchmark.

- The harness calls `zoe serve` with the options of the provider of the
  fixture: the ONNX provider with the model of the runs and the pooling
  `cls`, or the stub; the truth of `agree` with `vector-graph-rows` above
  any count of rows, and `qdrant` with its address and a prefix.
- The instances of B5 get the backend `catalog`, as `ZoeTextIndex` needs.
- The files of the model are those of ADR 0072, section 7.
- A document of each scenario is valid against the schema of the family
  `vectors`, and a document with a text in it is not.
- On a tiny set and a tiny fixture of B5, with the stub provider, each
  scenario runs and writes a document that the schema accepts, which holds
  no text of the set. This test needs the Plone instances of `just plone
  zeo build` and `just plone zoeclient build`, the `zoe` and `zoe-bench`
  binaries, and Qdrant at `ZOE_TEST_QDRANT_URL`; it skips without them.
  `just bench vectors test` runs the tests. The servers listen on the
  ports of B5 plus 700.
- `quality` writes a result that the schema of the family accepts, and
  `just bench publish` copies it into a checkout of the results
  repository, in the layout of the family `vectors` (ADR 0054, the
  amendment "the family vectors"). A `quality` on a labelled set that the
  run took by path is not publishable. This test needs `just` and the
  environment of `bench/shootout`, and skips without `just`.
"""

import dataclasses
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import jsonschema
import pytest
from benchcommon import servers
from plonebench import corpus, stack
from plonebench import fixture as b5fixture
from plonebench.catalog import plans

from vectorbench import fixtures, runs, sources
from vectorbench.__main__ import main

ADR = servers.REPO / "docs" / "adr" / "0072-the-embedding-providers.md"
SCHEMA = json.loads(runs.SCHEMA.read_text())

ONNX = fixtures.provider("onnx", Path("/models/run"), 8)
STUB = fixtures.provider("stub", None, 8)


def test_zoe_serve_takes_the_provider_of_the_fixture():
    assert fixtures.serve_args(ONNX) == [
        "--embed-provider",
        "onnx",
        "--embed-model",
        "multilingual-107m",
        "--embed-model-dir",
        "/models/run",
        "--embed-pooling",
        "cls",
    ]
    assert fixtures.serve_args(STUB) == [
        "--embed-provider",
        "stub",
        "--embed-dimension",
        "8",
    ]
    command = fixtures.serve_command(Path("/f/store"), 9100, ["--x"])
    assert command[1:] == [
        "serve",
        "--path",
        "/f/store",
        "--listen",
        "127.0.0.1:0",
        "--admin-listen",
        "127.0.0.1:9100",
        "--x",
    ]


def test_agree_runs_the_truth_builtin_and_qdrant():
    options = runs.agree_options(STUB, "http://127.0.0.1:6334", "vectors-p")
    stub = fixtures.serve_args(STUB)
    assert options == {
        "truth": [*stub, "--vector-graph-rows", "1000000000"],
        "builtin": stub,
        "qdrant": [
            *stub,
            "--vector-backend",
            "qdrant",
            "--qdrant-url",
            "http://127.0.0.1:6334",
            "--qdrant-prefix",
            "vectors-p",
        ],
    }


def test_the_instances_of_b5_get_the_backend_catalog():
    plain = "<environment>\n    CHAMELEON_CACHE /c\n</environment>\n"
    assert runs.with_catalog(plain) == (
        "<environment>\n    CHAMELEON_CACHE /c\n    ZOE_PLONE_BACKENDS catalog\n"
        "</environment>\n"
    )
    some = "<environment>\n    ZOE_PLONE_BACKENDS indexing,locking\n</environment>\n"
    assert "ZOE_PLONE_BACKENDS indexing,locking,catalog\n" in runs.with_catalog(some)


def test_the_files_of_the_model_are_those_of_adr_0072():
    text = ADR.read_text()
    assert f"`{sources.MODEL_REVISION}`" in text
    for name, digest in sources.MODEL_FILES.items():
        assert re.search(rf"`{re.escape(name)}`.*sha256 `{digest}`", text), name


def entries() -> dict:
    spread = {"p50": 0.5, "p99": 2.0, "max": 3.0}
    measures = {"mean_recall": 0.98, "p5_recall": 0.9, "worst_recall": 0.6}
    load = {"scenario": "edit", "stack": "zoe-native", "steps": [[4, 60.0]]}
    return {
        "agree": {
            "name": "agree",
            "queries": 506,
            "k": 10,
            "prefilters": [
                {
                    "name": "none",
                    "rows": 17405,
                    "builtin": {**measures, "equal": 506},
                    "qdrant": measures,
                    "overlap": 0.97,
                }
            ],
        },
        "lag": {
            "name": "lag",
            "seconds": 180.0,
            "samples": 181,
            "commits": 1300,
            "commits_per_second": 7.2,
            "lag_seconds": spread,
            "lag_tids": spread,
            "load": {**load, "warmup_seconds": 60.0},
        },
        "asof": {
            "name": "asof",
            "seconds": 180.0,
            "readers": 4,
            "queries": 9000,
            "answered": 8990,
            "tids": 1200,
            "passages": 50000,
            "dead_passages": 0,
            "refusals": {},
            "errors": {"unavailable": 10},
            "load": {**load, "warmup_seconds": 60.0},
        },
    }


META = {
    "name": "small-0123-vectors-onnx",
    "preset": "small",
    "documents": 330,
    "provider": "onnx",
    "model": "multilingual-107m",
}


@pytest.mark.parametrize("scenario", ["agree", "lag", "asof"])
def test_a_document_of_each_scenario_is_valid(scenario):
    doc = runs.document(META, entries()[scenario], "2026-12-20T10:00:00Z")
    assert list(doc) == [
        "schema_version",
        "machine",
        "run",
        "vectors",
        "server",
        "scenarios",
    ]
    assert doc["scenarios"][0]["name"] == scenario


def test_a_document_with_a_text_is_not_valid():
    entry = entries()["agree"]
    entry["prefilters"][0]["query"] = "a text of the set"
    with pytest.raises(jsonschema.ValidationError):
        runs.document(META, entry, "2026-12-20T10:00:00Z")


# The tiny set and the tiny fixture of B5 of the run test.
SYLLABLES = ["ka", "lo", "mi", "re", "to", "su", "ve", "na", "pi", "do", "ga", "lu"]


def word(n: int) -> str:
    return SYLLABLES[n % 12] + SYLLABLES[(n // 12) % 12] + SYLLABLES[(n // 7) % 12]


def tiny_set(directory: Path) -> list[str]:
    """Write a set of 40 documents and 6 queries in the form of BEIR into
    `directory`. Return the texts of the set."""
    directory.mkdir(parents=True)
    texts = []
    with (directory / "corpus.jsonl").open("w") as out:
        for i in range(40):
            title = f"{word(i)} {word(i * 3 + 1)}"
            text = ". ".join(
                " ".join(word(i * 11 + s * 5 + w) for w in range(8)) for s in range(6)
            )
            texts += [title, text]
            out.write(json.dumps({"_id": str(i), "title": title, "text": text}) + "\n")
    with (directory / "queries.jsonl").open("w") as out:
        for q in range(6):
            query = f"{word(q * 11)} {word(q * 11 + 5)}"
            texts.append(query)
            out.write(json.dumps({"_id": f"q{q}", "text": query}) + "\n")
    return texts


TINY_B5 = dataclasses.replace(
    corpus.PRESETS["small"],
    sections=1,
    depth=1,
    fanout=1,
    documents=6,
    news=1,
    files=0,
    editors=4,
    members=2,
    hot=1,
    shared=2,
)


def missing() -> list[str]:
    found = []
    for name in ("zeo", "zoe-native"):
        found += stack.missing_prerequisites(stack.STACKS[name])
    if not plans.zoe_bench_binary().is_file():
        found.append(f"{plans.zoe_bench_binary()}: build zoe-bench")
    if not os.environ.get("ZOE_TEST_QDRANT_URL"):
        found.append("ZOE_TEST_QDRANT_URL is not set: start Qdrant with `just qdrant`")
    return found


def test_each_scenario_runs_on_a_tiny_fixture_with_the_stub(tmp_path):
    lacking = missing()
    if lacking:
        pytest.skip("; ".join(lacking))
    texts = tiny_set(tmp_path / "set")
    offset = 700
    defaults = stack.Settings()
    settings = dataclasses.replace(
        defaults,
        base_port=defaults.base_port + offset,
        server_port=defaults.server_port + offset,
        admin_port=defaults.admin_port + offset,
    )
    b5 = b5fixture.default_name(TINY_B5, "test-vectors")
    b5fixture.prepare(TINY_B5, b5, settings)
    name = "test-vectors-tiny"
    assert (
        main(
            [
                "prepare",
                "--set",
                str(tmp_path / "set"),
                "--name",
                name,
                "--provider",
                "stub",
                "--b5",
                b5,
            ]
        )
        == 0
    )
    b5_vectors = fixtures.b5_name(b5, STUB)
    assert fixtures.read(fixtures.set_dir(name))["model"] == "stub-8"
    out = {s: tmp_path / f"{s}.json" for s in ("agree", "lag", "asof")}
    load = ["--fixture", b5_vectors, "--steps", "2:10", "--warmup", "0"]
    load += ["--port-offset", str(offset)]
    assert (
        main(
            [
                "agree",
                "--fixture",
                name,
                "--qdrant-url",
                os.environ["ZOE_TEST_QDRANT_URL"],
                "--ready-timeout",
                "300",
                "--out",
                str(out["agree"]),
            ]
        )
        == 0
    )
    assert main(["lag", *load, "--out", str(out["lag"])]) == 0
    assert main(["asof", *load, "--readers", "2", "--out", str(out["asof"])]) == 0
    for scenario, path in out.items():
        raw = path.read_text()
        doc = json.loads(raw)
        jsonschema.validate(doc, SCHEMA)
        assert doc["server"] == {"provider": "stub", "model": "stub-8"}
        entry = doc["scenarios"][0]
        assert entry["name"] == scenario
        for text in texts:
            assert text not in raw, f"{scenario}: a text of the set"
    agree = json.loads(out["agree"].read_text())["scenarios"][0]
    assert [p["name"] for p in agree["prefilters"]] == ["none", "30%", "1%"]
    assert agree["prefilters"][0]["rows"] == 40
    assert agree["prefilters"][0]["builtin"]["equal"] == 6
    lag = json.loads(out["lag"].read_text())["scenarios"][0]
    assert lag["commits"] > 0 and lag["load"]["scenario"] == "edit"
    asof = json.loads(out["asof"].read_text())["scenarios"][0]
    assert asof["passages"] > 0 and asof["dead_passages"] == 0


STANDIN = {
    "name": "standin-onnx",
    "preset": "standin",
    "documents": 17405,
    "provider": "onnx",
    "model": "multilingual-107m",
}


def quality_entry(kind: str = "standin") -> dict:
    """An entry of `quality` with numbers of the size of a run on the
    stand-in."""
    mode = {"ndcg_at_10": 0.4, "recall_at_100": 0.7, "errors": {}}
    return {
        "name": "quality",
        "set": kind,
        "queries": 506,
        "judgements": 1395,
        "modes": [
            {**mode, "name": "bm25", "ndcg_at_10": 0.2, "recall_at_100": 0.5},
            {**mode, "name": "vector"},
            {**mode, "name": "hybrid", "ndcg_at_10": 0.42},
        ],
        "hybrid_over_bm25": {
            "ndcg_at_10": 0.22,
            "low": 0.19,
            "high": 0.25,
            "recall_at_100": 0.2,
            "resamples": 10000,
            "beats": True,
        },
        "cache": {
            "threshold": 0.9,
            "lookups": 506,
            "hits": 7,
            "wrong_hits": 0,
            "unanswered": 0,
            "hit_rate": 7 / 506,
            "outcomes": {"hit": 7, "miss": 499, "stored": 499},
        },
        "similarity": {
            "depth": 21,
            "wrong_max": 0.93,
            "same_pairs": 40,
            "same_above": 6,
        },
    }


def publish(*args: str) -> subprocess.CompletedProcess:
    """Run `just bench publish` with `args`, in the environment of
    bench/shootout."""
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("UV_", "VIRTUAL_ENV"))
    }
    return subprocess.run(
        ["just", "bench", "publish", *args],
        cwd=servers.REPO,
        env=env,
        capture_output=True,
        text=True,
    )


def test_quality_writes_a_result_that_publish_copies(tmp_path):
    doc = runs.document(STANDIN, quality_entry(), "2026-12-20T10:00:00Z")
    jsonschema.validate(doc, SCHEMA)
    assert doc["scenarios"][0]["name"] == "quality"
    if shutil.which("just") is None:
        pytest.skip("just is not on the path: run `just bench vectors test`")
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=servers.REPO,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    doc["run"].update(commit=commit, dirty=False)
    source = runs.write(doc, "quality", tmp_path / "out" / "quality.json")
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / "index.json").write_text('{"index_version": 2, "results": []}\n')
    done = publish("--main", "HEAD", str(source), str(checkout))
    assert done.returncode == 0, done.stderr
    machine = doc["machine"]["name"]
    path = f"results/vectors/{machine}/standin-onnx/20261220T100000Z-{commit[:12]}.json"
    assert (checkout / path).read_bytes() == source.read_bytes()
    index = json.loads((checkout / "index.json").read_text())
    assert [e for e in index["results"] if e["family"] == "vectors"] == [
        {
            "family": "vectors",
            "path": path,
            "machine": machine,
            "python": None,
            "stacks": ["zoe"],
            "fixture": "standin-onnx",
            "scenarios": ["quality"],
            "started": "2026-12-20T10:00:00Z",
            "commit": commit,
        }
    ]
    # A labelled set that the run took by path stays on its runner.
    custom = runs.document(STANDIN, quality_entry("custom"), "2026-12-20T11:00:00Z")
    custom["run"].update(commit=commit, dirty=False)
    other = runs.write(custom, "quality", tmp_path / "custom" / "quality.json")
    before = (checkout / "index.json").read_bytes()
    done = publish("--main", "HEAD", str(other), str(checkout))
    assert done.returncode == 1
    assert "quality on a custom labelled set" in done.stderr
    assert (checkout / "index.json").read_bytes() == before
