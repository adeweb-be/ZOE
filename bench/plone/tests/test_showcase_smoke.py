"""End-to-end test of `just bench showcase`, on demand.

It runs the set on the fixture `small` alone, with short steps: the
builds, the fixture when it is missing, the 56 B5 runs of `small` on the
seven stacks of the set (5 s a step, no warmup, 1 s of trim), the two B5
summaries of `small`, and the native gate and the client benchmark
(50 objects for each worker), each on CPython 3.13 and on 3.14t. Then
`just bench publish --main HEAD` takes the directory of the showcase into
an empty checkout, and the test reads what it published:

- two B5 summaries of `small`, one of the stacks with a server and one of
  the stacks in the process of Zope, each with the scenarios of the set,
  the users of each step and the pinning on separate physical cores;
- the stack `zoe-native-qi-kv-cat` with the merge policy that the import of
  the profile `zoe.plone:default` gives: `split_merges` and
  `folder_orders` on; tier 2 on for the two container classes of stock
  Plone, with `modification_date: max`, and for `PrincipalProperties`;
  and the entries that the profile derives in shadow mode for the other
  types. The test does not pin the whole derived policy;
- every B5 run verified `pass`;
- a result of the native gate and a result of the client benchmark for
  each of the two interpreters.

It takes the CPUs of the machine. Run nothing else beside it. It needs
PostgreSQL (`devenv --profile postgresql shell`) and a clean tree at a
commit of HEAD, because `just bench publish` refuses a run of a dirty
tree:

    ZOE_BENCH_SHOWCASE_SMOKE=1 just bench plone test \
        bench/plone/tests/test_showcase_smoke.py

`ZOE_BENCH_SHOWCASE_PORT_OFFSET` gives the B5 runs a `--port-offset`.
`ZOE_BENCH_LOCK` names the lock that the showcase holds during each run.
The directory of the showcase stays under `target/bench/showcase/`, for
the diagnosis.
"""

import json
import os
import pathlib
import shutil
import subprocess
import time

import pytest

from plonebench import corpus, fixture

REPO = pathlib.Path(__file__).resolve().parents[3]

pytestmark = pytest.mark.skipif(
    os.environ.get("ZOE_BENCH_SHOWCASE_SMOKE") != "1",
    reason="runs Plone, the native gate and the client benchmark for a long "
    "time: set ZOE_BENCH_SHOWCASE_SMOKE=1",
)

SMALL = {
    "browse": [4, 16],
    "catalog": [4, 16],
    "mixed": [4, 16],
    "edit": [1, 4, 8, 16, 32],
    "create-spread": [1, 4, 8, 16, 32],
    "contention-folder": [4, 16],
    "contention-fields": [4, 16],
    "contention-same": [4, 16],
}
# The stacks of each B5 summary, by the CPUs of its instances.
STACKS = {
    ("1", "3"): ["relstorage", "zeo", "zoe-native", "zoe-native-qi-kv-cat"],
    ("0,1,3",): ["filestorage", "zoe", "zoe-qi-kv-cat"],
}
OPTIONS = [
    "--fixtures",
    "small",
    "--step-seconds",
    "5",
    "--warmup",
    "0",
    "--trim",
    "1",
    "--client-objects",
    "50",
]
CONTAINERS = (
    "plone.app.contenttypes.content.Folder",
    "Products.CMFPlone.Portal.PloneSite",
)
PROPERTIES = "zoe.plone.properties.PrincipalProperties"


def just(*args, log=None, timeout=600):
    command = shutil.which("just")
    assert command, "run the test inside `devenv shell`: `just` is not on PATH"
    if log is None:
        return subprocess.run(
            [command, *args], cwd=REPO, capture_output=True, text=True, timeout=timeout
        )
    with open(log, "w") as out:
        return subprocess.run(
            [command, *args],
            cwd=REPO,
            stdout=out,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
        )


def tail(path, lines=60):
    return "\n".join(pathlib.Path(path).read_text().splitlines()[-lines:])


def test_a_short_showcase_on_small_gives_a_tree_that_publish_takes(tmp_path):
    status = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=True,
    )
    assert status.stdout == "", (
        "commit the changes first: `just bench publish` refuses a run of a "
        "dirty tree\n" + status.stdout
    )

    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    directory = REPO / "target" / "bench" / "showcase" / f"smoke-{stamp}"
    options = [*OPTIONS, "--dir", str(directory)]
    offset = os.environ.get("ZOE_BENCH_SHOWCASE_PORT_OFFSET")
    extra = ["--port-offset", offset] if offset else []

    out = tmp_path / "showcase.out"
    result = just("bench", "showcase", *options, *extra, log=out, timeout=4 * 3600)
    assert result.returncode == 0, tail(out)

    listed = just("bench", "showcase", "--plan", "--json", *options)
    assert listed.returncode == 0, listed.stderr
    document = json.loads(listed.stdout)
    assert [run["id"] for run in document["runs"] if run["state"] != "done"] == []
    assert list(directory.glob("*.log")), "the showcase writes a log in DIR"

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    published = just(
        "bench", "publish", "--main", "HEAD", str(directory), str(checkout)
    )
    assert published.returncode == 0, published.stdout + published.stderr

    index = json.loads((checkout / "index.json").read_text())
    assert index["index_version"] == 2
    families = [entry["family"] for entry in index["results"]]
    name = fixture.default_name(corpus.PRESETS["small"], "small")
    plone = [entry for entry in index["results"] if entry["family"] == "plone"]
    assert [entry["fixture"] for entry in plone] == [name, name]
    assert set(families) == {"plone", "native", "client"}
    for family in ("native", "client"):
        pythons = sorted(
            entry["python"] for entry in index["results"] if entry["family"] == family
        )
        assert pythons == ["cp313", "cp314t"], (family, pythons)

    summaries = [json.loads((checkout / entry["path"]).read_text()) for entry in plone]
    groups = {tuple(one["settings"]["zope_cpus"]): one for one in summaries}
    assert set(groups) == set(STACKS)
    for cpus, summary in groups.items():
        check_summary(summary, name, STACKS[cpus])
    check_policy(groups[("1", "3")])


def check_summary(summary, name, names_of_stacks):
    """Check that a summary holds the set of `small` on its stacks."""
    assert summary["fixture"]["name"] == name
    assert summary["fixture"]["preset"] == "small"
    assert summary["settings"]["warmup_seconds"] == 0
    assert summary["settings"]["trim_seconds"] == 1
    assert summary["settings"]["keep_awake"] is True
    # A decision of the human: separate physical cores.
    assert summary["settings"]["server_cpus"] == "0"
    assert summary["settings"]["locust_cpus"] == "6"
    assert sorted(entry["name"] for entry in summary["stacks"]) == names_of_stacks

    assert {scenario["name"] for scenario in summary["scenarios"]} == set(SMALL)
    for scenario, users in SMALL.items():
        for name_of_stack in names_of_stacks:
            got = sorted(
                step["users"]
                for step in summary["steps"]
                if step["scenario"] == scenario and step["stack"] == name_of_stack
            )
            assert got == users, (scenario, name_of_stack, got)
    pairs = sorted((run["scenario"], run["stack"]) for run in summary["runs"])
    assert pairs == sorted((s, n) for s in SMALL for n in names_of_stacks)
    assert {run["verification"] for run in summary["runs"]} == {"pass"}


def check_policy(summary):
    """Check the merge policy of the stacks with a server: the import of
    the profile gives one to the stack with backends."""
    stacks = {entry["name"]: entry for entry in summary["stacks"]}
    assert stacks["zeo"]["merge_policy"] is None
    zoe = stacks["zoe-native-qi-kv-cat"]
    assert zoe["switches"]["backends"] == ["indexing", "locking", "catalog"]
    policy = zoe["merge_policy"]
    assert policy is not None, "the result records no policy of the ZOE stack"
    assert policy["split_merges"] == "on"
    assert policy["folder_orders"] == "on"
    for name_of_class in (*CONTAINERS, PROPERTIES):
        entry = policy["classes"].get(name_of_class)
        assert entry is not None, f"the policy has no entry for {name_of_class}"
        assert entry["tier2"] == "on", (name_of_class, entry)
    for name_of_class in CONTAINERS:
        fields = policy["classes"][name_of_class].get("fields", {})
        assert fields.get("modification_date") == "max", (name_of_class, fields)
    # The profile derives an entry for each other Dexterity type, in shadow
    # mode.
    shadow = [
        name_of_class
        for name_of_class, entry in policy["classes"].items()
        if entry.get("tier2") == "shadow"
    ]
    assert shadow, "the policy has no derived entry in shadow mode"
