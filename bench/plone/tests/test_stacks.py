"""The stacks with the storage in the process of Zope, and the stack on
RelStorage: their settings, their sections of zope.conf, what a run copies
from the fixture, and the numbers of a server with several processes.

The tests run no Zope. One test starts a PostgreSQL, and is skipped in a
shell without one."""

import dataclasses
import json
import os
import shutil
import subprocess
import sys
import time

import pytest
from manifests import write_like_the_build

from plonebench import corpus, fixture, report, runner, sampler, stack
from plonebench.stack import processes

IN_PROCESS = ("filestorage", "zoe", "zoe-qi-kv", "zoe-qi-kv-cat")
STORES = {
    "filestorage": {"filestorage", "blobstorage"},
    "zoe": {"zoe"},
    "zoe-qi-kv": {"zoe"},
    "zoe-qi-kv-cat": {"zoe"},
    "zeo": {"filestorage", "blobstorage"},
    "zoe-native": {"zoe"},
    "relstorage": {"postgresql"},
}


@pytest.fixture
def built(tmp_path):
    """The stores of a fixture, each with one file."""
    for part in ("filestorage", "blobstorage", "zoe", "postgresql"):
        (tmp_path / "fixture" / "store" / part).mkdir(parents=True)
        (tmp_path / "fixture" / "store" / part / "data").write_text(part)
    return tmp_path / "fixture"


def test_the_report_knows_the_place_of_each_stack():
    assert set(stack.STACKS) == set(report.STACK_ORDER)


@pytest.mark.parametrize("name", IN_PROCESS)
def test_a_storage_in_the_process_gets_the_threads_and_the_cpus_of_all(name):
    settings = stack.Settings()
    got = stack.stack_settings(stack.STACKS[name], settings)

    assert (got.instances, got.threads) == (1, settings.instances * settings.threads)
    assert stack.instance_cpus(got) == ("0,1,2",)
    changed = {"instances", "threads", "zope_cpus"}
    kept = dataclasses.asdict(settings).items() - dataclasses.asdict(got).items()
    assert {key for key, _ in kept} == changed


@pytest.mark.parametrize("name", sorted(set(stack.STACKS) - set(IN_PROCESS)))
def test_a_stack_with_a_server_keeps_the_settings(name):
    settings = stack.Settings()
    assert stack.stack_settings(stack.STACKS[name], settings) == settings


def test_the_sections_of_zope_conf(tmp_path):
    settings = stack.Settings(client_cache="1GB")
    home, store = tmp_path / "instance0", tmp_path / "store"

    def conf(name):
        config = stack.STACKS[name]
        return stack.zope_conf(config, settings, home, "instance0", store)

    filestorage, zoe, relstorage = map(conf, ("filestorage", "zoe", "relstorage"))
    assert not filestorage.startswith("%import")
    assert f"path {store}/filestorage/Data.fs" in filestorage
    assert f"blob-dir {store}/blobstorage" in filestorage
    assert zoe.startswith("%import zoe\n")
    assert f"path {store}/zoe\n" in zoe
    assert f"blob-dir {store}/zoe/blobs" in zoe
    assert relstorage.startswith("%import relstorage\n")
    assert f"port={settings.server_port} " in relstorage
    assert "cache-local-mb 1024\n" in relstorage
    assert f"blob-dir {home}/blobcache" in relstorage


@pytest.mark.parametrize(("name", "parts"), STORES.items())
def test_a_run_copies_the_store_of_its_stack(built, tmp_path, name, parts):
    store = fixture.restore(built, stack.STACKS[name], tmp_path / "run")
    assert {path.name for path in store.iterdir()} == parts


@pytest.mark.parametrize("name", IN_PROCESS)
def test_a_stack_without_a_server_starts_none(tmp_path, name):
    settings = stack.Settings(server_port=1, admin_port=2, base_port=3)
    st = stack.Stack(stack.STACKS[name], settings, tmp_path, tmp_path / "store")
    sample = sampler.Sampler(tmp_path / "samples.jsonl", None)

    st.start_server()
    runner._watch_server(sample, st)

    assert st.processes == {}
    assert sample.pids == {}
    assert set(runner._counters(st.config, settings)) == {"t"}


def test_the_instances_of_one_repetition_share_their_hash_seed(tmp_path, monkeypatch):
    seeds = []

    class Started:
        def __init__(self, command, env, **options):
            seeds.append(env.get("PYTHONHASHSEED"))

    monkeypatch.setattr(processes.subprocess, "Popen", Started)
    monkeypatch.setattr(processes, "wait_for", lambda *args: None)
    monkeypatch.setattr(processes, "zope_serve_script", lambda: tmp_path / "serve")
    for repetition in (0, 1):
        for name in ("zeo", "zoe-native"):
            options = runner.RunOptions(
                name, "edit", "small", [], repetition=repetition
            )
            home = tmp_path / f"{name}{repetition}"
            st = runner.stack_of(options, home, home / "store")
            st.start_instances()
            for log in st.logs:
                log.close()
    assert seeds == ["1"] * 4 + ["2"] * 4


@pytest.mark.parametrize("name", ["filestorage", "zeo", "zoe-native"])
@pytest.mark.parametrize(("preset", "depth"), [("xlarge-mini", 1), ("small", None)])
def test_only_a_site_of_units_gets_a_flat_navigation(
    built, tmp_path, monkeypatch, name, preset, depth
):
    write_like_the_build(corpus.plan_site(corpus.PRESETS[preset]), built)
    (built / "equivalence.json").write_text(json.dumps({"equivalent": True}))
    events = []

    def start_server(self, timeout=120.0):
        self.processes["server"] = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"]
        )

    def run_script(self, script, *args, name="script", timeout=None):
        events.append((script, *args))
        return f"a line of Zope\n{args[0]}\n"

    def start_instances(self, timeout=300.0):
        events.append("instances")
        raise RuntimeError("no instances in this test")

    monkeypatch.setattr(fixture, "fixture_dir", lambda name: built)
    monkeypatch.setattr(stack, "missing_prerequisites", lambda config: [])
    monkeypatch.setattr(stack.Stack, "start_server", start_server)
    monkeypatch.setattr(stack.Stack, "run_script", run_script)
    monkeypatch.setattr(stack.Stack, "start_instances", start_instances)
    run = tmp_path / "run"
    with pytest.raises(RuntimeError, match="no instances"):
        runner.run(runner.RunOptions(name, "edit", "test", [(1, 1.0)], out=run))
    scripts = [("navigation.py", "1")] if depth else []
    assert events == [*scripts, "instances"]
    result = json.loads((run / "result.json").read_text())
    assert result.get("navigation_depth") == depth


def test_a_step_without_a_server_has_no_cpu_of_a_server():
    step = {
        "all": {"outcomes": {"ok": 4}},
        "resources": {"processes": {"instance0": {"cpu_seconds": 2.0}}},
    }
    assert report.cpu_per_op(step, ["instance0"]) == 0.5
    assert report.cpu_per_op(step, ["server"]) is None


def test_the_missing_postgresql_names_the_profile_of_the_shell(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: None)
    missing = stack.missing_prerequisites(stack.STACKS["relstorage"])
    assert [line for line in missing if "devenv --profile postgresql shell" in line]
    missing = stack.missing_prerequisites(stack.STACKS["zeo"])
    assert not [line for line in missing if "postgresql" in line]


CHILD = "import time; sum(range(3_000_000)); time.sleep(0.3)"
PARENT = f"""
import subprocess, sys, time
subprocess.run([sys.executable, "-c", {CHILD!r}])
print("ended", flush=True)
time.sleep(30)
"""


@pytest.mark.skipif(sys.platform == "darwin", reason="macOS has no /proc")
def test_the_numbers_of_a_tree_hold_the_children_that_ended():
    with subprocess.Popen(
        [sys.executable, "-c", PARENT], stdout=subprocess.PIPE, text=True
    ) as parent:
        try:
            tree = sampler.Tree(parent.pid)
            alone = threads = 0
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline and not sampler.descendants(parent.pid):
                time.sleep(0.01)
            while sampler.descendants(parent.pid):
                numbers = tree.read()
                threads = max(threads, numbers["threads"])
                time.sleep(0.01)
            assert parent.stdout.readline() == "ended\n"
            alone = sampler.read_process(parent.pid)
            numbers = tree.read()
        finally:
            parent.kill()
    assert threads == 2
    assert numbers["threads"] == 1
    assert numbers["rss"] == alone["rss"]
    # The counters of the child stay.
    assert len(tree.seen) == 2
    assert numbers["cpu"] > alone["cpu"]


@pytest.mark.skipif(shutil.which("initdb") is None, reason="no PostgreSQL on PATH")
def test_a_server_starts_on_a_copy_of_a_cluster_and_stops(tmp_path):
    offset = int(os.environ.get("ZOE_BENCH_B5_PORT_OFFSET", "500")) + 50
    defaults = stack.Settings()
    settings = dataclasses.replace(
        defaults,
        base_port=defaults.base_port + offset,
        server_port=defaults.server_port + offset,
        admin_port=defaults.admin_port + offset,
        server_cpus=str(min(os.sched_getaffinity(0))),
    )
    stack.postgresql.create(tmp_path / "fixture" / "store" / "postgresql")
    config = stack.STACKS["relstorage"]
    store = fixture.restore(tmp_path / "fixture", config, tmp_path / "run")
    st = stack.Stack(config, settings, tmp_path / "run", store)

    st.start_server()
    try:
        stack.postgresql.create_database(settings)
        assert len(sampler.descendants(st.processes["server"].pid)) > 1
    finally:
        codes = st.stop()

    assert codes == {"server": 0}
    assert not stack.postgresql.ready(settings)
