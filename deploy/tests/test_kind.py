"""Checks of the parts of `just deploy kind` that need no cluster (N9; ADR
0075).

`deploy/kind/run.py` runs a pair of `zoe serve` on a cluster in Docker. The
checks here read what a server says, look for a lost commit and for two
leaders, and run the scenarios on a model of a pair. Then they give the run
fake commands in the place of `docker`, `kind`, `kubectl` and `helm`: whatever
fails, the run removes what it made, and nothing else.

Run it with `just deploy check`.
"""

import ast
import importlib.util
import itertools
import json
import os
import re
import signal
import subprocess
import sys
import tarfile
import threading
import time
import types
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import yaml

DEPLOY = Path(__file__).resolve().parents[1]
KIND = DEPLOY / "kind"
RUN = KIND / "run.py"
CI = DEPLOY.parent / "ci" / "src" / "ci" / "main.py"

spec = importlib.util.spec_from_file_location("kind_run", RUN)
run = importlib.util.module_from_spec(spec)
spec.loader.exec_module(run)

NOTHING = run.Look()
LEADS = run.Look(ready=True, leads=True, in_sync=True, term=2)
ALONE = LEADS._replace(in_sync=False)
STANDBY = run.Look(ready=True, term=2)


def metrics(look):
    """What the admin port says about replication."""
    lines = [f'zoe_replication_role{{storage="1"}} {int(look.leads)}']
    if look.leads:
        lines.append(f'zoe_replication_in_sync{{storage="1"}} {int(look.in_sync)}')
    lines.append(f'zoe_replication_term{{storage="1"}} {look.term}')
    return "# TYPE zoe_replication_role gauge\n" + "\n".join(lines) + "\n"


# The image.


def test_the_image_has_the_settings_of_the_image_of_a_release():
    tree = ast.parse(CI.read_text())
    names = {
        target.id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
        for target in node.targets
    }
    (function,) = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "server_image"
    ]

    def value(node):
        return names[node.id] if isinstance(node, ast.Name) else ast.literal_eval(node)

    settings = {
        "with_env_variable": lambda name, value: f"ENV {name}={value}",
        "with_user": lambda user: f"USER {user}",
        "with_entrypoint": lambda words: f"ENTRYPOINT {json.dumps(words)}",
        "with_default_args": lambda words: f"CMD {json.dumps(words)}",
    }
    release = [
        settings[node.func.attr](*map(value, node.args))
        for node in ast.walk(function)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in settings
    ]
    assert sorted(run.SETTINGS) == sorted(release)
    assert names["IMAGE_USER"] == f"{run.USER}:{run.USER}"


def test_the_image_holds_the_binary_and_a_directory_that_its_user_owns(tmp_path):
    binary = tmp_path / "zoe"
    binary.write_bytes(b"\x7fELF")
    run.archive(binary, tmp_path / "image.tar")
    with tarfile.open(tmp_path / "image.tar") as tar:
        program, store = tar.getmembers()
        assert tar.extractfile(program).read() == b"\x7fELF"
    assert (program.name, program.mode, program.uid) == ("usr/local/bin/zoe", 0o755, 0)
    assert store.isdir()
    assert (store.name, store.uid, store.gid) == ("var/lib/zoe", 65532, 65532)


# The objects.


def test_the_chart_gives_a_pair_that_a_kind_cluster_takes():
    chart = ["helm", "template", "zoe", str(DEPLOY / "helm")]
    values = ["--values", str(KIND / "values.yaml"), "--set", "image=zoe-kind-1:run"]
    done = subprocess.run([*chart, *values], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    objects = {doc["kind"]: doc for doc in yaml.safe_load_all(done.stdout) if doc}
    assert "ServiceMonitor" not in objects
    statefulset = objects["StatefulSet"]["spec"]
    assert statefulset["replicas"] == len(run.PORTS)
    (container,) = statefulset["template"]["spec"]["containers"]
    assert container["image"] == "zoe-kind-1:run"
    (claim,) = statefulset["volumeClaimTemplates"]
    assert claim["spec"]["storageClassName"] == "standard"

    # Each server has a node of its own beside the control plane.
    cluster = yaml.safe_load((KIND / "cluster.yaml").read_text())
    roles = [node["role"] for node in cluster["nodes"]]
    assert roles == ["control-plane"] + ["worker"] * len(run.PORTS)


def test_the_run_knows_the_ports_that_it_opens():
    opened = {}
    for obj in yaml.safe_load_all((KIND / "access.yaml").read_text()):
        if obj["kind"] == "Service":
            pod = obj["spec"]["selector"]["statefulset.kubernetes.io/pod-name"]
            ports = {port["name"]: port["nodePort"] for port in obj["spec"]["ports"]}
            opened[pod] = ports["zeo"], ports["admin"]
    assert opened == run.PORTS


# What the servers say.


@pytest.mark.parametrize("look", [LEADS, ALONE, STANDBY])
def test_the_run_reads_the_role_the_term_and_the_standby(look):
    assert run.parsed(200, metrics(look)) == look
    assert run.parsed(503, metrics(look)) == look._replace(ready=False)


def test_a_server_that_does_not_answer_leads_nothing():
    assert run.parsed(0, "") == NOTHING
    assert run.parsed(503, "starting\n") == NOTHING
    other = 'zoe_replication_role{storage="2"} 1\n'
    assert run.parsed(200, other) == NOTHING._replace(ready=True)


def watching(first, second):
    """A watch that saw these looks, and looks no more."""
    watch = run.Watch({})
    watch.looks = {"zoe-0": first, "zoe-1": second}
    return watch


def test_the_pair_is_in_sync_when_one_leads_and_the_other_can_take_its_place():
    assert watching(LEADS, STANDBY).in_sync()
    assert not watching(ALONE, STANDBY).in_sync()
    assert not watching(LEADS, STANDBY._replace(ready=False)).in_sync()
    assert not watching(LEADS, NOTHING).in_sync()
    assert not watching(LEADS, LEADS).in_sync()
    assert not watching(STANDBY, STANDBY).in_sync()


def test_the_leader_is_the_one_with_the_last_term():
    assert watching(STANDBY, LEADS).leader() == ("zoe-1", 2)
    assert watching(LEADS._replace(term=3), LEADS).leader() == ("zoe-0", 3)
    # A leader that closed its clients is not ready.
    assert watching(LEADS._replace(ready=False), STANDBY).leader() is None


class Admin(BaseHTTPRequestHandler):
    """The admin port of a server that says `self.server.look`."""

    def do_GET(self):
        look = self.server.look
        ready = self.path == "/readyz?standby=ok"
        self.send_response(200 if look.ready or not ready else 503)
        self.end_headers()
        self.wfile.write(b"" if ready else metrics(look).encode())

    def log_message(self, *_):
        pass


def test_the_watch_finds_two_leaders_of_one_term():
    servers = {pod: HTTPServer(("127.0.0.1", 0), Admin) for pod in run.PORTS}
    first, second = servers.values()
    first.look, second.look = LEADS, STANDBY
    for server in servers.values():
        threading.Thread(target=server.serve_forever, daemon=True).start()
    watch = run.Watch({pod: s.server_address for pod, s in servers.items()})
    try:
        run.wait(watch.in_sync, "the pair is in sync", 10)
        first.look = NOTHING
        second.look = ALONE._replace(term=3)
        run.wait(lambda: watch.leader() == ("zoe-1", 3), "the other one leads", 10)
        assert watch.leaders == {2: {"zoe-0"}, 3: {"zoe-1"}}
        assert run.split_terms(watch.leaders) == {}

        first.look = second.look
        run.wait(lambda: len(watch.leaders[3]) == 2, "both lead", 10)
        assert run.split_terms(watch.leaders) == {3: ["zoe-0", "zoe-1"]}
        assert any(
            "zoe-1 Look(ready=True, leads=True" in line for line in watch.history
        )
    finally:
        watch.stop()
        for server in servers.values():
            server.shutdown()
            server.server_close()


# The commits.


def test_a_commit_that_the_leader_does_not_hold_is_lost():
    commits = [run.Commit(0.0, b"o%d" % i, b"t%d" % i, b"%d" % i) for i in range(4)]
    store = {(commit.oid, commit.tid): commit.data for commit in commits}

    def load(oid, tid):
        return store[oid, tid]

    assert run.lost(commits, load) == []
    # A record that is not there, one with another tid, and other data.
    del store[b"o0", b"t0"]
    store[b"o1", b"t9"] = store.pop((b"o1", b"t1"))
    store[b"o2", b"t2"] = b"other"
    assert run.lost(commits, load) == commits[:3]


def test_the_time_without_a_leader_is_the_longest_time_without_a_reply():
    assert run.longest_wait([]) == run.longest_wait([5.0]) == 0
    # The replies of two clients come in any order.
    assert run.longest_wait([1.0, 9.0, 9.5, 2.0]) == 7


# The scenarios, on a model of a pair.


class Disconnected(Exception):
    """The error of a client without a server."""


class Model:
    """A pair in this process, in the place of the cluster and of the
    storage of a client. A fault stops the leader. The other server leads
    after `failover` seconds, and the first one comes back later.

    With `loses`, the new leader misses the last commit. With `splits`, it
    leads in the term of the old one.
    """

    control_plane = "control"

    def __init__(self, failover=0.5, loses=False, splits=False):
        self.failover, self.loses, self.splits = failover, loses, splits
        self.store, self.tids = {}, itertools.count(1)
        self.servers = {pod: HTTPServer(("127.0.0.1", 0), Admin) for pod in run.PORTS}
        self.leader, self.standby = self.servers.values()
        self.leader.look, self.standby.look = LEADS, STANDBY
        self.serves = True
        for server in self.servers.values():
            threading.Thread(target=server.serve_forever, daemon=True).start()

    def close(self):
        for server in self.servers.values():
            server.shutdown()
            server.server_close()

    # The faults.

    def fails(self):
        self.serves = False
        self.leader.look = NOTHING
        threading.Timer(self.failover, self.leads).start()

    def leads(self):
        self.leader, self.standby = self.standby, self.leader
        term = self.leader.look.term + (not self.splits)
        self.leader.look = ALONE._replace(term=term)
        if self.loses:
            self.store.popitem()
        self.serves = True

    def returns(self):
        term = self.leader.look.term
        self.standby.look = STANDBY._replace(term=term)
        self.leader.look = LEADS._replace(term=term)

    # The cluster.

    def address(self):
        return "127.0.0.1"

    def node_of(self, pod):
        return f"node of {pod}"

    def call(self, _, command, node):
        {"kill": self.fails, "start": self.returns}[command]()

    def on_node(self, node, *command):
        if command[0] == "pkill":
            assert node == f"node of {self.name_of_the_leader()}"
            self.fails()
            threading.Timer(self.failover * 2, self.returns).start()
        elif command[0] == "mv":
            assert node == self.control_plane
            back = "/manifests/" in command[2]
            self.standby.look = self.standby.look._replace(ready=back)
        else:
            {run.CUT: self.fails, run.HEAL: self.returns}[command[-1]]()

    def name_of_the_leader(self):
        (pod,) = [pod for pod, s in self.servers.items() if s is self.leader]
        return pod

    def kubectl(self, *_):
        self.fails()

    def rolled_out(self):
        time.sleep(self.failover * 2)
        self.returns()

    # The storage of a client.

    def tpc_begin(self, _):
        pass

    def store_(self, oid, serial, data, version, transaction):
        transaction.record = oid, data

    def tpc_vote(self, _):
        if not self.serves:
            raise Disconnected

    def tpc_finish(self, transaction):
        oid, data = transaction.record
        tid = next(self.tids).to_bytes(8, "big")
        self.store[oid, tid] = data
        return tid

    def tpc_abort(self, _):
        pass

    def loadSerial(self, oid, tid):
        return self.store[oid, tid]


@pytest.fixture
def pair(monkeypatch):
    """A function that gives the pair of a model."""
    # The environment of this test has no ZODB.
    modules = {
        "ZODB": {},
        "ZODB.Connection": {"TransactionMetaData": types.SimpleNamespace},
        "ZODB.POSException": {"POSError": Disconnected},
        "ZODB.utils": {"z64": bytes(8)},
    }
    for name, values in modules.items():
        module = types.ModuleType(name)
        vars(module).update(values)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(run, "OUTAGE", 0.5)
    made = []

    def make(**options):
        model = Model(**options)
        ports = {pod: (0, s.server_port) for pod, s in model.servers.items()}
        monkeypatch.setattr(run, "PORTS", ports)
        storage = types.SimpleNamespace(
            store=model.store_,
            close=lambda: None,
            **{name: getattr(model, name) for name in STORAGE},
        )
        monkeypatch.setattr(run, "open_client", lambda addresses: storage)
        made.append((model, run.Pair(model)))
        return made[-1]

    yield make
    for model, pair in made:
        pair.watch.stop()
        model.close()


STORAGE = ("tpc_begin", "tpc_vote", "tpc_finish", "tpc_abort", "loadSerial")


@pytest.mark.parametrize("name", run.SCENARIOS)
def test_a_scenario_passes_when_the_pair_goes_on(pair, capsys, name):
    model, scenes = pair()
    waited = scenes.run(run.SCENARIOS[name])
    led = capsys.readouterr().out
    assert f"all {len(model.store)} commits are there" in led
    if name == "api":
        assert waited < 0.5
        assert scenes.watch.leaders == {2: {"zoe-0"}}
    else:
        assert 0.5 <= waited < run.BOUND
        assert "zoe-0 in term 2, zoe-1 in term 3" in led


def test_a_scenario_fails_when_the_new_leader_misses_a_commit(pair):
    _, scenes = pair(loses=True)
    with pytest.raises(run.Failed, match="the leader misses 1 commits"):
        scenes.run(run.node)


def test_a_scenario_fails_when_two_servers_lead_in_one_term(pair):
    _, scenes = pair(splits=True)
    with pytest.raises(run.Failed, match="two servers led in one term: {2: "):
        scenes.run(run.node)


# The end of the run.

# A command that writes its call to a file. It fails on the call `FAILS`,
# hangs on the call `HANGS`, and `docker ps` gives `LEFT`.
FAKE = """#!/bin/sh
call="${0##*/} $*"
echo "$call" >> "$CALLS"
echo "$KUBECONFIG" >> "$CALLS.kubeconfig"
case "$call" in
    "$FAILS"*) echo "it fails" >&2; exit 1 ;;
    "$HANGS"*) sleep 60 ;;
    "docker ps "*) echo "$LEFT" ;;
esac
"""


class Fakes:
    """The run in a process of its own, with the fake commands."""

    def __init__(self, directory):
        self.calls = directory / "calls"
        self.work = directory / "work"
        self.binary = directory / "zoe"
        self.binary.write_bytes(b"\x7fELF")
        self.bin = directory / "bin"
        self.bin.mkdir()
        for name in ("docker", "kind", "kubectl", "helm"):
            (self.bin / name).write_text(FAKE)
            (self.bin / name).chmod(0o755)

    def start(self, fails="none", hangs="none", left=""):
        command = [sys.executable, str(RUN), "--binary", str(self.binary)]
        return subprocess.Popen(
            [*command, "--directory", str(self.work)],
            env=os.environ
            | {
                "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
                "CALLS": str(self.calls),
                "FAILS": fails,
                "HANGS": hangs,
                "LEFT": left,
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def called(self):
        return self.calls.read_text().splitlines() if self.calls.exists() else []

    def removals(self):
        """The calls that remove something, each one once, with NAME for the
        name of the run."""
        names = set(re.findall(r"zoe-kind-[0-9a-f]{8}", self.calls.read_text()))
        (name,) = names
        removing = re.compile(r" (rm|rmi|prune|delete|kill|stop|down)\b")
        calls = [call for call in self.called() if removing.search(call)]
        return list(dict.fromkeys(call.replace(name, "NAME") for call in calls))


# What removes the cluster, its network and its image, and nothing else.
REMOVALS = [
    "kind delete cluster --name NAME",
    "docker network rm NAME",
    "docker image rm NAME:run",
]


@pytest.mark.parametrize(
    "step",
    [
        "docker import",
        "docker run --rm",
        "kind create cluster",
        "kind load docker-image",
        "helm template",
        "kubectl",
    ],
)
def test_a_step_that_fails_leaves_nothing(tmp_path, step):
    fakes = Fakes(tmp_path)
    process = fakes.start(fails=step)
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 1, output
    assert "it fails" in output
    assert any(call.startswith(step) for call in fakes.called())
    # `docker run --rm` removes its container itself.
    removals = [call for call in fakes.removals() if not call.startswith("docker run")]
    assert removals == REMOVALS
    assert list(fakes.work.iterdir()) == []
    # No command got the kubeconfig of the user.
    configs = Path(f"{fakes.calls}.kubeconfig").read_text().split()
    assert all(Path(config).is_relative_to(fakes.work) for config in configs)


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_an_interrupt_leaves_nothing(tmp_path, number):
    fakes = Fakes(tmp_path)
    process = fakes.start(hangs="kind create cluster")
    try:
        started = time.monotonic()
        while not any(call.startswith("kind create") for call in fakes.called()):
            assert time.monotonic() - started < 30
            time.sleep(0.05)
        process.send_signal(number)
        output, _ = process.communicate(timeout=30)
    finally:
        process.kill()
    assert process.returncode == 130, output
    removals = [call for call in fakes.removals() if not call.startswith("docker run")]
    assert removals == REMOVALS
    assert list(fakes.work.iterdir()) == []


def test_the_run_says_what_it_could_not_remove(tmp_path):
    fakes = Fakes(tmp_path)
    process = fakes.start(fails="kind create cluster", left="0123456789ab")
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 1, output
    assert "still holds parts of zoe-kind-" in output
    assert "0123456789ab" in output
    # It tried more than once.
    deletes = [call for call in fakes.called() if call.startswith("kind delete")]
    assert len(deletes) == 5
