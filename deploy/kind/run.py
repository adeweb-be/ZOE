"""Scenarios of a pair of `zoe serve` on a Kubernetes cluster (ADR 0075).

`just deploy kind` runs this file. It starts a cluster of `kind` in Docker,
with the Helm chart of a pair, and runs the scenarios on it. Each scenario
stops a part of the cluster while clients commit. After each one:

- the server that leads holds each commit that a client got a reply for;
- one server led in each term;
- the pair is in sync again;
- no client waited longer than `BOUND` for the reply to a commit.

The run removes the cluster, its network and its image at the end, also after
a failure or Ctrl-C. The name of the run is on each of them. The kubeconfig
and the other files go into the directory of the run. After a failure, the
logs of the cluster stay beside it.
"""

import argparse
import contextlib
import http.client
import io
import itertools
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tarfile
import threading
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]

# The settings of the server image. The Dagger function `server_image` gives
# the same ones to the image of a release.
USER = 65532
STORE = "/var/lib/zoe"
BINARY = "/usr/local/bin/zoe"
SETTINGS = (
    f"ENV ZOE_PATH={STORE}",
    "ENV ZOE_LISTEN=0.0.0.0:8100",
    f"USER {USER}:{USER}",
    f'ENTRYPOINT ["{BINARY}"]',
    'CMD ["serve"]',
)

# The ZEO port and the admin port of each pod, as `access.yaml` opens them
# on each node.
PORTS = {"zoe-0": (30100, 30101), "zoe-1": (30110, 30111)}

# The longest time that a client can wait for the reply to a commit, in
# seconds: the gate of a failover.
BOUND = 10

# The clients that commit at the same time, and the pause of each one after a
# commit, in seconds.
CLIENTS = 4
PAUSE = 0.02

# The time of the stop of the API server, in seconds. It is some times longer
# than a Lease holds.
OUTAGE = 20


class Failed(Exception):
    """A step or a check of the run failed."""


def say(text):
    print(f"just deploy kind: {text}", flush=True)


def wait(condition, what, seconds):
    """Wait until `condition` gives a true value, and return it."""
    limit = time.monotonic() + seconds
    while not (value := condition()):
        if time.monotonic() > limit:
            raise Failed(f"after {seconds} seconds, still not: {what}")
        time.sleep(0.1)
    return value


def call(*command, env=None, data=None, seconds=300, check=True):
    """Run a command and return its output. It has a session of its own, so
    Ctrl-C reaches this process only, which then ends the command."""
    process = subprocess.Popen(
        command,
        env=env,
        stdin=subprocess.DEVNULL if data is None else subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        output, errors = process.communicate(data, timeout=seconds)
    except subprocess.TimeoutExpired:
        end(process)
        raise Failed(f"no end after {seconds} seconds: {' '.join(command)}") from None
    except BaseException:
        end(process)
        raise
    if check and process.returncode:
        raise Failed(f"exit {process.returncode}: {' '.join(command)}\n{errors}")
    return output


def end(process):
    """End a command, and the commands that it started."""
    for number in (signal.SIGTERM, signal.SIGKILL):
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, number)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.communicate(timeout=10)
            return


# The cluster.


def archive(binary, path):
    """Write the files of the server image into the tar file `path`: the
    binary, and the directory of the store, which the user of the image
    owns."""
    with tarfile.open(path, "w") as tar:
        program = tar.gettarinfo(binary, BINARY.lstrip("/"))
        program.mode, program.uid, program.gid = 0o755, 0, 0
        program.uname = program.gname = ""
        with open(binary, "rb") as file:
            tar.addfile(program, file)
        store = tarfile.TarInfo(STORE.lstrip("/"))
        store.type, store.mode = tarfile.DIRTYPE, 0o755
        store.uid = store.gid = USER
        tar.addfile(store, io.BytesIO())


class Cluster:
    """The cluster of one run, with its network and its image. They have the
    name of the run, which no other cluster has."""

    def __init__(self, directory):
        self.name = f"zoe-kind-{secrets.token_hex(4)}"
        self.image = f"{self.name}:run"
        self.logs = directory / f"{self.name}-logs"
        self.directory = directory / self.name
        self.directory.mkdir(parents=True)
        self.env = os.environ | {
            "KUBECONFIG": str(self.directory / "kubeconfig"),
            "KIND_EXPERIMENTAL_PROVIDER": "docker",
            # The default network of kind stays after its clusters, and
            # other clusters use it.
            "KIND_EXPERIMENTAL_DOCKER_NETWORK": self.name,
            "HELM_CACHE_HOME": str(self.directory / "helm"),
            "HELM_CONFIG_HOME": str(self.directory / "helm"),
            "HELM_DATA_HOME": str(self.directory / "helm"),
            # kind writes the image there, on its way to the nodes.
            "TMPDIR": str(self.directory),
        }

    def call(self, *command, **options):
        return call(*command, env=self.env, **options)

    def kubectl(self, *arguments, **options):
        cache = f"--cache-dir={self.directory / 'cache'}"
        return self.call("kubectl", cache, *arguments, **options)

    def on_node(self, node, *command):
        """Run a command on a node, which is a container."""
        return self.call("docker", "exec", node, *command)

    @property
    def control_plane(self):
        return f"{self.name}-control-plane"

    def make_image(self, binary, image):
        """Make the image of the run from a static binary, or from an image
        that Docker holds. Then start it once: a binary that needs a library
        fails here."""
        if binary:
            files = self.directory / "image.tar"
            archive(binary, files)
            changes = [f"--change={setting}" for setting in SETTINGS]
            self.call("docker", "import", *changes, str(files), self.image)
        else:
            self.call("docker", "tag", image, self.image)
        name = f"--name={self.name}-version"
        version = self.call("docker", "run", "--rm", name, self.image, "--version")
        say(f"the image has {version.strip()}")

    def start(self):
        """Start the cluster and the pair, and wait until both servers are
        ready."""
        config = str(HERE / "cluster.yaml")
        create = ("kind", "create", "cluster", "--name", self.name)
        # The first run on a machine fetches the image of the nodes.
        self.call(*create, "--config", config, "--wait", "5m", seconds=1800)
        self.call("kind", "load", "docker-image", self.image, "--name", self.name)
        chart = ("helm", "template", "zoe", str(ROOT / "deploy" / "helm"))
        values = ("--values", str(HERE / "values.yaml"), "--set", f"image={self.image}")
        objects = self.call(*chart, *values)
        self.kubectl("apply", "--filename", "-", data=objects)
        self.kubectl("apply", "--filename", str(HERE / "access.yaml"))
        self.rolled_out()

    def rolled_out(self):
        rollout = ("rollout", "status", "statefulset/zoe", "--timeout=10m")
        self.kubectl(*rollout, seconds=660)

    def node_of(self, pod):
        """The node of a pod. Its volume is there, so the pod stays there."""
        path = "jsonpath={.spec.nodeName}"
        return self.kubectl("get", "pod", pod, "--output", path)

    def address(self):
        """The address of the control plane on the network of the run."""
        path = "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}"
        return self.call(
            "docker", "inspect", f"--format={path}", self.control_plane
        ).strip()

    def keep_logs(self, name):
        """Copy the logs of the nodes and of the servers out of the cluster,
        into the directory `name` of the logs of the run."""
        logs = self.logs / name
        self.call("kind", "export", "logs", str(logs), "--name", self.name, check=False)
        if logs.is_dir():
            say(f"the logs of the cluster are in {logs}")

    def remove(self):
        """Remove what the run made. A command that Ctrl-C ended can still
        have made a container, so look again after each pass."""
        for _ in range(5):
            delete = ("kind", "delete", "cluster", "--name", self.name)
            self.call(*delete, check=False)
            self.call("docker", "network", "rm", self.name, check=False)
            self.call("docker", "image", "rm", self.image, check=False)
            left = self.left()
            if not left:
                break
            time.sleep(1)
        shutil.rmtree(self.directory, ignore_errors=True)
        if left:
            raise Failed(f"Docker still holds parts of {self.name}: {left}")
        say(f"removed {self.name}")

    def left(self):
        """The parts of the run that Docker still holds."""
        named = f"--filter=name={self.name}"
        containers = self.call("docker", "ps", "--all", "--quiet", named)
        networks = self.call("docker", "network", "ls", "--quiet", named)
        images = self.call("docker", "image", "ls", "--quiet", self.name)
        return " ".join((containers + networks + images).split())


# The servers.


class Look(NamedTuple):
    """What the admin port of a server says at one moment. A server that is
    ready takes clients, or can take the place of the leader."""

    ready: bool = False
    leads: bool = False
    in_sync: bool = False
    term: int = 0


GAUGE = re.compile(r'^zoe_replication_(role|in_sync|term)\{storage="1"\} (\d+)$', re.M)


def parsed(ready, metrics):
    """Read the status of `/readyz?standby=ok` and the text of `/metrics`."""
    gauges = {name: int(value) for name, value in GAUGE.findall(metrics)}
    return Look(
        ready=ready == 200,
        leads=gauges.get("role") == 1,
        in_sync=gauges.get("in_sync") == 1,
        term=gauges.get("term", 0),
    )


def get(address, path):
    """The status and the body of a page of the admin port, or 0 and an
    empty body when the server does not answer."""
    connection = http.client.HTTPConnection(*address, timeout=1)
    try:
        connection.request("GET", path)
        reply = connection.getresponse()
        return reply.status, reply.read().decode()
    except (OSError, http.client.HTTPException):
        return 0, ""
    finally:
        connection.close()


class Watch:
    """Looks at the admin port of each server, again and again.

    `leaders` holds the pods that led in each term. `history` holds a line
    for each change of what a server says, with its time.
    """

    def __init__(self, addresses):
        self.looks = dict.fromkeys(addresses, Look())
        self.leaders = {}
        self.history = []
        self._stopping = threading.Event()
        for server in addresses.items():
            threading.Thread(target=self._follow, args=server, daemon=True).start()

    def _follow(self, pod, address):
        while not self._stopping.wait(0.2):
            ready, _ = get(address, "/readyz?standby=ok")
            _, metrics = get(address, "/metrics")
            look = parsed(ready, metrics)
            if look != self.looks[pod]:
                now = datetime.now(UTC).isoformat(timespec="milliseconds")
                self.history.append(f"{now} {pod} {look}\n")
            self.looks[pod] = look
            if look.ready and look.leads and look.term:
                self.leaders.setdefault(look.term, set()).add(pod)

    def leader(self):
        """The pod that leads and its term, or `None`. An old leader that a
        partition cuts off can say for some seconds that it leads. The one
        with the last term counts."""
        leaders = [
            (look.term, pod)
            for pod, look in self.looks.items()
            if look.ready and look.leads
        ]
        if not leaders:
            return None
        term, pod = max(leaders)
        return pod, term

    def in_sync(self):
        """Tell if one server leads, and the other one can take its place."""
        looks = self.looks.values()
        leaders = [look for look in looks if look.leads]
        return (
            all(look.ready for look in looks)
            and len(leaders) == 1
            and leaders[0].in_sync
        )

    def stop(self):
        self._stopping.set()


# The clients.


class Commit(NamedTuple):
    """A commit that a client got a reply for, with the time of the reply."""

    time: float
    oid: bytes
    tid: bytes
    data: bytes


def open_client(addresses):
    """Open the native client on the two servers of the pair."""
    from zoe.zeo import ClientStorage

    return ClientStorage(addresses, native=True, wait_timeout=30)


class Client(threading.Thread):
    """An application that commits one new object after the other.

    `acknowledged` holds the commits that got a reply. After an error, the
    client goes on with another object: nobody knows if that commit is in
    the store.
    """

    numbers = itertools.count(1)

    def __init__(self, addresses):
        super().__init__(daemon=True)
        self.storage = open_client(addresses)
        self.acknowledged = []
        self.stopping = threading.Event()

    def run(self):
        from ZODB.POSException import POSError

        while not self.stopping.wait(PAUSE):
            number = next(self.numbers)
            oid, data = number.to_bytes(8, "big"), b"%d" % number
            try:
                tid = self._commit(oid, data)
            except POSError:
                continue
            self.acknowledged.append(Commit(time.monotonic(), oid, tid, data))

    def _commit(self, oid, data):
        from ZODB.Connection import TransactionMetaData
        from ZODB.utils import z64

        transaction = TransactionMetaData()
        self.storage.tpc_begin(transaction)
        try:
            self.storage.store(oid, z64, data, "", transaction)
            self.storage.tpc_vote(transaction)
            return self.storage.tpc_finish(transaction)
        except BaseException:
            self.storage.tpc_abort(transaction)
            raise

    def close(self):
        self.join(60)
        if self.is_alive():
            raise Failed("a client hangs")
        self.storage.close()


# The checks.


def longest_wait(times):
    """The longest time between two moments of `times`."""
    times = sorted(times)
    return max((b - a for a, b in itertools.pairwise(times)), default=0.0)


def lost(commits, load):
    """The commits that `load(oid, tid)` does not give as the client sent
    them. It raises `KeyError` for a record that the store does not hold."""

    def held(commit):
        try:
            return load(commit.oid, commit.tid) == commit.data
        except KeyError:
            return False

    return [commit for commit in commits if not held(commit)]


def split_terms(leaders):
    """The terms in which more than one server led, with these servers."""
    return {term: sorted(pods) for term, pods in leaders.items() if len(pods) > 1}


# The scenarios.


class Pair:
    """The pair on the cluster, with the clients of a scenario."""

    def __init__(self, cluster):
        host = cluster.address()
        self.cluster = cluster
        self.zeo = [(host, zeo) for zeo, _ in PORTS.values()]
        self.nodes = {pod: cluster.node_of(pod) for pod in PORTS}
        self.watch = Watch({pod: (host, admin) for pod, (_, admin) in PORTS.items()})
        self.clients = []
        self.commits = []

    def leader(self):
        """The pod that leads, and its term."""
        return wait(self.watch.leader, "a server leads", 60)

    def falls_out(self):
        """Wait until the fault shows. The pair is in sync before it."""
        wait(lambda: not self.watch.in_sync(), "the pair is out of sync", 120)

    def other_one_leads(self, pod):
        def leads():
            leader = self.watch.leader()
            return leader is not None and leader[0] != pod

        wait(leads, f"the other server leads in the place of {pod}", 120)

    def recovers(self):
        wait(self.watch.in_sync, "the pair is in sync", 600)

    def goes_on(self):
        """Wait until each client got a reply for more commits."""
        enough = [len(client.acknowledged) + 10 for client in self.clients]

        def committed():
            counts = [len(client.acknowledged) for client in self.clients]
            return all(a >= b for a, b in zip(counts, enough, strict=True))

        wait(committed, "each client commits", 120)

    def run(self, scenario):
        """Run a scenario with clients, then the checks. Return the longest
        time that a client was without a reply."""
        self.recovers()
        _, before = self.leader()
        self.clients = [Client(self.zeo) for _ in range(CLIENTS)]
        try:
            for client in self.clients:
                client.start()
            self.goes_on()
            scenario(self)
            self.recovers()
            self.goes_on()
        finally:
            for client in self.clients:
                client.stopping.set()
        for client in self.clients:
            client.close()
        acknowledged = [client.acknowledged for client in self.clients]
        self.commits += itertools.chain(*acknowledged)
        self.check()
        away = longest_wait(c.time for commits in acknowledged for c in commits)
        slowest = max(longest_wait(c.time for c in commits) for commits in acknowledged)
        terms = {t: "+".join(p) for t, p in self.watch.leaders.items() if t >= before}
        led = ", ".join(f"{pod} in term {term}" for term, pod in sorted(terms.items()))
        say(
            f"{scenario.__name__}: {away:.1f} s without a leader, "
            f"{slowest:.1f} s for the slowest client; {led}; "
            f"all {len(self.commits)} commits are there"
        )
        return slowest

    def check(self):
        """Check each commit of the run on the server that leads now."""
        storage = open_client(self.zeo)
        try:
            missing = lost(self.commits, storage.loadSerial)
        finally:
            storage.close()
        if missing:
            tids = " ".join(commit.tid.hex() for commit in missing[:10])
            raise Failed(f"the leader misses {len(missing)} commits: {tids}")
        if split := split_terms(self.watch.leaders):
            raise Failed(f"two servers led in one term: {split}")


def kill(pair):
    """Kill the server that leads, two times. As a rule, the kubelet starts
    the first container again at once, and that server leads again. It waits
    before the second start, so the standby leads."""
    for _ in range(2):
        leader, _ = pair.leader()
        pair.cluster.on_node(pair.nodes[leader], "pkill", "-KILL", "-x", "zoe")
        pair.falls_out()
        pair.goes_on()
        pair.recovers()


def node(pair):
    """Stop the node of the leader as a loss of power does, then start it
    again."""
    leader, _ = pair.leader()
    pair.cluster.call("docker", "kill", pair.nodes[leader])
    pair.other_one_leads(leader)
    pair.goes_on()
    pair.cluster.call("docker", "start", pair.nodes[leader])


# The rules of the partition. They let the ports of the clients and of the run
# through, and nothing else that the node sends or gets. The table mangle comes
# before the rules of Kubernetes. The pods speak IPv4 only.
CUT = """
set -e
iptables -t mangle -N ZOE-RUN
for port in 8100 8101; do
    iptables -t mangle -A ZOE-RUN -p tcp --dport $port -j RETURN
    iptables -t mangle -A ZOE-RUN -p tcp --sport $port -j RETURN
done
iptables -t mangle -A ZOE-RUN -j DROP
iptables -t mangle -I PREROUTING -i eth0 -j ZOE-RUN
iptables -t mangle -I POSTROUTING -o eth0 -j ZOE-RUN
"""
HEAL = """
set -e
iptables -t mangle -D PREROUTING -i eth0 -j ZOE-RUN
iptables -t mangle -D POSTROUTING -o eth0 -j ZOE-RUN
iptables -t mangle -F ZOE-RUN
iptables -t mangle -X ZOE-RUN
"""


def partition(pair):
    """Cut the leader off from its standby and from the API server. The
    clients still reach it, so it must stop to acknowledge by itself."""
    leader, _ = pair.leader()
    pair.cluster.on_node(pair.nodes[leader], "sh", "-c", CUT)
    pair.other_one_leads(leader)
    pair.goes_on()
    pair.cluster.on_node(pair.nodes[leader], "sh", "-c", HEAL)


def rolling(pair):
    """Restart both servers, one after the other, as an update does."""
    pair.cluster.kubectl("rollout", "restart", "statefulset/zoe")
    pair.cluster.rolled_out()


def api(pair):
    """Stop the API server, then start it again. The pair goes on, and the
    lead does not move. The kubelet runs the API server while its file is in
    the directory."""
    file = "/etc/kubernetes/manifests/kube-apiserver.yaml"
    away = "/etc/kubernetes/kube-apiserver.yaml"
    leader = pair.leader()
    pair.cluster.on_node(pair.cluster.control_plane, "mv", file, away)
    # A standby that cannot read the Lease is not ready.
    pair.falls_out()
    time.sleep(OUTAGE)
    pair.goes_on()
    if pair.leader() != leader:
        raise Failed("the lead moved while the API server was away")
    pair.cluster.on_node(pair.cluster.control_plane, "mv", away, file)


SCENARIOS = {
    scenario.__name__: scenario for scenario in (kill, node, partition, rolling, api)
}


def arguments():
    parser = argparse.ArgumentParser(prog="just deploy kind")
    image = parser.add_mutually_exclusive_group(required=True)
    image.add_argument("--binary", type=Path, help="a static zoe binary for Linux")
    image.add_argument("--image", help="a server image that Docker holds")
    parser.add_argument(
        "--directory",
        type=Path,
        default=ROOT / "target" / "deploy" / "kind",
        help="where the directory of the run goes",
    )
    parser.add_argument("scenario", nargs="*", help=f"some of {', '.join(SCENARIOS)}")
    given = parser.parse_args()
    if unknown := set(given.scenario) - set(SCENARIOS):
        parser.error(f"unknown scenario: {', '.join(sorted(unknown))}")
    if given.binary and not given.binary.is_file():
        parser.error(f"no file {given.binary}")
    return given


def interrupt(*_):
    raise KeyboardInterrupt


def run(cluster, given):
    """Run the scenarios. Return the names of those that took too long."""
    cluster.make_image(given.binary, given.image)
    say(f"starting the cluster {cluster.name}")
    cluster.start()
    pair = Pair(cluster)
    try:
        late = []
        for name in given.scenario or SCENARIOS:
            if pair.run(SCENARIOS[name]) > BOUND:
                late.append(name)
                # A later scenario can remove the servers with their logs.
                cluster.keep_logs(name)
        return late
    except Exception:
        cluster.logs.mkdir(exist_ok=True)
        (cluster.logs / "looks.txt").write_text("".join(pair.watch.history))
        raise
    finally:
        pair.watch.stop()


def main():
    given = arguments()
    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, interrupt)
    cluster = Cluster(given.directory.resolve())
    status = 1
    try:
        late = run(cluster, given)
        if late:
            say(f"a client waited more than {BOUND} s: {', '.join(late)}")
        else:
            status = 0
    except KeyboardInterrupt:
        status = 130
    except Exception:
        traceback.print_exc()
        cluster.keep_logs("end")
    finally:
        # Nothing stops the end of the cluster.
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(number, signal.SIG_IGN)
        cluster.remove()
    return status


if __name__ == "__main__":
    sys.exit(main())
