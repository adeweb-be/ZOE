"""Checks of the Tier 2 deployment files (F27, N9; ADR 0075, section 6).

`deploy/tier2/` holds the Kubernetes manifests of a pair of `zoe serve`, a
leader and a standby:

- a `StatefulSet` of two pods on two nodes, each with its own volume, and a
  configuration file for each pod that names the other one as its peer;
- a headless `Service` whose DNS gives the address of both pods, also of a
  pod that is not ready, and a second one for the admin port;
- a `Role` with the rights on one Lease, and its binding to the service
  account of the pods;
- a `PodDisruptionBudget` that lets a drain evict one server at a time;
- a `NetworkPolicy` that opens the replication port to the pair only.

What the pair shares with Tier 1 stays the same as in `deploy/tier1/`.

Run it with `just deploy check`.
"""

import tomllib
from pathlib import Path

import yaml

DEPLOY = Path(__file__).resolve().parents[1]
SERVER = {
    "app.kubernetes.io/name": "zoe",
    "app.kubernetes.io/component": "server",
}


def objects(tier="tier2"):
    found = []
    for path in sorted((DEPLOY / tier).glob("*.yaml")):
        found.extend(doc for doc in yaml.safe_load_all(path.read_text()) if doc)
    return found


def one(kind, name="zoe", tier="tier2"):
    (match,) = [
        obj
        for obj in objects(tier)
        if obj["kind"] == kind and obj["metadata"]["name"] == name
    ]
    return match


def pod(tier="tier2"):
    return one("StatefulSet", tier=tier)["spec"]["template"]["spec"]


def container(tier="tier2"):
    (found,) = pod(tier)["containers"]
    return found


def pods():
    """The names of the pods of the StatefulSet."""
    statefulset = one("StatefulSet")
    name = statefulset["metadata"]["name"]
    return [f"{name}-{i}" for i in range(statefulset["spec"]["replicas"])]


def configurations():
    """The configuration of each pod, read from the file of the pod."""
    data = one("ConfigMap")["data"]
    return {name: tomllib.loads(data[f"{name}.toml"]) for name in pods()}


def port_of(address):
    return int(address.rsplit(":", 1)[1])


def test_the_objects():
    kinds = sorted(obj["kind"] for obj in objects())
    assert kinds == [
        "ConfigMap",
        "NetworkPolicy",
        "PodDisruptionBudget",
        "Role",
        "RoleBinding",
        "Service",
        "Service",
        "ServiceAccount",
        "ServiceMonitor",
        "StatefulSet",
    ]
    for obj in objects():
        labels = obj["metadata"]["labels"]
        assert labels["app.kubernetes.io/name"] == "zoe", obj["metadata"]["name"]
        # `kubectl apply -n` gives the namespace.
        assert "namespace" not in obj["metadata"], obj["metadata"]["name"]


def test_the_statefulset_runs_two_servers_that_start_together():
    spec = one("StatefulSet")["spec"]
    assert spec["replicas"] == 2
    # With OrderedReady, a leader waits for a standby that waits for it.
    assert spec["podManagementPolicy"] == "Parallel"
    # The update of one pod waits until the last one is ready.
    assert spec.get("updateStrategy", {}).get("type", "RollingUpdate") == (
        "RollingUpdate"
    )
    assert spec["selector"]["matchLabels"] == SERVER
    assert SERVER.items() <= spec["template"]["metadata"]["labels"].items()


def test_the_two_servers_run_on_two_nodes():
    rules = pod()["affinity"]["podAntiAffinity"]
    (rule,) = rules["requiredDuringSchedulingIgnoredDuringExecution"]
    assert rule["topologyKey"] == "kubernetes.io/hostname"
    assert rule["labelSelector"]["matchLabels"] == SERVER


def test_each_pod_reads_a_configuration_of_its_own():
    env = container()["env"]
    names = [variable["name"] for variable in env]
    # Kubernetes expands only a variable that comes before.
    assert names.index("POD_NAME") < names.index("ZOE_CONFIG")
    by_name = {variable["name"]: variable for variable in env}
    source = by_name["POD_NAME"]["valueFrom"]["fieldRef"]["fieldPath"]
    assert source == "metadata.name"
    assert by_name["ZOE_CONFIG"]["value"] == "/etc/zoe/$(POD_NAME).toml"
    data = one("ConfigMap")["data"]
    assert sorted(data) == [f"{name}.toml" for name in pods()]


def test_each_server_names_the_other_one_as_its_peer():
    service = one("StatefulSet")["spec"]["serviceName"]
    files = configurations()
    first, second = pods()
    for name, other in ((first, second), (second, first)):
        port = port_of(files[name]["replication-listen"])
        assert files[name]["peer"] == f"{other}.{service}:{port}"
        assert files[name]["election"] == "kubernetes"
    # The roles change, so the two servers have the same settings.
    for file in files.values():
        del file["peer"]
    assert files[first] == files[second]


def test_the_ports_are_the_ports_of_the_configuration():
    file = configurations()["zoe-0"]
    ports = {port["name"]: port["containerPort"] for port in container()["ports"]}
    assert ports == {
        "zeo": 8100,
        "admin": port_of(file["admin-listen"]),
        "replication": port_of(file["replication-listen"]),
    }
    for service in ("zoe", "zoe-admin"):
        for port in one("Service", service)["spec"]["ports"]:
            assert port["port"] == ports[port["targetPort"]]


def test_the_dns_gives_the_address_of_both_servers():
    service = one("Service")
    # The governing Service gives each pod its name.
    assert one("StatefulSet")["spec"]["serviceName"] == service["metadata"]["name"]
    spec = service["spec"]
    # `None` is a text of Kubernetes: a headless Service.
    assert spec["clusterIP"] == "None"
    assert spec["publishNotReadyAddresses"] is True
    assert spec["selector"] == SERVER
    assert {port["name"] for port in spec["ports"]} == {"zeo", "replication"}


def test_the_service_monitor_scrapes_both_servers():
    admin = one("Service", "zoe-admin")
    assert admin["spec"]["clusterIP"] == "None"
    assert admin["spec"]["publishNotReadyAddresses"] is True
    assert admin["spec"]["selector"] == SERVER
    monitor = one("ServiceMonitor")["spec"]
    selector = monitor["selector"]["matchLabels"]
    assert selector.items() <= admin["metadata"]["labels"].items()
    # The Service of the clients has no admin port to scrape.
    assert not selector.items() <= one("Service")["metadata"]["labels"].items()
    assert [endpoint["port"] for endpoint in monitor["endpoints"]] == ["admin"]


def test_the_role_gives_the_rights_on_one_lease():
    # The server names its Lease after the StatefulSet.
    lease = one("StatefulSet")["metadata"]["name"]
    leases = {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"]}
    # A rule with `resourceNames` never allows a `create`, so `create` has a
    # rule of its own, for each name.
    assert one("Role")["rules"] == [
        {**leases, "resourceNames": [lease], "verbs": ["get", "update"]},
        {**leases, "verbs": ["create"]},
    ]


def test_the_pods_have_the_role():
    binding = one("RoleBinding")
    assert binding["roleRef"] == {
        "apiGroup": "rbac.authorization.k8s.io",
        "kind": "Role",
        "name": one("Role")["metadata"]["name"],
    }
    account = one("ServiceAccount")["metadata"]["name"]
    assert binding["subjects"] == [{"kind": "ServiceAccount", "name": account}]
    assert pod()["serviceAccountName"] == account


def test_a_drain_evicts_one_server_at_a_time():
    spec = one("PodDisruptionBudget")["spec"]
    assert spec["maxUnavailable"] == 1
    assert spec["selector"]["matchLabels"] == SERVER


def test_only_the_pair_reaches_the_replication_port():
    spec = one("NetworkPolicy")["spec"]
    assert spec["podSelector"] == {"matchLabels": SERVER}
    # The servers reach the API server, the DNS and each other.
    assert spec["policyTypes"] == ["Ingress"]
    sources = {}
    for rule in spec["ingress"]:
        for port in rule["ports"]:
            assert port["port"] not in sources, "one rule for each port"
            sources[port["port"]] = rule.get("from")
    assert set(sources) == {port["name"] for port in container()["ports"]}
    assert sources["replication"] == [{"podSelector": {"matchLabels": SERVER}}]
    # The other ports are open as in Tier 1.
    tier1 = one("NetworkPolicy", tier="tier1")["spec"]["ingress"]
    for rule in tier1:
        for port in rule["ports"]:
            assert sources[port["port"]] == rule.get("from")


def test_the_server_runs_as_in_tier_1():
    pair, single = container(), container("tier1")
    for field in (
        "image",
        "args",
        "startupProbe",
        "livenessProbe",
        "readinessProbe",
        "resources",
        "securityContext",
        "volumeMounts",
    ):
        assert pair[field] == single[field], field
    for field in ("securityContext", "terminationGracePeriodSeconds", "volumes"):
        assert pod()[field] == pod("tier1")[field], field
    claims = [
        one("StatefulSet", tier=tier)["spec"]["volumeClaimTemplates"]
        for tier in ("tier1", "tier2")
    ]
    assert claims[0] == claims[1]


def test_the_grace_period_is_above_the_shutdown_timeout():
    grace = pod()["terminationGracePeriodSeconds"]
    for file in configurations().values():
        assert grace > int(file["shutdown-timeout"].removesuffix("s"))
