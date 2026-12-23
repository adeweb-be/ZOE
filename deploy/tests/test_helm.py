"""Checks of the Helm chart (F27, N9).

`deploy/helm/` gives the objects of `deploy/tier1/` by default, and those of
`deploy/tier2/` with the value `tier: 2`. `helm` renders and lints it without
a cluster. The comments of the configuration files differ, so the checks
compare their keys.

Run it with `just deploy check`.
"""

import json
import re
import subprocess
import tomllib
from pathlib import Path

import pytest
import yaml

DEPLOY = Path(__file__).resolve().parents[1]
CHART = DEPLOY / "helm"
TIERS = (1, 2)


def helm(command, values, release=()):
    """Run a command of helm on the chart. The values are JSON, which is YAML."""
    return subprocess.run(
        ["helm", command, *release, str(CHART), "--values", "-"],
        input=json.dumps(values),
        capture_output=True,
        text=True,
    )


def by_name(documents):
    """The objects by kind and name, with the configuration files read."""
    found = {}
    for obj in documents:
        key = obj["kind"], obj["metadata"]["name"]
        assert key not in found, key
        found[key] = obj
        if obj["kind"] == "ConfigMap":
            files = obj["data"].items()
            obj["data"] = {name: tomllib.loads(text) for name, text in files}
    return found


def rendered(release="zoe", **values):
    done = helm("template", values, [release])
    assert done.returncode == 0, done.stderr
    return by_name(doc for doc in yaml.safe_load_all(done.stdout) if doc)


def plain(tier, edit=str):
    """The objects of the plain manifests, after `edit` of the text of each
    file."""
    documents = []
    for path in sorted((DEPLOY / f"tier{tier}").glob("*.yaml")):
        text = edit(path.read_text())
        documents.extend(doc for doc in yaml.safe_load_all(text) if doc)
    return by_name(documents)


def pod(objects):
    return objects["StatefulSet", "zoe"]["spec"]["template"]["spec"]


def strings(value):
    """Each key and each text in a tree of objects."""
    if isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)
    elif isinstance(value, str):
        yield value


def test_the_default_is_the_manifests_of_tier_1():
    assert rendered() == plain(1)


def test_tier_2_is_the_manifests_of_the_pair():
    assert rendered(tier=2) == plain(2)


@pytest.mark.parametrize("tier", TIERS)
def test_the_chart_lints(tier):
    done = helm("lint", {"tier": tier})
    assert done.returncode == 0, done.stdout + done.stderr


@pytest.mark.parametrize("tier", TIERS)
def test_a_value_changes_its_fields_only(tier):
    expected = plain(tier)
    spec = pod(expected)
    (container,) = spec["containers"]
    container["image"] = "registry.example/zoe:1"
    container["resources"]["limits"]["memory"] = "8Gi"
    spec["terminationGracePeriodSeconds"] = 75
    statefulset = expected["StatefulSet", "zoe"]["spec"]
    (claim,) = statefulset["volumeClaimTemplates"]
    claim["spec"]["storageClassName"] = "fast"
    claim["spec"]["resources"]["requests"]["storage"] = "100Gi"
    for file in expected["ConfigMap", "zoe"]["data"].values():
        del file["log-format"]
        file["shutdown-timeout"] = "60s"
        file["quota"] = "50GB"
        file["storages"] = {"two": {"path": "/var/lib/zoe/two"}}
    monitor = expected["ServiceMonitor", "zoe"]["metadata"]["labels"]
    monitor["release"] = "metrics"
    *_, admin = expected["NetworkPolicy", "zoe"]["spec"]["ingress"]
    prometheus = admin["from"][0]
    prometheus["namespaceSelector"]["matchLabels"] = {
        "kubernetes.io/metadata.name": "metrics"
    }
    prometheus["podSelector"]["matchLabels"]["team"] = "one"

    found = rendered(
        tier=tier,
        image="registry.example/zoe:1",
        resources={"limits": {"memory": "8Gi"}},
        storage={"className": "fast", "size": "100Gi"},
        shutdownTimeout=60,
        config='quota = "50GB"\n\n[storages.two]\npath = "/var/lib/zoe/two"\n',
        prometheus={
            "serviceMonitorLabels": {"release": "metrics"},
            "namespace": "metrics",
            "podLabels": {"team": "one"},
        },
    )
    assert found == expected


@pytest.mark.parametrize("tier", TIERS)
def test_a_cluster_without_the_prometheus_operator(tier):
    expected = plain(tier)
    del expected["ServiceMonitor", "zoe"]
    assert rendered(tier=tier, prometheus={"serviceMonitor": False}) == expected


@pytest.mark.parametrize("tier", TIERS)
def test_a_certificate_turns_tls_on(tier):
    # The plain files of the pair hold the keys as comments.
    expected = plain(tier, lambda text: re.sub(r"# (\S*tls-\S+ = )", r"\1", text))
    keys = {
        "tls-cert": "/etc/zoe-tls/tls.crt",
        "tls-key": "/etc/zoe-tls/tls.key",
        "tls-client-ca": "/etc/zoe-tls/ca.crt",
    }
    for file in expected["ConfigMap", "zoe"]["data"].values():
        if tier == 1:
            file.update(keys)
        assert keys.items() <= file.items()
    mount = {"name": "tls", "mountPath": "/etc/zoe-tls", "readOnly": True}
    pod(expected)["containers"][0]["volumeMounts"].append(mount)
    volume = {"name": "tls", "secret": {"secretName": "certificate"}}
    pod(expected)["volumes"].append(volume)
    assert rendered(tier=tier, tls={"secretName": "certificate"}) == expected


def test_two_releases_share_no_name():
    objects = rendered(release="blue", tier=2)
    # A selector or a name that stays `zoe` reaches the pods of the other
    # release.
    fixed = [text for text in strings(list(objects.values())) if text.startswith("zoe")]
    # The name of the container, and the label of the clients of the admin
    # port.
    assert sorted(fixed) == ["zoe", "zoe.dev/admin"]
    assert {name for _, name in objects} == {"blue", "blue-admin"}


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"tier": 3}, "at '/tier'"),
        # A name that the chart does not know, such as a typing error.
        ({"storage": {"class": "fast"}}, "'class' not allowed"),
        # The chart writes these keys itself.
        ({"config": 'shutdown-timeout = "5m"'}, "Key 'shutdown-timeout'"),
        ({"tier": 2, "config": 'peer = "192.0.2.10:8103"'}, "Key 'peer'"),
        ({"config": "log-format = json"}, "the value config: toml: line 3"),
    ],
    ids=["tier", "name", "timeout", "peer", "toml"],
)
def test_a_wrong_value_stops_the_render(values, message):
    done = helm("template", values, ["zoe"])
    assert done.returncode != 0
    assert message in done.stderr
