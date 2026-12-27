"""The stacks with the backend `catalog` of `zoe.plone`: their settings, and
the searches that a run records."""

import dataclasses
import sys
import types
from collections import Counter
from pathlib import Path

import pytest

from plonebench import analysis, stack
from plonebench.probe import plonebench_probe


@pytest.mark.parametrize("name", ["zoe-native-qi-kv", "zoe-qi-kv"])
def test_a_stack_with_the_catalog_differs_in_its_backends_only(name):
    base, config = stack.STACKS[name], stack.STACKS[f"{name}-cat"]
    assert config.backends == "indexing,locking,catalog"
    assert config.differs[:-1] == base.differs
    texts = {"name", "description", "differs", "backends"}
    for field in dataclasses.fields(config):
        if field.name not in texts:
            assert getattr(config, field.name) == getattr(base, field.name)
    conf = stack.zope_conf(config, stack.Settings(), Path("/home"), "instance0")
    assert "ZOE_PLONE_BACKENDS indexing,locking,catalog" in conf


def test_the_probe_gives_the_counts_of_the_backend(monkeypatch):
    monkeypatch.delitem(sys.modules, "zoe.plone.catalog", raising=False)
    assert plonebench_probe._catalog_counts() is None

    counts = {
        "queries": Counter(native=7, python=3),
        "fallbacks": {("index", "client"): 1, ("index", "server"): 1, ("a", "b"): 1},
    }
    backend = types.SimpleNamespace(_counts_now=lambda: counts)
    monkeypatch.setitem(sys.modules, "zoe.plone.catalog", backend)
    assert plonebench_probe._catalog_counts() == {
        "native": 7,
        "python": 3,
        "reasons": {"index": 2, "a": 1},
    }
    counts["queries"] = {}
    counts["fallbacks"] = {}
    assert plonebench_probe._catalog_counts() == {
        "native": 0,
        "python": 0,
        "reasons": {},
    }


def snapshot(file, t, native, python, **reasons):
    found = {"native": native, "python": python, "reasons": reasons}
    return {"kind": "snapshot", "file": file, "t": t, "catalog": found}


def test_the_searches_of_a_run_are_those_of_its_steps():
    snapshots = [
        snapshot("instance0", 5, 10, 90, not_ready=90),
        snapshot("instance0", 10, 20, 90, not_ready=90),
        snapshot("instance0", 15, 50, 91, not_ready=90, index=1),
        snapshot("instance0", 22, 70, 93, not_ready=90, index=3),
        snapshot("instance0", 27, 99, 99, not_ready=90, index=9),
        # An instance whose first snapshot comes after the start, and whose
        # last one comes before the end.
        snapshot("instance1", 12, 5, 1, index=1),
        snapshot("instance1", 17, 8, 2, index=1, plan=1),
    ]
    assert analysis.catalog_searches(snapshots, 11, 20) == {
        "native": 50 + 8,
        "python": 3 + 2,
        "reasons": {"index": 4, "plan": 1},
    }


def test_a_run_without_the_backend_records_no_searches():
    assert analysis.catalog_searches([], 0, 1) is None
    without = {"kind": "snapshot", "file": "instance0", "t": 0, "catalog": None}
    old = {"kind": "snapshot", "file": "instance0", "t": 0}
    assert analysis.catalog_searches([without, old], 0, 1) is None
