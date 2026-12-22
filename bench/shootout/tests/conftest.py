"""The fixtures and the helpers that the tests of the harness share."""

import json
from pathlib import Path

import pytest

import shootout


@pytest.fixture(scope="module")
def schema(request):
    """Return the JSON schema that the module names in SCHEMA_PATH."""
    return json.loads(Path(request.module.SCHEMA_PATH).read_text())


@pytest.fixture
def tiny(request, monkeypatch):
    """Make the quick set of the harness the profile TINY of the module."""
    monkeypatch.setattr(shootout, "QUICK", request.module.TINY)


def output(result):
    """Return what a command of the harness printed."""
    return result.stdout + result.stderr
