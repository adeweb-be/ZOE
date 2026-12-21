"""Acceptance test of the import step of the profile `zoe.plone:vectors`,
with no Plone site (ADR 0073, section 8; ADR 0071, section 2).

A store holds a ZCatalog `portal_catalog` with a `ZoeTextIndex`
`SearchableText`. Plone is not installed in the environment of these
tests, so the test gives the import step `zoe.plone.vectors.import_step`
a context of GenericSetup of its own: the files of a profile and a site
that holds the catalog. With the backend `catalog` installed, the step:

- writes the policy of `zoe-vectors.json` to the durable namespace
  `zoe.vectors`, under the 8 bytes of the oid of the `Catalog` object, in
  the transaction of the step: compact JSON with sorted keys, the defaults
  filled in, and the overrides of the types as the profile names them; the
  follower of a store with the stub provider takes the policy as valid;
- writes the policy of the profile `zoe.plone:vectors` as it ships;
- removes the policy with `zoe-vectors-uninstall.txt`;
- changes nothing for a profile with neither file;
- refuses with `Unsupported`, and writes nothing, an instance without the
  backend `catalog`, a storage without the extension `text`, an encrypted
  store, a catalog without a `ZoeTextIndex`, and a policy that names an
  index that is not a `ZoeTextIndex`;
- refuses with `ValueError`, and writes nothing, a policy that ADR 0071
  refuses.
"""

import importlib.resources
import json
import os
import time
import types

import pytest
import transaction
import ZODB
from support import TIMEOUT
from ZODB.POSException import Unsupported

import zoe
import zoe.kv
from zoe.plone import catalog as backend
from zoe.plone import textindex, vectors

INDEX = "SearchableText"
MODEL = "stub-8"
STUB = {"embed_provider": "stub", "embed_dimension": 8}
POLICY = {
    "models": [MODEL],
    "size": 600,
    "types": {"File": {"size": 2000}, "Image": None},
}
WRITTEN = {
    "encoding": "f16",
    "indexes": [INDEX],
    "models": [MODEL],
    "overlap": 200,
    "size": 600,
    "types": {"File": {"size": 2000}, "Image": None},
}
SHIPPED = {
    "encoding": "f16",
    "indexes": [INDEX],
    "models": ["multilingual-107m"],
    "overlap": 200,
    "size": 1000,
    "types": {},
}
UNINSTALL = {vectors.UNINSTALL_FILE: b"marker"}


class Lexicon:
    """The lexicon that a `ZoeTextIndex` names."""

    def getId(self):
        return "lexicon"


class Context:
    """The context of an import step: the files of a profile, and a site
    that holds `portal_catalog`."""

    def __init__(self, tool, files):
        self._site = types.SimpleNamespace(portal_catalog=tool)
        self._files = files

    def readDataFile(self, name):
        return self._files.get(name)

    def getSite(self):
        return self._site


def files(policy):
    """The files of a profile with the policy `policy`."""
    return {vectors.POLICY_FILE: json.dumps(policy).encode()}


@pytest.fixture
def backend_on():
    """Install the backend `catalog` for the test."""
    installed = backend.installed()
    backend.install()
    yield
    if not installed:
        backend.uninstall()


@pytest.fixture
def backend_off():
    """Uninstall the backend `catalog` for the test."""
    installed = backend.installed()
    backend.uninstall()
    yield
    if installed:
        backend.install()


def text_index(name=INDEX):
    """A `ZoeTextIndex` with the id `name`."""
    extra = types.SimpleNamespace(lexicon_id="lexicon")
    return textindex.ZoeTextIndex(name, extra, types.SimpleNamespace(lexicon=Lexicon()))


def open_site(storage, text=True):
    """Open a database on `storage` whose root holds `portal_catalog`, with a
    `ZoeTextIndex` `SearchableText` when `text`, and commit it. Return the
    database, a connection and the catalog tool."""
    from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
    from Products.ZCatalog.ZCatalog import ZCatalog

    db = ZODB.DB(storage)
    connection = db.open()
    tool = ZCatalog("portal_catalog")
    connection.root()["portal_catalog"] = tool
    transaction.commit()
    tool._catalog.addIndex("portal_type", FieldIndex("portal_type"))
    if text:
        tool._catalog.addIndex(INDEX, text_index())
    transaction.commit()
    return db, connection, tool


def stored(storage, tool):
    """The policy that `storage` holds for the catalog of `tool`."""
    return storage.kv_get("durable", vectors.NAMESPACE, tool._catalog._p_oid)


def wait_valid(storage, oid):
    """Wait until the follower of `storage` takes the policy of the catalog
    `oid` as valid, with a lane for the model of the stub."""
    deadline = time.monotonic() + TIMEOUT
    while True:
        found = storage._catalog_counts()["vectors"]["catalogs"].get(oid)
        if found is not None and found["invalid"] is None and MODEL in found["models"]:
            return found
        assert time.monotonic() < deadline, storage._catalog_counts()["vectors"]
        time.sleep(0.02)


def refused(storage, connection, tool, profile, error):
    """Run the step with the files `profile`, check that it raises `error`,
    then commit and check that the store holds no policy."""
    with pytest.raises(error):
        vectors.import_step(Context(tool, profile))
    transaction.commit()
    if zoe.kv._supported(connection):
        assert stored(storage, tool) is None


def test_the_step_writes_the_policy_with_the_overrides_of_a_type(tmp_path, backend_on):
    storage = zoe.Storage(str(tmp_path / "store"), **STUB)
    db, connection, tool = open_site(storage)
    try:
        vectors.import_step(Context(tool, files(POLICY)))
        # The policy goes with the transaction of the step.
        assert stored(storage, tool) is None
        transaction.commit()
        value = stored(storage, tool)
        assert (
            value == json.dumps(WRITTEN, sort_keys=True, separators=(",", ":")).encode()
        )
        assert json.loads(value) == WRITTEN
        oid = tool._catalog._p_oid
        zoe.kv.Namespace(connection, "durable", backend.NAMESPACE).set(oid, b"")
        transaction.commit()
        wait_valid(storage, oid)
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_profile_ships_the_default_policy(tmp_path, backend_on):
    shipped = importlib.resources.files("zoe.plone").joinpath(
        "profiles", "vectors", vectors.POLICY_FILE
    )
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage)
    try:
        vectors.import_step(Context(tool, {vectors.POLICY_FILE: shipped.read_bytes()}))
        transaction.commit()
        assert json.loads(stored(storage, tool)) == SHIPPED
        marker = importlib.resources.files("zoe.plone").joinpath(
            "profiles", "vectors_uninstall", vectors.UNINSTALL_FILE
        )
        assert marker.is_file()
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_step_back_removes_the_policy(tmp_path, backend_on):
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage)
    try:
        vectors.import_step(Context(tool, files(POLICY)))
        transaction.commit()
        assert stored(storage, tool) is not None
        vectors.import_step(Context(tool, UNINSTALL))
        assert stored(storage, tool) is not None
        transaction.commit()
        assert stored(storage, tool) is None
        # A second step back finds no policy and changes nothing.
        vectors.import_step(Context(tool, UNINSTALL))
        transaction.commit()
        assert stored(storage, tool) is None
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_a_profile_without_the_files_changes_nothing(tmp_path, backend_on):
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage)
    try:
        vectors.import_step(Context(tool, files(POLICY)))
        transaction.commit()
        before = stored(storage, tool)
        vectors.import_step(Context(tool, {"other.xml": b"<other />"}))
        transaction.commit()
        assert stored(storage, tool) == before
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_step_refuses_an_instance_without_the_backend(tmp_path, backend_off):
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage)
    try:
        refused(storage, connection, tool, files(POLICY), Unsupported)
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_step_refuses_a_storage_without_text(backend_on):
    db, connection, tool = open_site(None)
    try:
        refused(None, connection, tool, files(POLICY), Unsupported)
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_step_refuses_an_encrypted_store(tmp_path, backend_on):
    key_file = tmp_path / "key"
    key_file.write_text(os.urandom(32).hex() + "\n")
    storage = zoe.Storage(
        str(tmp_path / "store"), encryption_key_file=str(key_file), **STUB
    )
    db, connection, tool = open_site(storage)
    try:
        refused(storage, connection, tool, files(POLICY), Unsupported)
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_step_refuses_a_catalog_without_a_text_index(tmp_path, backend_on):
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage, text=False)
    try:
        refused(storage, connection, tool, files(POLICY), Unsupported)
    finally:
        transaction.abort()
        connection.close()
        db.close()


def test_the_step_refuses_an_index_that_is_not_a_text_index(tmp_path, backend_on):
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage)
    try:
        for name in ("portal_type", "Title"):
            policy = dict(POLICY, indexes=[INDEX, name])
            refused(storage, connection, tool, files(policy), Unsupported)
    finally:
        transaction.abort()
        connection.close()
        db.close()


INVALID = [
    b"not json",
    b"[]",
    json.dumps({"size": 600}).encode(),
    json.dumps({"models": []}).encode(),
    json.dumps({"models": ["a", "b", "c", "d", "e"]}).encode(),
    json.dumps({"models": [""]}).encode(),
    json.dumps({"models": ["m" * 201]}).encode(),
    json.dumps({"models": [MODEL], "indexes": "SearchableText"}).encode(),
    json.dumps({"models": [MODEL], "size": 0}).encode(),
    json.dumps({"models": [MODEL], "size": 1.5}).encode(),
    json.dumps({"models": [MODEL], "overlap": -1}).encode(),
    json.dumps({"models": [MODEL], "overlap": True}).encode(),
    json.dumps({"models": [MODEL], "encoding": "f64"}).encode(),
    json.dumps({"models": [MODEL], "other": 1}).encode(),
    json.dumps({"models": [MODEL], "types": []}).encode(),
    json.dumps({"models": [MODEL], "types": {"File": 2000}}).encode(),
    json.dumps({"models": [MODEL], "types": {"File": {"encoding": "i8"}}}).encode(),
]


def test_the_step_refuses_an_invalid_policy(tmp_path, backend_on):
    storage = zoe.Storage(str(tmp_path / "store"))
    db, connection, tool = open_site(storage)
    try:
        for data in INVALID:
            refused(storage, connection, tool, {vectors.POLICY_FILE: data}, ValueError)
    finally:
        transaction.abort()
        connection.close()
        db.close()
