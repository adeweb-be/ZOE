"""Acceptance tests of the test layers of `zoe.plone.testing` on forks
(ADR 0063, section 9).

`install(forks=True)`, or `ZOE_PLONE_FORKS=1`, turns the forks on in the
layer of `zoe.plone.testing`: while the layer is set up,
`plone.testing.zodb.stackDemoStorage` over a ZOE storage or a fork gives a
database on a new fork (`zoe.testing.fork`). This module stacks the layers
of plone.app.testing, a `Startup`, a `PloneFixture` and a functional layer,
over a layer of `zoe.plone.testing` of its own with the forks on. So its
tests run on forks also in a run whose other layers stack `DemoStorage`s.
They check:

- `install(forks=True)` and `ZOE_PLONE_FORKS=1` turn the forks on;
- the storage under a functional test is a fork, each level of the stack is
  a fork of the level below, and no level is a `DemoStorage`, down to the
  store of the layer;
- a fork that `stackDemoStorage` stacks goes with its close;
- the locking backend, the registry backend and `ZoeTextIndex` work on the
  fork: their writes reach the store of the fork and no level below it,
  and the overlays of a test storage stay unused: the overlay of `zoe.kv`,
  the deltas of `ZoeTextIndex` in memory, and the throwaway mirror of the
  mode `compare`;
- `tearDown` of the layer gives `stackDemoStorage` back.

`just plone zoe backends -t test_fork_layers` runs these tests.
"""

import os
import time
import unittest
from unittest import mock

import transaction
from Acquisition import aq_base
from plone.app.testing import TEST_USER_ID, setRoles
from plone.app.testing.layers import FunctionalTesting, PloneFixture
from plone.app.textfield.value import RichTextValue
from plone.locking.interfaces import ILockable
from plone.testing import zca, zodb
from plone.testing import zope as zope_layers
from ZODB.DemoStorage import DemoStorage

import zoe
import zoe.kv
import zoe.testing
from zoe.plone import catalog, locking, textindex
from zoe.plone import registry as registry_backend
from zoe.plone import testing as zoe_testing

# The longest wait for the mirror and the text index of a fork, in seconds.
TIMEOUT = 60

# The record of the registry that the test writes.
TITLE = "plone.site_title"


def forks_layer(name):
    """Return a layer of `zoe.plone.testing` with the forks on, as
    `install(forks=True)` makes `ZOE_STORAGE`."""
    layer = zoe_testing.ZoeStorage(name=name)
    layer._forks = True
    return layer


FORKS = forks_layer("ZoeForks")
FORK_STARTUP = zope_layers.Startup(
    bases=(FORKS, zca.LAYER_CLEANUP), name="ZoeForkStartup"
)
FORK_FIXTURE = PloneFixture(bases=(FORK_STARTUP,), name="ZoeForkPloneFixture")
FORK_FUNCTIONAL = FunctionalTesting(
    bases=(FORK_FIXTURE,), name="ZoeForkPloneFixture:Functional"
)


def chain(storage):
    """Return `storage` and the bases of its forks, from the top."""
    found = [storage]
    while getattr(found[-1], "_fork_base", None) is not None:
        found.append(found[-1]._fork_base)
    return found


def wait(what, check):
    """Wait until `check()` gives a true value, and return it."""
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        found = check()
        if found:
            return found
        time.sleep(0.05)
    raise AssertionError(f"{what} is not ready")


class TestTheSwitch(unittest.TestCase):
    """The argument, the variable and the patch, without a Plone site."""

    def test_install_with_forks_and_the_variable_turn_the_forks_on(self):
        layer = zoe_testing.ZOE_STORAGE
        saved = layer._forks
        self.addCleanup(setattr, layer, "_forks", saved)
        with mock.patch.dict(os.environ, {"ZOE_PLONE_FORKS": ""}):
            self.assertIs(zoe_testing.install(forks=True), layer)
            self.assertTrue(layer._forks)
            zoe_testing.install()
            self.assertFalse(layer._forks)
        with mock.patch.dict(os.environ, {"ZOE_PLONE_FORKS": "1"}):
            zoe_testing.install()
            self.assertTrue(layer._forks)
        with mock.patch.dict(os.environ, {"ZOE_PLONE_FORKS": "yes"}):
            with self.assertRaises(ValueError):
                zoe_testing.install()

    def test_the_teardown_of_the_layer_gives_stack_demo_storage_back(self):
        before = zodb.stackDemoStorage
        layer = forks_layer("ZoeForksOnce")
        layer.setUp()
        try:
            self.assertEqual(zodb.stackDemoStorage, layer.stackDemoStorage)
            db = zodb.stackDemoStorage(name="Once")
            storage = db.storage
            self.assertIsInstance(storage, zoe.Storage)
            self.assertIs(storage._fork_base, layer._storage)
            upper = zodb.stackDemoStorage(db, name="Upper")
            self.assertIs(upper.storage._fork_base, storage)
            folders = [storage.getName(), upper.storage.getName()]
            upper.close()
            db.close()
            self.assertFalse(any(os.path.exists(folder) for folder in folders))
        finally:
            layer.tearDown()
        self.assertIs(zodb.stackDemoStorage, before)


class ForkTests(unittest.TestCase):
    layer = FORK_FUNCTIONAL

    def setUp(self):
        self.portal = self.layer["portal"]
        setRoles(self.portal, TEST_USER_ID, ["Manager"])
        self.storage = self.layer["zodbDB"].storage
        self.chain = chain(self.storage)
        self.kv_overlays = len(zoe.kv._overlays)
        self.text_overlays = len(textindex._overlays)

    def assertOverlaysUnused(self):
        self.assertEqual(len(zoe.kv._overlays), self.kv_overlays)
        self.assertEqual(len(textindex._overlays), self.text_overlays)
        for storage in self.chain:
            self.assertNotIn(storage, zoe.kv._overlays)
            self.assertNotIn(storage, textindex._overlays)


class TestTheStack(ForkTests):
    def test_the_storage_of_a_functional_test_is_a_fork(self):
        # The fork of the test, of the PloneFixture and of the Startup, then
        # the store of the layer.
        self.assertEqual(len(self.chain), 4)
        self.assertIs(self.chain[-1], FORKS._storage)
        for storage in self.chain:
            self.assertIsInstance(storage, zoe.Storage)
            self.assertNotIsInstance(storage, DemoStorage)
        folder = os.path.realpath(zoe.testing._forks_folder())
        for storage in self.chain[:-1]:
            self.assertEqual(os.path.dirname(storage.getName()), folder)
        self.assertIs(self.portal._p_jar.db().storage, self.storage)

    def test_a_stacked_fork_goes_with_its_close(self):
        db = zodb.stackDemoStorage(self.layer["zodbDB"], name="Nested")
        self.assertIs(db.storage._fork_base, self.storage)
        folder = db.storage.getName()
        self.assertTrue(os.path.isdir(folder))
        db.close()
        self.assertFalse(os.path.exists(folder))


class TestTheBackends(ForkTests):
    def test_the_locking_backend_writes_the_namespace_of_the_fork(self):
        if not locking.installed():
            self.skipTest("the locking backend is not installed")
        self.portal.invokeFactory("Document", "doc")
        transaction.commit()
        doc = self.portal["doc"]
        ILockable(doc).lock()
        transaction.commit()
        self.assertTrue(ILockable(self.portal["doc"]).locked())
        oid = doc._p_oid
        self.assertIsNotNone(self.storage.kv_get("ephemeral", locking.NAMESPACE, oid))
        for lower in self.chain[1:]:
            self.assertIsNone(lower.kv_get("ephemeral", locking.NAMESPACE, oid))
        self.assertOverlaysUnused()

    def test_the_registry_backend_writes_the_namespace_of_the_fork(self):
        registry_backend.install()
        self.addCleanup(registry_backend.uninstall)
        registry = self.portal.portal_registry
        registry_backend.move(registry)
        transaction.commit()
        registry[TITLE] = "A site on a fork"
        transaction.commit()
        self.assertEqual(self.portal.portal_registry[TITLE], "A site on a fork")
        name = aq_base(registry)._records.name
        self.assertTrue(self.storage.kv_scan("durable", name))
        for lower in self.chain[1:]:
            self.assertEqual(lower.kv_scan("durable", name), [])
        self.assertOverlaysUnused()

    def test_zoe_text_index_answers_from_the_store_of_the_fork(self):
        if not catalog.installed():
            with mock.patch.dict(os.environ, {"ZOE_PLONE_CATALOG_MODE": "compare"}):
                catalog.install()
            self.addCleanup(catalog.uninstall)
        before = catalog._counts_now()
        catalog.register(self.layer["zodbDB"])
        textindex.install_text(self.portal.portal_setup)
        transaction.commit()
        self.portal.invokeFactory(
            "Document",
            "cake",
            title="Walnut cake",
            text=RichTextValue(
                "<p>A walnut cake with honey.</p>", "text/html", "text/x-html-safe"
            ),
        )
        transaction.commit()
        key = aq_base(self.portal.portal_catalog)._catalog._p_oid

        def ready():
            found = self.storage._catalog_counts()["texts"].get(key)
            return (
                found and found["ready"] and found["zoe_text_commit_lag_seconds"] == 0
            )

        wait("the text index of the fork", ready)
        result = self.portal.portal_catalog.unrestrictedSearchResults(
            SearchableText="walnut"
        )
        self.assertEqual({brain.getId for brain in result}, {"cake"})
        rid = self.portal.portal_catalog.getrid("/plone/cake")
        tid = textindex._next(self.storage.lastTransaction())
        info = self.storage.text_info(key, "SearchableText", tid, rid)
        self.assertIn("walnut", info["text"])
        after = catalog._counts_now()
        self.assertEqual(after["throwaways"], before["throwaways"])
        self.assertEqual(after["mismatches"], before["mismatches"])
        self.assertOverlaysUnused()
