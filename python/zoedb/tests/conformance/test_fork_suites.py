"""Conformance test: the storage suites of ZODB pass on a fork (ADR 0063).

`just conformance` runs this module on each interpreter of `just test`:
CPython 3.12, 3.13, 3.14 and 3.14t.

Each test of a suite gets a new empty base and a fork of it, at the tid
0, as `self._storage`: `zoe.fork` makes the fork from the closed base,
and `zoe.Storage` opens the fork folder. Every record of the test lands
in the overlay, and each pack is the pack of an overlay. `open` opens the
same fork again.

The run collects the suites of `test_zodb_suites` unchanged, with its
skips and its checks:

- the storage suites: BasicStorage, MTStorage, Synchronization,
  ConflictResolution, PackableStorage, RevisionStorage, HistoryStorage,
  IteratorStorage, PersistentStorage, ReadOnlyStorage and
  TransactionalUndoStorage;
- the blob suite of ZODB for a blob storage, with recovery and undo. Each
  storage of the suite is a fork of an empty base of its own.

`test_zodb_suites` gives the reason of each skip, and of each part of
ZODB that the run does not collect.
"""

import importlib
import os
import unittest

import pytest
from suite_support import cases_and_layers
from test_zodb_suites import STORAGE_SUITES, UndoHelpers, check, name_of, run
from ZODB.tests import StorageTestBase

import zoe
import zoe.testing


def make_fork(path):
    """Make an empty base beside `path` and fork it into `path`."""
    base = f"{path}.base"
    zoe.Storage(base).close()
    zoe.fork(base, path)


class ForkTestCase(zoe.testing.StorageTestCase):
    """`StorageTestCase` on a fork of an empty base."""

    def setUp(self):
        # The base class makes a new temporary directory the current
        # directory.
        StorageTestBase.StorageTestBase.setUp(self)
        self._path = os.path.abspath("store")
        make_fork(self._path)
        self.open()
        assert self._storage.lastTransaction() == b"\0" * 8


def blob_fork(name, blob_dir):
    """Return the storage of the fork `name`, with the blob directory
    `blob_dir`. Make the fork of a new empty base first when `name` does
    not exist: a test of the suite can open one name again."""
    path = os.path.abspath(name)
    if not os.path.exists(path):
        make_fork(path)
    return zoe.Storage(path, blob_dir=blob_dir)


@pytest.mark.parametrize("module_name", sorted(STORAGE_SUITES))
def test_the_storage_suite_of_zodb_passes_on_a_fork(module_name):
    module = importlib.import_module(f"ZODB.tests.{module_name}")
    loader = unittest.defaultTestLoader
    suite = unittest.TestSuite()
    for class_name in STORAGE_SUITES[module_name]:
        tests = getattr(module, class_name)
        bases = (ForkTestCase, tests, UndoHelpers)
        case = type(f"ZoeFork{class_name}", bases, {})
        names = loader.getTestCaseNames(case)
        # The run collects the tests of ZODB unchanged.
        assert set(names) == set(loader.getTestCaseNames(tests))
        for name in names:
            assert getattr(case, name) is getattr(tests, name), name
        suite.addTests(loader.loadTestsFromTestCase(case))

    check(*run(suite))


def test_the_blob_suite_of_zodb_passes_on_a_fork():
    from ZODB.tests import testblob

    suite = testblob.storage_reusable_suite(
        "ZoeFork",
        blob_fork,
        test_blob_storage_recovery=True,
        test_packing=False,
        test_undo=True,
    )
    names = {name_of(test) for test, _ in cases_and_layers(suite)}
    assert "RecoveryBlobStorage.testSimpleBlobRecovery" in names
    assert "blob_transaction_txt" in names

    check(*run(suite))
