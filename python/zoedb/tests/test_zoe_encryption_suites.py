"""Acceptance test of the suites of ZODB on an encrypted `zoe.Storage`
(ADR 0065, section 8 and D10).

- With `ZOE_TEST_ENCRYPTION=1`, `zoe.testing.STORAGE_LAYER` gives each
  store that the process opens a key made at run time, and a plain blob
  directory outside the store folders.
- ZODB's BasicStorage, RevisionStorage and PackableStorage suites and its
  blob suite run on encrypted stores. Each test passes, except the two
  examples of `blob_transaction.txt` that D10 lists, at its lines 239 and
  262: they count the savepoint directories in `blob_dir/tmp`, and
  `temporaryDirectory()` is in the plain blob directory.
- At each close of a store, `zoe.testing.plain_bytes` scans every file of
  its folder and of its blob directory: none holds a pickle or a blob that
  the run gave the store.

The run is on CPython 3.13 only.
"""

import doctest
import os
import re
import sys
import unittest

import pytest

import zoe
import zoe.testing

pytestmark = [
    pytest.mark.usefixtures("no_zoe_environment"),
    pytest.mark.skipif(
        sys.version_info[:2] != (3, 13) or not sys._is_gil_enabled(),
        reason="the suites on an encrypted store run on CPython 3.13",
    ),
]

# The storage suites of ZODB: each module and its test classes.
SUITES = {
    "BasicStorage": ["BasicStorage"],
    "RevisionStorage": ["RevisionStorage"],
    "PackableStorage": ["PackableStorage"],
}

# The examples of `blob_transaction.txt` that fail on an encrypted store,
# by line: they count the savepoint directories in `blob_dir/tmp` and find
# 0, because `temporaryDirectory()` is in the plain blob directory.
EXPECTED_LINES = {239, 262}

# The shortest pickle and blob that the scan looks for. A shorter one can
# be in a file by chance.
SHORTEST_PICKLE = 16
SHORTEST_BLOB = 8

# The pickles and the blobs that the run gave the stores.
GIVEN = {"pickles": set(), "blobs": set()}

# The files that held a pickle or a blob of the run in plain bytes.
FOUND = []

# The folders that the scan read.
SCANNED = []


def keep(kind, data, shortest):
    """Keep `data` as a needle of the scan, when it is long enough and is
    not one byte repeated."""
    if data is not None and len(data) >= shortest and len(set(data)) > 1:
        GIVEN[kind].add(bytes(data))


class Recorded(zoe.Storage):
    """A `zoe.Storage` that keeps each pickle and each blob that it gets,
    and scans its folders at its close."""

    def __init__(self, path, **options):
        super().__init__(path, **options)
        self._folders = [os.path.abspath(path), self._blob_dir]

    def store(self, oid, serial, data, version, transaction):
        keep("pickles", data, SHORTEST_PICKLE)
        return super().store(oid, serial, data, version, transaction)

    def restore(self, oid, serial, data, version, prev_txn, transaction):
        keep("pickles", data, SHORTEST_PICKLE)
        return super().restore(oid, serial, data, version, prev_txn, transaction)

    def storeBlob(self, oid, serial, data, blobfilename, version, transaction):
        keep("pickles", data, SHORTEST_PICKLE)
        with open(blobfilename, "rb") as f:
            keep("blobs", f.read(), SHORTEST_BLOB)
        return super().storeBlob(oid, serial, data, blobfilename, version, transaction)

    def restoreBlob(self, oid, serial, data, blobfilename, prev_txn, transaction):
        keep("pickles", data, SHORTEST_PICKLE)
        with open(blobfilename, "rb") as f:
            keep("blobs", f.read(), SHORTEST_BLOB)
        return super().restoreBlob(
            oid, serial, data, blobfilename, prev_txn, transaction
        )

    def close(self):
        super().close()
        needles = GIVEN["pickles"] | GIVEN["blobs"]
        for folder in self._folders:
            if folder is not None and os.path.isdir(folder):
                SCANNED.append(folder)
                FOUND.extend(zoe.testing.plain_bytes(folder, needles))


class EncryptedCase(zoe.testing.StorageTestCase):
    """The storage suites on an encrypted `Recorded` storage."""

    def open(self, read_only=False):
        self._storage = Recorded(self._path, read_only=read_only)


def cases(suite):
    """Yield each test of `suite`."""
    if isinstance(suite, unittest.TestSuite):
        for item in suite:
            yield from cases(item)
    else:
        yield suite


def run(suite):
    """Run `suite` under `STORAGE_LAYER`. Return the result."""
    layer = zoe.testing.STORAGE_LAYER
    result = unittest.TestResult()
    layer.setUp()
    try:
        assert os.environ.get("ZOE_ENCRYPTION_KEY"), "the layer gives no key"
        assert os.environ.get("ZOE_PLAIN_BLOB_DIR"), "no plain blob directory"
        for test in cases(suite):
            layer.testSetUp()
            try:
                test.run(result)
            finally:
                layer.testTearDown()
    finally:
        layer.tearDown()
    assert "ZOE_ENCRYPTION_KEY" not in os.environ, "the layer keeps its key"
    return result


def failed_lines(trace):
    """Return the lines of `blob_transaction.txt` whose examples failed in
    the trace of a doctest."""
    found = re.findall(r'blob_transaction\.txt", line (\d+), in ', trace)
    return {int(line) for line in found}


@pytest.fixture
def encrypted(monkeypatch):
    """Turn on the encryption of the test stores, and reset the needles."""
    monkeypatch.setenv("ZOE_TEST_ENCRYPTION", "1")
    for kept in GIVEN.values():
        kept.clear()
    FOUND.clear()
    SCANNED.clear()


def check_scan():
    """Check that the scans read folders, had needles, and found none."""
    assert SCANNED, "no store closed"
    assert GIVEN["pickles"], "the run gave no pickle"
    assert not FOUND, f"plain bytes in {sorted(set(FOUND))[:10]}"


@pytest.mark.parametrize("module_name", sorted(SUITES))
def test_a_storage_suite_of_zodb_passes_on_an_encrypted_store(
    encrypted, module_name
):
    module = __import__(f"ZODB.tests.{module_name}", fromlist=["_"])
    loader = unittest.defaultTestLoader
    suite = unittest.TestSuite()
    for class_name in SUITES[module_name]:
        tests = getattr(module, class_name)
        case = type(f"Encrypted{class_name}", (EncryptedCase, tests), {})
        suite.addTests(loader.loadTestsFromTestCase(case))
    result = run(suite)
    problems = [f"{t.id()}\n{trace}" for t, trace in result.failures + result.errors]
    assert not problems, "\n\n".join(problems)
    assert result.testsRun > 0
    check_scan()


def test_the_blob_suite_of_zodb_passes_on_an_encrypted_store_but_two_examples(
    encrypted,
):
    from ZODB.tests import testblob

    suite = testblob.storage_reusable_suite(
        "Encrypted",
        lambda name, blob_dir: Recorded(name, blob_dir=blob_dir),
        test_blob_storage_recovery=True,
        test_packing=False,
        test_undo=True,
    )
    result = run(suite)
    problems = []
    expected = []
    for test, trace in result.failures + result.errors:
        is_doctest = isinstance(test, doctest.DocTestCase)
        if is_doctest and test.id().endswith("blob_transaction_txt"):
            expected.append(failed_lines(trace))
        else:
            problems.append(f"{test.id()}\n{trace}")
    assert not problems, "\n\n".join(problems)
    assert expected == [EXPECTED_LINES], expected
    assert GIVEN["blobs"], "the run gave no blob"
    check_scan()
