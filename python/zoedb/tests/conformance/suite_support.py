"""The helpers that the conformance runs of ZODB's and ZEO's suites share.

pytest puts the directory of each test module on `sys.path`, so a module of
this directory imports this module as `suite_support`.

With `ZOE_TEST_ENCRYPTION=1`, the stores of the layers of `zoe.testing`
are encrypted (ADR 0065, D10). `cases_and_layers` then gives each test of
`plain_only` the layer `PLAIN_LAYER` too, so the test runs on plain stores.
`EXPECTED` lists the examples of a doctest that fail on an encrypted
store, `expected_lines` gives them for a test, and `expected_failure`
tells their failure.
"""

import contextlib
import doctest
import os
import re
import unittest

import zoe.testing


def defining_class(test):
    """Return the class that defines the method of test."""
    method = getattr(test, "_testMethodName", "runTest")
    for cls in type(test).__mro__:
        if method in vars(cls):
            return cls
    raise AssertionError(f"no class defines {test.id()}")


def name_of(test, strict=False):
    """Return the name of test in the lists of a run.

    A test method has the name of the class that defines it and its own
    name. A doctest has the end of its id, without a directory and without
    the part after its last ".". When no class defines the method, the
    name is the id of the test, or `strict` raises `AssertionError`.
    """
    if isinstance(test, doctest.DocTestCase):
        return test.id().rsplit("/", 1)[-1].rsplit(".", 1)[-1]
    if strict:
        return f"{defining_class(test).__name__}.{test._testMethodName}"
    method = getattr(test, "_testMethodName", "runTest")
    for cls in type(test).__mro__:
        if method in vars(cls):
            return f"{cls.__name__}.{method}"
    return test.id()


def class_of(test):
    """Return the name of the class of test."""
    return type(test).__name__


def cases_and_layers(suite, layers=()):
    """Yield each test of suite with the layers of the suites around it,
    the outer layer first. In an encrypted run, a test of `plain_only` gets
    `PLAIN_LAYER` last."""
    layer = getattr(suite, "layer", None)
    if layer is not None and layer not in layers:
        layers = layers + (layer,)
    if isinstance(suite, unittest.TestSuite):
        for item in suite:
            yield from cases_and_layers(item, layers)
    elif zoe.testing.encrypted() and plain_only(suite, layers):
        yield suite, layers + (PLAIN_LAYER,)
    else:
        yield suite, layers


# The tests that run on plain stores only in an encrypted run (ADR 0065,
# D10). An encrypted store refuses `--shared-blob-dir`. So a test that
# stores or loads a blob through a blob directory that a client and the
# server share fails on it: tests of ZEO's `BlobWritableCacheTests`, and
# tests of the blob suite of ZODB for ZEO's `create_storage_shared`, which
# run in the layer `ClientStorageSharedBlobsBlobTests`. ZEO's
# `checkStoreAndLoadBlob` compares the bytes of the blob file of the server
# with the blob. The other tests of these classes and of this layer run on
# encrypted stores. A name in `PLAIN_TESTS` is the class of the test and
# its method. `PLAIN_DOCTESTS` gives the doctests of a layer by their
# names, since the layer of a blob directory that is not shared holds
# doctests of the same names.
PLAIN_TESTS = {
    "BlobAdaptedFileStorageTests.checkStoreAndLoadBlob",
    "BlobWritableCacheTests.checkLoadBlob",
    "BlobWritableCacheTests.checkStoreBlob",
    "BlobWritableCacheTests.checkStoreBlob_wrong_partition",
    "ClientStorageSharedBlobsBlobUndoTests.testRedo",
    "ClientStorageSharedBlobsBlobUndoTests.testRedoOfCreation",
    "ClientStorageSharedBlobsBlobUndoTests.testUndo",
    "ClientStorageSharedBlobsBlobUndoTests.testUndoAfterConsumption",
    "ClientStorageSharedBlobsBlobUndoTests.testUndoWithoutPreviousVersion",
}
PLAIN_DOCTESTS = {
    "ClientStorageSharedBlobsBlobTests": {
        "blob_connection_txt",
        "blob_importexport_txt",
        "blob_transaction_txt",
        "commit_from_wrong_partition",
        "do_not_depend_on_cwd",
        "is_blob_record",
        "loadblob_tmpstore",
        "packing_with_uncommitted_data_non_undoing",
        "packing_with_uncommitted_data_undoing",
        "savepoint_cleanup",
        "savepoint_commits_without_invalidations_out_of_order",
        "savepoint_isolation",
        "test_blob_file_permissions",
    },
}


def plain_only(test, layers=()):
    """Tell if `test`, in `layers`, runs on plain stores only."""
    if isinstance(test, doctest.DocTestCase):
        return any(
            name_of(test) in PLAIN_DOCTESTS.get(getattr(layer, "__name__", None), ())
            for layer in layers
        )
    method = getattr(test, "_testMethodName", None)
    return f"{class_of(test)}.{method}" in PLAIN_TESTS


class PlainStores:
    """The layer of a test that runs on plain stores in an encrypted run.

    `testSetUp` turns `ZOE_TEST_ENCRYPTION` off for the test, and
    `testTearDown` gives it its value back. zope.testrunner names a layer
    by `__name__` and `__bases__`.
    """

    __name__ = "PLAIN_LAYER"
    __bases__ = ()

    def __init__(self):
        self._value = None

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def testSetUp(self):
        self._value = os.environ.pop("ZOE_TEST_ENCRYPTION", None)

    def testTearDown(self):
        if self._value is not None:
            os.environ["ZOE_TEST_ENCRYPTION"] = self._value
        self._value = None


PLAIN_LAYER = PlainStores()

# The examples of a doctest that fail on an encrypted store, by the name of
# the doctest and the line of the example (ADR 0065, D10). Each counts the
# savepoint directories in `blob_dir/tmp` and finds 0, because
# `temporaryDirectory()` is in the plain blob directory.
EXPECTED = {"blob_transaction_txt": {239, 262}}

# The source of each example of `EXPECTED`, with each run of white space as
# one space, and the end of its report when it finds 0.
SAVEPOINT_COUNT = (
    "len([name for name in os.listdir(os.path.join(blob_dir, 'tmp')) "
    "if name.startswith('savepoint')])"
)
FOUND_NONE = "Expected:\n    1\nGot:\n    0"

# A failed example in the report of a doctest: its line, its source, and
# what it expected and got, or the exception that it raised.
FAILED_EXAMPLE = re.compile(
    r'^File "[^"\n]*", line (\d+), in [^\n]*\nFailed example:\n(.*?)\n'
    r"((?:Expected:|Exception raised:).*?)\s*(?=^-{70}$|\Z)",
    re.MULTILINE | re.DOTALL,
)


def failed_examples(trace):
    """Return the failed examples in the trace of a doctest: for each line,
    the source of the example, with each run of white space as one space,
    and the end of its report."""
    return {
        int(line): (" ".join(source.split()), report)
        for line, source, report in FAILED_EXAMPLE.findall(trace)
    }


def expected_lines(test, layers=()):
    """Return the lines of the examples of `test` that fail as D10 says: in
    an encrypted run, outside `PLAIN_LAYER`. Return an empty set for any
    other test."""
    if not zoe.testing.encrypted() or PLAIN_LAYER in layers:
        return set()
    if not isinstance(test, doctest.DocTestCase):
        return set()
    return EXPECTED.get(name_of(test), set())


def expected_failure(test, trace, layers=()):
    """Tell if `test`, in `layers`, failed with `trace` as D10 says, and in
    nothing else: each example of `expected_lines` found no savepoint
    directory in `blob_dir/tmp`, and no other example failed."""
    lines = expected_lines(test, layers)
    failed = failed_examples(trace)
    return (
        bool(lines)
        and set(failed) == lines
        and all(failed[line] == (SAVEPOINT_COUNT, FOUND_NONE) for line in lines)
    )


def select(suite, ids):
    """Return the tests of suite with these ids, each with its layers."""
    found = [
        (test, layers) for test, layers in cases_and_layers(suite) if test.id() in ids
    ]
    assert sorted(test.id() for test, _ in found) == sorted(ids)
    return found


def run_under_zeo_layer(selected):
    """Run the tests under ZEO_LAYER and their own layers. Fail on a problem."""
    result = unittest.TestResult()
    started = []
    try:
        for test, layers in selected:
            layers = (zoe.testing.ZEO_LAYER, *layers)
            for layer in layers:
                if layer not in started:
                    layer.setUp()
                    started.append(layer)
            for layer in layers:
                if hasattr(layer, "testSetUp"):
                    layer.testSetUp()
            try:
                test.run(result)
            finally:
                for layer in reversed(layers):
                    if hasattr(layer, "testTearDown"):
                        layer.testTearDown()
    finally:
        for layer in reversed(started):
            layer.tearDown()
    problems = [
        f"{test.id()}\n{trace}" for test, trace in result.failures + result.errors
    ]
    problems += [f"{test.id()}: skipped: {why}" for test, why in result.skipped]
    problems += [
        f"{test.id()}: unexpected success" for test in result.unexpectedSuccesses
    ]
    assert not problems, "\n\n".join(problems)
    assert result.testsRun == len(selected)


@contextlib.contextmanager
def zeo_client_threads():
    """Record each network thread of ZEO's own client that starts."""
    from ZEO.asyncio.client import ClientThread

    started = []
    init = ClientThread.__init__

    def __init__(self, *args, **kw):
        started.append(type(self).__name__)
        init(self, *args, **kw)

    ClientThread.__init__ = __init__
    try:
        yield started
    finally:
        ClientThread.__init__ = init
