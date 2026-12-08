"""Acceptance test of the forks of `zoe.testing` (ADR 0063, section 9).

`zoe.testing.fork(storage)` gives a fork of a `zoe.Storage` at its last
tid, which syncs no file and whose close removes its folder.
`zoe.testing.FORK_LAYER` runs each test on a fork of the store of the
layer. The tests check:

- a stack of three forks over an open store isolates each level: a commit
  at a level is not seen below it, and it is gone after the level closes;
- the store under the stack has the same bytes after the run, and the
  folders of the forks are gone;
- 200 forks made and closed one after the other stay under the bound of
  one fork of ADR 0063: the memory of one fork while it is open, 2.2 MB
  (section 9), also bounds the disk of one fork, about 2 MB (section
  "Consequences"). No folder of a fork stays, and the resident memory of
  the process grows by less than that bound;
- `FORK_LAYER` gives each test a store that holds the commits of the
  layer and none of another test, and never writes the store of the layer;
- a process that dies leaves its forks, and the first fork of a later
  process removes them.
"""

import gc
import hashlib
import os
import signal
import subprocess
import sys
import textwrap

import transaction
import ZODB
from persistent.mapping import PersistentMapping

import zoe
import zoe.testing

# The bound of one fork (ADR 0063): 2.2 MB of memory while it is open.
BOUND = 2_200_000
FORKS = 200
# The forks before the measure, so the first calls of the process do not
# count.
WARMUP = 20


def files(folder):
    """Return the hash of each file under `folder`, by path."""
    found = {}
    for top, _, names in os.walk(folder):
        for name in names:
            path = os.path.join(top, name)
            with open(path, "rb") as file:
                found[path] = hashlib.sha256(file.read()).hexdigest()
    return found


def size(folder):
    """Return the bytes of the files under `folder`."""
    total = 0
    for top, _, names in os.walk(folder):
        for name in names:
            total += os.path.getsize(os.path.join(top, name))
    return total


def resident():
    """Return the resident memory of the process, in bytes."""
    if sys.platform == "linux":
        with open("/proc/self/statm") as file:
            pages = int(file.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    out = subprocess.run(
        ["ps", "-o", "rss=", "-p", str(os.getpid())],
        capture_output=True,
        text=True,
        check=True,
    )
    return int(out.stdout) * 1024


def root_of(db):
    """Return the keys of the root of `db`, in a new transaction."""
    with db.transaction() as conn:
        return set(conn.root())


def commit(db, key):
    with db.transaction() as conn:
        conn.root()[key] = PersistentMapping(key=key)


def test_a_stack_of_three_forks_isolates_each_level(tmp_path):
    base = zoe.Storage(str(tmp_path / "base"))
    base_db = ZODB.DB(base)
    commit(base_db, "base")
    before = files(str(tmp_path / "base"))

    storages = [base]
    dbs = [base_db]
    for level in (1, 2, 3):
        storage = zoe.testing.fork(storages[-1])
        assert isinstance(storage, zoe.Storage)
        db = ZODB.DB(storage)
        commit(db, f"level {level}")
        storages.append(storage)
        dbs.append(db)
    folders = [storage.getName() for storage in storages[1:]]
    assert all(os.path.isdir(folder) for folder in folders)
    real = os.path.realpath(str(tmp_path / "base"))
    assert not any(folder.startswith(real + os.sep) for folder in folders)

    # Each level holds the commits of the levels below it and its own, and
    # no commit of a level above it.
    expected = ["base", "level 1", "level 2", "level 3"]
    for level, db in enumerate(dbs):
        assert root_of(db) == set(expected[: level + 1])

    # A commit after the fork of the level above stays out of that level.
    commit(dbs[1], "late")
    assert "late" not in root_of(dbs[2])
    assert "late" not in root_of(dbs[3])
    assert "late" not in root_of(dbs[0])

    # Each level closes from the top; its folder goes, and its commits are
    # gone: a new fork of the level below holds only the commits of that
    # level and of the levels below it.
    remain = {
        3: {"base", "level 1", "level 2"},
        2: {"base", "level 1", "late"},
        1: {"base"},
    }
    for level in (3, 2, 1):
        dbs.pop().close()
        storages.pop()
        assert not os.path.exists(folders[level - 1])
        below = zoe.testing.fork(storages[-1])
        db = ZODB.DB(below)
        assert root_of(db) == remain[level]
        db.close()
        assert not os.path.exists(below.getName())

    assert root_of(base_db) == {"base"}
    assert files(str(tmp_path / "base")) == before
    base_db.close()


def test_200_forks_one_after_the_other_stay_under_the_bound_of_one_fork(tmp_path):
    base = zoe.Storage(str(tmp_path / "base"))
    base_db = ZODB.DB(base)
    commit(base_db, "base")

    def one(number):
        storage = zoe.testing.fork(base)
        folder = storage.getName()
        db = ZODB.DB(storage)
        commit(db, f"fork {number}")
        disk = size(folder)
        db.close()
        assert not os.path.exists(folder)
        return folder, disk

    for number in range(WARMUP):
        one(number)
    gc.collect()
    start = resident()
    parents = set()
    largest = 0
    for number in range(FORKS):
        folder, disk = one(number)
        parents.add(os.path.dirname(folder))
        largest = max(largest, disk)
    gc.collect()
    growth = resident() - start
    print(f"{FORKS} forks: the resident memory grew by {growth} bytes")
    print(f"the largest fork held {largest} bytes on disk")

    assert largest < BOUND
    assert growth < BOUND
    # The forks of the process share one folder, and none stays in it.
    (parent,) = parents
    assert not [name for name in os.listdir(parent) if name.startswith("fork")]
    base_db.close()


def test_fork_layer_gives_each_test_the_commits_of_the_layer_and_none_of_another():
    layer = zoe.testing.FORK_LAYER
    layer.setUp()
    directory = layer._directory
    try:
        # A layer above commits its fixture through the database of the
        # layer.
        commit(layer.db, "fixture")
        store = layer.storage.getName()
        before = files(store)

        names = []
        for key in ("first test", "second test"):
            layer.testSetUp()
            try:
                db = ZODB.DB(None)
                assert isinstance(db.storage, zoe.Storage)
                names.append(db.storage.getName())
                assert root_of(db) == {"fixture"}
                commit(db, key)
                assert root_of(db) == {"fixture", key}
                # The test leaves its database open.
            finally:
                layer.testTearDown()
            assert not os.path.exists(names[-1])
        assert names[0] != names[1]

        assert root_of(layer.db) == {"fixture"}
        assert files(store) == before
    finally:
        layer.tearDown()
    assert not os.path.exists(directory)
    # A later commit does not reach the closed forks of the tests.
    transaction.commit()


CHILD = textwrap.dedent(
    """
    import os, signal, sys
    import zoe, zoe.testing

    base = zoe.Storage(sys.argv[1])
    forked = zoe.testing.fork(base)
    print(forked.getName(), flush=True)
    if sys.argv[2] == "die":
        os.kill(os.getpid(), signal.SIGKILL)
    forked.close()
    base.close()
    """
)


def run_child(tmp_path, store, how):
    environ = dict(os.environ, TMPDIR=str(tmp_path / "tmp"))
    return subprocess.run(
        [sys.executable, "-c", CHILD, str(tmp_path / store), how],
        capture_output=True,
        text=True,
        env=environ,
        timeout=120,
    )


def test_the_forks_of_a_process_that_dies_go_at_the_first_fork_of_the_next(
    tmp_path,
):
    (tmp_path / "tmp").mkdir()
    died = run_child(tmp_path, "first", "die")
    assert died.returncode == -signal.SIGKILL, died.stderr
    dead = died.stdout.strip()
    assert os.path.isdir(dead)
    folder = os.path.dirname(dead)

    done = run_child(tmp_path, "second", "close")
    assert done.returncode == 0, done.stderr
    assert not os.path.exists(dead)
    assert not os.path.exists(folder)
    # The process that ended removed its own folder of forks.
    assert not os.path.exists(os.path.dirname(done.stdout.strip()))
