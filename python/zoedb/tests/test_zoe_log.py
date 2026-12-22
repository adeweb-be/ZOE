"""Tests of the log lines of `zoe.Storage`.

The events of the core reach `logging` under `zoe.core`, through the queue
of the extension and its thread `zoe-log`:

- an open that cuts a damaged last entry of the write-ahead log logs the
  lost commits at ERROR, with the path of the store, before it returns;
- an event reaches its logger with no later call of the application, and
  a handler can call the storage;
- one thread serves the storages of the process: it starts at an open,
  never at the import, and ends after the last close;
- a close, a fork, a stop at SIGTERM and the exit of the interpreter do
  not hang with lines in the queue, and no line is lost.

The event of these tests is a WARNING of the core: a conflict reads the
merge policy, and the policy of the test is of another class. Each new
serial of the policy gives one more line. Most tests run a child
interpreter, because the queue and its thread belong to the process.
"""

import logging
import os
import signal
import textwrap

import pytest
from support import wait_for
from test_zoe_signals import FREE_THREADED, Child

import zoe

# What the core logs for the policy of the tests.
WARNING = "zoe.core WARNING the merge policy does not read"

# The start of each child, after the start of `Child`. `warn` makes the core
# log one WARNING. The filter `hold` stops the thread of the log lines in
# application code, with no lock of `logging` held, until `release`.
START = """
import atexit
import logging

import transaction
import ZODB
import zoe
from persistent.mapping import PersistentMapping
from ZODB.POSException import ConflictError, StorageError

core = logging.getLogger("zoe.core")
blocked = threading.Event()
release = threading.Event()


class Print(logging.Handler):
    def emit(self, record):
        print(record.name, record.levelname, record.getMessage(), flush=True)


def hold(record):
    blocked.set()
    release.wait()
    return True


def log_threads():
    return [t for t in threading.enumerate() if t.name == "zoe-log"]


def open_database(path):
    db = ZODB.DB(zoe.Storage(path))
    with db.transaction() as connection:
        connection.root()["zoe.merge_policy"] = PersistentMapping(changes=0)
        connection.root()["item"] = PersistentMapping()
    return db


def warn(db):
    with db.transaction() as connection:
        connection.root()["zoe.merge_policy"]["changes"] += 1
    managers = [transaction.TransactionManager() for _ in range(2)]
    connections = [db.open(manager) for manager in managers]
    for value, connection in enumerate(connections):
        connection.root()["item"]["value"] = value
    managers[0].commit()
    try:
        managers[1].commit()
    except ConflictError:
        managers[1].abort()
    else:
        raise AssertionError("no conflict")
    for connection in connections:
        connection.close()


def fill_the_queue(db):
    # The thread holds the first line, and the queue the second one.
    core.addFilter(hold)
    core.addHandler(Print())
    warn(db)
    blocked.wait()
    warn(db)


"""


def child_of(code, *args):
    """Run `code` after START in a child interpreter."""
    flags = ("-X", "gil=0") if FREE_THREADED else ()
    return Child(START + textwrap.dedent(code), *args, flags=flags)


def expect_warnings(child, count):
    for _ in range(count):
        line = child.next_line()
        assert line.startswith(WARNING), line


def damage_last_entry(store):
    """Change one byte of the body of the last entry of the write-ahead log
    of `store`. The header of the entry still passes its checksum."""
    entries = []
    for path in (store / "wal").glob("*.wal"):
        data = path.read_bytes()
        in_use = int.from_bytes(data[12:16], "little") == 1
        at = 32
        while in_use and data[at : at + 4] == b"ZWAL":
            length = int.from_bytes(data[at + 8 : at + 16], "little")
            last_tid = int.from_bytes(data[at + 32 : at + 40], "little")
            entries.append((last_tid, path, at + 56))
            # Each entry starts at a multiple of 8.
            at = (at + 56 + length + 7) // 8 * 8
    _, path, body = max(entries)
    with open(path, "r+b") as file:
        file.seek(body)
        byte = file.read(1)[0]
        file.seek(body)
        file.write(bytes([byte ^ 0xFF]))


def test_the_open_logs_the_commits_that_it_cut_before_it_returns(tmp_path, caplog):
    store = tmp_path / "store"
    child = child_of(
        """
        db = open_database(sys.argv[1])
        print(db.storage.lastTransaction().hex())
        with db.transaction() as connection:
            connection.root()["item"]["value"] = 1
        print(db.storage.lastTransaction().hex(), flush=True)
        # A crash: the last commit is in the write-ahead log only.
        os._exit(0)
        """,
        store,
    )
    kept, lost = child.next_line(), child.next_line()
    assert child.wait() == 0, child.stderr()
    damage_last_entry(store)

    def errors(logger):
        return [
            record.getMessage()
            for record in caplog.records
            if record.name == logger and record.levelno == logging.ERROR
        ]

    storage = zoe.Storage(str(store))
    try:
        assert errors("zoe.storage") == [
            f"{os.path.realpath(store)}: the open cut the damaged last entry of the "
            f"write-ahead log: the commits after {kept} up to {lost} are lost"
        ]
        assert storage.lastTransaction().hex() == kept
        wait_for(lambda: errors("zoe.core"), "the line of the core")
    finally:
        storage.close()


def test_an_event_reaches_its_logger_and_a_handler_can_call_the_storage(tmp_path):
    child = child_of(
        """
        class Commit(Print):
            def emit(self, record):
                with db.transaction() as connection:
                    connection.root()["logged"] = record.getMessage()
                super().emit(record)

        db = open_database(sys.argv[1])
        core.addHandler(Commit())
        warn(db)
        # No call of the storage from here.
        wait_for_the_test()
        db.close()
        """,
        tmp_path / "store",
    )
    expect_warnings(child, 1)
    child.close_stdin()
    assert child.wait() == 0, child.stderr()


def test_one_thread_runs_from_the_first_open_to_the_last_close(tmp_path):
    child = child_of(
        """
        print("import", len(log_threads()))
        first, second = zoe.Storage(sys.argv[1]), zoe.Storage(sys.argv[2])
        [thread] = log_threads()
        first.close()
        print("one store", thread.is_alive())
        second.close()
        thread.join(60)
        print("no store", thread.is_alive())
        third = zoe.Storage(sys.argv[1])
        print("open again", len(log_threads()))
        third.close()
        """,
        tmp_path / "first",
        tmp_path / "second",
    )
    child.expect("import 0")
    child.expect("one store True")
    child.expect("no store False")
    child.expect("open again 1")
    assert child.wait() == 0, child.stderr()


def test_a_close_does_not_wait_for_a_handler(tmp_path):
    child = child_of(
        """
        db = open_database(sys.argv[1])
        fill_the_queue(db)
        db.close()
        print("closed", flush=True)
        release.set()
        """,
        tmp_path / "store",
    )
    child.expect("closed")
    # The exit waits for the lines.
    expect_warnings(child, 2)
    assert child.wait() == 0, child.stderr()


def test_the_exit_logs_the_queue_of_an_open_storage(tmp_path):
    child = child_of(
        """
        db = open_database(sys.argv[1])
        fill_the_queue(db)
        # `atexit` runs the last hook first: this one runs before the hook of
        # the extension.
        atexit.register(release.set)
        """,
        tmp_path / "store",
    )
    expect_warnings(child, 2)
    assert child.wait() == 0, child.stderr()


def test_the_exit_ends_when_the_application_never_takes_the_line(tmp_path):
    child = child_of(
        """
        db = open_database(sys.argv[1])
        fill_the_queue(db)
        print("exit", flush=True)
        """,
        tmp_path / "store",
    )
    child.expect("exit")
    assert child.wait() == 0, child.stderr()


def test_a_fork_with_lines_in_the_queue(tmp_path):
    child = child_of(
        """
        db = open_database(sys.argv[1])
        fill_the_queue(db)
        pid = os.fork()
        if pid == 0:
            core.removeFilter(hold)
            print("fork", len(log_threads()), flush=True)
            other = open_database(sys.argv[2])
            warn(other)
            [thread] = log_threads()
            other.close()
            thread.join(60)
            print("fork ends", thread.is_alive(), flush=True)
            os._exit(0)
        print("status", os.waitpid(pid, 0)[1], flush=True)
        release.set()
        db.close()
        """,
        tmp_path / "store",
        tmp_path / "other",
    )
    child.expect("fork 0")
    # The child of the fork logs its own line, and none of its parent.
    expect_warnings(child, 1)
    child.expect("fork ends False")
    child.expect("status 0")
    expect_warnings(child, 2)
    assert child.wait() == 0, child.stderr()


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP])
def test_a_stop_by_a_signal_logs_the_queue(tmp_path, signum):
    child = child_of(
        """
        db = open_database(sys.argv[1])
        fill_the_queue(db)
        ready()
        # The signal closes the store. Then the process waits for the lines.
        while True:
            try:
                db.storage.lastTransaction()
            except StorageError:
                break
            time.sleep(0.01)
        release.set()
        wait_for_the_test()
        """,
        tmp_path / "store",
    )
    child.expect("ready")
    child.send(signum)
    expect_warnings(child, 2)
    assert child.wait() == -signum, child.stderr()
