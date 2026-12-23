"""The benchmark of a failover: the time without a leader, and the commits
that remain (ADR 0075, sections 6 and 8).

`run` starts a pair of servers for each end of a leader and returns one
result document. `report` prints its rows.

Two clients know the addresses of both servers and commit all the time, each
one to an object of its own: the native client, and the stock
`ZEO.ClientStorage`. Each round ends the leader, promotes the standby with
`zoe admin promote`, and waits for the first commit of each client on the new
leader. Then the old leader starts again and follows, and the next round
begins when the pair is in sync, with the roles changed.

The ends of a leader:

- `kill`: its process ends, and the kernel closes its connections.
- `gone`: its host is gone, and its connections stay open and silent.
- `switchover`: nothing ends. The leader gives the lead away.

Each client keeps the tid and the data of each commit that it got a reply
for. After each round, the new leader must hold all of them.
"""

import contextlib
import datetime
import logging
import shutil
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import NamedTuple, TextIO

from shootout import environment
from shootout.pair import CAN_VANISH, POLL, TIMEOUT, Address, Pair

SCHEMA_VERSION = 1
KILL, GONE, SWITCHOVER = "kill", "gone", "switchover"
# The ends of a leader that this platform can make.
ENDS = (KILL, GONE, SWITCHOVER) if CAN_VANISH else (KILL, SWITCHOVER)
CLIENTS = ("native", "zeo")
ROUNDS = 5
# The longest time that a round waits for the first commit of a client, in
# seconds.
WAIT = 30.0
# The time between two commits of a client, and between two tries, in
# seconds. It bounds the precision of the time of a first commit.
PAUSE = 0.01
# The commits of each client before the end of a leader.
BEFORE = 10


class Commit(NamedTuple):
    """A commit that a client got a reply for."""

    at: float
    tid: bytes
    data: bytes


class Client(threading.Thread):
    """An application that adds 1 to the object `oid`, again and again.
    After an error, it loads the object again, as an application does."""

    def __init__(self, kind: str, storage, oid: bytes):
        super().__init__(daemon=True)
        self.kind = kind
        self.storage = storage
        self.oid = oid
        self.acknowledged: list[Commit] = []
        self._error: Exception | None = None
        self._stopping = threading.Event()

    def run(self) -> None:
        from ZODB.POSException import POSError

        try:
            while not self._stopping.wait(PAUSE):
                with contextlib.suppress(POSError):
                    self._commit()
        except Exception as error:
            self._error = error

    def _commit(self) -> None:
        data, serial = self.storage.load(self.oid)
        data = b"%d" % (int(data) + 1)
        tid = commit(self.storage, [(self.oid, serial, data)])
        self.acknowledged.append(Commit(time.monotonic(), tid, data))

    def check(self) -> None:
        """Raise the error that ended the client."""
        if self._error is not None:
            raise RuntimeError(f"the client {self.kind} stopped") from self._error

    def goes_on(self) -> None:
        """Wait until the client has more commits."""
        enough = len(self.acknowledged) + BEFORE
        deadline = time.monotonic() + TIMEOUT
        while len(self.acknowledged) < enough:
            self.check()
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"the client {self.kind} made no {BEFORE} commits in "
                    f"{TIMEOUT:.0f} s on a pair in sync"
                )
            time.sleep(POLL)

    def first_after(
        self, start: int, ended: float, last: bytes, deadline: float
    ) -> dict:
        """Wait for the first commit on the new leader: one after the time
        `ended` and after `last`, the last tid of the old leader. The search
        begins at the commit `start`. Return its time after `ended`, and its
        time after the commit before it, or None for both at `deadline`."""
        while True:
            self.check()
            # The clock comes first, so a commit just before the deadline
            # counts.
            late = time.monotonic() > deadline
            for n in range(start, len(self.acknowledged)):
                found = self.acknowledged[n]
                if found.at > deadline:
                    break
                if found.at >= ended and found.tid > last:
                    before = self.acknowledged[n - 1].at
                    return {
                        "first_commit_seconds": found.at - ended,
                        "gap_seconds": found.at - before,
                    }
                start = n + 1
            if late:
                return {"first_commit_seconds": None, "gap_seconds": None}
            time.sleep(POLL / 10)

    def stop(self) -> None:
        self._stopping.set()
        self.join(TIMEOUT)
        if self.is_alive():
            raise RuntimeError(f"the client {self.kind} hangs")
        self.storage.close()


def commit(storage, stores: list[tuple[bytes, bytes, bytes]]) -> bytes:
    """Commit `stores`, each an oid, its serial and its data, in one
    transaction. Return the tid."""
    from ZODB.Connection import TransactionMetaData

    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    try:
        for oid, serial, data in stores:
            storage.store(oid, serial, data, "", txn)
        storage.tpc_vote(txn)
        return storage.tpc_finish(txn)
    except BaseException:
        storage.tpc_abort(txn)
        raise


def connect(kind: str, addresses: list[Address]):
    """Open the client `kind` on the first of `addresses` that takes it."""
    if kind == "native":
        import zoe.zeo

        return zoe.zeo.ClientStorage(addresses, native=True, wait_timeout=TIMEOUT)
    from ZEO.ClientStorage import ClientStorage

    return ClientStorage(addresses, wait_timeout=TIMEOUT)


def lost(address: Address, clients: list[Client]) -> list[str]:
    """Return the tid of each acknowledged commit of `clients` that the
    server at `address` does not hold."""
    from ZODB.POSException import POSKeyError

    missing = []
    # A new client has an empty cache, so the server gives each record.
    with contextlib.closing(connect("zeo", [address])) as reader:
        for client in clients:
            for _, tid, data in list(client.acknowledged):
                try:
                    held = reader.loadSerial(client.oid, tid) == data
                except POSKeyError:
                    held = False
                if not held:
                    missing.append(tid)
    return [f"0x{tid.hex()}" for tid in sorted(missing)]


def run(
    ends: tuple[str, ...] = ENDS,
    rounds: int = ROUNDS,
    wait: float = WAIT,
    workdir: Path | None = None,
    machine: str | None = None,
) -> dict:
    """Run `rounds` rounds for each of `ends`, and return the result
    document. A round with a lost commit is the last one. The run then keeps
    its directory, as after an error, with the stores and the logs of the
    servers."""
    workdir = Path(workdir or tempfile.gettempdir())
    workdir.mkdir(parents=True, exist_ok=True)
    started = datetime.datetime.now(datetime.UTC)
    root = Path(tempfile.mkdtemp(prefix="failover-", dir=workdir))
    rows = []
    try:
        for end in ends:
            directory = root / end
            directory.mkdir()
            print(f"== {end}", flush=True)
            done = _rounds(end, directory, rounds, wait)
            rows.append({"end": end, "summary": summary(done), "rounds": done})
            if done[-1]["lost"]:
                break
    except BaseException:
        print(f"the stores and the logs are in {root}", file=sys.stderr)
        raise
    if rows[-1]["rounds"][-1]["lost"]:
        print(f"the stores and the logs are in {root}", file=sys.stderr)
    else:
        shutil.rmtree(root)
    head = environment.header(
        SCHEMA_VERSION,
        workdir,
        machine,
        environment.software(("ZEO", "ZODB", "zoedb")),
        started,
        rounds=rounds,
        wait_seconds=wait,
    )
    return head | {"rows": rows}


def _rounds(end: str, directory: Path, rounds: int, wait: float) -> list[dict]:
    """Run the rounds of `end` on a new pair in `directory`."""
    import zoe
    from ZODB.utils import p64

    # The clients log each connection that they lose.
    log = logging.FileHandler(directory / "clients.log")
    log.setFormatter(logging.Formatter("%(asctime)s %(name)s %(message)s"))
    logging.getLogger().addHandler(log)
    pair = Pair(directory, relayed=end == GONE)
    clients: list[Client] = []
    done: list[dict] = []
    try:
        with contextlib.closing(zoe.Storage(str(pair.leader.path))) as store:
            new = [(p64(n), p64(0), b"0") for n in range(len(CLIENTS) + 1)]
            commit(store, new)
        pair.start()
        for n, kind in enumerate(CLIENTS, 1):
            client = Client(kind, connect(kind, pair.addresses), p64(n))
            clients.append(client)
            client.start()
        for number in range(1, rounds + 1):
            done.append(_round(end, pair, clients, wait))
            print(line(number, done[-1]), flush=True)
            if done[-1]["lost"]:
                break
            if done[-1]["stopped"]:
                pair.replace_standby()
        for client in clients:
            client.stop()
    finally:
        pair.close()
        logging.getLogger().removeHandler(log)
        log.close()
    return done


def _round(end: str, pair: Pair, clients: list[Client], wait: float) -> dict:
    """End the leader of `pair`, a pair in sync, and promote its standby.
    Return the round, with the old leader back as the standby."""
    for client in clients:
        client.goes_on()
    starts = [len(client.acknowledged) for client in clients]
    ended = time.monotonic()
    if end == KILL:
        pair.leader.kill()
    elif end == GONE:
        pair.leader.vanish()
    reply, refusals = pair.standby.promote(leader_is_stopped=end != SWITCHOVER)
    promoted = time.monotonic()
    pair.swap()
    last = bytes.fromhex(reply["storages"][0]["last_tid"].removeprefix("0x"))
    if end == SWITCHOVER:
        # The old leader follows by itself, while the clients connect again.
        stopped, returned = _settled(pair, promoted)
    firsts = {
        client.kind: client.first_after(start, ended, last, ended + wait)
        for client, start in zip(clients, starts, strict=True)
    }
    if end != SWITCHOVER:
        began = time.monotonic()
        pair.standby.come_back(pair.leader)
        stopped, returned = _settled(pair, began)
    seconds = [first["first_commit_seconds"] for first in firsts.values()]
    return {
        "term": reply["term"],
        "promoted_seconds": promoted - ended,
        "refusals": refusals,
        "first_commit_seconds": min(
            (s for s in seconds if s is not None), default=None
        ),
        "clients": firsts,
        "returned_seconds": returned,
        "stopped": stopped,
        "acknowledged": sum(len(client.acknowledged) for client in clients),
        "lost": lost(pair.leader.address, clients),
    }


def _settled(pair: Pair, began: float) -> tuple[str | None, float | None]:
    """Wait until the old leader of `pair` is the standby in sync. Return
    None and the time since `began`, or the reason why it stopped and
    None."""
    if stopped := pair.settle():
        return stopped, None
    return None, time.monotonic() - began


def summary(rounds: list[dict]) -> dict:
    """Return the numbers of the rounds of one end."""
    of = {
        name: spread([each[name] for each in rounds])
        for name in ("promoted_seconds", "first_commit_seconds", "returned_seconds")
    }
    return of | {
        "refusals": sum(len(each["refusals"]) for each in rounds),
        "clients": {
            kind: {
                name: spread([each["clients"][kind][name] for each in rounds])
                for name in ("first_commit_seconds", "gap_seconds")
            }
            for kind in CLIENTS
        },
    }


def spread(values: list[float | None]) -> dict:
    """Return the median, the lowest and the highest of the numbers of
    `values`, and how many of `values` are None."""
    numbers = [value for value in values if value is not None]
    return {
        "median": statistics.median(numbers) if numbers else None,
        "low": min(numbers, default=None),
        "high": max(numbers, default=None),
        "missing": len(values) - len(numbers),
    }


def line(number: int, done: dict) -> str:
    """Return the line of one round."""
    parts = [f"round {number}: promoted after {_seconds(done['promoted_seconds'])}"]
    if done["refusals"]:
        parts[0] += f" and {len(done['refusals'])} refusals"
    for kind, first in done["clients"].items():
        parts.append(f"{kind} commits after {_seconds(first['first_commit_seconds'])}")
    if done["stopped"]:
        parts.append(f"the old leader stopped: {done['stopped']}")
    else:
        parts.append(f"in sync again after {_seconds(done['returned_seconds'])}")
    return ", ".join(parts)


def _seconds(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f} s"


ROW = "{:<11} {:<28} {:>8} {:>8} {:>8} {:>8}"


def report(result: dict, out: TextIO) -> int:
    """Print the rows of `result`. Return 1 when an acknowledged commit is
    lost, and name its tid."""
    print(ROW.format("end", "seconds", "median", "low", "high", "missing"), file=out)
    missing: list[str] = []
    for row in result["rows"]:
        of = row["summary"]
        numbers = {
            "to the promotion": of["promoted_seconds"],
            "to the first commit": of["first_commit_seconds"],
        }
        for kind, client in of["clients"].items():
            numbers[f"to the first of {kind}"] = client["first_commit_seconds"]
            numbers[f"without a commit, {kind}"] = client["gap_seconds"]
        numbers["to a standby in sync"] = of["returned_seconds"]
        for name, each in numbers.items():
            values = [
                _seconds(each[key])[:-2] or "-" for key in ("median", "low", "high")
            ]
            print(ROW.format(row["end"], name, *values, each["missing"]), file=out)
        for each in row["rounds"]:
            missing += each["lost"]
    if missing:
        print(
            f"{len(missing)} acknowledged commits are lost: {', '.join(missing)}",
            file=sys.stderr,
        )
        return 1
    return 0
