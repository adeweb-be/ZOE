"""The worker process of `just bench save`.

`shootout.save` starts one process for each command, gives it the job as JSON
on its standard input, and reads the answer as JSON from its standard output:

- `populate` fills the store with small objects;
- `commit` runs the commits. Each thread has a connection and a share of the
  objects of its own, so no commit has a conflict. The shares are mixed over
  the whole store.

The time of a commit is that of `commit()` alone. Before the first commit, a
thread loads each object that it will change, and the cache of its connection
keeps them all.

An object holds words of the source of zodbshootout, cut to its size, so it
compresses like text. The objects of zodbshootout itself hold about 2.8 KB
when a cell asks for 1 KB.
"""

import json
import random
import sys
import threading
import time

import transaction
import ZODB.config
from persistent.mapping import PersistentMapping
from zodbshootout.speedtest import SpeedTestData

# The key of the objects in the root.
KEY = "saves"
# The objects of one mapping, and of one commit of the population.
BLOCK = 1000
# The bytes of a record beside its text: its class and its keys.
OVERHEAD = 80


def _object(choose: random.Random, size: int) -> PersistentMapping:
    """Return a new object whose record has about size bytes."""
    # A word has more than four bytes on average.
    words = b" ".join(choose.choices(SpeedTestData._RANDOM_FILE_DATA, k=size // 4))
    return PersistentMapping(text=words[: size - OVERHEAD].decode(), changes=0)


def populate(config: str, objects: int, size: int) -> dict:
    """Fill a new store with objects of size bytes, in mappings of BLOCK."""
    db = ZODB.config.databaseFromString(config)
    choose = random.Random(0)
    manager = transaction.TransactionManager(explicit=True)
    conn = db.open(manager)
    manager.begin()
    conn.root()[KEY] = blocks = PersistentMapping()
    manager.commit()
    for begin in range(0, objects, BLOCK):
        manager.begin()
        numbers = range(begin, min(begin + BLOCK, objects))
        blocks[begin // BLOCK] = PersistentMapping(
            {number: _object(choose, size) for number in numbers}
        )
        manager.commit()
    conn.close()
    db.close()
    return {}


def commit(
    config: str,
    changed: int,
    commits: int,
    objects: int,
    pause: float,
    reader: bool,
    seed: int,
    threads: int,
) -> dict:
    """Run commits in each thread, each on `changed` objects at random places
    of the store, with a random pause after each one: from half of `pause`
    seconds to one and a half times it.

    Return the seconds of every commit, and the shortest time between the
    end of a commit and the start of the next one of its thread. With
    reader, the DB gets the reader of ZOE.
    """
    db = ZODB.config.databaseFromString(config)
    if reader:
        # Only a process of ZOE imports it.
        from zoe.reader import install

        install(db)
    db.setPoolSize(threads + 1)
    db.setCacheSize(2 * objects)
    ready = threading.Barrier(threads)
    seconds, pauses, errors = [], [], []

    def work(number: int) -> None:
        manager = transaction.TransactionManager(explicit=True)
        conn = db.open(manager)
        choose = random.Random(f"{seed} {number}")
        share = range(number, objects, threads)
        picks = [choose.sample(share, changed) for _ in range(commits)]
        waits = [pause * choose.uniform(0.5, 1.5) for _ in range(commits)]
        manager.begin()
        blocks = conn.root()[KEY]
        held = {at: blocks[at // BLOCK][at] for pick in picks for at in pick}
        for obj in held.values():
            obj["changes"]
        manager.commit()
        ready.wait()
        # The threads do not start together.
        time.sleep(pause * number / threads)
        end = None
        for pick, wait in zip(picks, waits, strict=True):
            manager.begin()
            objs = [held[at] for at in pick]
            for obj in objs:
                obj["changes"] += 1
            before = {obj._p_serial for obj in objs}
            begin = time.perf_counter()
            if end is not None:
                pauses.append(begin - end)
            manager.commit()
            end = time.perf_counter()
            seconds.append(end - begin)
            after = {obj._p_serial for obj in objs}
            if len(objs) != changed or len(after) != 1 or after & before:
                raise AssertionError(f"a commit did not change {changed} objects")
            time.sleep(wait)
        conn.close()

    def guarded(number: int) -> None:
        try:
            work(number)
        except BaseException as error:
            errors.append(error)
            ready.abort()

    workers = [threading.Thread(target=guarded, args=(n,)) for n in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    db.close()
    if errors:
        raise errors[0]
    return {"seconds": seconds, "shortest_pause": min(pauses, default=None)}


def main(command: str) -> None:
    job = json.load(sys.stdin)
    answer = {"populate": populate, "commit": commit}[command](**job)
    json.dump(answer, sys.stdout)


if __name__ == "__main__":
    main(sys.argv[1])
