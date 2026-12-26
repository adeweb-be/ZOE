"""A disk that stays awake during a benchmark.

The SSD of a laptop goes into a power saving state in the pauses between the
commits, and then each commit also waits until it wakes up. The disk of a
busy server does not."""

import contextlib
import mmap
import os
import random
import threading
from collections.abc import Iterator
from pathlib import Path

BLOCK = 4 * 1024
BLOCKS = 4096


@contextlib.contextmanager
def awake(directory: Path) -> Iterator[None]:
    """Read 4 KB from the disk of `directory` each millisecond, past the
    cache of the system, while the block runs. Only Linux has such reads.
    The file `awake` stays in `directory` for the next block."""
    path = directory / "awake"
    if not path.exists():
        with path.open("wb") as file:
            file.write(os.urandom(BLOCKS * BLOCK))
            os.fsync(file.fileno())
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECT)
    stop = threading.Event()

    def read():
        # A direct read needs memory that starts at a page.
        page = mmap.mmap(-1, BLOCK)
        while not stop.wait(0.001):
            os.preadv(descriptor, [page], random.randrange(BLOCKS) * BLOCK)

    thread = threading.Thread(target=read)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        os.close(descriptor)
