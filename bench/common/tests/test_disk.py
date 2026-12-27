"""The reads that keep a disk awake."""

import os
import threading
import time

import pytest

from benchcommon import disk


@pytest.mark.skipif(not hasattr(os, "O_DIRECT"), reason="needs direct reads")
def test_the_disk_is_read_while_the_block_runs(tmp_path, monkeypatch):
    reads = []
    preadv = os.preadv

    def counted(descriptor, buffers, offset):
        reads.append(offset)
        return preadv(descriptor, buffers, offset)

    monkeypatch.setattr(os, "preadv", counted)
    threads = threading.active_count()
    with pytest.raises(KeyError), disk.awake(tmp_path):
        limit = time.monotonic() + 30
        while len(reads) < 5 and time.monotonic() < limit:
            time.sleep(0.01)
        raise KeyError
    done = len(reads)
    assert done >= 5
    assert all(offset % disk.BLOCK == 0 for offset in reads)
    assert max(reads) < (tmp_path / "awake").stat().st_size
    # The end of the block stops the reads, also after an error.
    assert threading.active_count() == threads
    time.sleep(0.05)
    assert len(reads) == done
