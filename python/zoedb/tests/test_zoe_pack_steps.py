"""The steps of a pack of `zoe.Storage` (ADR 0066, section 8).

`zoe.Storage(path, pack_step=ROWS, pack_pause=MILLISECONDS)`, the keys
`pack-step` and `pack-pause` of the `<zoe>` section and their twins set the
steps of the packs that the open storage runs. A pack removes at most
`pack_step` rows in each step, then pauses `pack_pause` milliseconds, so
a pack of N old revisions in steps of 1 takes at least N pauses, and a
commit of another thread ends during the pack. The steps change no read: a
pack in steps of 1 gives the reads of a pack with the defaults. A step of 0
rows, a negative pause, a pause over 1,000 milliseconds and an int that 64
bits do not hold raise `ValueError`.
"""

import threading
import time

import pytest
import ZODB.config
from support import ZERO, commit_one, record
from ZODB.POSException import POSKeyError

import zoe

# The old revisions of the root that a pack removes.
REVISIONS = 10


def stanza(path, *lines):
    body = "".join(f"  {line}\n" for line in (f"path {path}", *lines))
    return f"%import zoe\n<zoe>\n{body}</zoe>\n"


def history(storage):
    """Commit REVISIONS + 1 revisions of the root. Return their tids."""
    tids = []
    serial = ZERO
    for number in range(REVISIONS + 1):
        serial = commit_one(storage, ZERO, serial, record(number))
        tids.append(serial)
    return tids


def pack(storage):
    """Pack `storage` at its last tid. Return the seconds that it took."""
    start = time.monotonic()
    storage.pack(time.time() + 3600, None)
    return time.monotonic() - start


def reads(storage, tids):
    """Return what the reads of the root give, an error as its class."""

    def read(tid):
        try:
            return storage.loadSerial(ZERO, tid)
        except POSKeyError:
            return POSKeyError

    return {
        "load": storage.load(ZERO)[0],
        "loadSerial": [read(tid) for tid in tids],
        "history": len(storage.history(ZERO, 100)),
        "len": len(storage),
    }


def test_a_pack_in_steps_of_one_gives_the_reads_of_a_pack_with_the_defaults(
    tmp_path,
):
    found = {}
    for name, options in [
        ("defaults", {}),
        ("steps", {"pack_step": 1, "pack_pause": 0}),
    ]:
        storage = zoe.Storage(str(tmp_path / name), **options)
        try:
            tids = history(storage)
            pack(storage)
            found[name] = reads(storage, tids)
        finally:
            storage.close()
    assert found["steps"] == found["defaults"]
    assert found["steps"]["load"] == record(REVISIONS)
    assert found["steps"]["loadSerial"][:-1] == [POSKeyError] * REVISIONS


def test_each_step_pauses_and_a_commit_ends_during_the_pack(tmp_path):
    storage = zoe.Storage(str(tmp_path / "store"), pack_step=1, pack_pause=100)
    try:
        tids = history(storage)
        other = storage.new_oid()
        packed = []
        thread = threading.Thread(target=lambda: packed.append(pack(storage)))
        thread.start()
        time.sleep(0.2)
        commit_one(storage, other, ZERO, record("other"))
        # The pack pauses 100 ms after each of its REVISIONS steps, so it
        # still runs when the commit ends.
        assert thread.is_alive()
        thread.join()
        assert packed[0] >= REVISIONS * 0.1
        assert storage.load(other)[0] == record("other")
        with pytest.raises(POSKeyError):
            storage.loadSerial(ZERO, tids[0])
    finally:
        storage.close()


@pytest.mark.parametrize("source", ["key", "twin"])
def test_the_keys_pack_step_and_pack_pause_and_their_twins(
    tmp_path, monkeypatch, source
):
    path = tmp_path / "store"
    if source == "key":
        config = stanza(path, "pack-step 1", "pack-pause 50")
    else:
        monkeypatch.setenv("ZOE_PACK_STEP", "1")
        monkeypatch.setenv("ZOE_PACK_PAUSE", "50")
        config = stanza(path)
    storage = ZODB.config.storageFromString(config)
    try:
        tids = history(storage)
        assert pack(storage) >= REVISIONS * 0.05
        with pytest.raises(POSKeyError):
            storage.loadSerial(ZERO, tids[0])
    finally:
        storage.close()


def test_a_step_of_no_row_and_a_negative_pause_raise_value_error(tmp_path):
    with pytest.raises(ValueError, match="pack_step"):
        zoe.Storage(str(tmp_path / "store"), pack_step=0)
    with pytest.raises(ValueError, match="pack_pause"):
        zoe.Storage(str(tmp_path / "store"), pack_pause=-1)
    for line in ["pack-step 0", "pack-step -1", "pack-pause -1"]:
        with pytest.raises(ValueError):
            ZODB.config.storageFromString(stanza(tmp_path / "other", line))


@pytest.mark.parametrize(
    "keyword, value",
    [
        ("pack_step", 0),
        ("pack_step", -1),
        ("pack_step", 2**64),
        ("pack_step", -(2**64)),
        ("pack_pause", -1),
        ("pack_pause", 1001),
        ("pack_pause", 2**64),
        ("pack_pause", -(2**64)),
    ],
)
def test_a_value_out_of_the_range_raises_value_error(tmp_path, keyword, value):
    path = tmp_path / "store"
    with pytest.raises(ValueError, match=keyword):
        zoe.Storage(str(path), **{keyword: value})
    assert not path.exists()


def test_the_longest_pause_is_1000_milliseconds(tmp_path, monkeypatch):
    zoe.Storage(str(tmp_path / "store"), pack_pause=1000).close()
    zoe.Storage(str(tmp_path / "store"), pack_step=2**64 - 1).close()
    config = stanza(tmp_path / "store", "pack-pause 1000")
    ZODB.config.storageFromString(config).close()
    with pytest.raises(ValueError):
        ZODB.config.storageFromString(stanza(tmp_path / "other", "pack-pause 1001"))
    monkeypatch.setenv("ZOE_PACK_PAUSE", "1001")
    with pytest.raises(ValueError):
        ZODB.config.storageFromString(stanza(tmp_path / "other"))
