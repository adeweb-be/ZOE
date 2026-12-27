"""A run copies the store of the fixture in full and syncs the copy to the
disk before its server starts. So the kernel writes no page of the copy
during the warmup or the steps, where it would compete with the syncs of
the commits.

    just bench plone test bench/plone/tests/test_store_sync.py
"""

import json
import os
import shutil
import subprocess
import sys

import pytest
from manifests import write_like_the_build

from plonebench import corpus, fixture, runner, stack

BLOCK = 4096
FILES = (
    "filestorage/Data.fs",
    "filestorage/Data.fs.index",
    "blobstorage/0x00/0x01/0x0000000000000001.blob",
    "zoe/zoe.redb",
    "zoe/blobs/0x00/0x01/0x0000000000000001.blob",
)


def make_store(directory):
    for name in FILES:
        path = directory / "store" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(os.urandom(BLOCK))
    return directory


def files(path):
    return sorted(str(p.relative_to(path)) for p in path.rglob("*") if p.is_file())


def parts(name):
    return ("filestorage", "blobstorage") if name == "zeo" else ("zoe",)


@pytest.mark.parametrize("name", ["zeo", "zoe-native"])
def test_a_restore_syncs_the_whole_copy(tmp_path, monkeypatch, name):
    source = make_store(tmp_path / "fixture")
    synced = []
    monkeypatch.setattr(stack, "sync_files", lambda path: synced.append(files(path)))
    record = {}
    store = fixture.restore(source, stack.STACKS[name], tmp_path / "run", record)
    copied = [f for f in sorted(FILES) if f.startswith(parts(name))]
    assert store == tmp_path / "run" / "store"
    assert files(store) == copied
    for path in copied:
        assert (store / path).read_bytes() == (source / "store" / path).read_bytes()
    # One sync, after the copy of every file.
    assert synced == [copied]
    assert record["bytes"] == BLOCK * len(copied)
    assert record["copy_seconds"] >= 0 and record["sync_seconds"] >= 0


@pytest.mark.skipif(not hasattr(os, "posix_fadvise"), reason="Linux only")
@pytest.mark.parametrize("name", ["zeo", "zoe-native"])
def test_a_restore_drops_the_pages_of_the_fixture(tmp_path, monkeypatch, name):
    source = make_store(tmp_path / "fixture")
    events = []
    names = {os.stat(source / "store" / f).st_ino: f for f in FILES}

    def advise(descriptor, offset, length, advice):
        assert (offset, length, advice) == (0, 0, os.POSIX_FADV_DONTNEED)
        events.append(names.get(os.fstat(descriptor).st_ino, "the copy"))

    monkeypatch.setattr(stack, "sync_files", lambda path: events.append("sync"))
    monkeypatch.setattr(os, "posix_fadvise", advise)
    fixture.restore(source, stack.STACKS[name], tmp_path / "run")
    # Each store of the fixture, after the sync, and no file of the copy.
    assert events[0] == "sync"
    assert sorted(events[1:]) == sorted(FILES)


def test_sync_files_waits_for_the_disk(tmp_path):
    (tmp_path / "file").write_bytes(os.urandom(BLOCK))
    stack.sync_files(tmp_path)


def test_a_run_syncs_its_copy_before_the_server_starts(tmp_path, monkeypatch):
    source = make_store(tmp_path / "fixture")
    write_like_the_build(corpus.plan_site(corpus.PRESETS["small"]), source)
    (source / "equivalence.json").write_text(json.dumps({"equivalent": True}))
    events = []
    copy = stack.copy_store

    def copy_store(origin, destination):
        events.append(f"copy {origin.name}")
        copy(origin, destination)

    def start_server(self, timeout=120.0):
        events.append("server")
        # A process for the sampler to watch.
        self.processes["server"] = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"]
        )

    def start_instances(self, timeout=300.0):
        raise RuntimeError("no instances in this test")

    monkeypatch.setattr(fixture, "fixture_dir", lambda name: source)
    monkeypatch.setattr(stack, "missing_prerequisites", lambda config: [])
    monkeypatch.setattr(stack, "copy_store", copy_store)
    monkeypatch.setattr(stack, "sync_files", lambda path: events.append("sync"))
    monkeypatch.setattr(stack.Stack, "start_server", start_server)
    monkeypatch.setattr(stack.Stack, "start_instances", start_instances)
    options = runner.RunOptions(
        stack="zeo",
        scenario="edit",
        fixture="test",
        steps=[(1, 1.0)],
        out=tmp_path / "run",
    )
    with pytest.raises(RuntimeError, match="no instances"):
        runner.run(options)
    assert events == ["copy filestorage", "copy blobstorage", "sync", "server"]
    result = json.loads((tmp_path / "run" / "result.json").read_text())
    assert sorted(result["restore"]) == ["bytes", "copy_seconds", "sync_seconds"]
    # A failed run keeps its result, and not its copy of the store.
    assert "no instances" in result["error"]
    assert not (tmp_path / "run" / "store").exists()
    # The run wrote the targets file of the fixture before it started.
    assert (source / "targets.sqlite").exists()


def test_a_copy_that_would_fill_the_disk_does_not_start(tmp_path, monkeypatch):
    source = make_store(tmp_path / "fixture")
    config = stack.STACKS["zoe-native"]
    size = sum(BLOCK for f in FILES if f.startswith(parts("zoe-native")))
    usage = shutil.disk_usage(tmp_path)
    room = size + fixture.DISK_RESERVE
    disk = usage._replace(free=room - 1)
    monkeypatch.setattr(shutil, "disk_usage", lambda path: disk)
    with pytest.raises(fixture.DiskFull, match="GB free"):
        fixture.restore(source, config, tmp_path / "run")
    assert not (tmp_path / "run" / "store").exists()
    disk = usage._replace(free=room)
    assert files(fixture.restore(source, config, tmp_path / "run"))


def test_a_copy_that_fails_leaves_no_part_of_the_store(tmp_path, monkeypatch):
    source = make_store(tmp_path / "fixture")
    write_like_the_build(corpus.plan_site(corpus.PRESETS["small"]), source)
    (source / "equivalence.json").write_text(json.dumps({"equivalent": True}))

    def copy_store(origin, destination):
        destination.mkdir(parents=True)
        (destination / "part").write_bytes(b"part")
        raise OSError("no space left")

    monkeypatch.setattr(fixture, "fixture_dir", lambda name: source)
    monkeypatch.setattr(stack, "missing_prerequisites", lambda config: [])
    monkeypatch.setattr(stack, "copy_store", copy_store)
    options = runner.RunOptions(
        stack="zeo",
        scenario="edit",
        fixture="test",
        steps=[(1, 1.0)],
        out=tmp_path / "run",
    )
    with pytest.raises(OSError, match="no space left"):
        runner.run(options)
    assert not (tmp_path / "run" / "store").exists()
