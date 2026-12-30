"""The fixture: one synthetic site, built once, in a FileStorage and in a
ZOE store with the same content.

`prepare` builds the site on a ZEO server with a new FileStorage, converts
the `Data.fs` with `zoe convert`, then reads the logical digest of the site
through each store and compares them. When `pack_every` of the spec is not
0, the build packs the FileStorage through ZEO after each `pack_every`
items, and `prepare` removes the old files that each pack keeps
(`Data.fs.old` and `blobstorage.old`). Then `prepare` stops the server and
packs the FileStorage once more, before the digest and the conversion. So
the fixture holds no history of its build, and the history of the build
does not fill the disk. The fixture lives under
`target/bench/plone/fixtures/<name>`:

    spec.json           the SiteSpec
    credentials.json    the password of the accounts (mode 0600)
    manifest.json       the plan, with UIDs, states and versions
    targets.sqlite      what Locust and the verification read, from the
                        manifest (`workload.write_targets`)
    store/filestorage/Data.fs, store/blobstorage/   the ZEO store
    store/zoe/          the ZOE store (zoe.redb and blobs/)
    convert.txt         the report of zoe convert

`zoe convert` writes the records with the default compression of the store at
the commit that ran it: raw since ADR 0041, zstd before. `equivalence.json`
records that commit under `converted_at`. `zoe serve` reads every codec, so
an older fixture still runs, but its records stay compressed: prepare it again
with `--force` to measure raw records. `equivalence.json` also records the
release of Plone of the site under `plone_release`, such as 6.2. A run on the
eggs of another release refuses the fixture (`release_refusal`).
    digest-zeo.json, digest-zoe.json, equivalence.json

The first run of the stack `relstorage` adds the store of RelStorage
(`ensure_postgresql`), and checks its digest too:

    store/postgresql/   the cluster of PostgreSQL
    digest-postgresql.json

A run never opens these stores: it copies them first (`restore`),
syncs the copy to the disk before its server starts, and drops the pages
of these stores from the page cache.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import subprocess
import time
from pathlib import Path

from plonebench import corpus, environment, stack, workload

# The start of the line that build_site.py prints after each pack.
PACKED = "build_site: packed"

# The bytes that stay free on the disk after the copy of a store, for the
# commits of the run and for the other work of the machine.
DISK_RESERVE = 10_000_000_000


def fixture_dir(name: str) -> Path:
    return stack.WORK / "fixtures" / name


def default_name(spec: corpus.SiteSpec, preset: str | None) -> str:
    return f"{preset or 'custom'}-{spec.digest()}"


def plone_release() -> str | None:
    """The release of Plone of the eggs, such as 6.2, or None without eggs."""
    version = environment.eggs().get("Products.CMFPlone")
    return None if version is None else ".".join(version.split(".")[:2])


def release_refusal(target: Path) -> str | None:
    """Tell why the eggs cannot run the site of the fixture `target`, or
    return None. The site has the profiles and the catalog of the Plone that
    built it. On another release it waits for its upgrade, and a run would
    measure that site."""
    eggs = plone_release()
    record = json.loads((target / "equivalence.json").read_text())
    built = record.get("plone_release")
    if built is None and "converted_at" in record:
        # Each build records its commit. Those that record no release built
        # a site of Plone 6.1.
        built = "6.1"
    if None in (eggs, built) or built == eggs:
        return None
    return (
        f"the site of the fixture {target.name} is of Plone {built}, and the eggs"
        f" are of Plone {eggs}: `just bench plone prepare --force` builds it again"
    )


def compare(left: dict, right: dict) -> dict:
    """Compare two digests. Return the differences, at most 20."""
    differences = []
    for key in ("counts", "users", "groups"):
        if left.get(key) != right.get(key):
            differences.append(f"{key} differ")
    if left["catalog"] != right["catalog"]:
        differences.append("catalog differs")
    a, b = left["objects"], right["objects"]
    for path in sorted(set(a) | set(b)):
        if a.get(path) != b.get(path):
            differences.append(f"object {path} differs")
            if len(differences) >= 20:
                break
    return {
        "equivalent": not differences,
        "objects": len(a),
        "catalog_entries": left["catalog"]["size"],
        "differences": differences,
    }


def prepare(
    spec: corpus.SiteSpec, name: str, settings: stack.Settings, force: bool = False
) -> Path:
    target = fixture_dir(name)
    if (target / "equivalence.json").exists() and not force:
        refusal = release_refusal(target)
        if refusal is not None:
            raise SystemExit(f"plonebench: {refusal}")
        migrate(target / "store" / "zoe")
        print(f"plonebench: the fixture {name} exists; --force builds it again")
        return target
    if target.exists():
        shutil.rmtree(target)
    (target / "store" / "filestorage").mkdir(parents=True)
    (target / "spec.json").write_text(json.dumps(spec.to_json(), indent=1))
    credentials = target / "credentials.json"
    with open(os.open(credentials, os.O_WRONLY | os.O_CREAT, 0o600), "w") as file:
        json.dump({"password": secrets.token_urlsafe(18)}, file)

    # Build on ZEO.
    store = target / "store"
    zeo = stack.Stack(stack.STACKS["zeo"], settings, target / "build", store)
    started = time.time()
    zeo.start_server()
    try:
        print("plonebench: building the site on ZEO", flush=True)
        _build(zeo, target, credentials)
        if spec.pack_every:
            zeo.stop()
            _pack(store)
            zeo.start_server()
        zeo.run_script("digest.py", str(target / "digest-zeo.json"), name="digest")
    finally:
        zeo.stop()
    built = time.time() - started

    # Convert the Data.fs to a ZOE store.
    print("plonebench: converting with zoe convert", flush=True)
    result = subprocess.run(
        [
            str(stack.zoe_binary()),
            "convert",
            "--from-data-fs",
            str(target / "store" / "filestorage" / "Data.fs"),
            "--data-fs-blob-dir",
            str(target / "store" / "blobstorage"),
            "--path",
            str(target / "store" / "zoe"),
        ],
        capture_output=True,
        text=True,
        env=stack.clean_environment(),
    )
    (target / "convert.txt").write_text(result.stdout + result.stderr)
    if result.returncode != 0:
        raise RuntimeError(f"zoe convert failed:\n{result.stdout}{result.stderr}")

    # Read the digest through zoe serve, on a copy, so the fixture stays
    # as the conversion wrote it.
    copy = target / "check"
    stack.copy_store(target / "store" / "zoe", copy / "store" / "zoe")
    zoe = stack.Stack(
        stack.STACKS["zoe-native"], settings, copy / "run", copy / "store"
    )
    zoe.start_server()
    try:
        zoe.run_script("digest.py", str(target / "digest-zoe.json"), name="digest")
    finally:
        zoe.stop()
    shutil.rmtree(copy)

    left = json.loads((target / "digest-zeo.json").read_text())
    right = json.loads((target / "digest-zoe.json").read_text())
    equivalence = compare(left, right)
    equivalence["build_seconds"] = round(built, 1)
    equivalence["converted_at"] = environment.git("rev-parse", "HEAD")
    equivalence["plone_release"] = plone_release()
    equivalence["store_bytes"] = {
        "filestorage": _size(target / "store" / "filestorage"),
        "blobstorage": _size(target / "store" / "blobstorage"),
        "zoe": _size(target / "store" / "zoe"),
    }
    (target / "equivalence.json").write_text(json.dumps(equivalence, indent=1))
    shutil.rmtree(target / "build", ignore_errors=True)
    workload.write_targets(target)
    verdict = "equivalent" if equivalence["equivalent"] else "NOT equivalent"
    print(f"plonebench: fixture {name}: {equivalence['objects']} objects, {verdict}")
    if not equivalence["equivalent"]:
        raise RuntimeError(f"the stores differ: {equivalence['differences']}")
    return target


def ensure_postgresql(target: Path, settings: stack.Settings) -> None:
    """Copy the `Data.fs` of the fixture `target` and its blobs into a new
    cluster of PostgreSQL with `zodbconvert`, once. Then read the digest of
    the site through RelStorage and compare it with the one through ZEO."""
    cluster = target / "store" / "postgresql"
    if cluster.exists():
        return
    print("plonebench: copying the site into PostgreSQL", flush=True)
    build = target / "build-postgresql"
    if build.exists():
        shutil.rmtree(build)
    data = build / "store" / "postgresql"
    data.parent.mkdir(parents=True)
    stack.postgresql.create(data)
    config = stack.STACKS["relstorage"]
    relstorage = stack.Stack(config, settings, build / "run", build / "store")
    relstorage.start_server()
    try:
        stack.postgresql.create_database(settings)
        _zodbconvert(target / "store", build, settings, config)
        digest = target / "digest-postgresql.json"
        relstorage.run_script("digest.py", str(digest), name="digest")
    finally:
        relstorage.stop()
    result = compare(
        json.loads((target / "digest-zeo.json").read_text()),
        json.loads(digest.read_text()),
    )
    if not result["equivalent"]:
        raise RuntimeError(f"the stores differ: {result['differences']}")
    # The rename comes last, so a fixture never holds a part of a copy.
    data.rename(cluster)
    shutil.rmtree(build)
    print(f"plonebench: PostgreSQL holds {result['objects']} objects, equivalent")


def _zodbconvert(
    store: Path, build: Path, settings: stack.Settings, config: stack.StackConfig
) -> None:
    """Copy the FileStorage of `store` into the PostgreSQL that runs."""
    script = stack.PLONE / config.scenario / "bin" / "zodbconvert"
    conf = build / "zodbconvert.conf"
    source = [
        "<filestorage source>",
        f"  path {store / 'filestorage' / 'Data.fs'}",
        f"  blob-dir {store / 'blobstorage'}",
        "  read-only true",
        "</filestorage>",
    ]
    target = stack.postgresql.section(
        settings, build / "blobcache", "zodbconvert", "destination"
    )
    conf.write_text("\n".join(["%import relstorage", *source, *target, ""]))
    result = subprocess.run(
        [str(script), str(conf)],
        capture_output=True,
        text=True,
        env=stack.clean_environment(),
    )
    if result.returncode != 0:
        raise RuntimeError(f"zodbconvert failed:\n{result.stdout}{result.stderr}")


def _build(zeo: stack.Stack, target: Path, credentials: Path) -> None:
    """Run build_site.py in a client of the server of `zeo`, as
    `Stack.run_script` does. After each pack of the build, remove the old
    files of the pack."""
    home = zeo.run / "builder"
    conf = zeo.prepare_home(home, "builder")
    command = [
        str(stack.interpreter(zeo.config)),
        str(stack.INZOPE / "run.py"),
        str(conf),
        "build_site.py",
        str(target / "spec.json"),
        str(credentials),
        str(target / "manifest.json"),
    ]
    out = home / "log" / "build_site.py.out"
    err = home / "log" / "build_site.py.err"
    # The log of stdout gets each line at once, so a long build shows its
    # progress there.
    with open(out, "w", buffering=1) as stdout, open(err, "w") as stderr:
        process = subprocess.Popen(
            command,
            env=stack.clean_environment(),
            cwd=home,
            stdout=subprocess.PIPE,
            stderr=stderr,
            text=True,
        )
        try:
            for line in process.stdout:
                stdout.write(line)
                if line.startswith(PACKED):
                    _remove_old(zeo.store)
                    print(f"plonebench: {line.strip()}", flush=True)
        except BaseException:
            # The caller stops the server next. Stop the build first, so
            # that it does not write to a server that is gone.
            process.kill()
            process.wait()
            raise
        code = process.wait()
    if code != 0:
        tail = "\n".join(err.read_text().splitlines()[-30:])
        raise RuntimeError(f"build_site.py failed with {code}:\n{tail}")


def migrate(store: Path) -> None:
    """Move the ZOE store `store` of a fixture to the format of the `zoe`
    binary with `zoe migrate`, so that a fixture of an older format serves
    without a new build. A store of the current format stays as it is."""
    result = subprocess.run(
        [str(stack.zoe_binary()), "migrate", str(store)],
        capture_output=True,
        text=True,
        env=stack.clean_environment(),
    )
    if result.returncode != 0:
        raise RuntimeError(f"zoe migrate failed:\n{result.stdout}{result.stderr}")
    print(f"plonebench: {result.stdout.strip()}", flush=True)


def _remove_old(store: Path) -> None:
    """Remove the files that a pack of the FileStorage of `store` keeps:
    the file before the pack, and the blobs that the pack removed."""
    (store / "filestorage" / "Data.fs.old").unlink(missing_ok=True)
    shutil.rmtree(store / "blobstorage.old", ignore_errors=True)


def _pack(store: Path) -> None:
    """Pack the FileStorage of `store` to now, with no server on it. The
    pack keeps no old file."""
    from ZODB.FileStorage import FileStorage
    from ZODB.serialize import referencesf

    data_fs = store / "filestorage" / "Data.fs"
    _remove_old(store)
    before = data_fs.stat().st_size
    started = time.time()
    storage = FileStorage(
        str(data_fs), blob_dir=str(store / "blobstorage"), pack_keep_old=False
    )
    try:
        storage.pack(time.time(), referencesf)
    finally:
        storage.close()
    print(
        f"plonebench: packed Data.fs from {before / 1e9:.2f} GB to "
        f"{data_fs.stat().st_size / 1e9:.2f} GB in {time.time() - started:.1f} s",
        flush=True,
    )


def _size(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


class DiskFull(RuntimeError):
    """The disk has no room for the store of a run."""


def restore(
    fixture: Path, config: stack.StackConfig, run: Path, record: dict | None = None
) -> Path:
    """Copy the store of the stack from the fixture into the run, then
    sync the copy to the disk. So the kernel writes no page of the copy
    during the warmup or the steps, where it would compete with the syncs
    of the commits. Then drop the pages of each store of the fixture from
    the page cache: with them, the memory can be too small for the copy of
    a large store. When `record` is a dict, it gets the bytes of the copy
    and the seconds of the copy and of the sync. A copy that would leave
    less than `DISK_RESERVE` free does not start: it raises `DiskFull`."""
    store = run / "store"
    if store.exists():
        shutil.rmtree(store)
    parts = [config.store]
    if config.store == "filestorage":
        parts.append("blobstorage")
    needed = sum(_size(fixture / "store" / part) for part in parts)
    run.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(run).free
    if free < needed + DISK_RESERVE:
        raise DiskFull(
            f"the copy of the store takes {needed / 1e9:.1f} GB, and the disk of "
            f"{run} has {free / 1e9:.1f} GB free: a run leaves at least "
            f"{DISK_RESERVE / 1e9:.0f} GB free"
        )
    started = time.time()
    for part in parts:
        stack.copy_store(fixture / "store" / part, store / part)
    copied = time.time()
    stack.sync_files(store)
    synced = time.time()
    stack.drop_pages(fixture / "store")
    if record is not None:
        record["bytes"] = _size(store)
        record["copy_seconds"] = copied - started
        record["sync_seconds"] = synced - copied
    return store
