"""Acceptance test of encryption at rest in `zoe.Storage` (ADR 0065).

- `zoe.Storage` opens an encrypted store with a key file, with the key
  text in `ZOE_ENCRYPTION_KEY`, and with a key command: a script that
  prints a key made at run time. No file of the store holds a pickle, a
  user or a description in plain bytes. The same scan of a plain store
  finds them.
- The `<zoe>` section and the `zoe://` URI give the key source.
- The errors are Python exceptions. A missing key, a wrong key, a key
  for a plain store, two sources and a key command that fails raise
  `zoe.EncryptionKeyError`, whose text holds no key. Without a plain blob
  directory, a blob raises `StorageError`, which names `plain-blob-dir`.
- An encrypted store gives ZODB its blobs in a plain blob directory
  outside the store folder (ADR 0065, section 8): a new directory of mode
  0700 that stays after the close and that the drop of the storage
  removes, a read-only copy for `loadBlob` and `temporaryDirectory()`. Its
  open removes a directory that a crashed storage left, and keeps one that
  another storage holds. The open refuses a directory in the store folder
  or in the blob directory. An encrypted fork whose base holds blobs needs
  one at its open.
- A pack moves a marked revision with its blob into the kept revisions
  (ADR 0066): `loadBlob` of it gives a plain copy of its sealed file, and
  no file of the store holds a plain piece of the blob. `loadBlob` of a
  revision that a pack removed raises `POSKeyError`, also when the plain
  blob directory holds its copy.
- `python -m zoe.serve` passes the key source to `zoe serve` by a path or
  by the environment: the arguments of the server process hold no key.
"""

import base64
import fcntl
import gc
import os
import pickle
import signal
import stat
import subprocess
import sys
import tempfile

import pytest
import ZODB.config
import ZODB.POSException
import zodburi
from support import TIMEOUT, ZERO, commit, record

import zoe
import zoe.testing
from zoe.testing import ZoeServer

pytestmark = pytest.mark.usefixtures("no_zoe_environment")

# The value of each commit, the needle of the byte scans.
MARKER = "encryption-marker-of-the-test"
USER = "encryption-user-of-the-test"
DESCRIPTION = "encryption-description-of-the-test"


def new_key():
    """Return a new key text: 64 hexadecimal digits, made at run time."""
    return os.urandom(32).hex()


def forms(key):
    """Return each form of the key text `key` that a leak can take, as
    bytes: the hex text in both cases, the base64 text, the first half of
    the hex text, and the raw bytes."""
    raw = bytes.fromhex(key)
    return [
        key.encode(),
        key.upper().encode(),
        base64.b64encode(raw),
        key[:32].encode(),
        raw,
    ]


def assert_no_key(data, *keys, what):
    """Check that `data`, text or bytes, holds no form of a key of `keys`."""
    if isinstance(data, str):
        data = data.encode()
    for key in keys:
        for form in forms(key):
            assert form not in data, f"{what} holds a key: {data!r}"


def write_key(path, key):
    """Write the key text `key` with a line feed in the file `path`."""
    path.write_text(key + "\n")
    return path


def script(path, body):
    """Write the shell script `body` as an executable file `path`."""
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


def holders(directory, needle):
    """Return the files under `directory` whose bytes hold `needle`."""
    found = []
    for root, _, names in os.walk(directory):
        for name in names:
            path = os.path.join(root, name)
            with open(path, "rb") as f:
                if needle.encode() in f.read():
                    found.append(path)
    return found


def assert_sealed(directory):
    """Check that no file under `directory` holds the marker, the user or
    the description of a commit."""
    for needle in (MARKER, USER, DESCRIPTION):
        assert holders(directory, needle) == [], f"{needle} is in plain bytes"


def commit_marker(storage):
    """Commit one record of the marker through `storage`. Return its oid
    and its data."""
    oid = storage.new_oid()
    data = record(MARKER)
    commit(storage, [(oid, ZERO, data)], user=USER, description=DESCRIPTION)
    return oid, data


def test_a_key_file_opens_an_encrypted_store(tmp_path):
    key = new_key()
    key_file = write_key(tmp_path / "key", key)
    store = tmp_path / "store"
    storage = zoe.Storage(str(store), encryption_key_file=str(key_file))
    try:
        oid, data = commit_marker(storage)
        assert storage.load(oid)[0] == data
        assert_sealed(store)
    finally:
        storage.close()
    assert_sealed(store)

    storage = zoe.Storage(str(store), encryption_key_file=str(key_file))
    try:
        assert storage.load(oid)[0] == data
        txn = next(iter(storage.iterator()))
        assert (txn.user, txn.description) == (USER.encode(), DESCRIPTION.encode())
    finally:
        storage.close()

    # The same scan of a plain store finds each needle.
    plain = tmp_path / "plain"
    storage = zoe.Storage(str(plain))
    try:
        commit_marker(storage)
    finally:
        storage.close()
    for needle in (MARKER, USER, DESCRIPTION):
        assert holders(plain, needle), f"the scan misses {needle}"


def test_the_key_text_of_the_environment_opens_the_store(tmp_path, monkeypatch):
    key = new_key()
    store = tmp_path / "store"
    monkeypatch.setenv("ZOE_ENCRYPTION_KEY", key)
    storage = zoe.Storage(str(store))
    try:
        oid, data = commit_marker(storage)
    finally:
        storage.close()
    assert_sealed(store)

    monkeypatch.delenv("ZOE_ENCRYPTION_KEY")
    with pytest.raises(zoe.EncryptionKeyError) as raised:
        zoe.Storage(str(store))
    assert "the store is encrypted" in str(raised.value)
    assert_no_key(str(raised.value), key, what="the error")

    monkeypatch.setenv("ZOE_ENCRYPTION_KEY_FILE", str(write_key(tmp_path / "k", key)))
    storage = zoe.Storage(str(store))
    try:
        assert storage.load(oid)[0] == data
    finally:
        storage.close()


def test_a_key_command_opens_the_store(tmp_path):
    key = new_key()
    command = script(tmp_path / "prints-the-key", f"echo {key}\n")
    store = tmp_path / "store"
    storage = zoe.Storage(str(store), encryption_key_command=str(command))
    try:
        oid, data = commit_marker(storage)
    finally:
        storage.close()
    assert_sealed(store)

    key_file = write_key(tmp_path / "key", key)
    storage = zoe.Storage(str(store), encryption_key_file=str(key_file))
    try:
        assert storage.load(oid)[0] == data
    finally:
        storage.close()


def test_the_errors_are_python_exceptions(tmp_path, monkeypatch):
    key = new_key()
    wrong = new_key()
    key_file = write_key(tmp_path / "key", key)
    wrong_file = write_key(tmp_path / "wrong", wrong)
    store = tmp_path / "store"
    zoe.Storage(str(store), encryption_key_file=str(key_file)).close()

    def refused(path, needle, **options):
        with pytest.raises(zoe.EncryptionKeyError) as raised:
            zoe.Storage(str(path), **options)
        text = str(raised.value)
        assert needle in text, text
        assert_no_key(text, key, wrong, what="the error")
        assert isinstance(raised.value, ZODB.POSException.StorageError)

    refused(store, "the store is encrypted")
    refused(store, "wrong key", encryption_key_file=str(wrong_file))
    refused(store, "wrong key", read_only=True, encryption_key_file=str(wrong_file))
    bad = tmp_path / "bad"
    bad.write_text("zz" + wrong[2:] + "\n")
    refused(store, "does not hold a key text", encryption_key_file=str(bad))
    fails = script(tmp_path / "fails", f"echo {key}\nexit 3\n")
    refused(store, "failed", encryption_key_command=str(fails))
    refused(
        store,
        "name one source",
        encryption_key_file=str(key_file),
        encryption_key_command=str(fails),
    )
    monkeypatch.setenv("ZOE_ENCRYPTION_KEY", key)
    monkeypatch.setenv("ZOE_ENCRYPTION_KEY_FILE", str(key_file))
    refused(store, "two sources", read_only=True)
    monkeypatch.delenv("ZOE_ENCRYPTION_KEY")
    monkeypatch.delenv("ZOE_ENCRYPTION_KEY_FILE")

    plain = tmp_path / "plain"
    zoe.Storage(str(plain)).close()
    refused(plain, "not encrypted", encryption_key_file=str(key_file))

    # Without a plain blob directory, an encrypted store has no
    # temporaryDirectory() for ZODB.
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    storage = zoe.Storage(str(store), encryption_key_file=str(key_file))
    try:
        with pytest.raises(ZODB.POSException.StorageError, match="plain-blob-dir"):
            storage.temporaryDirectory()
    finally:
        storage.close()


# The bytes of the blob of the test.
BLOB = b"plain bytes of the blob of the test " * 1000
# The record that ZODB writes for a blob.
BLOB_RECORD = pickle.dumps((("ZODB.blob", "Blob"), None), 3) + pickle.dumps(None, 3)


def test_an_encrypted_store_gives_zodb_its_blobs_in_a_plain_blob_directory(
    tmp_path, monkeypatch
):
    import transaction
    import ZODB
    import ZODB.blob

    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    key_file = write_key(tmp_path / "key", new_key())
    store = tmp_path / "store"
    parent = tmp_path / "plain"
    parent.mkdir()
    # A directory that a crashed storage left, one that another storage
    # holds, and one of another program.
    for name in ("zoe-plain-left", "zoe-plain-held", "other"):
        (parent / name).mkdir()
        (parent / name / "lock").write_bytes(b"")
        (parent / name / "copy.blob").write_bytes(BLOB)
    held = open(parent / "zoe-plain-held" / "lock", "rb")
    fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def open_storage(**options):
        return zoe.Storage(str(store), encryption_key_file=str(key_file), **options)

    storage = open_storage(plain_blob_dir=str(parent))
    try:
        names = set(os.listdir(parent))
        assert {"zoe-plain-held", "other"} < names
        assert "zoe-plain-left" not in names
        (made,) = names - {"zoe-plain-held", "other"}
        assert made.startswith("zoe-plain-")
        plain = parent / made
        assert stat.S_IMODE(plain.stat().st_mode) == 0o700

        temporary = storage.temporaryDirectory()
        assert os.path.dirname(temporary) == str(plain)
        db = ZODB.DB(storage)
        with db.transaction() as conn:
            conn.root()["blob"] = ZODB.blob.Blob(BLOB)
        with db.transaction() as conn:
            blob = conn.root()["blob"]
            blob._p_activate()
            oid, serial = blob._p_oid, blob._p_serial
        # ZODB wrote the plain bytes into temporaryDirectory(), and
        # storeBlob sealed them and kept the file as the plain copy.
        assert os.listdir(temporary) == []
        assert zoe.testing.plain_bytes(str(store), [BLOB[:64]]) == []

        path = storage.loadBlob(oid, serial)
        assert os.path.dirname(path) == str(plain)
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o400
        with open(path, "rb") as file:
            assert file.read() == BLOB
        # The copy stays for the next call. A copy that goes is made again.
        assert storage.loadBlob(oid, serial) == path
        os.chmod(path, 0o600)
        os.remove(path)
        again = storage.loadBlob(oid, serial)
        with storage.openCommittedBlobFile(oid, serial) as file:
            assert file.read() == BLOB
        assert os.path.exists(again)
        db.close()
        # The directory stays after close, and goes at the drop.
        assert storage.loadBlob(oid, serial) == again
    finally:
        storage.close()
    held.close()
    del db, conn, blob, storage
    gc.collect()
    assert not plain.exists()

    # A store with blobs needs a plain blob directory at its open. The
    # variable gives one too.
    with pytest.raises(ZODB.POSException.StorageError, match="plain-blob-dir"):
        open_storage()
    monkeypatch.setenv("ZOE_PLAIN_BLOB_DIR", str(parent))
    storage = open_storage(read_only=True)
    try:
        with storage.openCommittedBlobFile(oid, serial) as file:
            assert file.read() == BLOB
    finally:
        storage.close()
    transaction.abort()


def store_blob(storage, oid, serial, data):
    """Commit `data` as the blob of `oid` over `serial` in `storage`, as
    ZODB does: from a file of `temporaryDirectory()`. Return the tid."""
    from ZODB.Connection import TransactionMetaData

    fd, path = tempfile.mkstemp(dir=storage.temporaryDirectory(), suffix=".tmp")
    with os.fdopen(fd, "wb") as file:
        file.write(data)
    txn = TransactionMetaData()
    storage.tpc_begin(txn)
    storage.storeBlob(oid, serial, BLOB_RECORD, path, "", txn)
    storage.tpc_vote(txn)
    return storage.tpc_finish(txn)


def test_load_blob_of_a_kept_revision_copies_its_sealed_file(tmp_path):
    import time

    from ZODB.Connection import TransactionMetaData

    key_file = write_key(tmp_path / "key", new_key())
    store = tmp_path / "store"
    plain = tmp_path / "plain"
    plain.mkdir()
    storage = zoe.Storage(
        str(store), encryption_key_file=str(key_file), plain_blob_dir=str(plain)
    )
    try:
        # The pack needs the root object, oid 0.
        commit(storage, [(ZERO, ZERO, record("root"))])
        oid = storage.new_oid()
        old = store_blob(storage, oid, ZERO, BLOB)
        store_blob(storage, oid, old, b"a later blob")
        # storeBlob kept the plain copy of the blob at `old`. Remove it, so
        # that loadBlob reads the sealed file of the kept revision.
        copy = storage.loadBlob(oid, old)
        os.chmod(copy, 0o600)
        os.remove(copy)
        txn = TransactionMetaData()
        storage.tpc_begin(txn)
        storage.keep_revision(oid, old, "versions", txn)
        storage.tpc_vote(txn)
        storage.tpc_finish(txn)
        # No reader reaches the oid: the pack moves the marked revision
        # into the kept revisions, with its blob record.
        storage.pack(time.time() + 3600, None)
        assert storage.loadSerial(oid, old) == BLOB_RECORD
        with open(storage.loadBlob(oid, old), "rb") as file:
            assert file.read() == BLOB
        assert zoe.testing.plain_bytes(str(store), [BLOB[:64]]) == []
    finally:
        storage.close()


def test_load_blob_of_a_revision_that_a_pack_removed_raises_pos_key_error(tmp_path):
    import time

    from ZODB.Connection import TransactionMetaData

    key_file = write_key(tmp_path / "key", new_key())
    store = tmp_path / "store"
    plain = tmp_path / "plain"
    plain.mkdir()
    # Without garbage collection, a pack keeps the newest revision of each
    # oid, so no root needs to reach the oids.
    storage = zoe.Storage(
        str(store),
        encryption_key_file=str(key_file),
        plain_blob_dir=str(plain),
        pack_gc=False,
    )
    try:
        gone, kept = storage.new_oid(), storage.new_oid()
        old = store_blob(storage, gone, ZERO, BLOB)
        new = store_blob(storage, gone, old, b"the blob after the first one")
        marked = store_blob(storage, kept, ZERO, b"the blob that a mark keeps")
        store_blob(storage, kept, marked, b"the blob after the marked one")
        txn = TransactionMetaData()
        storage.tpc_begin(txn)
        storage.keep_revision(kept, marked, "versions", txn)
        storage.tpc_vote(txn)
        storage.tpc_finish(txn)
        # storeBlob kept a plain copy of each blob at the tid of its commit.
        copy = storage.loadBlob(gone, old)

        storage.pack(time.time() + 3600, None)
        # The pack removed the revision at `old`. The copy stays for the
        # readers that got its path in the last minute.
        with pytest.raises(ZODB.POSException.POSKeyError):
            storage.loadBlob(gone, old)
        with pytest.raises(ZODB.POSException.POSKeyError):
            storage.openCommittedBlobFile(gone, old)
        with open(copy, "rb") as file:
            assert file.read() == BLOB
        with storage.openCommittedBlobFile(gone, new) as file:
            assert file.read() == b"the blob after the first one"
        # A mark keeps its revision.
        with storage.openCommittedBlobFile(kept, marked) as file:
            assert file.read() == b"the blob that a mark keeps"
    finally:
        storage.close()
    # A closed storage holds no table: it gives the copies that it holds.
    assert storage.loadBlob(gone, old) == copy


def test_the_plain_blob_directory_is_outside_the_store_folder_and_the_blob_directory(
    tmp_path,
):
    key_file = write_key(tmp_path / "key", new_key())
    store = tmp_path / "store"
    blobs = tmp_path / "blobs"
    blobs.mkdir()

    def open_storage(parent):
        return zoe.Storage(
            str(store),
            encryption_key_file=str(key_file),
            blob_dir=str(blobs),
            plain_blob_dir=str(parent),
        )

    # The folder that holds both is outside both.
    open_storage(tmp_path).close()
    (store / "inside").mkdir()
    (tmp_path / "link").symlink_to(store)
    for parent in (store, store / "inside", tmp_path / "link", blobs):
        with pytest.raises(
            ZODB.POSException.StorageError, match="plain-blob-dir.*outside"
        ):
            open_storage(parent)
    made = [
        name
        for folder in (store, blobs)
        for _, dirs, files in os.walk(folder)
        for name in dirs + files
        if name.startswith(("zoe-plain-", ".zoe-plain-new-"))
    ]
    assert made == []


def test_an_encrypted_fork_of_a_base_with_blobs_needs_a_plain_blob_directory(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    key_file = write_key(tmp_path / "key", new_key())
    # zoe.fork reads the key of the base from the variables.
    monkeypatch.setenv("ZOE_ENCRYPTION_KEY_FILE", str(key_file))
    base = tmp_path / "base"
    plain = tmp_path / "plain"
    plain.mkdir()
    storage = zoe.Storage(str(base), plain_blob_dir=str(plain))
    try:
        oid = storage.new_oid()
        serial = store_blob(storage, oid, ZERO, BLOB)
        # The fork of an open storage takes its plain blob directory.
        forked = storage.fork(str(tmp_path / "open-fork"))
        try:
            with forked.openCommittedBlobFile(oid, serial) as file:
                assert file.read() == BLOB
        finally:
            forked.close()
    finally:
        storage.close()

    # The overlay of the fork holds no blob record. Its base does.
    fork = tmp_path / "fork"
    zoe.fork(str(base), str(fork))
    with pytest.raises(ZODB.POSException.StorageError, match="plain-blob-dir"):
        zoe.Storage(str(fork))
    storage = zoe.Storage(str(fork), plain_blob_dir=str(plain))
    try:
        with storage.openCommittedBlobFile(oid, serial) as file:
            assert file.read() == BLOB
    finally:
        storage.close()


def test_a_fork_takes_the_plain_blob_directory_of_its_storage(tmp_path, monkeypatch):
    monkeypatch.delenv("ZOE_PLAIN_BLOB_DIR", raising=False)
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    key_file = write_key(tmp_path / "key", new_key())
    plain = tmp_path / "plain"
    plain.mkdir()
    storage = zoe.Storage(
        str(tmp_path / "base"),
        encryption_key_file=str(key_file),
        plain_blob_dir=str(plain),
    )
    try:
        oid = storage.new_oid()
        serial = store_blob(storage, oid, ZERO, BLOB)
        mine = set(os.listdir(plain))
        forked = storage.fork(str(tmp_path / "fork"))
        try:
            # The fork loads the blob of its base and commits a new one.
            with forked.openCommittedBlobFile(oid, serial) as file:
                assert file.read() == BLOB
            new = forked.new_oid()
            tid = store_blob(forked, new, ZERO, BLOB[::-1])
            path = forked.loadBlob(new, tid)
            with open(path, "rb") as file:
                assert file.read() == BLOB[::-1]
            # Its plain copies live in a directory of its own there.
            (own,) = set(os.listdir(plain)) - mine
            assert own.startswith("zoe-plain-")
            assert os.path.dirname(path) == str(plain / own)
            assert os.path.dirname(forked.temporaryDirectory()) == str(plain / own)
        finally:
            forked.close()
    finally:
        storage.close()


def test_the_section_and_the_uri_give_the_key_source(tmp_path):
    key = new_key()
    key_file = write_key(tmp_path / "key", key)
    command = script(tmp_path / "prints-the-key", f"echo {key}\n")
    store = tmp_path / "store"
    storage = ZODB.config.storageFromString(
        f"%import zoe\n<zoe>\n  path {store}\n"
        f"  encryption-key-file {key_file}\n</zoe>\n"
    )
    try:
        oid, data = commit_marker(storage)
    finally:
        storage.close()
    assert_sealed(store)

    factory, _ = zodburi.resolve_uri(f"zoe://{store}?encryption-key-command={command}")
    storage = factory()
    try:
        assert storage.load(oid)[0] == data
    finally:
        storage.close()

    with pytest.raises(zoe.EncryptionKeyError):
        ZODB.config.storageFromString(f"%import zoe\n<zoe>\n  path {store}\n</zoe>\n")


def arguments(pid):
    """Return the arguments of the process `pid`, as the system shows them."""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return f.read()
    except FileNotFoundError:
        shown = subprocess.run(
            ["ps", "-ww", "-o", "args=", "-p", str(pid)],
            capture_output=True,
            check=True,
        ).stdout
        assert shown
        return shown


def test_zoe_serve_gets_the_key_source_by_a_path_or_the_environment(tmp_path):
    from ZEO.ClientStorage import ClientStorage

    key = new_key()
    key_file = write_key(tmp_path / "key", key)
    command = script(tmp_path / "prints-the-key", f"echo {key}\n")
    conf = tmp_path / "zoe-server.conf"
    conf.write_text(
        f"""
        %import zoe
        <zoe-server>
          binary {ZoeServer.binary()}
          listen 127.0.0.1:0
          path {tmp_path / "file"}
          encryption-key-file {key_file}
          <storage command>
            path {tmp_path / "command"}
            encryption-key-command {command}
          </storage>
          <storage environment>
            path {tmp_path / "environment"}
          </storage>
        </zoe-server>
        """
    )
    process = zoe.testing._spawn(
        [sys.executable, "-m", "zoe.serve", "-C", str(conf)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=dict(os.environ, ZOE_ENCRYPTION_KEY=key),
    )
    try:
        for line in process.stdout:
            if line.startswith(b"listening "):
                host, port = line.split()[1].decode().rsplit(":", 1)
                break
        else:
            raise AssertionError(f"zoe.serve stopped with {process.wait()}")
        assert_no_key(arguments(process.pid), key, what="the arguments")
        for name in ("1", "command", "environment"):
            client = ClientStorage(
                (host, int(port)), storage=name, wait_timeout=TIMEOUT
            )
            try:
                oid, data = commit_marker(client)
                assert client.load(oid)[0] == data
            finally:
                client.close()
    finally:
        process.send_signal(signal.SIGTERM)
        assert process.wait(TIMEOUT) == 0
    assert_no_key(process.stderr.read(), key, what="the log")
    for name in ("file", "command", "environment"):
        assert_sealed(tmp_path / name)
        with pytest.raises(zoe.EncryptionKeyError):
            zoe.Storage(str(tmp_path / name), read_only=True)
