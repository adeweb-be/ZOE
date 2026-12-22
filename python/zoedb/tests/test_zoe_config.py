"""Unit tests of the `<zoe>` section and the `zoe://` URI.

The acceptance test covers each key through the section, its twin and the
URI. These tests cover the rest: the datatypes of the keys, which source
wins, the empty values, the home directory, the missing path, the errors
and the form of the URI.
"""

import io
import os

import pytest
import ZConfig
import ZODB.config
import zodburi

from zoe import config

pytestmark = pytest.mark.usefixtures("no_zoe_environment")

SCHEMA = """
<schema>
  <import package="ZODB"/>
  <import package="zoe"/>
  <section type="ZODB.storage" name="*" attribute="storage"/>
</schema>
"""


def stanza(*lines):
    """Return a configuration with one `<zoe>` section of lines."""
    body = "".join(f"  {line}\n" for line in lines)
    return f"%import zoe\n<zoe>\n{body}</zoe>\n"


def open_stanza(*lines):
    return ZODB.config.storageFromString(stanza(*lines))


def blob_directory(storage):
    """Return the real path of the blob directory of storage."""
    return os.path.dirname(os.path.realpath(storage.temporaryDirectory()))


def test_the_section_gives_each_key_as_text_to_the_converters():
    # zoe.config converts the text of the section, the twins and the URI
    # with the same converters. So ZConfig must not convert it first.
    schema = ZConfig.loadSchemaFile(io.StringIO(SCHEMA))
    datatypes = {key: info.datatype for key, info in schema.gettype("zoe")}
    assert datatypes.keys() == config.KEYS.keys()
    for key, datatype in datatypes.items():
        assert datatype is str, key


def test_a_twin_is_zoe_and_the_key_in_snake_case():
    assert config.twin("path") == "ZOE_PATH"
    assert config.twin("blob-dir") == "ZOE_BLOB_DIR"
    assert config.twin("lock-timeout") == "ZOE_LOCK_TIMEOUT"


def test_lock_timeout_takes_whole_seconds():
    seconds = config.KEYS["lock-timeout"]
    assert seconds("10") == 10
    assert seconds("10s") == 10
    assert seconds("2m") == 120
    with pytest.raises(ValueError):
        seconds("1.5s")
    assert seconds("0") == 0
    with pytest.raises(ValueError, match="0 or more"):
        seconds("-5s")


def test_compression_takes_none_zstd_or_zstd_and_a_level():
    compression = config.KEYS["compression"]
    assert compression("none") == "none"
    assert compression(" ZSTD ") == "zstd"
    assert compression("zstd:-1") == "zstd:-1"
    assert compression("zstd:+3") == "zstd:+3"
    for text in ("lz4", "zstd:", "zstd:high", "zstd 3", "zstd:--1"):
        with pytest.raises(ValueError, match="none, zstd or zstd:LEVEL"):
            compression(text)


def test_a_key_of_the_section_wins_over_its_twin(tmp_path, monkeypatch):
    monkeypatch.setenv("ZOE_PATH", str(tmp_path / "other"))
    monkeypatch.setenv("ZOE_READ_ONLY", "true")
    storage = open_stanza(f"path {tmp_path / 'store'}", "read-only false")
    try:
        assert storage.isReadOnly() is False
        assert storage.getName() == os.path.realpath(tmp_path / "store")
    finally:
        storage.close()
    assert not (tmp_path / "other").exists()


def test_a_twin_sets_a_missing_key(tmp_path, monkeypatch):
    open_stanza(f"path {tmp_path / 'store'}").close()

    monkeypatch.setenv("ZOE_READ_ONLY", "true")
    storage = open_stanza(f"path {tmp_path / 'store'}")
    try:
        assert storage.isReadOnly() is True
    finally:
        storage.close()


def test_an_empty_twin_counts_as_not_set(tmp_path, monkeypatch):
    monkeypatch.setenv("ZOE_READ_ONLY", "")
    monkeypatch.setenv("ZOE_BLOB_DIR", "")
    storage = open_stanza(f"path {tmp_path / 'store'}")
    try:
        assert storage.isReadOnly() is False
        assert blob_directory(storage) == os.path.realpath(tmp_path / "store" / "blobs")
    finally:
        storage.close()


def test_a_missing_path_raises_value_error(monkeypatch):
    with pytest.raises(ValueError, match="ZOE_PATH"):
        open_stanza()
    monkeypatch.setenv("ZOE_PATH", "")
    with pytest.raises(ValueError, match="ZOE_PATH"):
        open_stanza()


def test_a_negative_lock_timeout_names_its_source(tmp_path, monkeypatch):
    monkeypatch.setenv("ZOE_LOCK_TIMEOUT", "-5s")
    with pytest.raises(ValueError, match="ZOE_LOCK_TIMEOUT='-5s': .*0 or more"):
        open_stanza(f"path {tmp_path / 'store'}")
    with pytest.raises(ValueError, match="lock-timeout='-5s': .*0 or more"):
        zodburi.resolve_uri(f"zoe://{tmp_path / 'store'}?lock-timeout=-5s")


def test_a_bad_twin_names_the_variable(tmp_path, monkeypatch):
    monkeypatch.setenv("ZOE_LOCK_TIMEOUT", "1.5s")
    with pytest.raises(ValueError, match="ZOE_LOCK_TIMEOUT='1.5s'"):
        open_stanza(f"path {tmp_path / 'store'}")


def test_an_empty_key_of_the_section_counts_as_not_set(tmp_path, monkeypatch):
    path = f"path {tmp_path / 'store'}"
    open_stanza(path).close()

    # An empty typed key takes its twin, or else its default.
    monkeypatch.setenv("ZOE_READ_ONLY", "true")
    empty = ("read-only", "lock-timeout", "early-locks", "backend", "blob-dir")
    storage = open_stanza(path, *empty)
    try:
        assert storage.isReadOnly() is True
    finally:
        storage.close()

    monkeypatch.delenv("ZOE_READ_ONLY")
    storage = open_stanza(path, *empty)
    try:
        assert storage.isReadOnly() is False
        assert blob_directory(storage) == os.path.realpath(tmp_path / "store" / "blobs")
    finally:
        storage.close()


def test_an_empty_path_of_the_section_takes_its_twin(tmp_path, monkeypatch):
    monkeypatch.setenv("ZOE_PATH", str(tmp_path / "store"))
    storage = open_stanza("path")
    try:
        assert storage.getName() == os.path.realpath(tmp_path / "store")
    finally:
        storage.close()


@pytest.mark.parametrize(
    "line",
    [
        "lock-timeout 1.5s",
        "lock-timeout -5s",
        "read-only maybe",
        "backend fdb",
        "early-locks maybe",
        "early-lock-classes Length",
    ],
)
def test_a_bad_value_in_the_section_names_the_key(tmp_path, line):
    key, value = line.split()
    with pytest.raises(ValueError, match=f"<zoe> {key} '{value}'"):
        open_stanza(f"path {tmp_path / 'store'}", line)


def test_path_and_blob_dir_expand_the_home_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    storage = open_stanza("path ~/store", "blob-dir ~/blobs")
    try:
        assert storage.getName() == os.path.realpath(tmp_path / "store")
        assert blob_directory(storage) == os.path.realpath(tmp_path / "blobs")
    finally:
        storage.close()
    assert not os.path.exists("~")

    monkeypatch.setenv("ZOE_PATH", "~/other")
    storage = open_stanza()
    try:
        assert storage.getName() == os.path.realpath(tmp_path / "other")
    finally:
        storage.close()

    factory, _ = zodburi.resolve_uri(f"zoe://{tmp_path / 'third'}?blob-dir=~/more")
    storage = factory()
    try:
        assert blob_directory(storage) == os.path.realpath(tmp_path / "more")
    finally:
        storage.close()


def test_the_uri_does_not_read_the_twins(tmp_path, monkeypatch):
    monkeypatch.setenv("ZOE_READ_ONLY", "true")
    monkeypatch.setenv("ZOE_BACKEND", "no-such-backend")
    factory, _ = zodburi.resolve_uri(f"zoe://{tmp_path / 'store'}")
    storage = factory()
    try:
        assert storage.isReadOnly() is False
    finally:
        storage.close()


def test_the_uri_decodes_the_path_and_the_query(tmp_path):
    path = tmp_path / "a store"
    blobs = tmp_path / "the blobs"
    uri = f"zoe://{str(path).replace(' ', '%20')}?blob-dir={blobs}".replace(" ", "+")
    factory, _ = zodburi.resolve_uri(uri)
    storage = factory()
    try:
        assert storage.getName() == os.path.realpath(path)
        assert blob_directory(storage) == os.path.realpath(blobs)
    finally:
        storage.close()


def test_a_bad_value_in_the_uri_names_the_key(tmp_path):
    with pytest.raises(ValueError, match="lock-timeout='soon'"):
        zodburi.resolve_uri(f"zoe://{tmp_path}?lock-timeout=soon")


@pytest.mark.parametrize(
    "uri",
    [
        "zoe://host/store",
        "zoe://store",
        "zoe:///store#fragment",
        "zoe:store",
        "zoe://",
    ],
)
def test_the_uri_takes_only_an_absolute_path(uri):
    with pytest.raises(ValueError, match="zoe:///absolute/path"):
        zodburi.resolve_uri(uri)


def test_the_uri_refuses_a_repeated_key(tmp_path):
    with pytest.raises(ValueError, match="lock-timeout more than once"):
        zodburi.resolve_uri(f"zoe://{tmp_path}?lock-timeout=1&lock-timeout=5")


def test_the_uri_does_not_take_path_in_the_query(tmp_path):
    with pytest.raises(KeyError):
        zodburi.resolve_uri(f"zoe://{tmp_path}?path={tmp_path}")


def captured(monkeypatch):
    """Make zoe.Storage return its keyword arguments, and return them."""
    import zoe

    monkeypatch.setattr(zoe, "Storage", lambda path, **options: options)


def test_the_structural_merges_take_their_keys(tmp_path, monkeypatch):
    captured(monkeypatch)
    options = open_stanza(
        f"path {tmp_path}",
        "structural-merges shadow",
        "structural-merge-class BTrees.IOBTree.IOBucket off",
        "structural-merge-class BTrees.Length.Length=on",
        "posting-dicts shadow",
        f"resolution-log {tmp_path / 'merges.log'}",
    )
    assert options["structural_merges"] == "shadow"
    assert options["structural_merge_classes"] == {
        "BTrees.IOBTree.IOBucket": "off",
        "BTrees.Length.Length": "on",
    }
    assert options["posting_dicts"] == "shadow"
    assert options["resolution_log"] == str(tmp_path / "merges.log")


def test_the_structural_merges_take_their_twins(tmp_path, monkeypatch):
    captured(monkeypatch)
    monkeypatch.setenv("ZOE_STRUCTURAL_MERGES", "OFF")
    monkeypatch.setenv(
        "ZOE_STRUCTURAL_MERGE_CLASSES", "BTrees.IOBTree.IOBucket=on, A.B=shadow"
    )
    monkeypatch.setenv("ZOE_POSTING_DICTS", "ON")
    options = open_stanza(f"path {tmp_path}")
    assert options["structural_merges"] == "off"
    assert options["structural_merge_classes"] == {
        "BTrees.IOBTree.IOBucket": "on",
        "A.B": "shadow",
    }
    assert options["posting_dicts"] == "on"
    # A key of the section wins over its twin.
    options = open_stanza(f"path {tmp_path}", "structural-merge-class C.D off")
    assert options["structural_merge_classes"] == {"C.D": "off"}
    # Without the keys and the twins, the defaults of the storage stay.
    for name in list(os.environ):
        if name.startswith("ZOE_"):
            monkeypatch.delenv(name)
    options = open_stanza(f"path {tmp_path}")
    assert options["structural_merges"] is None
    assert options["structural_merge_classes"] is None
    assert options["posting_dicts"] is None
    assert options["resolution_log"] is None


def test_native_reader_takes_its_key_its_twin_and_the_uri(tmp_path, monkeypatch):
    storage = open_stanza(f"path {tmp_path / 'default'}")
    try:
        # True by default: zoe.reader.install gives the reader.
        assert storage.native_reader is True
    finally:
        storage.close()
    storage = open_stanza(f"path {tmp_path / 'key'}", "native-reader off")
    try:
        assert storage.native_reader is False
    finally:
        storage.close()
    monkeypatch.setenv("ZOE_NATIVE_READER", "off")
    storage = open_stanza(f"path {tmp_path / 'twin'}")
    try:
        assert storage.native_reader is False
    finally:
        storage.close()
    # The key wins over its twin.
    storage = open_stanza(f"path {tmp_path / 'both'}", "native-reader on")
    try:
        assert storage.native_reader is True
    finally:
        storage.close()
    factory, _ = zodburi.resolve_uri(f"zoe://{tmp_path / 'uri'}?native-reader=no")
    storage = factory()
    try:
        assert storage.native_reader is False
    finally:
        storage.close()


def test_the_catalog_mirrors_take_their_keys_their_twins_and_the_uri(
    tmp_path, monkeypatch
):
    captured(monkeypatch)
    options = open_stanza(
        f"path {tmp_path}",
        "catalog-memory 512MB",
        "catalog-window-tids 500",
        "catalog-window-seconds 2m",
        "catalog-rebase-rows 1000",
        "catalog-wait 3s",
    )
    assert options["catalog_memory"] == 512 * 1024 * 1024
    assert options["catalog_window_tids"] == 500
    assert options["catalog_window_seconds"] == 120
    assert options["catalog_rebase_rows"] == 1000
    assert options["catalog_wait"] == 3
    monkeypatch.setenv("ZOE_CATALOG_MEMORY", "1GB")
    monkeypatch.setenv("ZOE_CATALOG_WAIT", "2s")
    options = open_stanza(f"path {tmp_path}", "catalog-wait 5s")
    assert options["catalog_memory"] == 1024 * 1024 * 1024
    # A key of the section wins over its twin.
    assert options["catalog_wait"] == 5
    # Without the keys and the twins, the defaults of the storage stay.
    monkeypatch.delenv("ZOE_CATALOG_MEMORY")
    monkeypatch.delenv("ZOE_CATALOG_WAIT")
    options = open_stanza(f"path {tmp_path}")
    for name in ("memory", "window_tids", "window_seconds", "rebase_rows", "wait"):
        assert options[f"catalog_{name}"] is None
    factory, _ = zodburi.resolve_uri(
        f"zoe://{tmp_path}?catalog-rebase-rows=7&catalog-window-tids=3"
    )
    options = factory()
    assert options["catalog_rebase_rows"] == 7
    assert options["catalog_window_tids"] == 3


def test_the_storage_takes_the_settings_of_the_catalog_mirrors(tmp_path):
    storage = open_stanza(f"path {tmp_path}", "catalog-memory 64MB", "catalog-wait 2s")
    try:
        assert storage.catalog_supported() is True
        # A store without a registration key has no mirror.
        reply = storage.catalog_query(b"\0" * 7 + b"\1", b"\xff" * 8, {"c": []})
        assert reply["f"] == "not_registered"
        assert reply["tid"] == b"\xff" * 8
        # The plan comes first: an unknown key gives `plan`.
        reply = storage.catalog_query(b"\0" * 7 + b"\1", b"\xff" * 8, {"c": [], "o": 1})
        assert reply["f"] == "plan"
        with pytest.raises(ValueError):
            storage.catalog_query(b"\0" * 7 + b"\1", b"\xff" * 8, {"s": []})
        with pytest.raises(ValueError):
            storage.catalog_query(b"\1", b"\xff" * 8, {"c": []})
        assert storage._catalog_status(b"\0" * 7 + b"\1") is None
        counts = storage._catalog_counts()
        assert counts["zoe_catalog_queries_total"] == {"native": 0, "python": 0}
    finally:
        storage.close()


@pytest.mark.parametrize(
    "line",
    [
        "catalog-memory 0",
        "catalog-window-tids 0",
        "catalog-rebase-rows -1",
        "catalog-wait -2",
    ],
)
def test_a_bad_value_of_a_catalog_key_raises(tmp_path, line):
    with pytest.raises(ValueError):
        open_stanza(f"path {tmp_path}", line)


def rebase_rows_in_the_section(path, rows, monkeypatch):
    return open_stanza(f"path {path}", f"catalog-rebase-rows {rows}")


def rebase_rows_in_the_environment(path, rows, monkeypatch):
    monkeypatch.setenv("ZOE_CATALOG_REBASE_ROWS", str(rows))
    return open_stanza(f"path {path}")


def rebase_rows_in_the_constructor(path, rows, monkeypatch):
    import zoe

    return zoe.Storage(str(path), catalog_rebase_rows=rows)


@pytest.mark.parametrize(
    "open_with",
    [
        rebase_rows_in_the_section,
        rebase_rows_in_the_environment,
        rebase_rows_in_the_constructor,
    ],
)
def test_the_rebase_rows_of_the_catalog_are_1_or_more(tmp_path, monkeypatch, open_with):
    path = tmp_path / "store"
    # The reason is the one that `zoe serve` gives.
    reason = "the catalog rebase rows are 1 or more: 0 would rebase after each commit"
    with pytest.raises(ValueError, match=reason):
        open_with(path, 0, monkeypatch)
    # The refusal comes before the open: it makes no store.
    assert not path.exists()
    open_with(path, 1, monkeypatch).close()
    assert path.exists()


def test_the_window_tids_of_the_constructor_are_1_or_more(tmp_path):
    import zoe

    path = tmp_path / "store"
    with pytest.raises(ValueError, match="the catalog window tids are 1 or more"):
        zoe.Storage(str(path), catalog_window_tids=0)
    assert not path.exists()
    zoe.Storage(str(path), catalog_window_tids=1).close()
    assert path.exists()


@pytest.mark.parametrize(
    "line",
    [
        "structural-merges maybe",
        "structural-merge-class IOBucket off",
        "structural-merge-class BTrees.IOBTree.IOBucket sometimes",
        "posting-dicts perhaps",
    ],
)
def test_a_bad_merge_key_names_the_key(tmp_path, line):
    with pytest.raises(ValueError, match=line.split()[0]):
        open_stanza(f"path {tmp_path}", line)


def test_the_uri_takes_the_keys_of_the_structural_merges(tmp_path, monkeypatch):
    captured(monkeypatch)
    uri = (
        f"zoe://{tmp_path}?structural-merges=shadow"
        "&structural-merge-class=BTrees.IOBTree.IOBucket%3Doff"
        "&structural-merge-class=A.B%20on&posting-dicts=on"
    )
    factory, rest = config.resolve_uri(uri)
    options = factory()
    assert rest == {}
    assert options["structural_merges"] == "shadow"
    assert options["structural_merge_classes"] == {
        "BTrees.IOBTree.IOBucket": "off",
        "A.B": "on",
    }
    assert options["posting_dicts"] == "on"


# The keys of the size limits and of the staging memory, and their
# arguments of zoe.Storage.
GUARDRAILS = {
    "max-record-size": "max_record_size",
    "max-transaction-size": "max_transaction_size",
    "max-blob-size": "max_blob_size",
    "staging-memory": "staging_memory",
}


def test_the_guardrails_take_their_keys_their_twins_and_the_uri(tmp_path, monkeypatch):
    captured(monkeypatch)
    options = open_stanza(
        f"path {tmp_path}",
        "max-record-size 1KB",
        "max-transaction-size 2MB",
        "max-blob-size 1GB",
        "staging-memory 0",
    )
    assert options["max_record_size"] == 1024
    assert options["max_transaction_size"] == 2 * 1024 * 1024
    assert options["max_blob_size"] == 1024 * 1024 * 1024
    assert options["staging_memory"] == 0
    for key in GUARDRAILS:
        monkeypatch.setenv(config.twin(key), "4096")
    options = open_stanza(f"path {tmp_path}", "max-blob-size 8kb")
    assert options["max_record_size"] == 4096
    assert options["max_transaction_size"] == 4096
    assert options["staging_memory"] == 4096
    # A key of the section wins over its twin.
    assert options["max_blob_size"] == 8 * 1024
    # Without the keys and the twins, the storage sets no limit and keeps
    # its staging memory.
    for key in GUARDRAILS:
        monkeypatch.delenv(config.twin(key))
    options = open_stanza(f"path {tmp_path}")
    for argument in GUARDRAILS.values():
        assert options[argument] is None
    factory, rest = config.resolve_uri(
        f"zoe://{tmp_path}?max-record-size=100&max-transaction-size=200"
        "&max-blob-size=300&staging-memory=16MB"
    )
    options = factory()
    assert rest == {}
    assert options["max_record_size"] == 100
    assert options["max_transaction_size"] == 200
    assert options["max_blob_size"] == 300
    assert options["staging_memory"] == 16 * 1024 * 1024


@pytest.mark.parametrize(
    "line",
    [
        "max-record-size 0",
        "max-transaction-size -1",
        "max-blob-size large",
        "staging-memory -1",
    ],
)
def test_a_bad_value_of_a_guardrail_names_the_key(tmp_path, line):
    with pytest.raises(ValueError, match=line.split()[0]):
        open_stanza(f"path {tmp_path}", line)


@pytest.mark.parametrize(
    "argument", ["max_record_size", "max_transaction_size", "max_blob_size"]
)
def test_the_storage_refuses_a_size_limit_of_0(tmp_path, argument):
    import zoe

    with pytest.raises(ValueError, match=argument):
        zoe.Storage(str(tmp_path / "store"), **{argument: 0})
    assert not (tmp_path / "store").exists()


def commit_value(db, key, value):
    """Commit `value` under `key` of the root, or abort and raise."""
    import transaction

    manager = transaction.TransactionManager()
    conn = db.open(manager)
    try:
        conn.root()[key] = value
        manager.commit()
    except BaseException:
        manager.abort()
        raise
    finally:
        conn.close()


def test_a_record_over_max_record_size_raises_storage_error(tmp_path):
    import ZODB
    from ZODB.POSException import StorageError

    db = ZODB.DB(open_stanza(f"path {tmp_path}", "max-record-size 1KB"))
    try:
        commit_value(db, "small", "x" * 100)
        with pytest.raises(StorageError, match="max-record-size"):
            commit_value(db, "large", "x" * 2000)
        # The refusal wrote nothing, and the storage takes the next commit.
        commit_value(db, "next", "y")
        with db.transaction() as conn:
            assert sorted(conn.root()) == ["next", "small"]
    finally:
        db.close()


def test_a_transaction_over_max_transaction_size_raises_storage_error(tmp_path):
    import ZODB
    from persistent.mapping import PersistentMapping
    from ZODB.POSException import StorageError

    import zoe

    db = ZODB.DB(zoe.Storage(str(tmp_path), max_transaction_size=4096))
    try:
        commit_value(db, "fits", PersistentMapping({"a": "x" * 2000}))
        # Five different texts: the pickle keeps one copy of each.
        values = PersistentMapping({str(n): str(n) * 1000 for n in range(5)})
        with pytest.raises(StorageError, match="max-transaction-size"):
            commit_value(db, "over", values)
        with db.transaction() as conn:
            assert sorted(conn.root()) == ["fits"]
    finally:
        db.close()


def test_a_blob_over_max_blob_size_raises_storage_error(tmp_path):
    import ZODB
    from ZODB.blob import Blob
    from ZODB.POSException import StorageError

    import zoe

    def blob(content):
        value = Blob()
        with value.open("w") as file:
            file.write(content)
        return value

    db = ZODB.DB(zoe.Storage(str(tmp_path), max_blob_size=1000))
    try:
        commit_value(db, "fits", blob(b"b" * 1000))
        with pytest.raises(StorageError, match="max-blob-size"):
            commit_value(db, "over", blob(b"b" * 1001))
        with db.transaction() as conn:
            assert sorted(conn.root()) == ["fits"]
    finally:
        db.close()


def test_a_pickle_over_the_staging_memory_goes_to_a_spill_file(tmp_path):
    from ZODB.Connection import TransactionMetaData
    from ZODB.utils import z64

    import zoe

    storage = zoe.Storage(str(tmp_path), staging_memory=0)
    try:
        txn = TransactionMetaData()
        storage.tpc_begin(txn)
        storage.store(storage.new_oid(), z64, b"x" * 100, "", txn)
        spilled = [name.suffix for name in (tmp_path / "staging").iterdir()]
        assert spilled == [".spill"]
        storage.tpc_abort(txn)
        assert list((tmp_path / "staging").iterdir()) == []
    finally:
        storage.close()


def test_quota_takes_its_key_its_twin_and_the_uri(tmp_path, monkeypatch):
    captured(monkeypatch)
    assert open_stanza(f"path {tmp_path}", "quota 10GB")["quota"] == 10 * 1024**3
    monkeypatch.setenv(config.twin("quota"), "64KB")
    assert open_stanza(f"path {tmp_path}")["quota"] == 64 * 1024
    # A key of the section wins over its twin.
    assert open_stanza(f"path {tmp_path}", "quota 1mb")["quota"] == 1024 * 1024
    # Without the key and the twin, the storage has no quota.
    monkeypatch.delenv(config.twin("quota"))
    assert open_stanza(f"path {tmp_path}")["quota"] is None
    factory, rest = config.resolve_uri(f"zoe://{tmp_path}?quota=2GB")
    assert rest == {}
    assert factory()["quota"] == 2 * 1024**3


@pytest.mark.parametrize("value", ["0", "-1", "much"])
def test_a_bad_quota_names_the_key(tmp_path, value):
    with pytest.raises(ValueError, match="quota"):
        open_stanza(f"path {tmp_path}", f"quota {value}")


def test_the_storage_refuses_a_quota_of_0(tmp_path):
    import zoe

    with pytest.raises(ValueError, match="quota"):
        zoe.Storage(str(tmp_path / "store"), quota=0)
    assert not (tmp_path / "store").exists()


def test_a_vote_at_the_quota_raises_storage_error_and_a_pack_frees_room(tmp_path):
    import ZODB
    from ZODB.POSException import StorageError

    import zoe

    path = str(tmp_path / "store")
    # The length of the database file of a new store, about 1 MiB, stands
    # in for its rows until the walk of the tables ends: the quota is above
    # it.
    db = ZODB.DB(zoe.Storage(path, quota=2 * 1024 * 1024))
    try:
        commits = 0
        with pytest.raises(StorageError, match="quota") as raised:
            while commits < 64:
                # Random bytes do not compress. Each commit writes a new
                # revision of the root.
                commit_value(db, "value", os.urandom(128 * 1024))
                commits += 1
        assert commits >= 8
        assert path in str(raised.value)
        # The refused vote wrote nothing, and the storage reads.
        with db.transaction() as conn:
            assert sorted(conn.root()) == ["value"]
            assert len(conn.root()["value"]) == 128 * 1024
        # A pack removes the old revisions of the root: the next commit
        # passes.
        db.pack()
        commit_value(db, "value", b"after the pack")
        with db.transaction() as conn:
            assert conn.root()["value"] == b"after the pack"
    finally:
        db.close()


def test_the_read_sets_and_the_conflict_log_take_their_keys_their_twins_and_the_uri(
    tmp_path, monkeypatch
):
    captured(monkeypatch)
    options = open_stanza(
        f"path {tmp_path}",
        "read-sets 0.25",
        "read-sets-limit 100",
        f"conflict-log {tmp_path / 'conflicts.log'}",
        "conflict-log-size 64MB",
    )
    assert options["read_sets"] == 0.25
    assert options["read_sets_limit"] == 100
    assert options["conflict_log"] == str(tmp_path / "conflicts.log")
    assert options["conflict_log_size"] == 64 * 1024**2
    monkeypatch.setenv(config.twin("read-sets"), "1")
    monkeypatch.setenv(config.twin("read-sets-limit"), "4000")
    monkeypatch.setenv(config.twin("conflict-log"), "~/conflicts.log")
    monkeypatch.setenv(config.twin("conflict-log-size"), "1GB")
    monkeypatch.setenv("HOME", str(tmp_path))
    options = open_stanza(f"path {tmp_path}")
    assert options["read_sets"] == 1.0
    assert options["read_sets_limit"] == 4000
    assert options["conflict_log"] == str(tmp_path / "conflicts.log")
    assert options["conflict_log_size"] == 1024**3
    factory, _ = config.resolve_uri(
        f"zoe://{tmp_path}?read-sets=0.5&read-sets-limit=10&conflict-log=/c.log"
    )
    options = factory()
    assert options["read_sets"] == 0.5
    assert options["read_sets_limit"] == 10
    assert options["conflict_log"] == "/c.log"
    assert options["conflict_log_size"] is None


@pytest.mark.parametrize(
    "line",
    [
        "read-sets 1.5",
        "read-sets -0.1",
        "read-sets many",
        "read-sets-limit 0",
        "read-sets-limit 4001",
        "conflict-log-size 0",
    ],
)
def test_a_bad_value_of_the_read_sets_or_the_conflict_log_names_the_key(tmp_path, line):
    key = line.split()[0]
    with pytest.raises(ValueError, match=key):
        open_stanza(f"path {tmp_path}", line)


def test_a_client_takes_the_twins_of_the_read_sets(monkeypatch):
    assert config.client_read_sets(None, None) == (0.0, 4000)
    monkeypatch.setenv("ZOE_READ_SETS", "0.5")
    monkeypatch.setenv("ZOE_READ_SETS_LIMIT", "20")
    assert config.client_read_sets(None, None) == (0.5, 20)
    # The value of the section or of the caller wins over its twin.
    assert config.client_read_sets(1, 30) == (1.0, 30)
    monkeypatch.setenv("ZOE_READ_SETS", "2")
    with pytest.raises(ValueError, match="ZOE_READ_SETS"):
        config.client_read_sets(None, None)


# A loopback endpoint that no test reaches: the open of a provider sends
# no request.
ENDPOINT = "http://127.0.0.1:9/v1/embeddings"


def test_the_embed_keys_take_their_keys_their_twins_and_the_uri(tmp_path, monkeypatch):
    captured(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    options = open_stanza(
        f"path {tmp_path}",
        "embed-provider endpoint",
        "embed-model model-a",
        f"embed-endpoint {ENDPOINT}",
        "embed-request-model model-b",
        "embed-token-file ~/token",
        "embed-remote false",
        "embed-tls-ca ~/ca.pem",
        "embed-batch 8",
        "embed-request-bytes 64KB",
        "embed-concurrency 2",
        "embed-timeout 1m",
        "embed-retries 0",
        "embed-query-prefix query:",
        "embed-passage-prefix passage:",
        "embed-dimension 384",
    )
    assert {
        key: value for key, value in options.items() if key.startswith("embed_")
    } == {
        "embed_provider": "endpoint",
        "embed_model": "model-a",
        "embed_endpoint": ENDPOINT,
        "embed_request_model": "model-b",
        "embed_token_file": str(tmp_path / "token"),
        "embed_remote": False,
        "embed_tls_ca": str(tmp_path / "ca.pem"),
        "embed_batch": 8,
        "embed_request_bytes": 64 * 1024,
        "embed_concurrency": 2,
        "embed_timeout": 60,
        "embed_retries": 0,
        "embed_query_prefix": "query:",
        "embed_passage_prefix": "passage:",
        "embed_dimension": 384,
    }
    # The twins give the keys that the section does not set.
    monkeypatch.setenv("ZOE_EMBED_PROVIDER", "stub")
    monkeypatch.setenv("ZOE_EMBED_DIMENSION", "16")
    options = open_stanza(f"path {tmp_path}", "embed-dimension 8")
    assert options["embed_provider"] == "stub"
    assert options["embed_dimension"] == 8
    # Without a key and a twin, zoe.Storage gets no embed_ argument, so the
    # store has no provider.
    monkeypatch.delenv("ZOE_EMBED_PROVIDER")
    monkeypatch.delenv("ZOE_EMBED_DIMENSION")
    options = open_stanza(f"path {tmp_path}")
    assert not [key for key in options if key.startswith("embed_")]
    # The URI keeps the space at the end of a prefix.
    factory, _ = config.resolve_uri(
        f"zoe://{tmp_path}?embed-provider=stub&embed-dimension=4"
        "&embed-query-prefix=query%3A%20&embed-remote=true"
    )
    options = factory()
    assert options["embed_provider"] == "stub"
    assert options["embed_dimension"] == 4
    assert options["embed_query_prefix"] == "query: "
    assert options["embed_remote"] is True


def test_the_keys_of_the_onnx_provider_reach_the_storage(tmp_path, monkeypatch):
    captured(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    options = open_stanza(
        f"path {tmp_path}",
        "embed-provider onnx",
        "embed-model model-a",
        "embed-model-dir ~/models/model-a",
        "embed-threads 2",
        "embed-pooling cls",
        "embed-max-tokens 256",
    )
    assert {
        key: value for key, value in options.items() if key.startswith("embed_")
    } == {
        "embed_provider": "onnx",
        "embed_model": "model-a",
        "embed_model_dir": str(tmp_path / "models" / "model-a"),
        "embed_threads": 2,
        "embed_pooling": "cls",
        "embed_max_tokens": 256,
    }
    monkeypatch.setenv("ZOE_EMBED_MODEL_DIR", str(tmp_path / "twin"))
    options = open_stanza(f"path {tmp_path}", "embed-provider onnx")
    assert options["embed_model_dir"] == str(tmp_path / "twin")
    factory, _ = config.resolve_uri(
        f"zoe://{tmp_path}?embed-provider=onnx&embed-model=m"
        "&embed-model-dir=/models/m&embed-threads=1&embed-max-tokens=128"
    )
    options = factory()
    assert options["embed_model_dir"] == "/models/m"
    assert options["embed_threads"] == 1
    assert options["embed_max_tokens"] == 128


@pytest.mark.parametrize(
    "line",
    [
        "embed-remote maybe",
        "embed-batch -1",
        "embed-request-bytes 0",
        "embed-timeout 0",
        "embed-dimension many",
        "embed-threads -1",
        "embed-max-tokens many",
    ],
)
def test_a_bad_value_of_an_embed_key_names_the_key(tmp_path, line):
    with pytest.raises(ValueError, match=line.split()[0]):
        open_stanza(f"path {tmp_path}", line)
    assert not os.listdir(tmp_path)


@pytest.mark.parametrize(
    ("lines", "key"),
    [
        (["embed-provider stub"], "embed-dimension"),
        (["embed-provider stub", "embed-dimension 8", "embed-model m"], "embed-model"),
        (["embed-provider onnx"], "embed-provider"),
        (["embed-provider cloud"], "embed-provider"),
        (["embed-model model-a"], "embed-endpoint"),
        ([f"embed-endpoint {ENDPOINT}"], "embed-model"),
        (
            [f"embed-endpoint {ENDPOINT}", "embed-model m", "embed-batch 0"],
            "embed-batch",
        ),
        (["embed-provider stub", "embed-dimension 70000"], "embed-dimension"),
        (
            [f"embed-endpoint {ENDPOINT}", "embed-model m", "embed-model-dir /m"],
            "embed-model-dir",
        ),
        (
            [f"embed-endpoint {ENDPOINT}", "embed-model m", "embed-pooling max"],
            "embed-pooling",
        ),
        (["embed-endpoint ftp://127.0.0.1/", "embed-model m"], "embed-endpoint"),
    ],
)
def test_keys_that_do_not_agree_raise_value_error_that_names_the_key(
    tmp_path, lines, key
):
    store = tmp_path / "store"
    with pytest.raises(ValueError, match=key):
        open_stanza(f"path {store}", *lines)
    assert not store.exists()


@pytest.mark.parametrize(
    "url",
    ["https://embed.example.org/v1/embeddings", "http://192.0.2.1:8080/v1/embeddings"],
)
def test_a_remote_endpoint_without_embed_remote_raises_storage_error(tmp_path, url):
    from ZODB.POSException import StorageError

    store = tmp_path / "store"
    host = url.split("/")[2].split(":")[0]
    with pytest.raises(StorageError, match="embed-remote") as raised:
        open_stanza(f"path {store}", f"embed-endpoint {url}", "embed-model model-a")
    assert host in str(raised.value)
    factory, _ = config.resolve_uri(
        f"zoe://{store}?embed-endpoint={url}&embed-model=model-a"
    )
    with pytest.raises(StorageError, match="embed-remote"):
        factory()
    assert not store.exists()


def test_the_open_logs_the_provider_and_the_counts_give_its_metrics(tmp_path, caplog):
    token = tmp_path / "token"
    token.write_text("zoe-test-t0ken-31d9\n")
    caplog.set_level("INFO", logger="zoe.storage")
    storage = open_stanza(
        f"path {tmp_path / 'one'}",
        f"embed-endpoint {ENDPOINT}?tenant=q7",
        "embed-model model-a",
        f"embed-token-file {token}",
    )
    try:
        embedding = storage._catalog_counts()["embedding"]
    finally:
        storage.close()
    assert embedding["provider"] == "endpoint"
    assert embedding["model"] == "model-a"
    assert embedding["remote"] is False
    assert embedding["zoe_vectors_remote_bytes_total"] == 0
    for role in ("query", "passage"):
        latency = embedding["zoe_embed_latency_seconds"][role]
        assert latency["count"] == 0
        assert latency["sum"] == 0
        assert all(count == 0 for _, count in latency["buckets"])
    lines = [r for r in caplog.records if "embedding provider" in r.getMessage()]
    assert [r.levelname for r in lines] == ["INFO"]
    line = lines[0].getMessage()
    for part in ("endpoint", "model-a", "127.0.0.1:9", "loopback"):
        assert part in line, line
    for secret in ("t0ken", "/v1/embeddings", "tenant"):
        assert secret not in caplog.text

    # The stub logs at WARNING: its vectors carry no meaning.
    caplog.clear()
    storage = open_stanza(
        f"path {tmp_path / 'two'}", "embed-provider stub", "embed-dimension 8"
    )
    try:
        embedding = storage._catalog_counts()["embedding"]
    finally:
        storage.close()
    assert (embedding["provider"], embedding["model"]) == ("stub", "stub-8")
    lines = [r for r in caplog.records if "embedding provider" in r.getMessage()]
    assert [r.levelname for r in lines] == ["WARNING"]
    assert "stub-8" in lines[0].getMessage()

    # A store without a key has no provider.
    storage = open_stanza(f"path {tmp_path / 'three'}")
    try:
        assert storage._catalog_counts()["embedding"] is None
    finally:
        storage.close()


def test_the_storage_takes_the_embed_arguments(tmp_path):
    from ZODB.POSException import StorageError

    import zoe

    with pytest.raises(ValueError, match="embed-batch"):
        zoe.Storage(str(tmp_path / "a"), embed_batch=-1)
    with pytest.raises(ValueError, match="embed-timeout"):
        zoe.Storage(str(tmp_path / "a"), embed_timeout=-1.0)
    with pytest.raises(StorageError, match="embed-token-file"):
        zoe.Storage(
            str(tmp_path / "a"),
            embed_endpoint=ENDPOINT,
            embed_model="model-a",
            embed_token_file=str(tmp_path / "missing"),
        )
    # With embed_remote, a remote https host passes the rule, and the open
    # reads the certificates.
    with pytest.raises(StorageError, match="embed-tls-ca"):
        zoe.Storage(
            str(tmp_path / "a"),
            embed_endpoint="https://embed.example.org/v1/embeddings",
            embed_model="model-a",
            embed_remote=True,
            embed_tls_ca=str(tmp_path / "missing.pem"),
        )
    assert not (tmp_path / "a").exists()
