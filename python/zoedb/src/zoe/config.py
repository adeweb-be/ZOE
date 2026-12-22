"""The `<zoe>` section of ZConfig and the `zoe://` URI of zodburi.

`%import zoe` loads `component.xml`, which declares the `<zoe>` section and
the `<zoeclient>` section. The `<zodb>` and `<zodb_db>` sections take either
as their storage. The `zoe` entry point of `zodburi.resolvers` names
`resolve_uri`.

`<zoeclient>` opens a `zoe.zeo.ClientStorage`. It takes every key of
`<zeoclient>`, with the same values, `wait-timeout`, `native`,
`early-locks`, `early-lock-classes`, `prefetch-references`, `read-sets`,
`read-sets-limit` and `native-reader`, and an `<ssl>` section with the keys
of the `<ssl>` section of ZEO's `<clientstorage>`. Only
`prefetch-references`, `read-sets` and `read-sets-limit` have an
environment twin, `ZOE_PREFETCH_REFERENCES`, `ZOE_READ_SETS` and
`ZOE_READ_SETS_LIMIT`, which `zoe.zeo.ClientStorage` reads too; the other
keys have none, as `<zeoclient>` has none.

The keys are in kebab-case. The query of the URI takes the same keys with
the same values. Each key has an environment variable, its twin: `ZOE_` and
the key in upper case, with `_` for `-`. The twin gives the value of a key
only when the section does not set it. The URI does not read the twins. An
empty value counts as not set.

`encryption-key-file` and `encryption-key-command` name the source of the
wrapping key of an encrypted store (ADR 0065, section 6). The section does
not read their twins: `zoe.Storage` reads the environment itself when no
source is named, so that `ZOE_ENCRYPTION_KEY`, the key text, takes part in
the same rule. A source that the section or the URI names wins over the
environment, and two sources of the environment raise
`EncryptionKeyError`. `zoe.Storage` reads the twin of `plain-blob-dir`,
`ZOE_PLAIN_BLOB_DIR`, itself too (ADR 0065, section 8). ZConfig gives each
value of the section as text, and this module converts the section, the
twins and the URI with the same converters.

The `embed-*` keys give the embedding provider of the store (ADR 0072,
section 8). Without any of them, the store has no provider, and nothing is
embedded. `zoe.Storage` checks them before the open of the store: keys that
do not agree raise `ValueError`, and an endpoint off the loopback without
`embed-remote` raises `StorageError`. `embed-provider onnx` needs a build of
the extension with the feature `onnx`. ZConfig strips the spaces at the end
of a value, so a prefix that ends with a space comes through the URI only.

The `vector-*` keys give the vector index of the store (ADR 0073, section
5). `zoe.Storage` refuses `vector-backend qdrant` with `ValueError`, which
names `zoe serve`: the backend qdrant is a backend of `zoe serve` only.
"""

import os
import re
import urllib.parse

from ZConfig.datatypes import stock_datatypes
from ZODB.config import BaseConfig

from zoe import zodb

# The backends that this version builds.
BACKENDS = ("redb",)


def backend(value):
    """Return the name of a backend. Refuse a backend that is not built."""
    if value not in BACKENDS:
        raise ValueError(
            f"unknown backend {value!r}: the backends are {', '.join(BACKENDS)}"
        )
    return value


def early_locks(value):
    """Return the boolean of `early-locks`."""
    return stock_datatypes["boolean"](value)


def class_names(value):
    """Return the classes of `early-lock-classes`, as a tuple of
    `module.name`. The value separates them with spaces or commas."""
    names = tuple(name for name in re.split(r"[\s,]+", value.strip()) if name)
    for name in names:
        if not re.fullmatch(r"[\w.]+\.\w+", name):
            raise ValueError(f"{name!r} is not module.name")
    return names


def lock_timeout(value):
    """Return whole seconds, as ZConfig's time-interval gives them.

    Refuse a negative time.
    """
    seconds = stock_datatypes["time-interval"](value)
    if seconds < 0:
        raise ValueError("the lock timeout is 0 or more seconds")
    return seconds


def compression(value):
    """Return the compression of the records that the store writes.

    The value is `none`, `zstd` or `zstd:LEVEL`, in any case. The store
    parses it again.
    """
    text = value.strip().lower()
    if re.fullmatch(r"none|zstd(:[+-]?[0-9]+)?", text):
        return text
    raise ValueError(f"{value!r} is not none, zstd or zstd:LEVEL")


def merge_mode(value):
    """Return the mode of the structural merges: on, shadow or off."""
    text = value.strip().lower()
    if text in ("on", "shadow", "off"):
        return text
    raise ValueError(f"{value!r} is not on, shadow or off")


def class_modes(value):
    """Return the modes of classes of the structural merges, as a dict.

    The value is one `CLASS MODE` or `CLASS=MODE`, or several of them
    separated by commas, as the twin gives them. The class is
    `module.name`.
    """
    modes = {}
    for item in value.split(","):
        match = re.fullmatch(r"\s*([\w.]+\.\w+)\s*(?:=|\s)\s*(\w+)\s*", item)
        if not match:
            raise ValueError(f"{item.strip()!r} is not CLASS MODE")
        modes[match.group(1)] = merge_mode(match.group(2))
    return modes


def cache_size(value):
    """Return the most bytes of the page cache of the store, as ZConfig's
    byte-size gives them, such as 256MB. Refuse less than 0."""
    size = stock_datatypes["byte-size"](value)
    if size < 0:
        raise ValueError("the cache size is 0 or more bytes")
    return size


def size_limit(value):
    """Return a size limit of the store, in bytes, as ZConfig's byte-size
    gives it, such as 16MB. Refuse 0 and less."""
    size = stock_datatypes["byte-size"](value)
    if size <= 0:
        raise ValueError("a size limit is 1 byte or more")
    return size


def staging_memory(value):
    """Return the staged pickles that one transaction keeps in memory, in
    bytes, as ZConfig's byte-size gives them, such as 16MB. Refuse less
    than 0."""
    size = stock_datatypes["byte-size"](value)
    if size < 0:
        raise ValueError("the staging memory is 0 or more bytes")
    return size


def quota(value):
    """Return the quota of the store, in bytes, as ZConfig's byte-size
    gives it, such as 10GB. Refuse 0 and less."""
    size = stock_datatypes["byte-size"](value)
    if size <= 0:
        raise ValueError("a quota is 1 byte or more")
    return size


def read_sets(value):
    """Return the share of the transactions that send their read set: a
    number from 0 to 1."""
    return zodb.read_sets_rate(stock_datatypes["float"](value))


def read_sets_limit(value):
    """Return the most pairs of one read set: an int from 1 to 4,000."""
    return zodb.read_sets_limit(stock_datatypes["integer"](value))


def outbox_max_age(value):
    """Return the bound of the outbox, in seconds, as ZConfig's
    time-interval gives it, such as 7d. Refuse a negative time."""
    return seconds(value)


def catalog_memory(value):
    """Return the bound of the catalog mirrors of the store, in bytes, as
    ZConfig's byte-size gives it, such as 2GB. Refuse 0 and less."""
    size = stock_datatypes["byte-size"](value)
    if size <= 0:
        raise ValueError("the catalog memory is more than 0 bytes")
    return size


def count(value):
    """Return a count: an int, 0 or more."""
    number = stock_datatypes["integer"](value)
    if number < 0:
        raise ValueError(f"{value!r} is not a count, 0 or more")
    return number


def pack_step(value):
    """Return the most rows of one step of a pack: an int, 1 or more."""
    number = count(value)
    if number < 1:
        raise ValueError("a step of a pack holds 1 row or more")
    return number


# The longest pause after a step of a pack, in milliseconds.
MAX_PACK_PAUSE = 1000


def pack_pause(value):
    """Return the pause after a step of a pack, in milliseconds: an int
    from 0 to 1,000."""
    number = count(value)
    if number > MAX_PACK_PAUSE:
        raise ValueError(
            f"{value!r}: a pause after a step of a pack is 0 to "
            f"{MAX_PACK_PAUSE} milliseconds"
        )
    return number


def window_tids(value):
    """Return the change sets of the mirror window: an int, 1 or more."""
    number = count(value)
    if number < 1:
        raise ValueError("the mirror window holds 1 change set or more")
    return number


def rebase_rows(value):
    """Return the rows past which a mirror rebases: an int, 1 or more."""
    number = stock_datatypes["integer"](value)
    if number < 1:
        raise ValueError(
            "the catalog rebase rows are 1 or more: 0 would rebase after each commit"
        )
    return number


def seconds(value):
    """Return seconds, as ZConfig's time-interval gives them, such as 10m
    or 1s. Refuse a negative time."""
    number = stock_datatypes["time-interval"](value)
    if number < 0:
        raise ValueError(f"{value!r} is not a time of 0 or more seconds")
    return number


def positive_seconds(value):
    """Return seconds, as ZConfig's time-interval gives them, such as 30s.
    Refuse 0 and less."""
    number = seconds(value)
    if number <= 0:
        raise ValueError(f"{value!r} is not a time of more than 0 seconds")
    return number


# The keys of the embedding provider of a store (ADR 0072, section 8), and
# the converters of their values. `zoe.Storage` checks their ranges and
# their agreement.
EMBED_KEYS = {
    "embed-provider": stock_datatypes["string"],
    "embed-model": stock_datatypes["string"],
    "embed-endpoint": stock_datatypes["string"],
    "embed-request-model": stock_datatypes["string"],
    "embed-token-file": stock_datatypes["string"],
    "embed-remote": stock_datatypes["boolean"],
    "embed-tls-ca": stock_datatypes["string"],
    "embed-batch": count,
    "embed-request-bytes": size_limit,
    "embed-concurrency": count,
    "embed-timeout": positive_seconds,
    "embed-retries": count,
    "embed-model-dir": stock_datatypes["string"],
    "embed-threads": count,
    "embed-pooling": stock_datatypes["string"],
    "embed-query-prefix": stock_datatypes["string"],
    "embed-passage-prefix": stock_datatypes["string"],
    "embed-max-tokens": count,
    "embed-dimension": count,
}


def vector_memory(value):
    """Return the bound of the vector indexes of the store, in bytes, as
    ZConfig's byte-size gives it, such as 2GB. Refuse 0 and less."""
    size = stock_datatypes["byte-size"](value)
    if size <= 0:
        raise ValueError("the vector memory is more than 0 bytes")
    return size


# The keys of the vector index of a store (ADR 0073, section 5), and the
# converters of their values. `zoe.Storage` checks the backend.
VECTOR_KEYS = {
    "vector-backend": stock_datatypes["string"],
    "vector-memory": vector_memory,
    "vector-graph-rows": count,
}

# The keys and the converters of their values.
KEYS = {
    "path": stock_datatypes["string"],
    "blob-dir": stock_datatypes["string"],
    "backend": backend,
    "lock-timeout": lock_timeout,
    "early-locks": early_locks,
    "early-lock-classes": class_names,
    "read-only": stock_datatypes["boolean"],
    "pack-gc": stock_datatypes["boolean"],
    "pack-retention": count,
    "pack-step": pack_step,
    "pack-pause": pack_pause,
    "compression": compression,
    "cache-size": cache_size,
    "max-record-size": size_limit,
    "max-transaction-size": size_limit,
    "max-blob-size": size_limit,
    "staging-memory": staging_memory,
    "quota": quota,
    "outbox-max-age": outbox_max_age,
    "structural-merges": merge_mode,
    "structural-merge-class": class_modes,
    "posting-dicts": merge_mode,
    "resolution-log": stock_datatypes["string"],
    "read-sets": read_sets,
    "read-sets-limit": read_sets_limit,
    "conflict-log": stock_datatypes["string"],
    "conflict-log-size": size_limit,
    "native-reader": stock_datatypes["boolean"],
    "catalog-memory": catalog_memory,
    "catalog-window-tids": window_tids,
    "catalog-window-seconds": seconds,
    "catalog-rebase-rows": rebase_rows,
    "catalog-wait": seconds,
    "encryption-key-file": stock_datatypes["string"],
    "encryption-key-command": stock_datatypes["string"],
    "plain-blob-dir": stock_datatypes["string"],
    "plain-blob-cache-size": cache_size,
    **EMBED_KEYS,
    **VECTOR_KEYS,
}

# The keys of the embedding provider whose leading ~ is the home directory.
EMBED_PATHS = ("embed-token-file", "embed-tls-ca", "embed-model-dir")

# The keys of the source of the wrapping key. `zoe.Storage` and `zoe
# serve` read their twins, and `ZOE_ENCRYPTION_KEY`, themselves.
KEY_SOURCES = ("encryption-key-file", "encryption-key-command")

# The keys whose twins `zoe.Storage` reads itself, so the section does not
# read them: the key sources and the directory of the plain blob directory
# (ADR 0065, section 8).
OWN_TWINS = (*KEY_SOURCES, "plain-blob-dir")

# The keys that a section and a URI can give more than once. Their values
# add up.
MULTIKEYS = ("structural-merge-class",)


# The twins whose name is not the name of their key: a key that comes
# once for each value has a twin that takes them all.
TWINS = {"structural-merge-class": "ZOE_STRUCTURAL_MERGE_CLASSES"}


def twin(key):
    """Return the name of the environment twin of a key."""
    return TWINS.get(key) or "ZOE_" + key.upper().replace("-", "_")


def convert(key, text, source):
    """Convert the text of a key. Name the source in an error."""
    try:
        return KEYS[key](text)
    except ValueError as error:
        raise ValueError(f"{source}: {error}") from None


def prefetch_references(value):
    """Return the setting `prefetch-references` of the native client.

    `value` is the boolean of the section or of the caller, or None when
    neither sets it. Then the twin gives the value, and without the twin
    the setting is true. An empty twin counts as not set.
    """
    if value is not None:
        return bool(value)
    name = twin("prefetch-references")
    text = os.environ.get(name, "")
    if not text:
        return True
    try:
        return stock_datatypes["boolean"](text)
    except ValueError as error:
        raise ValueError(f"{name}={text!r}: {error}") from None


def client_read_sets(rate, limit):
    """Return the settings `read-sets` and `read-sets-limit` of a client.

    `rate` and `limit` are the values of the section or of the caller, or
    None when neither sets them. Then their twins, `ZOE_READ_SETS` and
    `ZOE_READ_SETS_LIMIT`, give them, and without a twin the default
    applies: 0 and 4,000. An empty twin counts as not set.
    """
    found = []
    for key, value in (("read-sets", rate), ("read-sets-limit", limit)):
        if value is None:
            name = twin(key)
            text = os.environ.get(name, "")
            if text:
                value = convert(key, text, f"{name}={text!r}")
        found.append(value)
    return zodb.read_sets_rate(found[0]), zodb.read_sets_limit(found[1])


def open_storage(settings):
    """Open a `zoe.Storage` with settings, a dict of converted values.

    The keys of settings are the keys of the section. A missing key takes
    its default.
    """
    import zoe

    path = settings.get("path")
    if not path:
        raise ValueError(f"<zoe> needs path, or the {twin('path')} variable")
    blob_dir = settings.get("blob-dir")
    resolution_log = settings.get("resolution-log")
    conflict_log = settings.get("conflict-log")
    key_file = settings.get("encryption-key-file")
    plain_blob_dir = settings.get("plain-blob-dir")
    # Only the keys that the settings give, so that a store without them
    # has no provider.
    embedding = {}
    for key in EMBED_KEYS:
        value = settings.get(key)
        if value is not None:
            if key in EMBED_PATHS:
                value = os.path.expanduser(value)
            embedding[key.replace("-", "_")] = value
    return zoe.Storage(
        os.path.expanduser(path),
        read_only=settings.get("read-only", False),
        lock_timeout=settings.get("lock-timeout"),
        early_locks=settings.get("early-locks", False),
        early_lock_classes=settings.get("early-lock-classes"),
        blob_dir=os.path.expanduser(blob_dir) if blob_dir else None,
        pack_gc=settings.get("pack-gc", True),
        pack_retention=settings.get("pack-retention", 0),
        pack_step=settings.get("pack-step"),
        pack_pause=settings.get("pack-pause"),
        compression=settings.get("compression"),
        cache_size=settings.get("cache-size"),
        max_record_size=settings.get("max-record-size"),
        max_transaction_size=settings.get("max-transaction-size"),
        max_blob_size=settings.get("max-blob-size"),
        staging_memory=settings.get("staging-memory"),
        quota=settings.get("quota"),
        outbox_max_age=settings.get("outbox-max-age"),
        structural_merges=settings.get("structural-merges"),
        structural_merge_classes=settings.get("structural-merge-class"),
        posting_dicts=settings.get("posting-dicts"),
        resolution_log=os.path.expanduser(resolution_log) if resolution_log else None,
        read_sets=settings.get("read-sets"),
        read_sets_limit=settings.get("read-sets-limit"),
        conflict_log=os.path.expanduser(conflict_log) if conflict_log else None,
        conflict_log_size=settings.get("conflict-log-size"),
        native_reader=settings.get("native-reader", True),
        catalog_memory=settings.get("catalog-memory"),
        catalog_window_tids=settings.get("catalog-window-tids"),
        catalog_window_seconds=settings.get("catalog-window-seconds"),
        catalog_rebase_rows=settings.get("catalog-rebase-rows"),
        catalog_wait=settings.get("catalog-wait"),
        encryption_key_file=os.path.expanduser(key_file) if key_file else None,
        encryption_key_command=settings.get("encryption-key-command"),
        plain_blob_dir=os.path.expanduser(plain_blob_dir) if plain_blob_dir else None,
        plain_blob_cache_size=settings.get("plain-blob-cache-size"),
        vector_backend=settings.get("vector-backend"),
        vector_memory=settings.get("vector-memory"),
        vector_graph_rows=settings.get("vector-graph-rows"),
        **embedding,
    )


class ZoeStorage(BaseConfig):
    """The `<zoe>` section. `open` opens its `zoe.Storage`."""

    def open(self):
        settings = {}
        for key in KEYS:
            given = getattr(self.config, key.replace("-", "_"))
            if key in MULTIKEYS:
                # A key that comes once for each value.
                texts = [text for text in given or () if text]
                if texts:
                    modes = {}
                    for text in texts:
                        modes.update(convert(key, text, f"<zoe> {key} {text!r}"))
                    settings[key] = modes
                    continue
                given = None
            text = given
            source = f"<zoe> {key} {text!r}"
            if not text and key not in OWN_TWINS:
                text = os.environ.get(twin(key), "")
                source = f"{twin(key)}={text!r}"
            if text:
                settings[key] = convert(key, text, source)
        return open_storage(settings)


def resolve_uri(uri):
    """Return the storage factory and the database keywords of a URI.

    The URI is `zoe:///absolute/path?key=value&...`. The path of the URI is
    the path of the store. The query takes the keys of the section, except
    path, each at most once; `structural-merge-class` comes once for each
    class. The other query keys go to zodburi, which takes the keys of the
    database, such as `database_name`, and refuses the rest.
    """
    parts = urllib.parse.urlsplit(uri)
    path = urllib.parse.unquote(parts.path)
    if parts.netloc or parts.fragment or not os.path.isabs(path):
        raise ValueError(f"{uri!r} is not a zoe:///absolute/path URI")
    settings = {"path": path}
    rest = {}
    for name, text in urllib.parse.parse_qsl(parts.query):
        if name in MULTIKEYS:
            value = convert(name, text, f"{name}={text!r}")
            settings.setdefault(name, {}).update(value)
        elif name in KEYS and name != "path":
            if name in settings:
                raise ValueError(f"{uri!r} gives {name} more than once")
            settings[name] = convert(name, text, f"{name}={text!r}")
        else:
            rest[name] = text
    return lambda: open_storage(settings), rest


class ZoeClient(BaseConfig):
    """The `<zoeclient>` section. `open` opens its `zoe.zeo.ClientStorage`.

    It gives the keys of `<zeoclient>` as `ZODB.config.ZEOClient` gives them,
    `wait-timeout` as `wait_timeout`, `native` as `native`,
    `early-locks` and `early-lock-classes` as `early_locks` and
    `early_lock_classes`, `prefetch-references` as `_prefetch_references`,
    None when the section does not set it, `read-sets` and
    `read-sets-limit` as `read_sets` and `read_sets_limit`, None when the
    section does not set them, and `native-reader` as `_native_reader`. It
    gives the `<ssl>` section as it is: the native client reads its files,
    and ZEO's client gets the context that ZEO's `<ssl>` section gives.
    """

    def open(self):
        return self._open_client(self.config.native)

    def _open_client(self, native):
        """Open the client, with the native client inside when `native`
        is true. `native` is None when the section has no key `native`:
        the default of `zoe.zeo.ClientStorage` applies."""
        from zoe.zeo import ClientStorage

        config = self.config
        options = {}
        for name in ("blob_cache_size", "blob_cache_size_check", "client_label"):
            value = getattr(config, name)
            if value is not None:
                options[name] = value
        return ClientStorage(
            [server.address for server in config.server],
            blob_dir=config.blob_dir,
            shared_blob_dir=config.shared_blob_dir,
            storage=config.storage,
            cache_size=config.cache_size,
            name=config.name,
            client=config.client,
            var=config.var,
            min_disconnect_poll=config.min_disconnect_poll,
            max_disconnect_poll=config.max_disconnect_poll,
            wait=config.wait,
            read_only=config.read_only,
            read_only_fallback=config.read_only_fallback,
            drop_cache_rather_verify=config.drop_cache_rather_verify,
            username=config.username,
            password=config.password,
            realm=config.realm,
            wait_timeout=config.wait_timeout,
            native=native,
            early_locks=config.early_locks,
            early_lock_classes=class_names(config.early_lock_classes or ""),
            _ssl_section=config.ssl,
            read_sets=config.read_sets,
            read_sets_limit=config.read_sets_limit,
            _prefetch_references=config.prefetch_references,
            _native_reader=config.native_reader,
            **options,
        )
