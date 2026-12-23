"""`python -m zoe.serve -C FILE`: run `zoe serve` from a `<zoe-server>` section.

The file is a ZConfig file with one `<zoe-server>` section, which
`%import zoe` declares. The keys of the section, except `binary`, are the
options of `zoe serve` without `--`, as in its TOML configuration file.
Each `<storage NAME>` subsection is a `[storages.NAME]` table, with the
keys `path`, `blob-dir`, `read-only`, `pack-gc`, `pack-retention`,
`pack-step`, `pack-pause`, `quota`, `outbox-max-age`, `encryption-key-file`,
`encryption-key-command`, the `embed-*` keys of the embedding provider of
its store (ADR 0072), the `vector-*` keys of its vector index and the
`qdrant-*` keys of the backend qdrant of that index (ADR 0073). The
`embed-*`, `vector-*` and `qdrant-*` keys of the section give the provider
and the vector index of the store of `path` only. The key
`structural-merge-class`, once for each class, is the table
`[structural-merge-classes]`.

The module writes the settings as a TOML file into a file that has no
name on disk, and replaces itself with `zoe serve --config` on that file.
On Linux, the file is a memory file. On other platforms, it is a
temporary file whose name the module removes. So no Python stays in the
process of the server, a supervisor stops the server with SIGTERM, and no
value of the section goes into the arguments of the process.

The section names the wrapping key of an encrypted store by a file or a
command, never by the key itself. `ZOE_ENCRYPTION_KEY`, the key text,
reaches the server through its environment, never through its arguments.

The wheel has no server. The binary is the `binary` key of the section,
else `ZOE_BINARY`, else the `zoe` binary on the PATH. The search on the
PATH skips a script, such as the console script `zoe` of the wheel.

An error in the file exits with 2 before the server starts. A missing
binary exits with 1.
"""

import argparse
import io
import os
import sys
import tempfile

import ZConfig
from ZConfig.datatypes import stock_datatypes

from zoe.config import EMBED_KEYS, EMBED_PATHS, KEY_SOURCES, VECTOR_KEYS, twin

# The keys of the backend qdrant of the vector index of a store, a backend
# of `zoe serve` only (ADR 0073, section 5). `zoe serve` checks them.
QDRANT_KEYS = ("qdrant-url", "qdrant-api-key-file", "qdrant-prefix")

# The exit code of a failure, and of a usage error, as for `zoe`.
FAILURE = 1
USAGE = 2

# The keys of the section that are options of `zoe serve`.
KEYS = (
    "path",
    "blob-dir",
    "quota",
    "encryption-key-file",
    "encryption-key-command",
    "listen",
    "admin-listen",
    "mcp-listen",
    "mcp-principal",
    "mcp-principal-inactive",
    "mcp-principal-history",
    "mcp-answers-memory",
    "replication-listen",
    "read-listen",
    "peer",
    "peer-tls-ca",
    "replication-timeout",
    "feed-connections",
    "election",
    "invalidation-queue-size",
    "invalidation-age",
    "client-queue-size",
    "cache-size",
    "max-record-size",
    "max-transaction-size",
    "max-blob-size",
    "staging-memory",
    "catalog-memory",
    "catalog-window-tids",
    "catalog-window-seconds",
    "catalog-rebase-rows",
    "catalog-wait",
    "compression",
    "lock-timeout",
    "max-frame-size",
    "shutdown-timeout",
    "idle-timeout",
    "transaction-timeout",
    "outbox-max-age",
    "scrub-interval",
    "scrub-rate",
    "blocking-threads",
    "lock-warn",
    "transaction-warn",
    "log-format",
    "read-only",
    "pack-gc",
    "pack-retention",
    "pack-step",
    "pack-pause",
    "shared-blob-dir",
    "tls-cert",
    "tls-key",
    "tls-client-ca",
    "tls-read-only-client-ca",
    "structural-merges",
    "structural-merge-class",
    "posting-dicts",
    "resolution-log",
    "conflict-log",
    "conflict-log-size",
    *EMBED_KEYS,
    *VECTOR_KEYS,
    *QDRANT_KEYS,
)

# The keys that come once for each value. They go to tables of the file.
MULTIKEYS = ("structural-merge-class",)

# The keys whose value is a boolean.
BOOLEANS = (
    "read-only",
    "pack-gc",
    "shared-blob-dir",
    "embed-remote",
    "mcp-principal-inactive",
    "mcp-principal-history",
)

# The keys whose leading ~ is the home directory.
PATHS = (
    "path",
    "blob-dir",
    "encryption-key-file",
    "tls-cert",
    "tls-key",
    "tls-client-ca",
    "tls-read-only-client-ca",
    "peer-tls-ca",
    "resolution-log",
    "conflict-log",
    *EMBED_PATHS,
    "qdrant-api-key-file",
)

SCHEMA = """
<schema>
  <import package="zoe"/>
  <section type="zoe-server" name="*" attribute="server" required="yes"/>
</schema>
"""


class UsageError(Exception):
    """An error in the configuration file."""


def load(url):
    """Return the `<zoe-server>` section of the file or URL `url`."""
    schema = ZConfig.loadSchemaFile(io.StringIO(SCHEMA))
    try:
        config, _ = ZConfig.loadConfig(schema, url)
    except (ZConfig.ConfigurationError, ValueError) as error:
        raise UsageError(str(error)) from None
    return config.server


def toml_string(text):
    """Return `text` as a basic string of TOML."""
    out = ['"']
    for char in text:
        if char in '"\\':
            out.append("\\" + char)
        elif char < " " or char == "\x7f":
            out.append(f"\\u{ord(char):04x}")
        else:
            out.append(char)
    out.append('"')
    return "".join(out)


def settings(section):
    """Return the keys of `zoe serve` that the section sets.

    An empty value counts as not set. `read-only`, `pack-gc`,
    `shared-blob-dir`, `embed-remote`, `mcp-principal-inactive` and
    `mcp-principal-history` become booleans, and the other values stay
    text, which `zoe serve` checks.
    """
    values = {}
    for key in KEYS:
        if key in MULTIKEYS:
            continue
        text = getattr(section, key.replace("-", "_"))
        if not text:
            continue
        if key in BOOLEANS:
            try:
                values[key] = stock_datatypes["boolean"](text)
            except ValueError as error:
                raise UsageError(f"<zoe-server> {key}: {error}") from None
        elif key in PATHS:
            values[key] = os.path.expanduser(text)
        else:
            values[key] = text
    return values


def class_modes(section):
    """Return the modes of the classes of the key `structural-merge-class`
    of the section, as a dict of class to mode."""
    from zoe.config import class_modes as read

    modes = {}
    for text in section.structural_merge_class or ():
        if text:
            try:
                modes.update(read(text))
            except ValueError as error:
                raise UsageError(
                    f"<zoe-server> structural-merge-class: {error}"
                ) from None
    return modes


def toml(section):
    """Return the configuration file of `zoe serve` for the section."""
    lines = []
    for key, value in settings(section).items():
        if isinstance(value, bool):
            lines.append(f"{key} = {str(value).lower()}")
        else:
            lines.append(f"{key} = {toml_string(value)}")
    modes = class_modes(section)
    if modes:
        lines.append("")
        lines.append("[structural-merge-classes]")
        for name, mode in modes.items():
            lines.append(f"{toml_string(name)} = {toml_string(mode)}")
    # ZConfig refuses two subsections with the same name.
    for storage in section.storages:
        lines.append("")
        lines.append(f"[storages.{toml_string(storage.getSectionName())}]")
        lines.append(f"path = {toml_string(os.path.expanduser(storage.path))}")
        if storage.blob_dir:
            lines.append(
                f"blob-dir = {toml_string(os.path.expanduser(storage.blob_dir))}"
            )
        lines.append(f"read-only = {str(storage.read_only).lower()}")
        # The key is true by default, so only false goes to the table.
        if not storage.pack_gc:
            lines.append("pack-gc = false")
        if storage.pack_retention is not None:
            lines.append(f"pack-retention = {storage.pack_retention}")
        if storage.pack_step is not None:
            lines.append(f"pack-step = {storage.pack_step}")
        if storage.pack_pause is not None:
            lines.append(f"pack-pause = {storage.pack_pause}")
        if storage.quota:
            lines.append(f"quota = {toml_string(storage.quota)}")
        if storage.outbox_max_age:
            lines.append(f"outbox-max-age = {toml_string(storage.outbox_max_age)}")
        if storage.encryption_key_file:
            path = os.path.expanduser(storage.encryption_key_file)
            lines.append(f"encryption-key-file = {toml_string(path)}")
        if storage.encryption_key_command:
            command = storage.encryption_key_command
            lines.append(f"encryption-key-command = {toml_string(command)}")
        lines.extend(retrieval(storage))
    return "\n".join(lines) + "\n"


def retrieval(storage):
    """Return the lines of the `embed-*`, `vector-*` and `qdrant-*` keys of
    the `<storage NAME>` subsection `storage`, for its table. An empty value
    counts as not set."""
    lines = []
    name = storage.getSectionName()
    for key in (*EMBED_KEYS, *VECTOR_KEYS, *QDRANT_KEYS):
        text = getattr(storage, key.replace("-", "_"))
        if not text:
            continue
        if key in BOOLEANS:
            try:
                flag = stock_datatypes["boolean"](text)
            except ValueError as error:
                raise UsageError(f"<storage {name}> {key}: {error}") from None
            lines.append(f"{key} = {str(flag).lower()}")
        else:
            value = os.path.expanduser(text) if key in PATHS else text
            lines.append(f"{key} = {toml_string(value)}")
    return lines


def environment(section, environ):
    """Return the environment of `zoe serve`.

    It is `environ` without the twin of each key that the section sets, so
    the section wins over the twins, as in the `<zoe>` section. The twins
    of the key sources stay: they give the key of each store that names
    none, and `zoe serve` puts a source that the section names first.
    """
    given = {twin(key) for key in settings(section) if key not in KEY_SOURCES}
    if class_modes(section):
        given.add(twin("structural-merge-class"))
    return {name: value for name, value in environ.items() if name not in given}


def is_script(path):
    """Tell if the file `path` starts with `#!`."""
    try:
        with open(path, "rb") as file:
            return file.read(2) == b"#!"
    except OSError:
        return True


def find_binary(section, environ):
    """Return the path of the `zoe` binary, or None.

    A name with a `/` is the path. Another name is searched on the PATH of
    `environ`, and the search skips a script.
    """
    name = os.path.expanduser(section.binary or environ.get("ZOE_BINARY") or "zoe")
    if "/" in name:
        return name
    for directory in environ.get("PATH", os.defpath).split(os.pathsep):
        path = os.path.join(directory or ".", name)
        if os.path.isfile(path) and os.access(path, os.X_OK) and not is_script(path):
            return path
    return None


def _write_all(descriptor, data):
    """Write all of `data` to `descriptor`, or raise `OSError`.

    A short write that ends at a line would give a valid file without its
    last keys.
    """
    view = memoryview(data)
    while view:
        written = os.write(descriptor, view)
        if written == 0:
            raise OSError("the configuration file of zoe serve took no byte")
        view = view[written:]


def config_file(text):
    """Write `text` into a file that has no name on disk.

    Return the inheritable descriptor of the file, and the path through
    which `zoe serve` opens it. On Linux, the file is a memory file, and
    the path is in /proc. Other platforms have no memory file. There, the
    file is a temporary file of mode 0600 in a private directory. The
    function removes the name of the file and the directory at once, and
    the path is in /dev/fd.
    """
    data = text.encode()
    if hasattr(os, "memfd_create"):
        descriptor = os.memfd_create("zoe-serve.toml", 0)
        _write_all(descriptor, data)
        path = f"/proc/self/fd/{descriptor}"
    else:
        directory = tempfile.mkdtemp(prefix="zoe-serve-")
        try:
            descriptor, name = tempfile.mkstemp(suffix=".toml", dir=directory)
            os.unlink(name)
        finally:
            os.rmdir(directory)
        _write_all(descriptor, data)
        # On macOS, an open of /dev/fd/N shares the offset of the
        # descriptor. So zoe serve reads from that offset, and it must be 0.
        os.lseek(descriptor, 0, os.SEEK_SET)
        path = f"/dev/fd/{descriptor}"
    os.set_inheritable(descriptor, True)
    return descriptor, path


def main(argv=None):
    """Run `zoe serve` with the `<zoe-server>` section of the file of `-C`.

    On success, the process becomes `zoe serve` and the call does not
    return. Else return the exit code.
    """
    parser = argparse.ArgumentParser(
        prog="python -m zoe.serve",
        description="Run zoe serve with the <zoe-server> section of a ZConfig file.",
    )
    parser.add_argument(
        "-C", dest="file", required=True, metavar="FILE", help="the ZConfig file"
    )
    args = parser.parse_args(argv)
    environ = dict(os.environ)
    try:
        section = load(args.file)
        text = toml(section)
        env = environment(section, environ)
    except UsageError as error:
        print(f"{parser.prog}: {error}", file=sys.stderr)
        return USAGE
    binary = find_binary(section, environ)
    if binary is None:
        print(
            f"{parser.prog}: no zoe binary: give the key binary of <zoe-server>, "
            "or ZOE_BINARY, or put the zoe binary on the PATH",
            file=sys.stderr,
        )
        return FAILURE
    # The file stays open in zoe serve, which reads it through `path`.
    try:
        descriptor, path = config_file(text)
    except OSError as error:
        print(
            f"{parser.prog}: cannot write the configuration: {error}", file=sys.stderr
        )
        return FAILURE
    command = [binary, "serve", "--config", path]
    sys.stdout.flush()
    sys.stderr.flush()
    try:
        os.execve(binary, command, env)
    except OSError as error:
        os.close(descriptor)
        print(f"{parser.prog}: cannot run {binary}: {error}", file=sys.stderr)
        return FAILURE


if __name__ == "__main__":
    sys.exit(main())
