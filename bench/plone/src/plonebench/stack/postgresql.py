"""The PostgreSQL of the stack `relstorage`.

The harness makes a cluster of its own for each fixture, and each run starts a
server on a copy of it. It takes no address of another server, because a
fill of RelStorage empties the database.

The server listens on 127.0.0.1 alone, on the server port of the run, and
trusts each connection from there. It runs with its default settings.
"""

from __future__ import annotations

import signal
import subprocess
from pathlib import Path

from plonebench.stack.config import Settings

USER = "bench"
DATABASE = "zodb"
MEGABYTES = {"MB": 1, "GB": 1024}


def dsn(settings: Settings) -> str:
    return f"host=127.0.0.1 port={settings.server_port} dbname={DATABASE} user={USER}"


def section(
    settings: Settings, blob_dir: Path, name: str, label: str = ""
) -> list[str]:
    """Return the lines of a section of RelStorage. The cache has the size of
    the cache of a ZEO client, and takes each record up to 1 MB: by default,
    it takes none above 16 KB."""
    return [
        f"<relstorage{label and f' {label}'}>",
        f"  name {name}",
        "  keep-history true",
        f"  blob-dir {blob_dir}",
        "  shared-blob-dir false",
        f"  cache-local-mb {_megabytes(settings.client_cache)}",
        "  cache-local-object-max 1MB",
        "  <postgresql>",
        "    driver psycopg2",
        f"    dsn {dsn(settings)}",
        "  </postgresql>",
        "</relstorage>",
    ]


def command(data: Path, settings: Settings) -> list[str]:
    """Return the command of a server on the cluster `data`."""
    return [
        "postgres",
        "-D",
        str(data),
        "-c",
        "listen_addresses=127.0.0.1",
        "-c",
        f"port={settings.server_port}",
        # The path of a socket in the run directory can be too long.
        "-c",
        "unix_socket_directories=",
    ]


def create(data: Path) -> None:
    """Make an empty cluster in `data`."""
    _run("initdb", "-D", str(data), "-U", USER, "--auth=trust", "--locale=C.UTF-8")


def create_database(settings: Settings) -> None:
    """Make the database of RelStorage in the server that runs."""
    _run("createdb", *_address(settings), DATABASE)


def ready(settings: Settings) -> bool:
    """Tell if the server takes connections."""
    done = subprocess.run(
        ["pg_isready", "-q", *_address(settings)], stdout=subprocess.DEVNULL
    )
    return done.returncode == 0


def stop(process: subprocess.Popen) -> None:
    """Ask the server to end its connections and to stop. On SIGTERM alone, it
    waits until each client is gone."""
    if process.poll() is None:
        process.send_signal(signal.SIGINT)


def version() -> str | None:
    """Return the version of the server on PATH, or None without one."""
    try:
        return _run("postgres", "--version").split()[-1]
    except OSError:
        return None


def _megabytes(size: str) -> int:
    """Return a size such as 128MB as the number that RelStorage takes."""
    return int(size[:-2]) * MEGABYTES[size[-2:].upper()]


def _address(settings: Settings) -> list[str]:
    return ["-h", "127.0.0.1", "-p", str(settings.server_port), "-U", USER]


def _run(*command: str) -> str:
    done = subprocess.run(command, capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"{command[0]} failed:\n{done.stdout}{done.stderr}")
    return done.stdout
