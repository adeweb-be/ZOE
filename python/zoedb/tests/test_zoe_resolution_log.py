"""Acceptance test of the mode of the resolution log of `zoe.Storage` (ADR
0042).

The lines of the log hold users, descriptions and keys of the store. So the
storage creates the file with the mode 0600, also under a umask that gives
each local user the read bit. A file that exists keeps its mode.
"""

import os
import stat
import subprocess
import sys

TIMEOUT = 60

# Open and close a storage with a resolution log, then write a file with the
# default mode.
OPEN = """
import sys
import zoe
store, log, other = sys.argv[1:]
zoe.Storage(store, resolution_log=log).close()
open(other, "w").close()
"""


def open_storage(store, log, other):
    """Open the storage `store` in a child process with a umask of 022. The
    umask of the test process does not change."""
    subprocess.run(
        [sys.executable, "-c", OPEN, str(store), str(log), str(other)],
        check=True,
        timeout=TIMEOUT,
        umask=0o022,
    )


def mode(path):
    """Return the permission bits of `path`."""
    return stat.S_IMODE(os.stat(path).st_mode)


def test_the_resolution_log_is_readable_by_its_owner_only(tmp_path):
    store, log, other = (tmp_path / name for name in ("store", "merges.log", "other"))
    open_storage(store, log, other)
    assert mode(log) == 0o600
    # The umask reached the child: another file has its read bits.
    assert mode(other) == 0o644
    # A file that exists keeps its mode.
    os.chmod(log, 0o640)
    open_storage(store, log, other)
    assert mode(log) == 0o640
