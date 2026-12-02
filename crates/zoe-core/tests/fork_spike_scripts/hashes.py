"""Print one hash of every file below the directories of the arguments,
the lock files left out."""

import hashlib
import os
import sys

h = hashlib.blake2b()
count = 0
for top in sys.argv[1:]:
    for d, dirs, files in sorted(os.walk(top)):
        dirs.sort()
        for f in sorted(files):
            if f == "lock":
                continue
            p = os.path.join(d, f)
            h.update(os.path.relpath(p, top).encode())
            with open(p, "rb") as fh:
                h.update(fh.read())
            count += 1
print(f"{h.hexdigest()[:32]} {count} files")
