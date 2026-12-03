"""Spike: the open of an encrypted store with a wrong key, with no key, and
the open of a plain store with a key. Each case runs in a child process,
because the spike keeps one data key per process."""
import os
import subprocess
import sys

root = sys.argv[1]
code = (
    "import sys, zoe\n"
    "try:\n"
    "    s = zoe.Storage(sys.argv[1]); print('OPENED', len(s)); s.close()\n"
    "except Exception as e:\n"
    "    print('REFUSED', type(e).__name__, e)\n"
)


def run(path, key):
    env = dict(os.environ)
    env.pop("SPIKE_ENCRYPTION_KEY_FILE", None)
    if key:
        env["SPIKE_ENCRYPTION_KEY_FILE"] = key
    out = subprocess.run([sys.executable, "-c", code, path], env=env, capture_output=True, text=True)
    return (out.stdout + out.stderr).strip().splitlines()[-1]


k1, k2 = sys.argv[2], sys.argv[3]
print("sealed, right key :", run(os.path.join(root, "sealed/a"), k1))
print("sealed, wrong key :", run(os.path.join(root, "sealed/a"), k2))
print("sealed, no key    :", run(os.path.join(root, "sealed/a"), None))
print("plain, a key      :", run(os.path.join(root, "plain/a"), k1))
print("plain, no key     :", run(os.path.join(root, "plain/a"), None))
