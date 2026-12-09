"""Acceptance test: the rehearsal of an upgrade on a fork (F24, gate item G1).

`just plone zoe rehearsal [BASE]` rehearses the upgrade of the Plone sites
of a store on a fork of the store. Without BASE, the base is the synthetic
stand-in: a copy of the ZOE store of the B5 fixture `small`, in
`target/plone/zoe/var/rehearsal/stand-in`, whose recorded version of the
profile of Plone a script lowers, so that the upgrade steps of the installed
plone.app.upgrade run again. The recipe records the hash of every file of
the base, makes the fork `target/plone/zoe/var/rehearsal/fork`, runs
`portal_migration.upgrade()` for each Plone site of the fork, reads each
site over HTTP, runs `zoe verify` on the fork, records the hashes of the
base again and deletes the fork. Its last line of stdout is a JSON report
of counts and booleans.

Run it inside `devenv shell`: `just plone test plone/tests/test_rehearsal.py`.
It builds the zoe scenario, and the fixture `small` when it is missing. The
first build needs the network.
"""

import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
WORK = REPO / "target" / "plone" / "zoe" / "var" / "rehearsal"
STAND_IN = WORK / "stand-in"
FORK = WORK / "fork"
# The longest time of one rehearsal, with the builds, in seconds.
RUN_TIME = 3600

# plonebench.corpus imports only the standard library.
sys.path.insert(0, str(REPO / "bench" / "plone" / "src"))
from plonebench import corpus  # noqa: E402


def fixture():
    """Return the folder of the B5 fixture `small`."""
    spec = corpus.PRESETS["small"]
    return REPO / "target" / "bench" / "plone" / "fixtures" / f"small-{spec.digest()}"


def command(*args):
    return ["just", "plone", "zoe", "rehearsal", *args]


def last_line(text):
    return text.strip().splitlines()[-1]


def assert_counts_and_booleans(value):
    """Fail when the report holds a value that is not a count, a boolean or
    a map of these."""
    if isinstance(value, dict):
        for item in value.values():
            assert_counts_and_booleans(item)
    else:
        assert isinstance(value, (bool, int)), value


def test_the_rehearsal_on_the_stand_in():
    result = subprocess.run(
        command(),
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
        timeout=RUN_TIME,
    )
    assert result.returncode == 0, result.stdout[-5000:] + result.stderr[-5000:]
    line = last_line(result.stdout)
    report = json.loads(line)
    assert report["stand_in"] is True
    # Each site of the stand-in ran its upgrade steps, which wrote on the
    # fork, and answered over HTTP.
    assert report["sites"] >= 1
    assert report["upgrade_steps"] >= 1
    assert report["transactions"] >= 1
    assert report["records"] >= 1
    assert report["sites_read"] == report["sites"]
    # zoe verify found nothing on the fork, and the base kept every byte.
    assert report["verify"]["findings"] == 0
    assert report["base_unchanged"] is True
    assert not FORK.exists()
    # The report holds counts and booleans only: no title of the fixture.
    assert_counts_and_booleans(report)
    manifest = json.loads((fixture() / "manifest.json").read_text())
    assert manifest["items"]
    for item in manifest["items"]:
        assert item["title"] not in line


def test_a_base_that_changes_during_the_run_fails_the_rehearsal(tmp_path):
    # The recipe makes a new work folder. A fork of an earlier run that
    # stopped hard must not count as the fork of this run.
    shutil.rmtree(WORK, ignore_errors=True)
    out, err = tmp_path / "stdout", tmp_path / "stderr"
    with open(out, "w") as stdout, open(err, "w") as stderr:
        process = subprocess.Popen(
            command(), cwd=REPO, stdout=stdout, stderr=stderr, text=True
        )
        try:
            # The recipe hashes the base before it makes the fork. Change
            # a file of the base once the fork exists.
            deadline = time.monotonic() + RUN_TIME
            while not (FORK / "zoe.redb").exists():
                assert process.poll() is None, (
                    out.read_text()[-5000:] + err.read_text()[-5000:]
                )
                assert time.monotonic() < deadline, "the recipe made no fork"
                time.sleep(0.05)
            (STAND_IN / "changed-during-the-run").write_bytes(b"a new file")
            process.wait(timeout=RUN_TIME)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    assert process.returncode != 0, out.read_text()[-5000:]
    report = json.loads(last_line(out.read_text()))
    assert report["base_unchanged"] is False
    assert not FORK.exists()
