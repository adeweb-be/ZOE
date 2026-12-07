"""Tests of the Dagger function `loupe-e2e`.

`loupe-e2e` builds Loupe and runs its end-to-end tests in the `loupe`
profile of the devenv shell, in a Linux container. So the tests also run
on a host that is not Linux. The function fails when a test fails. The
Dagger CLI calls it `loupe-e-2-e`; `just ci loupe-e2e` gives that name.
Run these tests inside `devenv shell`, with a Dagger engine:
`just release test`.
"""

import re
import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SPECS = Path("apps/loupe/tests/e2e")

# The summary line of the spec reporter of WebdriverIO.
SUMMARY = re.compile(r"Spec Files:\s+(\d+) passed, (\d+) total")

FAILING_SPEC = """\
describe("a spec that fails", () => {
  it("fails", () => {
    throw new Error("this spec fails on purpose");
  });
});
"""


def loupe_e2e(source=None):
    args = ["--source", str(source)] if source is not None else []
    return subprocess.run(
        ["dagger", "call", "--mod", str(REPO / "ci"), "loupe-e-2-e", *args],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    )


def tree(dest):
    """Copy the files of the repository that git tracks or does not ignore."""
    files = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=REPO,
        capture_output=True,
        check=True,
    ).stdout.split(b"\0")
    for name in filter(None, files):
        path = REPO / name.decode()
        if path.is_file():
            target = dest / name.decode()
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
    return dest


def test_the_specs_of_the_repository_pass():
    result = loupe_e2e()
    output = result.stdout + result.stderr
    assert result.returncode == 0, output[-5000:]
    summary = SUMMARY.search(output)
    assert summary is not None, output[-5000:]
    passed, total = map(int, summary.groups())
    assert passed == total == len(list((REPO / SPECS).glob("*.spec.ts")))


def test_a_failing_spec_fails_the_function(tmp_path):
    source = tree(tmp_path / "src")
    # One spec that fails is enough. The other specs do not run.
    for spec in (source / SPECS).glob("*.spec.ts"):
        spec.unlink()
    (source / SPECS / "fails.spec.ts").write_text(FAILING_SPEC)
    result = loupe_e2e(source)
    output = result.stdout + result.stderr
    assert result.returncode != 0, output[-5000:]
    assert "this spec fails on purpose" in output, output[-5000:]
