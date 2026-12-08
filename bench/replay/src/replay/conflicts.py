"""The synthetic stand-in of G6 (ADR 0068): the conflicts of a B5 run of the
scenario `edit` with the read sets on, each raised again on a fork by
`zoe replay`.

    python -m replay.conflicts [--fixture NAME] [--steps USERS:SECONDS,...]
                               [--warmup SECONDS] [--out DIR]

`just bench replay conflicts` runs it in the environment of bench/plone,
with `src/` of bench/replay on PYTHONPATH. It runs B5
(`plonebench.runner.run`) on the stack `zoe-native`, with the scenario
`edit` and the fixture `small` by default, and keeps the store. The run
gives `zoe serve` the option `--conflict-log` with the file `conflicts.log`
of DIR, and each `<zoeclient>` of the instances the key `read-sets 1`. Then,
for each record of the conflict log, it runs `zoe replay --conflict ID` with
a fork of its own under DIR, and counts the records whose conflict raised
again: the command exits with 0.

It prints the count of the conflicts and the count that raised again, and
writes `conflicts.json` in DIR: for each record its id, its side, the oid,
the class and the exception class of its conflict, and the exit code of
`zoe replay`. The reports of `zoe replay` go to `reports/` of DIR. No file
holds a pickle but the conflict log, which stays beside the store of the
run. It exits with 0 when every record raised again, else with 1.
"""

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

from benchcommon import servers as common

# The scenario and the stack of the stand-in (ADR 0068, section 7).
SCENARIO = "edit"
STACK = "zoe-native"

# The key of `<zoeclient>` that samples every transaction.
READ_SETS = "      read-sets 1\n"


def replay_all(binary: Path, store: Path, log: Path, work: Path) -> list[dict]:
    """Run `zoe replay` for each record of the conflict log `log` of the
    store `store`, each with a fork of its own under `work`. Return one
    entry for each record, in the order of the log."""
    forks = work / "forks"
    reports = work / "reports"
    forks.mkdir(parents=True, exist_ok=True)
    reports.mkdir(parents=True, exist_ok=True)
    found = []
    for line in log.read_text().splitlines():
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except ValueError:
            # A last line that a stop cut.
            continue
        raised = record.get("raised") or {}
        oid = raised.get("oid") or next(iter(record.get("unresolved") or []), None)
        done = subprocess.run(
            [
                str(binary),
                "replay",
                "--path",
                str(store),
                "--fork",
                str(forks / record["id"]),
                "--conflict",
                record["id"],
                "--conflict-log",
                str(log),
            ],
            capture_output=True,
            env=common.scrubbed(),
        )
        (reports / f"{record['id']}.txt").write_bytes(done.stdout + done.stderr)
        # A fork holds the records of the store at the fork tid: it goes
        # once its report is written.
        shutil.rmtree(forks / record["id"], ignore_errors=True)
        found.append(
            {
                "id": record["id"],
                "side": record["side"],
                "oid": oid,
                "class": raised.get("class") or _class_of(record, oid),
                "error": raised.get("error"),
                "exit": done.returncode,
            }
        )
    return found


def _class_of(record: dict, oid: str | None) -> str | None:
    """Return the class of the staged record of `oid` in `record`."""
    for stored in record.get("stores", ()):
        if stored["oid"] == oid:
            return stored["class"]
    return None


def run_b5(fixture: str | None, steps: str, warmup: float, run_dir: Path, log: Path):
    """Run B5 with the conflict log and the read sets on, and keep the
    store. Return the directory of the store of `zoe serve`."""
    from plonebench import __main__ as plonebench
    from plonebench import runner
    from plonebench.stack import processes

    serve_options = processes.serve_options
    zope_conf = processes.zope_conf

    def with_conflict_log(settings):
        return [*serve_options(settings), "--conflict-log", str(log)]

    def with_read_sets(config, settings, home, name):
        text = zope_conf(config, settings, home, name)
        return text.replace("    </zoeclient>", READ_SETS + "    </zoeclient>", 1)

    processes.serve_options = with_conflict_log
    processes.zope_conf = with_read_sets
    try:
        runner.run(
            runner.RunOptions(
                stack=STACK,
                scenario=SCENARIO,
                fixture=fixture or plonebench.default_fixture(),
                steps=plonebench.parse_steps(steps),
                warmup=warmup,
                keep_store=True,
                out=run_dir,
            )
        )
    finally:
        processes.serve_options = serve_options
        processes.zope_conf = zope_conf
    return run_dir / "store" / "zoe"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m replay.conflicts")
    parser.add_argument("--fixture", default=None, help="a fixture of B5")
    parser.add_argument("--steps", default="1:60,4:60,16:60", help="users:seconds,...")
    parser.add_argument("--warmup", type=float, default=60.0)
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="the directory of the result, target/bench/replay/conflicts/<started> "
        "by default",
    )
    args = parser.parse_args(argv)
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    work = args.out or Path("target/bench/replay/conflicts") / stamp
    work = work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    log = work / "conflicts.log"
    store = run_b5(args.fixture, args.steps, args.warmup, work / "run", log)
    records = replay_all(common.zoe_binary(), store, log, work) if log.exists() else []
    again = sum(record["exit"] == 0 for record in records)
    result = {
        "scenario": SCENARIO,
        "stack": STACK,
        "run": str(work / "run"),
        "conflicts": len(records),
        "raised_again": again,
        "records": records,
    }
    (work / "conflicts.json").write_text(json.dumps(result, indent=1))
    for record in records:
        if record["exit"] != 0:
            print(
                f"replay.conflicts: {record['id']} ({record['side']}, "
                f"{record['class']}) exits with {record['exit']}: see "
                f"{work / 'reports' / (record['id'] + '.txt')}",
                file=sys.stderr,
            )
    print(f"conflicts: {len(records)}")
    print(f"raised again: {again}")
    print(f"result: {work / 'conflicts.json'}")
    return 0 if again == len(records) else 1


if __name__ == "__main__":
    sys.exit(main())
