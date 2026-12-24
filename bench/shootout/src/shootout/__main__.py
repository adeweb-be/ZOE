"""The command line of the harness. `just bench` calls it."""

import argparse
import json
import os
import sys
from pathlib import Path

import jsonschema
from benchcommon import files

from shootout import client, failover, native, publish, run, save, versus
from shootout.layout import result_path, write_index
from shootout.storages import STORAGES

# The harness runs from its source tree, so the schema is beside it.
SCHEMA = publish.SCHEMAS / publish.SCHEMA_OF["shootout"]
# The families that write one result file, with the name of each in a
# message.
FAMILIES = {
    "client": "the client benchmark",
    "native": "the native gate",
    "versus": "the comparison",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="shootout", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    run_cmd = commands.add_parser("run", help="run the baseline and write the results")
    run_cmd.add_argument("--quick", action="store_true", help="run the quick set only")
    run_cmd.add_argument(
        "--storage",
        nargs="+",
        choices=sorted(STORAGES),
        help="the storages to run "
        "(default: all; relstorage and relstorage-hf only with a DSN)",
    )
    run_cmd.add_argument(
        "--dsn",
        default=os.environ.get("ZOE_BENCH_PG_DSN"),
        help="the PostgreSQL DSN for relstorage and relstorage-hf "
        "(default: $ZOE_BENCH_PG_DSN)",
    )
    run_cmd.add_argument(
        "--machine",
        help="the machine name in the results "
        "(default: $ZOE_BENCH_MACHINE, else the CPU model)",
    )
    run_cmd.add_argument(
        "--output",
        type=Path,
        default=Path("target/bench/results"),
        help="the root of the results tree (default: %(default)s)",
    )
    run_cmd.add_argument(
        "--workdir",
        type=Path,
        default=Path("target/bench/work"),
        help="where the storages write their files: each value of a cell runs on "
        "a fresh store there, and the harness removes it when the value ends "
        "(default: %(default)s)",
    )

    index_cmd = commands.add_parser(
        "index",
        help="rewrite index.json of a results tree, of version 2 (ADR 0054)",
    )
    index_cmd.add_argument("root", type=Path)

    publish_cmd = commands.add_parser(
        "publish",
        help="copy result documents into a checkout of the results repository "
        "and rewrite its index.json; it never commits and never pushes",
    )
    publish_cmd.add_argument(
        "--main",
        default=publish.MAIN,
        metavar="REF",
        help="the branch that holds the commit of each document (default: %(default)s)",
    )
    publish_cmd.add_argument(
        "sources",
        nargs="+",
        metavar="SRC",
        help="a document, or a directory whose *.json files are documents",
    )
    publish_cmd.add_argument(
        "checkout", metavar="CHECKOUT", help="a checkout of the results repository"
    )

    # The options of a run of the client benchmark, of the native gate or of
    # the benchmark of a failover.
    family = argparse.ArgumentParser(add_help=False)
    family.add_argument(
        "--machine",
        help="the machine name in the result "
        "(default: $ZOE_BENCH_MACHINE, else the CPU model)",
    )
    family.add_argument(
        "--workdir",
        type=Path,
        default=Path("target/bench/work"),
        help="where the servers write their stores and the caches their "
        "files; the run removes them when it ends (default: %(default)s)",
    )
    family.add_argument(
        "--output",
        type=Path,
        help="the result file (default: target/bench/<family>/<started>.json)",
    )

    client_cmd = commands.add_parser(
        "client",
        help="the client benchmark: ZEO.ClientStorage against the native client",
    )
    client_cmds = client_cmd.add_subparsers(dest="action", required=True)
    client_run = client_cmds.add_parser(
        "run",
        parents=[family],
        help="run both clients against each server and write one result",
    )
    client_run.add_argument(
        "--objects",
        type=_positive,
        default=client.OBJECTS,
        help="the objects that each worker loads in a cold or warm round "
        "(default: %(default)s)",
    )
    client_run.add_argument(
        "--server",
        nargs="+",
        choices=client.SERVERS,
        default=list(client.SERVERS),
        help="the servers to run against (default: both)",
    )
    client_run.add_argument(
        "--commits",
        type=_positive,
        help="the commits of each worker in a commit round "
        "(default: max(1, objects // 50))",
    )
    client_run.add_argument(
        "--rounds",
        type=_positive,
        default=client.ROUNDS,
        help="the rounds of each row, at least 3 (default: %(default)s)",
    )
    client_report = client_cmds.add_parser(
        "report", help="print the rows of a result and the verdict"
    )
    client_report.add_argument("result", type=Path)

    native_cmd = commands.add_parser(
        "native",
        help="the phase 3 gate: zoe serve through the native client against ZEO",
    )
    native_cmds = native_cmd.add_subparsers(dest="action", required=True)
    native_run = native_cmds.add_parser(
        "run",
        parents=[family],
        help="run the gate, write one result and print the report",
    )
    native_run.add_argument(
        "--cell",
        nargs="+",
        type=_native_cell,
        help="run only these cells, as MODE:CONCURRENCY:SIZE, such as "
        "processes:16:102400 (default: the 6 cells of the gate)",
    )
    native_run.add_argument(
        "--scenario",
        nargs="+",
        choices=native.SCENARIOS,
        help="run only these scenarios (default: all 5)",
    )
    native_report = native_cmds.add_parser(
        "report", help="print the rows of a result and the verdict"
    )
    native_report.add_argument("result", type=Path)

    versus_cmd = commands.add_parser(
        "versus",
        help="ZOE against FileStorage and RelStorage, with the method of the "
        "native gate",
    )
    versus_cmds = versus_cmd.add_subparsers(dest="action", required=True)
    versus_run = versus_cmds.add_parser(
        "run",
        parents=[family],
        help="run ZOE against each rival, write one result for each and print "
        "its report",
    )
    versus_run.add_argument(
        "--rival",
        nargs="+",
        choices=versus.RIVALS,
        help="the rivals (default: all; relstorage and relstorage-hf only with a DSN)",
    )
    versus_run.add_argument(
        "--dsn",
        default=os.environ.get("ZOE_BENCH_PG_DSN"),
        help="the PostgreSQL DSN for relstorage and relstorage-hf, a database "
        "that the run empties (default: $ZOE_BENCH_PG_DSN)",
    )
    versus_run.add_argument(
        "--cell",
        nargs="+",
        type=_native_cell,
        help="run only these cells, as MODE:CONCURRENCY:SIZE (default: each cell "
        "of the native gate that the rival can run)",
    )
    versus_run.add_argument(
        "--scenario",
        nargs="+",
        choices=native.SCENARIOS,
        help="run only these scenarios (default: all 5)",
    )
    versus_run.add_argument(
        "--reader",
        choices=versus.READERS,
        default="zoe",
        help="the reader of the records in ZOE: zoe, which zoe.plone gives to a "
        "Plone site, or zodb, as in an application without it (default: zoe)",
    )
    versus_report = versus_cmds.add_parser(
        "report", help="print the rows of a result and their counts"
    )
    versus_report.add_argument("result", type=Path)

    save_cmd = commands.add_parser(
        "save",
        help="commits like those of a Plone site, in ZOE and in each rival",
    )
    save_cmds = save_cmd.add_subparsers(dest="action", required=True)
    save_run = save_cmds.add_parser(
        "run",
        parents=[family],
        help="run ZOE against each rival, write one result for each and print "
        "its report",
    )
    save_run.add_argument(
        "--rival",
        nargs="+",
        choices=save.RIVALS,
        help="the rivals (default: all; relstorage and relstorage-hf only with a DSN)",
    )
    save_run.add_argument(
        "--dsn",
        default=os.environ.get("ZOE_BENCH_PG_DSN"),
        help="the PostgreSQL DSN for relstorage and relstorage-hf, a database "
        "that the run empties (default: $ZOE_BENCH_PG_DSN)",
    )
    save_run.add_argument(
        "--cell",
        nargs="+",
        type=_save_cell,
        help="run only these cells, as NAME:THREADS (default: all 4)",
    )
    save_run.add_argument(
        "--pairs",
        type=_positive,
        default=save.Settings.pairs,
        help="the pairs of each cell (default: %(default)s)",
    )
    save_run.add_argument(
        "--keep-awake",
        action="store_true",
        help="keep the disk out of its power saving states with small reads "
        "(Linux only)",
    )
    save_report = save_cmds.add_parser("report", help="print the cells of a result")
    save_report.add_argument("result", type=Path)

    failover_cmd = commands.add_parser(
        "failover",
        parents=[family],
        help="the time without a leader, and the commits that remain "
        "(ADR 0075); fails when an acknowledged commit is lost",
    )
    failover_cmd.add_argument(
        "--end",
        nargs="+",
        choices=failover.ENDS,
        default=list(failover.ENDS),
        help="the ends of a leader (default: all)",
    )
    failover_cmd.add_argument(
        "--rounds",
        type=_positive,
        default=failover.ROUNDS,
        help="the rounds of each end (default: %(default)s)",
    )
    failover_cmd.add_argument(
        "--wait",
        type=_positive,
        default=int(failover.WAIT),
        help="the longest time that a round waits for the first commit of a "
        "client, in seconds (default: %(default)s)",
    )

    args = parser.parse_args(argv)
    if args.command == "failover":
        return _failover(args)
    if args.command == "versus" and args.action == "run":
        return _versus(args, parser)
    if args.command == "save":
        return _save(args, parser)
    if args.command in FAMILIES:
        return _family(args, parser)
    if args.command == "index":
        try:
            print(write_index(args.root))
        except ValueError as error:
            print(f"index: {error}", file=sys.stderr)
            return 1
        return 0
    if args.command == "publish":
        return publish.publish(args.sources, args.checkout, args.main)

    storages = args.storage or [
        s for s in STORAGES if args.dsn or not STORAGES[s].needs_dsn
    ]
    needs_dsn = [s for s in storages if STORAGES[s].needs_dsn]
    if needs_dsn and not args.dsn:
        verb = "needs" if len(needs_dsn) == 1 else "need"
        parser.error(f"{' and '.join(needs_dsn)} {verb} --dsn or ZOE_BENCH_PG_DSN")
    if not args.dsn and not args.storage:
        skipped = " and ".join(s for s in STORAGES if STORAGES[s].needs_dsn)
        print(f"{skipped} skipped: no PostgreSQL DSN", file=sys.stderr)

    schema = json.loads(SCHEMA.read_text())
    for storage in storages:
        print(f"== {storage}", flush=True)
        result = run(
            storage,
            quick=args.quick,
            workdir=args.workdir,
            dsn=args.dsn,
            machine=args.machine,
        )
        _write(result, args.output, schema)
    write_index(args.output)
    return 0


def _write(result: dict, root: Path, schema: dict) -> None:
    """Validate a result, write it under root and print its rows."""
    jsonschema.validate(result, schema)
    path = result_path(root, result)
    files.write_json(path, result)
    print(f"== {result['storage']}", flush=True)
    _summary(result)
    print(path, flush=True)


def _family(args, parser) -> int:
    """Run the client benchmark or the native gate, or report on a result
    of one of FAMILIES."""
    family = args.command
    module = {"client": client, "native": native, "versus": versus}[family]
    schema = json.loads((publish.SCHEMAS / publish.SCHEMA_OF[family]).read_text())
    if args.action == "report":
        result = json.loads(args.result.read_text())
        try:
            jsonschema.validate(result, schema)
        except jsonschema.ValidationError as error:
            print(
                f"{args.result} is not a result of {FAMILIES[family]}: {error.message}",
                file=sys.stderr,
            )
            return 2
        return module.report(result, sys.stdout)
    if family == "client":
        if args.rounds < client.ROUNDS:
            parser.error(f"--rounds must be at least {client.ROUNDS}")
        result = client.run(
            objects=args.objects,
            servers=tuple(args.server),
            workdir=args.workdir,
            machine=args.machine,
            rounds=args.rounds,
            commits=args.commits,
        )
    else:
        result = native.run(
            cells=args.cell or native.CELLS,
            scenarios=args.scenario or native.SCENARIOS,
            workdir=args.workdir,
            machine=args.machine,
        )
    jsonschema.validate(result, schema)
    output = args.output or _stamped(family, result)
    # A run that stops in the write leaves no part of the result.
    files.write_json(output, result)
    if family == "native":
        print(output, flush=True)
        return native.report(result, sys.stdout)
    # The verdict of a run of the client benchmark is the work of the
    # report, not of the run.
    client.report(result, sys.stdout)
    print(output, flush=True)
    return 0


def _rivals(args, parser, known) -> list[str]:
    """Return the rivals of a run: those of the options, else each one of
    known that can run."""
    rivals = args.rival or [
        name for name in known if args.dsn or not STORAGES[name].needs_dsn
    ]
    needs_dsn = [name for name in rivals if STORAGES[name].needs_dsn]
    if needs_dsn and not args.dsn:
        parser.error(f"{' and '.join(needs_dsn)}: give --dsn or ZOE_BENCH_PG_DSN")
    if args.output and len(rivals) > 1:
        parser.error("--output takes the result of one --rival")
    if not args.rival and not args.dsn:
        print("relstorage and relstorage-hf skipped: no DSN", file=sys.stderr)
    return rivals


def _save(args, parser) -> int:
    """Run the saves of ZOE against each rival, write one result for each, and
    print its report, or report on a result. Return 0 when ZOE wins each
    cell."""
    schema = json.loads(save.SCHEMA.read_text())
    if args.action == "report":
        result = json.loads(args.result.read_text())
        try:
            jsonschema.validate(result, schema)
        except jsonschema.ValidationError as error:
            print(
                f"{args.result} is not a result of the saves: {error.message}",
                file=sys.stderr,
            )
            return 2
        return save.report(result, sys.stdout)
    if args.keep_awake and not hasattr(os, "O_DIRECT"):
        parser.error("--keep-awake needs Linux")
    code = 0
    for name in _rivals(args, parser, save.RIVALS):
        result = save.run(
            name,
            cells=args.cell or save.CELLS,
            settings=save.Settings(pairs=args.pairs, keep_awake=args.keep_awake),
            workdir=args.workdir,
            machine=args.machine,
            dsn=args.dsn,
        )
        jsonschema.validate(result, schema)
        output = args.output or _stamped("save", result, f"-{name}")
        files.write_json(output, result)
        print(output, flush=True)
        code |= save.report(result, sys.stdout)
    return code


def _versus(args, parser) -> int:
    """Run ZOE against each rival, write one result for each, and print its
    report. Return 0 when ZOE is faster in each cell."""
    rivals = _rivals(args, parser, versus.RIVALS)
    for name in rivals:
        if refused := [c for c in args.cell or () if c not in versus.cells_of(name)]:
            parser.error(f"{name} cannot run the cell {refused[0]}")
    schema = json.loads(versus.SCHEMA.read_text())
    code = 0
    for name in rivals:
        result = versus.run(
            name,
            cells=args.cell,
            scenarios=args.scenario or native.SCENARIOS,
            workdir=args.workdir,
            machine=args.machine,
            dsn=args.dsn,
            reader=args.reader,
        )
        jsonschema.validate(result, schema)
        output = args.output or _stamped("versus", result, f"-{name}")
        files.write_json(output, result)
        print(output, flush=True)
        code |= versus.report(result, sys.stdout)
    return code


def _failover(args) -> int:
    """Run the benchmark of a failover, write its result and print its
    rows."""
    try:
        result = failover.run(
            ends=tuple(args.end),
            rounds=args.rounds,
            wait=args.wait,
            workdir=args.workdir,
            machine=args.machine,
        )
    except (OSError, RuntimeError) as error:
        print(f"failover: {error}", file=sys.stderr)
        return 1
    output = args.output or _stamped("failover", result)
    files.write_json(output, result)
    code = failover.report(result, sys.stdout)
    print(output, flush=True)
    return code


def _stamped(family: str, result: dict, suffix: str = "") -> Path:
    """Return the default file of a result of `family`."""
    stamp = result["run"]["started"].replace("-", "").replace(":", "")
    return Path("target/bench") / family / f"{stamp}{suffix}.json"


def _native_cell(text: str) -> native.Cell:
    """Parse MODE:CONCURRENCY:SIZE, a cell of the native gate."""
    try:
        mode, concurrency, size = text.split(":")
        cell = native.Cell(mode, int(concurrency), int(size))
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"a cell is MODE:CONCURRENCY:SIZE: {text}"
        ) from None
    if cell not in native.CELLS:
        raise argparse.ArgumentTypeError(f"not a cell of the native gate: {text}")
    return cell


def _save_cell(text: str) -> save.Cell:
    """Parse NAME:THREADS, a cell of the saves."""
    for cell in save.CELLS:
        if str(cell) == text:
            return cell
    raise argparse.ArgumentTypeError(f"not a cell of the saves: {text}")


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"the value must be positive: {text}")
    return value


ROW = "{:<10} {:<9} {:>3} {:>7} {:>10} {:>9} {:>9}"


def _summary(result: dict) -> None:
    print(ROW.format("scenario", "mode", "c", "size", "ops/s", "p50 ms", "p99 ms"))
    for s in result["scenarios"]:
        print(
            ROW.format(
                s["name"],
                s["mode"],
                s["concurrency"],
                s["object_size"],
                f"{s['ops_per_second']:.0f}",
                f"{s['p50_seconds'] * 1e3:.2f}",
                f"{s['p99_seconds'] * 1e3:.2f}",
            )
        )


if __name__ == "__main__":
    sys.exit(main())
