"""The command of the retrieval benchmark of the vectors.

    python -m vectorbench prepare [--set DIR] [--name NAME] [--provider P]
                                  [--model-dir DIR] [--dimension N]
                                  [--b5 NAME] [--no-set] [--no-b5]
    python -m vectorbench agree [--fixture NAME] [--qdrant-url URL] [--k K]
    python -m vectorbench lag [--fixture NAME] [--steps U:S,...] [--warmup S]
    python -m vectorbench asof [--fixture NAME] [--steps U:S,...] [--readers N]
    python -m vectorbench quality [--fixture NAME] [--set PATH]
    python -m vectorbench labelled DIR OUT
    python -m vectorbench run [--qdrant-url URL]

`just bench vectors` runs it in its own environment, with the `zoe` binary
of ZOE_BINARY (a build with the ONNX provider) and the `zoe-bench` binary
of ZOE_BENCH_BINARY. `run` prepares the fixtures that are missing, then
runs `agree`, `quality`, `lag` and `asof`. The provider is `onnx` with the
model of the runs by default; `--provider stub` makes the fixtures of a
test. `quality` takes a labelled set (`--set`, by default the stand-in),
and prepares the fixture of the stand-in when it is missing. `labelled`
writes the labelled set of a set in the form of BEIR.
"""

import argparse
import sys
from pathlib import Path

from plonebench import __main__ as plonebench
from plonebench import fixture as b5fixture

from vectorbench import fixtures, labelled, quality, runs, sources

MODEL_DIR = fixtures.ROOT / "models" / "granite-embedding-107m-multilingual"
SET_DIR = fixtures.ROOT / "standin"
QDRANT = "http://127.0.0.1:6334"


def provider_of(args) -> dict:
    """The provider of `prepare`. The ONNX provider takes the files of the
    model of the runs, which it downloads when they are missing, and checks
    their sha256."""
    if args.provider != "onnx":
        return fixtures.provider(args.provider, None, args.dimension)
    directory = args.model_dir or MODEL_DIR
    if args.model_dir is None:
        sources.model(directory)
    sources.check_model(directory)
    return fixtures.provider("onnx", directory.resolve(), args.dimension)


def default_set(provider: str) -> str:
    return f"standin-{provider}"


def default_b5(provider: str) -> str:
    return fixtures.b5_name(plonebench.default_fixture(), {"provider": provider})


def prepare(args) -> None:
    meta = provider_of(args)
    if not args.no_set:
        if args.set is None:
            source, preset = sources.standin(SET_DIR), "standin"
        else:
            source, preset = args.set, "custom"
        name = args.name or default_set(args.provider)
        fixtures.prepare_set(source, meta, name, preset)
    if not args.no_b5:
        fixtures.prepare_b5(args.b5 or plonebench.default_fixture(), meta)


def load_of(args) -> runs.Load:
    return runs.Load(
        fixture=args.fixture or default_b5("onnx"),
        steps=plonebench.parse_steps(args.steps),
        warmup=args.warmup,
        port_offset=args.port_offset,
        verify=not args.no_verify,
    )


def add_load(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--fixture", default=None, help="a fixture of B5 with the vectors"
    )
    parser.add_argument("--steps", default="1:60,4:60,16:60", help="users:seconds,...")
    parser.add_argument("--warmup", type=float, default=60.0)
    parser.add_argument("--port-offset", type=int, default=0)
    parser.add_argument("--no-verify", action="store_true")
    parser.add_argument("--out", type=Path, default=None)


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(prog="python -m vectorbench")
    commands = top.add_subparsers(dest="command", required=True)

    p = commands.add_parser("prepare", help="make the fixtures")
    p.add_argument("--set", type=Path, default=None, help="a set in the form of BEIR")
    p.add_argument("--name", default=None, help="the name of the fixture of the set")
    p.add_argument("--provider", choices=("onnx", "stub"), default="onnx")
    p.add_argument("--model-dir", type=Path, default=None)
    p.add_argument("--dimension", type=int, default=8, help="of the stub")
    p.add_argument("--b5", default=None, help="the fixture of B5 to copy")
    p.add_argument("--no-set", action="store_true")
    p.add_argument("--no-b5", action="store_true")

    p = commands.add_parser("agree", help="G2: builtin and qdrant agree on the top k")
    p.add_argument("--fixture", default=None, help="a fixture of a set")
    p.add_argument("--qdrant-url", default=QDRANT)
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--ready-timeout", type=float, default=3600.0)
    p.add_argument("--out", type=Path, default=None)

    p = commands.add_parser("lag", help="G4: the lag of the follower under B5 edit")
    add_load(p)

    p = commands.add_parser("asof", help="G5: the search as of a tid under B5 edit")
    add_load(p)
    p.add_argument("--readers", type=int, default=4)

    p = commands.add_parser(
        "quality", help="G3 and G6: the measures and the hit rate on a labelled set"
    )
    p.add_argument("--fixture", default=None, help="a fixture of a set")
    p.add_argument("--set", type=Path, default=None, help="a labelled set")
    p.add_argument("--ready-timeout", type=float, default=3600.0)
    p.add_argument("--out", type=Path, default=None)

    p = commands.add_parser("labelled", help="the labelled set of a set of BEIR")
    p.add_argument("source", type=Path, help="a set in the form of BEIR")
    p.add_argument("target", type=Path, help="the file of the labelled set")

    p = commands.add_parser("run", help="prepare what is missing, then each scenario")
    p.add_argument("--qdrant-url", default=QDRANT)
    return top


def run_quality(args) -> None:
    """Run `quality`. Prepare the fixture of the stand-in when it is the
    fixture of the run and it is missing."""
    name = args.fixture or default_set("onnx")
    if (
        name == default_set("onnx")
        and not (fixtures.set_dir(name) / fixtures.META).is_file()
    ):
        prepare(parser().parse_args(["prepare", "--no-b5"]))
    quality.quality(name, args.set, args.ready_timeout, args.out)


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        if args.command == "prepare":
            prepare(args)
        elif args.command == "agree":
            runs.agree(
                args.fixture or default_set("onnx"),
                args.qdrant_url,
                args.k,
                args.ready_timeout,
                args.out,
            )
        elif args.command == "lag":
            runs.lag(load_of(args), args.out)
        elif args.command == "asof":
            runs.asof(load_of(args), args.readers, args.out)
        elif args.command == "quality":
            run_quality(args)
        elif args.command == "labelled":
            labelled.write(labelled.from_beir(args.source), args.target)
        else:
            run(args)
    except RuntimeError as error:
        print(f"vectorbench: {error}", file=sys.stderr)
        return 1
    return 0


def run(args) -> None:
    """Prepare the fixtures that are missing, then run each scenario."""
    standin = fixtures.set_dir(default_set("onnx"))
    b5 = b5fixture.fixture_dir(default_b5("onnx"))
    missing = [
        not (standin / fixtures.META).is_file(),
        not (b5 / fixtures.META).is_file(),
    ]
    if any(missing):
        prepare(
            parser().parse_args(
                ["prepare"]
                + (["--no-set"] if not missing[0] else [])
                + (["--no-b5"] if not missing[1] else [])
            )
        )
    runs.agree(default_set("onnx"), args.qdrant_url)
    quality.quality(default_set("onnx"))
    load = load_of(parser().parse_args(["lag"]))
    runs.lag(load)
    runs.asof(load)


if __name__ == "__main__":
    sys.exit(main())
