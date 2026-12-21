"""The files that `just bench vectors prepare` downloads into `target/`: the
files of the model of the runs (ADR 0072, section 7) and the stand-in set
(ADR 0073, section 9). Their addresses on the public model hub appear only
here, beside the digest of each file. Nothing commits the files: they stay
under `target/`, and never run in CI.
"""

import hashlib
import os
import urllib.request
from collections.abc import Callable
from pathlib import Path

HUB = "https://huggingface.co"

# granite-embedding-107m-multilingual at its revision of ADR 0072, section 7.
MODEL_REPOSITORY = "ibm-granite/granite-embedding-107m-multilingual"
MODEL_REVISION = "d6cffd338414d6a1c1f5decfad5fec62eebc90d5"
MODEL_FILES = {
    "model.onnx": "387e6f91dce3c651cb3dc06661d74fb1d3947f20ed9c3ecf49d2b3b77086b954",
    "tokenizer.json": (
        "7fc9e475f2ac473f070052d92b0c46ec2b91d9cd672935feb6fd837a65d33f78"
    ),
    "1_Pooling/config.json": (
        "7fae3727656cff4a760964a58f1e4b31695c97c75d2e26346df32a87d494bbca"
    ),
}
# The model id of the policy of the profile `zoe.plone:vectors`.
MODEL_ID = "multilingual-107m"

# The BEIR form of the CQADupStack part on the administration of web sites,
# at a fixed commit: the queries, the corpus and the relevance judgements.
SET_REPOSITORY = "mteb/cqadupstack-webmasters"
SET_REVISION = "c691d4af16c19a79df7ee93bfbd12cc186a5bc92"
SET_FILES = {
    "corpus.jsonl": "a9a6805b080fbee8d0b42d4a351db22dedd8e4dec33dc2ad70a293fa5d62155d",
    "queries.jsonl": "adcb482ace5bbae01d9199cb93cf411f99321274ef0408906128d35351bc26d4",
}
# The relevance judgements of the queries, for `quality`. The hub keeps
# this file out of its store of large files, so it gives no sha256 of it.
# Its digest is its git blob id: the sha1 of `blob <size>`, a zero byte,
# and the bytes of the file.
SET_JUDGEMENTS = {
    "qrels/test.tsv": "9a3650472f4de6b78484aa47c99e5fd160eff082",
}
# The documents and the queries of the stand-in set (ADR 0073, section 9).
SET_COUNTS = (17_405, 506)
# The relevance judgements of the stand-in set.
SET_JUDGEMENT_COUNT = 1_395

CHUNK = 1 << 20


def model_url(name: str) -> str:
    return f"{HUB}/{MODEL_REPOSITORY}/resolve/{MODEL_REVISION}/{name}"


def set_url(name: str) -> str:
    return f"{HUB}/datasets/{SET_REPOSITORY}/resolve/{SET_REVISION}/{name}"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while chunk := file.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def git_blob(path: Path) -> str:
    """The git blob id of the file `path`."""
    digest = hashlib.sha1(f"blob {path.stat().st_size}\0".encode())
    with path.open("rb") as file:
        while chunk := file.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def fetch(
    url: str, path: Path, expected: str, digest: Callable[[Path], str] = sha256
) -> None:
    """Download `url` into `path`, unless `path` holds a file whose
    `digest` is `expected`. Raise RuntimeError when the downloaded file has
    another digest: the file stays at `path` with the suffix `.bad`."""
    if path.is_file() and digest(path) == expected:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_name(path.name + ".part")
    print(f"vectorbench: downloading {path.name}", flush=True)
    with urllib.request.urlopen(url) as response, part.open("wb") as out:
        while chunk := response.read(CHUNK):
            out.write(chunk)
    found = digest(part)
    if found != expected:
        os.replace(part, path.with_name(path.name + ".bad"))
        raise RuntimeError(f"{path.name}: digest {found}, not {expected}")
    os.replace(part, path)


def check_model(directory: Path) -> None:
    """Raise RuntimeError when a file of the model of the runs is missing
    from `directory` or has another sha256."""
    for name, expected in MODEL_FILES.items():
        path = directory / name
        if not path.is_file():
            raise RuntimeError(f"{path}: missing")
        if sha256(path) != expected:
            raise RuntimeError(f"{path}: not the file of the model of the runs")


def model(directory: Path) -> Path:
    """Download the files of the model of the runs into `directory`, and
    return it."""
    for name, expected in MODEL_FILES.items():
        fetch(model_url(name), directory / name, expected)
    return directory


def standin(directory: Path) -> Path:
    """Download the queries, the corpus and the relevance judgements of the
    stand-in set into `directory`, and return it."""
    for name, expected in SET_FILES.items():
        fetch(set_url(name), directory / name, expected)
    for name, expected in SET_JUDGEMENTS.items():
        fetch(set_url(name), directory / name, expected, git_blob)
    return directory
