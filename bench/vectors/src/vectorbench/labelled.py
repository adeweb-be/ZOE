"""The labelled query set of `quality` (ADR 0073, section 9).

A labelled set is a file of JSON lines, one question on each line:

    {"query": "TEXT", "relevant": ["ID or PATH", ...]}

`query` is the text of the question. `relevant` names its relevant
documents, one or more. A name is the id of a document of the set that
made the fixture (the `_id` of its line of `corpus.jsonl`), or the path of
a document in the store, which starts with `/`. A site writes its own
labelled set in this form, so it needs no change to the code. The reader
joins the words of a query with one space, as the queries of a fixture.

`from_beir` makes a labelled set from a set in the form of BEIR: each
question of `queries.jsonl` that `qrels/test.tsv` judges, in the order of
`queries.jsonl`, with the documents of a score above 0. `standin` makes
the labelled set of the stand-in set of ADR 0073, which `quality` takes
by default.
"""

import dataclasses
import json
from pathlib import Path

from vectorbench import sources

# The labelled set of the stand-in, beside its files.
STANDIN = "labelled.jsonl"
# The relevance judgements of a set in the form of BEIR.
JUDGEMENTS = "qrels/test.tsv"


@dataclasses.dataclass(frozen=True)
class Question:
    """A question of a labelled set: its text and its relevant documents."""

    query: str
    relevant: frozenset[str]


def question(item, where: str) -> Question:
    """The question of the JSON value `item`. Raise RuntimeError, with
    `where` and no text of the set, when it is not a question."""
    if not isinstance(item, dict) or set(item) != {"query", "relevant"}:
        raise RuntimeError(f"{where}: not an object with query and relevant only")
    query = item["query"]
    if not isinstance(query, str) or not query.split():
        raise RuntimeError(f"{where}: the query is not a text with a word")
    relevant = item["relevant"]
    if (
        not isinstance(relevant, list)
        or not relevant
        or not all(isinstance(name, str) and name.strip() for name in relevant)
    ):
        raise RuntimeError(f"{where}: relevant is not a list of one name or more")
    return Question(" ".join(query.split()), frozenset(relevant))


def read(path: Path) -> list[Question]:
    """The questions of the labelled set in the file `path`. Raise
    RuntimeError when a line is not a question, or when the file holds
    none."""
    questions = []
    with path.open(encoding="utf-8") as file:
        for number, line in enumerate(file, 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except ValueError:
                raise RuntimeError(f"{path.name}, line {number}: not JSON") from None
            questions.append(question(item, f"{path.name}, line {number}"))
    if not questions:
        raise RuntimeError(f"{path.name}: no question")
    return questions


def write(questions: list[Question], path: Path) -> Path:
    """Write `questions` to `path` as a labelled set, and return it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as out:
        for item in questions:
            line = {"query": item.query, "relevant": sorted(item.relevant)}
            out.write(json.dumps(line, ensure_ascii=False) + "\n")
    return path


def judgements(path: Path) -> dict[str, set[str]]:
    """The relevant documents of each query in the file `path` of relevance
    judgements of BEIR: lines of a query id, a document id and a score,
    separated by tabs, after a line of headers."""
    found: dict[str, set[str]] = {}
    with path.open(encoding="utf-8") as file:
        for number, line in enumerate(file, 1):
            fields = line.rstrip("\n").split("\t")
            if number == 1 and fields[0] == "query-id":
                continue
            if fields == [""]:
                continue
            if len(fields) != 3:
                raise RuntimeError(f"{path.name}, line {number}: not 3 fields")
            query, document, score = fields
            try:
                relevant = int(score) > 0
            except ValueError:
                raise RuntimeError(
                    f"{path.name}, line {number}: the score is not an integer"
                ) from None
            if relevant:
                found.setdefault(query, set()).add(document)
    return found


def from_beir(directory: Path) -> list[Question]:
    """The labelled set of the set in the form of BEIR in `directory`."""
    judged = judgements(directory / JUDGEMENTS)
    questions = []
    with (directory / "queries.jsonl").open(encoding="utf-8") as file:
        for number, line in enumerate(file, 1):
            if not line.strip():
                continue
            item = json.loads(line)
            relevant = judged.get(item["_id"])
            if relevant:
                questions.append(
                    question(
                        {"query": item["text"], "relevant": sorted(relevant)},
                        f"queries.jsonl, line {number}",
                    )
                )
    if not questions:
        raise RuntimeError(f"{directory.name}: no judged query")
    return questions


def standin(directory: Path) -> Path:
    """Download the stand-in set into `directory` when its files are not
    there, write its labelled set beside them, and return its path. Raise
    RuntimeError when the set does not hold the questions and the
    judgements of ADR 0073."""
    sources.standin(directory)
    questions = from_beir(directory)
    counts = (len(questions), sum(len(item.relevant) for item in questions))
    expected = (sources.SET_COUNTS[1], sources.SET_JUDGEMENT_COUNT)
    if counts != expected:
        raise RuntimeError(
            f"the stand-in set has {counts[0]} judged queries and {counts[1]} "
            f"judgements, not {expected[0]} and {expected[1]}"
        )
    return write(questions, directory / STANDIN)
