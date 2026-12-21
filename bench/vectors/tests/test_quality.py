"""Acceptance test of the scenario `quality` of the retrieval benchmark.

- A labelled set reads as its format says: a query and the ids or paths of
  its relevant documents on each line. A set in the form of BEIR gives its
  labelled set, and an id names the Document of its line.
- Each measure equals the value computed by hand: nDCG at 10, the recall
  at 100, the interval of the paired bootstrap, the rule "hybrid beats
  BM25" of ADR 0073, the hit rate of ADR 0074 and the nearest questions
  that set the threshold of a hit.
- The entry of a run holds the measures of each mode, the counts of the
  answer cache and the nearest questions, and no query, no text and no
  path.
- The threshold of the harness is the constant of zoe-mcp.
- On a tiny labelled set with known answers and the stub provider, a run
  through `zoe serve`, its MCP listener and a Zope instance gives the
  measures of `bm25` computed by hand, counts each hit of the answer cache
  and each wrong hit, and writes a document that the schema accepts and
  that holds no query, no text and no path. That test needs the Plone
  instance of `just plone zoeclient build` and the `zoe` binary, and
  skips without them. `just bench vectors test` runs the tests.
"""

import json
import math
import re
from collections import Counter
from pathlib import Path

import jsonschema
import pytest
from benchcommon import servers
from plonebench import stack

from vectorbench import labelled, measures, quality, runs
from vectorbench.__main__ import main

SCHEMA = json.loads(runs.SCHEMA.read_text())
ANSWERS = servers.REPO / "crates" / "zoe-mcp" / "src" / "answers.rs"
META = {
    "name": "test-quality",
    "preset": "custom",
    "documents": 8,
    "provider": "stub",
    "model": "stub-256",
}
# 1 / log2(1 + rank) of the ranks 1 to 3.
GAIN = [1.0, 1 / math.log2(3), 1 / math.log2(4)]


def test_a_labelled_set_reads_as_its_format_says(tmp_path):
    path = tmp_path / "set.jsonl"
    path.write_text(
        '{"query": "  two\\twords ", "relevant": ["7", "/Plone/a"]}\n'
        "\n"
        '{"query": "one", "relevant": ["8"]}\n'
    )
    assert labelled.read(path) == [
        labelled.Question("two words", frozenset({"7", "/Plone/a"})),
        labelled.Question("one", frozenset({"8"})),
    ]
    for line in (
        '{"query": "secret words", "relevant": []}',
        '{"query": "secret words", "relevant": ["1"], "more": 1}',
        '{"query": " ", "relevant": ["1"]}',
        '{"query": "secret words", "relevant": [""]}',
        "secret words",
    ):
        path.write_text(line + "\n")
        with pytest.raises(RuntimeError) as raised:
            labelled.read(path)
        assert "line 1" in str(raised.value)
        assert "secret" not in str(raised.value)
    path.write_text("\n")
    with pytest.raises(RuntimeError):
        labelled.read(path)


def test_a_set_of_beir_gives_its_labelled_set(tmp_path):
    (tmp_path / "qrels").mkdir()
    (tmp_path / "queries.jsonl").write_text(
        '{"_id": "q1", "text": "first  question"}\n'
        '{"_id": "q2", "text": "not judged"}\n'
        '{"_id": "q3", "text": "third"}\n'
    )
    (tmp_path / "qrels" / "test.tsv").write_text(
        "query-id\tcorpus-id\tscore\nq3\t30\t1\nq1\t10\t1\nq1\t11\t2\nq3\t31\t0\n"
    )
    found = labelled.from_beir(tmp_path)
    assert found == [
        labelled.Question("first question", frozenset({"10", "11"})),
        labelled.Question("third", frozenset({"30"})),
    ]
    written = labelled.write(found, tmp_path / "out.jsonl")
    assert labelled.read(written) == found


def test_an_id_names_the_document_of_its_line():
    questions = [
        labelled.Question("a", frozenset({"11", "/Plone/news/item/"})),
        labelled.Question("b", frozenset({"10"})),
    ]
    assert quality.resolve(questions, ["10", "11"]) == [
        frozenset({"/Plone/set/d1", "/Plone/news/item"}),
        frozenset({"/Plone/set/d0"}),
    ]
    with pytest.raises(RuntimeError) as raised:
        quality.resolve([labelled.Question("c", frozenset({"12"}))], ["10"])
    assert "question 1" in str(raised.value)


def test_ndcg_and_recall_equal_the_values_by_hand():
    relevant = frozenset({"a", "b"})
    ideal = GAIN[0] + GAIN[1]
    # The relevant documents at the ranks 2 and 4.
    assert measures.ndcg(["x", "a", "y", "b"], relevant) == pytest.approx(
        (GAIN[1] + 1 / math.log2(5)) / ideal
    )
    assert measures.ndcg(["x", "a", "y", "b"], relevant) == pytest.approx(0.6509209)
    assert measures.ndcg(["a", "b"], relevant) == 1.0
    assert measures.ndcg(["a", "a", "b"], relevant) == 1.0
    # A relevant document after the rank 10 gains nothing.
    assert measures.ndcg([str(n) for n in range(10)] + ["a"], relevant) == 0.0
    assert measures.ndcg([], relevant) == 0.0
    assert measures.recall(["x", "a", "y", "b"], relevant) == 1.0
    assert measures.recall(["x", "a", "y", "b"], relevant, k=2) == 0.5
    assert measures.recall([str(n) for n in range(100)] + ["a"], relevant) == 0.0
    assert measures.mean([0.5, 1.0]) == 0.75
    assert measures.mean([]) is None


def test_the_interval_of_the_bootstrap_equals_the_values_by_hand():
    assert measures.bootstrap([0.25] * 7) == (0.25, 0.25)
    assert measures.bootstrap([]) == (None, None)
    differences = [0.1, -0.2, 0.3, 0.0, 0.5]
    low, high = measures.bootstrap(differences)
    assert measures.bootstrap(differences) == (low, high)
    assert -0.2 <= low < sum(differences) / 5 < high <= 0.5


def test_hybrid_beats_bm25_by_the_rule_of_adr_0073():
    assert measures.beats(0.2, 0.4, 0.01, 0.5, 0.5) is True
    assert measures.beats(0.2, 0.4, 0.0, 0.5, 0.6) is False
    assert measures.beats(0.2, 0.4, 0.1, 0.5, 0.49) is False
    assert measures.beats(0.4, 0.4, 0.1, 0.5, 0.6) is False
    assert measures.beats(0.2, 0.4, None, 0.5, 0.6) is None


def test_the_hit_rate_counts_each_hit():
    outcomes = {"hit": 2, "miss": 5, "stale": 1, "unavailable": 2, "stored": 5}
    assert measures.hit_rate(outcomes) == 0.2
    assert measures.hit_rate({**outcomes, "hit": 3}) == 3 / 11
    assert measures.hit_rate({"stored": 4}) is None


def test_the_nearest_questions_equal_the_values_by_hand():
    a, b, c = frozenset({"a"}), frozenset({"b"}), frozenset({"c"})
    relevant = [a, a, b, c]
    neighbours = [
        [(0, 1.0), (1, 0.95), (2, 0.80), (3, 0.5)],
        [(1, 1.0), (0, 0.95), (3, 0.85), (2, 0.6)],
        [(2, 1.0), (0, 0.80), (1, 0.6)],
        [(3, 1.0), (1, 0.85), (0, 0.5)],
    ]
    assert measures.nearest(relevant, neighbours, 4) == {
        "depth": 4,
        "wrong_max": 0.85,
        "same_pairs": 1,
        "same_above": 1,
    }
    # Two neighbours with the same relevant documents fill the depth: the
    # cosine of the last one bounds the nearest wrong question.
    assert measures.nearest([a, a, a], [[(0, 1.0), (1, 0.9)], [], []], 2) == {
        "depth": 2,
        "wrong_max": 0.9,
        "same_pairs": 3,
        "same_above": 0,
    }
    assert measures.nearest([a], [[(0, 1.0)]], 2)["wrong_max"] is None


def sample() -> tuple[list[str], list[frozenset[str]], dict, dict]:
    """The texts, the relevant documents, the rankings and the errors of a
    run of two questions."""
    texts = ["first secret question", "second secret question"]
    relevant = [frozenset({"/Plone/set/d0"}), frozenset({"/Plone/set/d1", "/Plone/x"})]
    rankings = {
        "bm25": [["/Plone/set/d0"], []],
        "vector": [["/Plone/set/d5", "/Plone/set/d0"], ["/Plone/x", "/Plone/set/d1"]],
        "hybrid": [["/Plone/set/d0"], ["/Plone/x"]],
    }
    errors = {
        "bm25": Counter({"ParseError": 1}),
        "vector": Counter(),
        "hybrid": Counter(),
    }
    return texts, relevant, rankings, errors


def test_the_entry_holds_the_measures_by_hand_and_no_text():
    texts, relevant, rankings, errors = sample()
    cache = {
        "lookups": 2,
        "hits": 1,
        "wrong_hits": 0,
        "unanswered": 0,
        "outcomes": {"hit": 1, "miss": 1, "stored": 1},
    }
    neighbours = [[(0, 1.0), (1, 0.4)], [(1, 1.0), (0, 0.4)]]
    entry = quality.measure("custom", relevant, rankings, errors, neighbours, cache)
    modes = {mode["name"]: mode for mode in entry["modes"]}
    assert [mode["name"] for mode in entry["modes"]] == ["bm25", "vector", "hybrid"]
    assert modes["bm25"] == {
        "name": "bm25",
        "ndcg_at_10": 0.5,
        "recall_at_100": 0.5,
        "errors": {"ParseError": 1},
    }
    assert modes["vector"]["ndcg_at_10"] == pytest.approx((GAIN[1] + 1.0) / 2)
    assert modes["vector"]["recall_at_100"] == 1.0
    assert modes["hybrid"]["ndcg_at_10"] == pytest.approx(
        (1.0 + 1.0 / (GAIN[0] + GAIN[1])) / 2
    )
    assert modes["hybrid"]["recall_at_100"] == 0.75
    over = entry["hybrid_over_bm25"]
    assert over["ndcg_at_10"] == pytest.approx(
        modes["hybrid"]["ndcg_at_10"] - modes["bm25"]["ndcg_at_10"]
    )
    assert over["recall_at_100"] == 0.25
    assert over["resamples"] == measures.RESAMPLES
    assert entry["queries"] == 2 and entry["judgements"] == 3
    assert entry["cache"]["hit_rate"] == 0.5
    assert entry["cache"]["threshold"] == quality.THRESHOLD
    assert entry["similarity"]["wrong_max"] == 0.4
    doc = runs.document(META, entry, "2026-12-20T10:00:00Z")
    raw = json.dumps(doc)
    for text in texts:
        assert text not in raw
    assert "secret" not in raw and "/Plone" not in raw


def test_the_threshold_is_the_constant_of_zoe_mcp():
    found = re.search(r"pub const THRESHOLD: f32 = ([0-9.]+);", ANSWERS.read_text())
    assert found and float(found.group(1)) == quality.THRESHOLD


# The tiny set of the run test: pseudo-words that no other document holds.
SYLLABLES = ["ka", "lo", "mi", "re", "to", "su", "ve", "na", "pi", "do", "ga", "lu"]


def word(n: int) -> str:
    return "".join(SYLLABLES[(n // 12**place) % 12] for place in range(3))


def tiny(directory: Path) -> tuple[list[labelled.Question], list[str]]:
    """Write a set of 8 documents in the form of BEIR into `directory`.
    Return its labelled set and its texts. The title of a document has two
    words of its own, and its text three. Each question is the title of a
    document: the question 3 repeats the question 0 with the same relevant
    document, and the question 5 repeats the question 1 with another."""
    directory.mkdir(parents=True)
    titles, texts = [], []
    with (directory / "corpus.jsonl").open("w") as out:
        for i in range(8):
            title = f"{word(5 * i + 1)} {word(5 * i + 2)}"
            text = " ".join(word(5 * i + k) for k in range(3, 6)) + "."
            titles.append(title)
            texts += [title, text]
            out.write(
                json.dumps({"_id": f"doc{i}", "title": title, "text": text}) + "\n"
            )
    (directory / "queries.jsonl").write_text("")
    asked = [(0, ["doc0"]), (1, ["doc1"]), (2, ["doc2", "doc3"])]
    asked += [(0, ["doc0"]), (4, ["doc4"]), (1, ["doc5"])]
    questions = [
        labelled.Question(titles[i], frozenset(relevant)) for i, relevant in asked
    ]
    return questions, texts


# The measures of bm25 on the tiny set: a question gets the one document
# whose title it is. The question 2 has a second relevant document, and the
# question 5 gets a document that is not relevant.
BM25_NDCG = (4 + 1 / (GAIN[0] + GAIN[1]) + 0) / 6
BM25_RECALL = (4 + 0.5 + 0) / 6


def test_a_run_on_a_tiny_set_gives_the_measures_by_hand(tmp_path):
    lacking = stack.missing_prerequisites(stack.STACKS[runs.STACK])
    if lacking:
        pytest.skip("; ".join(lacking))
    questions, texts = tiny(tmp_path / "set")
    name = "test-quality-tiny"
    prepare = ["prepare", "--set", str(tmp_path / "set"), "--name", name]
    prepare += ["--provider", "stub", "--dimension", "256", "--no-b5"]
    assert main(prepare) == 0
    path = labelled.write(questions, tmp_path / "labelled.jsonl")
    out = tmp_path / "quality.json"
    run = ["quality", "--fixture", name, "--set", str(path)]
    run += ["--ready-timeout", "300", "--out", str(out)]
    assert main(run) == 0
    raw = out.read_text()
    doc = json.loads(raw)
    jsonschema.validate(doc, SCHEMA)
    assert doc["server"] == {"provider": "stub", "model": "stub-256"}
    for text in texts:
        assert text not in raw
    assert "/Plone" not in raw and "/questions" not in raw
    entry = doc["scenarios"][0]
    assert entry["name"] == "quality" and entry["set"] == "custom"
    assert entry["queries"] == 6 and entry["judgements"] == 7
    modes = {mode["name"]: mode for mode in entry["modes"]}
    assert modes["bm25"]["ndcg_at_10"] == pytest.approx(BM25_NDCG)
    assert modes["bm25"]["recall_at_100"] == pytest.approx(BM25_RECALL)
    for mode in modes.values():
        assert mode["errors"] == {}
        assert 0 <= mode["ndcg_at_10"] <= 1 and 0 <= mode["recall_at_100"] <= 1
    cache = entry["cache"]
    assert cache["lookups"] == 6 and cache["unanswered"] == 0
    # The questions 3 and 5 repeat the questions 0 and 1: two hits, and the
    # hit of the question 5 cites other documents than its own.
    assert cache["hits"] == 2 and cache["wrong_hits"] == 1
    assert cache["outcomes"]["hit"] == 2 and cache["outcomes"]["miss"] == 4
    assert cache["outcomes"]["stored"] == 4
    assert cache["hit_rate"] == pytest.approx(2 / 6)
    similarity = entry["similarity"]
    # The questions 1 and 5 have one text and other relevant documents.
    assert similarity["wrong_max"] == pytest.approx(1.0, abs=1e-5)
    assert similarity["same_pairs"] == 1
