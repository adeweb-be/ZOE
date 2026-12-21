"""The scenario `quality` of the retrieval benchmark: the measures of G3
(ADR 0073, section 9), the hit rate of the answer cache (G6, ADR 0074,
section 13) and the measure that sets the threshold of a hit (ADR 0074,
O6), on a labelled set.

`quality` runs on a copy of the store of the fixture of a set. A Zope
process adds a user with the role Manager at the root, and a second Plone
site, `questions`, whose Documents are the questions of the labelled set
(`inzope/quality.py`). Then `zoe serve` runs with the provider of the
fixture, an MCP listener with the principal `Manager`, and one Zope
instance of the stack `zoe-native` with the backend `catalog`. The run
waits until the follower of the vectors has embedded the questions and
each index answers.

1. The searches. Each question goes to `@search` of the site of the set
   in the modes `bm25`, `vector` and `hybrid`, with a batch of 100 items,
   as the user with the role Manager: the Documents of the set are
   private. The measures of each mode are the mean nDCG at 10 and the mean
   recall at 100 over the questions; then the difference of `hybrid` and
   `bm25`, its interval, and the verdict "beats" (`measures`). A question
   that `@search` refuses in a mode (a status other than 200, 401, 403 or
   503) gets no hit in that mode, and counts by the type of the error.
2. The nearest questions. Each question goes to `@search` of the site
   `questions` in the mode `vector`. Its policy embeds the title alone,
   with the encoding f32, so a score is the cosine of the embeddings of
   two questions, the cosine of a lookup of the answer cache. That holds
   for a model whose queries and passages take the same prefix, as the
   model of the runs (ADR 0072, section 7). `measures.nearest` gives the
   highest cosine of two questions whose relevant documents differ.
3. The answer cache. The questions go through the MCP listener in the
   order of the set: `answer_lookup`, and on a miss `search` in the mode
   `hybrid` and `answer_store`, with the paths of its hits as the answer
   and their citations. A hit whose stored question has other relevant
   documents is a wrong hit. A miss whose search gives no hit to cite, or
   fails, stores nothing. The counts of `zoe_mcp_answers_total` give the
   hit rate.

A run whose server, provider, instance or index does not answer fails and
writes no result. The entry holds numbers only: no query, no text, no path.
"""

import base64
import contextlib
import dataclasses
import json
import os
import re
import secrets
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

from benchcommon import servers
from plonebench import stack

from vectorbench import fixtures, labelled, mcp, measures, runs

# The modes of `@search` (ADR 0073, section 8).
MODES = ("bm25", "vector", "hybrid")
# The items of a search: the depth of the recall.
DEPTH = measures.RECALL_AT
# The site of the set (inzope/standin.py) and the site of the questions
# (inzope/quality.py).
SITE = "Plone"
QUESTIONS_SITE = "questions"
# The questions that the nearest questions of a question read, the
# question itself among them.
NEIGHBOURS = 21
# The hits of `search` whose citations a stored answer cites.
CITATIONS = 10
# The lowest cosine of a hit of the answer cache: the constant THRESHOLD
# of zoe-mcp. A test checks that they agree.
THRESHOLD = 0.91
# The principal of the MCP listener, and the user of `@search`: the role
# Manager sees the private Documents of the set.
PRINCIPAL = "Manager"
USER = "bench"
# The outcomes of `zoe_mcp_answers_total` (ADR 0074, section 13).
OUTCOMES = ("hit", "miss", "stale", "unavailable", "stored", "kept", "refused")
QUESTIONS = "questions.txt"
# The threads of the Zope instance, and the longest time of one request.
THREADS = 4
TIMEOUT = 300.0
# The type of an error of `@search` that a count may name.
KIND = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]{0,63}$")


def resolve(questions: list[labelled.Question], ids: list[str]) -> list[frozenset[str]]:
    """The paths of the relevant documents of each question. `ids` holds
    the id of the document of each line of the set. Raise RuntimeError
    when a question names an id that no document has."""
    number = {identifier: i for i, identifier in enumerate(ids)}
    found = []
    for n, item in enumerate(questions, 1):
        paths = set()
        for name in item.relevant:
            if name.startswith("/"):
                paths.add(name.rstrip("/") or "/")
            elif name in number:
                paths.add(fixtures.SET_PATH.format(number[name]))
            else:
                raise RuntimeError(
                    f"question {n}: a relevant id names no document of the fixture"
                )
        found.append(frozenset(paths))
    return found


def measure(
    kind: str,
    relevant: list[frozenset[str]],
    rankings: dict[str, list[list[str]]],
    errors: dict[str, Counter],
    neighbours: list[list[tuple[int, float]]],
    cache: dict,
) -> dict:
    """The entry of a run of `quality` on the labelled set `kind`
    (`standin` or `custom`), from the paths of the relevant documents of
    each question, the paths of the hits of each question in each mode,
    the errors of each mode, the nearest questions of each question and
    the counts of the answer cache."""
    found = {}
    modes = []
    for mode in MODES:
        ndcgs = [
            measures.ndcg(r, rel)
            for r, rel in zip(rankings[mode], relevant, strict=True)
        ]
        recalls = [
            measures.recall(r, rel)
            for r, rel in zip(rankings[mode], relevant, strict=True)
        ]
        found[mode] = (ndcgs, recalls)
        modes.append(
            {
                "name": mode,
                "ndcg_at_10": measures.mean(ndcgs),
                "recall_at_100": measures.mean(recalls),
                "errors": dict(sorted(errors[mode].items())),
            }
        )
    by_name = {mode["name"]: mode for mode in modes}
    bm25, hybrid = by_name["bm25"], by_name["hybrid"]
    differences = [
        h - b for h, b in zip(found["hybrid"][0], found["bm25"][0], strict=True)
    ]
    low, high = measures.bootstrap(differences)

    def difference(key):
        if hybrid[key] is None or bm25[key] is None:
            return None
        return hybrid[key] - bm25[key]

    return {
        "name": "quality",
        "set": kind,
        "queries": len(relevant),
        "judgements": sum(len(rel) for rel in relevant),
        "modes": modes,
        "hybrid_over_bm25": {
            "ndcg_at_10": difference("ndcg_at_10"),
            "low": low,
            "high": high,
            "recall_at_100": difference("recall_at_100"),
            "resamples": measures.RESAMPLES,
            "beats": measures.beats(
                bm25["ndcg_at_10"],
                hybrid["ndcg_at_10"],
                low,
                bm25["recall_at_100"],
                hybrid["recall_at_100"],
            ),
        },
        "cache": {
            "threshold": THRESHOLD,
            "lookups": cache["lookups"],
            "hits": cache["hits"],
            "wrong_hits": cache["wrong_hits"],
            "unanswered": cache["unanswered"],
            "hit_rate": measures.hit_rate(cache["outcomes"]),
            "outcomes": cache["outcomes"],
        },
        "similarity": measures.nearest(relevant, neighbours, NEIGHBOURS),
    }


class Site:
    """`@search` of the Zope instance at `url`, as a user."""

    def __init__(self, url: str, user: str, password: str):
        self.url = url
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Accept": "application/json", "Authorization": f"Basic {token}"}

    def search(self, site: str, text: str, mode: str, size: int) -> tuple[int, dict]:
        """The status and the JSON of `@search` of `site` for the text
        `text` in the mode `mode`, with a batch of `size` items."""
        query = urllib.parse.urlencode(
            {"SearchableText": text, "mode": mode, "b_size": size}
        )
        request = urllib.request.Request(
            f"{self.url}/{site}/@search?{query}", headers=self.headers
        )
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            try:
                body = json.loads(error.read())
            except ValueError:
                body = {}
            return error.code, body if isinstance(body, dict) else {}


def path_of(item: dict) -> str:
    """The path of the object of an item of `@search`."""
    return urllib.parse.unquote(urllib.parse.urlsplit(item["@id"]).path)


def kind_of(status: int, body: dict) -> str:
    """The name of an error of `@search` in a count: the type of its
    exception, else its status."""
    found = body.get("type")
    if isinstance(found, str) and KIND.fullmatch(found):
        return found
    return f"status {status}"


def answered(where: str, mode: str, status: int, body: dict) -> bool:
    """Whether `@search` answered a search in `mode`. Raise RuntimeError
    when the reply shows a run that cannot give its numbers: a vector side
    that does not answer, a request that the site refuses, a degraded
    search or texts without vectors."""
    if status in (401, 403, 503):
        raise RuntimeError(f"@search of {where} in the mode {mode} answers {status}")
    if status != 200:
        return False
    if body.get("degraded"):
        raise RuntimeError(
            f"@search of {where} in the mode {mode} is degraded: {body['degraded']}"
        )
    if body.get("pending"):
        raise RuntimeError(
            f"@search of {where}: {body['pending']} texts wait for their vectors"
        )
    return True


def wait_ready(site: Site, text: str, timeout: float) -> None:
    """Wait until the site of the set and the site of the questions
    answer the text `text` in the mode `vector`, with no text that waits
    for its vectors. Raise RuntimeError after `timeout`. The mode `vector`
    does not parse the text, so no question makes it fail."""
    deadline = time.monotonic() + timeout
    for where in (SITE, QUESTIONS_SITE):
        while True:
            status, body = site.search(where, text, "vector", 1)
            why = f"status {status}"
            if status == 200:
                if body.get("pending") == 0:
                    break
                why = f"pending {body.get('pending')}"
            elif status != 503:
                raise RuntimeError(f"@search of {where} answers {status}")
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"@search of {where} is not ready after {timeout:.0f} s: {why}"
                )
            time.sleep(fixtures.POLL)


def searches(
    site: Site, questions: list[labelled.Question]
) -> tuple[dict[str, list[list[str]]], dict[str, Counter]]:
    """The paths of the hits of each question in each mode, and the errors
    of each mode by their type."""
    rankings: dict[str, list[list[str]]] = {mode: [] for mode in MODES}
    errors: dict[str, Counter] = {mode: Counter() for mode in MODES}
    for item in questions:
        for mode in MODES:
            status, body = site.search(SITE, item.query, mode, DEPTH)
            if answered(SITE, mode, status, body):
                rankings[mode].append([path_of(hit) for hit in body.get("items", [])])
            else:
                errors[mode][kind_of(status, body)] += 1
                rankings[mode].append([])
    return rankings, errors


def nearest_questions(
    site: Site, questions: list[labelled.Question]
) -> list[list[tuple[int, float]]]:
    """The nearest questions of each question: (number, cosine), by cosine
    from the highest."""
    prefix = f"/{QUESTIONS_SITE}/q"
    found = []
    for item in questions:
        status, body = site.search(QUESTIONS_SITE, item.query, "vector", NEIGHBOURS)
        if not answered(QUESTIONS_SITE, "vector", status, body):
            raise RuntimeError(f"@search of {QUESTIONS_SITE} answers {status}")
        near = []
        for hit in body.get("items", []):
            path = path_of(hit)
            if path.startswith(prefix) and "score" in hit:
                cosine = min(max(hit["score"] / 1e6, -1.0), 1.0)
                near.append((int(path[len(prefix) :]), cosine))
        found.append(near)
    return found


def outcomes(admin: str) -> dict[str, int]:
    """The counts of `zoe_mcp_answers_total` by outcome."""
    text = fixtures.metrics(admin)
    return {
        name: int(
            sum(fixtures.values(text, "zoe_mcp_answers_total", f'outcome="{name}"'))
        )
        for name in OUTCOMES
    }


def play(
    address: str,
    admin: str,
    questions: list[labelled.Question],
    relevant: list[frozenset[str]],
) -> dict:
    """Ask each question through the answer cache of the MCP listener at
    `address`, in the order of the set. Return the counts."""
    before = outcomes(admin)
    site = f"/{SITE}"
    stored: dict[str, int] = {}
    hits = wrong = unanswered = 0
    session = mcp.Session(address)
    try:
        for i, item in enumerate(questions):
            found = session.call(
                "answer_lookup", {"question": item.query, "site": site}
            )
            if found.get("hit"):
                hits += 1
                # A hit on a question that the run did not store counts
                # as wrong.
                j = stored.get(found.get("question"))
                if j is None or relevant[j] != relevant[i]:
                    wrong += 1
                continue
            try:
                result = session.call(
                    "search",
                    {
                        "query": item.query,
                        "mode": "hybrid",
                        "k": CITATIONS,
                        "site": site,
                    },
                )
            except mcp.ToolError:
                # The text side refuses the query, as `@search` does.
                result = {}
            citations = [hit["citation"] for hit in result.get("results", [])]
            if not citations:
                unanswered += 1
                continue
            answer = "\n".join(citation["path"] for citation in citations)
            try:
                reply = session.call(
                    "answer_store",
                    {
                        "question": item.query,
                        "answer": answer,
                        "citations": citations,
                        "site": site,
                    },
                )
            except mcp.ToolError:
                # The metric counts it as refused.
                continue
            if reply.get("stored"):
                stored.setdefault(item.query, i)
    finally:
        session.close()
    after = outcomes(admin)
    return {
        "lookups": len(questions),
        "hits": hits,
        "wrong_hits": wrong,
        "unanswered": unanswered,
        "outcomes": {name: after[name] - before[name] for name in OUTCOMES},
    }


class _Instance(stack.Stack):
    """The Zope instance of `quality`: the stack `zoe-native` with the
    backend `catalog`, as `ZoeTextIndex` needs."""

    def prepare_home(self, home: Path, name: str) -> Path:
        conf = super().prepare_home(home, name)
        conf.write_text(runs.with_catalog(conf.read_text()))
        return conf


def cpus() -> str:
    """Every CPU of the machine, as a list of taskset."""
    return f"0-{(os.cpu_count() or 1) - 1}"


@contextlib.contextmanager
def instance(work: Path, address: str, admin: str) -> Iterator[str]:
    """Run one Zope instance on the `zoe serve` at `address`. Yield its
    URL."""
    settings = dataclasses.replace(
        stack.Settings(),
        instances=1,
        threads=THREADS,
        zope_cpus=(cpus(),),
        probe=False,
        base_port=servers.free_port(),
        server_port=servers.host_and_port(address)[1],
        admin_port=servers.host_and_port(admin)[1],
    )
    running = _Instance(
        config=stack.STACKS[runs.STACK],
        settings=settings,
        run=work / "zope",
        store=work,
    )
    try:
        running.start_instances()
        yield running.urls()[0]
    finally:
        running.stop()


def mcp_address(logs: Path) -> str:
    """The address of the MCP listener that `zoe serve` wrote to its
    stdout in `logs`."""
    for line in (logs / "zoe-serve.out").read_text().splitlines():
        if line.startswith("mcp "):
            return line.split()[1]
    raise RuntimeError("zoe serve wrote no address of its MCP listener")


def quality(
    name: str,
    labelled_set: Path | None = None,
    ready_timeout: float = 3600.0,
    out: Path | None = None,
) -> Path:
    """Run `quality` on the fixture of a set `name`, with the labelled set
    in the file `labelled_set`, by default the stand-in. Return the path of
    the document."""
    lacking = stack.missing_prerequisites(stack.STACKS[runs.STACK])
    if lacking:
        raise RuntimeError("; ".join(lacking))
    directory = fixtures.set_dir(name)
    meta = fixtures.read(directory)
    if labelled_set is None:
        if meta["preset"] != "standin":
            raise RuntimeError(
                f"the fixture {name} is not of the stand-in set: give its "
                "labelled set with --set"
            )
        labelled_set, kind = labelled.standin(fixtures.ROOT / "standin"), "standin"
    else:
        kind = "custom"
    questions = labelled.read(labelled_set)
    relevant = resolve(questions, fixtures.ids(directory, meta))
    started = runs.utc()
    work = runs.WORK / "quality"
    if work.exists():
        shutil.rmtree(work)
    store = work / "store"
    shutil.copytree(directory / meta["store"], store)
    (work / QUESTIONS).write_text("\n".join(item.query for item in questions) + "\n")
    password = secrets.token_urlsafe(18)
    fixtures.zope(
        "quality.py",
        store,
        work / "prepare",
        str(work / QUESTIONS),
        meta["model"],
        USER,
        password,
    )
    options = [
        *fixtures.serve_args(meta),
        "--mcp-listen",
        "127.0.0.1:0",
        "--mcp-principal",
        PRINCIPAL,
    ]
    try:
        with fixtures.serve(store, work / "log", options) as (address, admin):
            listener = mcp_address(work / "log")
            fixtures.wait_follower(admin)
            with instance(work, address, admin) as url:
                site = Site(url, USER, password)
                wait_ready(site, questions[0].query, ready_timeout)
                print(f"vectorbench: quality: {len(questions)} questions", flush=True)
                rankings, errors = searches(site, questions)
                neighbours = nearest_questions(site, questions)
                cache = play(listener, admin, questions, relevant)
    except OSError as error:
        raise RuntimeError(f"quality: {error}") from None
    entry = measure(kind, relevant, rankings, errors, neighbours, cache)
    shutil.rmtree(work, ignore_errors=True)
    return runs.write(runs.document(meta, entry, started), "quality", out)
