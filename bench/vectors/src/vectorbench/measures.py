"""The measures of `quality`, as pure functions of the rankings.

- The quality of a ranking against the relevant documents of a question
  (ADR 0073, section 9): nDCG at 10 with a gain of 1 for a relevant
  document, and the recall at 100.
- "Hybrid beats BM25" (ADR 0073, section 9): the mean nDCG at 10 of
  `hybrid` is above that of `bm25`, the lower end of the 95 % interval of
  a paired bootstrap of the difference over the questions is above 0, and
  the mean recall at 100 of `hybrid` is not lower.
- The hit rate of the answer cache (ADR 0074, section 13).
- The nearest questions, which set the threshold of a hit of the answer
  cache (ADR 0074, O6): the highest cosine of two questions whose relevant
  documents differ.
"""

import math
import random
from collections import Counter
from collections.abc import Iterable, Sequence

NDCG_AT = 10
RECALL_AT = 100
# The resamples of the paired bootstrap, and the seed of its generator, so
# a run gives the same interval for the same rankings.
RESAMPLES = 10_000
SEED = 1
# The outcomes of a lookup of the answer cache (ADR 0074, section 13).
LOOKUPS = ("hit", "miss", "stale", "unavailable")


def once(ranking: Iterable[str]) -> list[str]:
    """The documents of `ranking`, each once, in the order of its first
    place."""
    return list(dict.fromkeys(ranking))


def ndcg(ranking: Sequence[str], relevant: frozenset[str], k: int = NDCG_AT) -> float:
    """nDCG at `k` of `ranking`: the sum of 1 / log2(1 + rank) over the
    relevant documents of its first `k`, over the same sum for a ranking
    that starts with every relevant document."""
    gained = sum(
        1 / math.log2(rank + 2)
        for rank, document in enumerate(once(ranking)[:k])
        if document in relevant
    )
    ideal = sum(1 / math.log2(rank + 2) for rank in range(min(len(relevant), k)))
    return gained / ideal


def recall(
    ranking: Sequence[str], relevant: frozenset[str], k: int = RECALL_AT
) -> float:
    """The share of the relevant documents in the first `k` of `ranking`."""
    return len(relevant.intersection(once(ranking)[:k])) / len(relevant)


def mean(values: Sequence[float]) -> float | None:
    return sum(values) / len(values) if values else None


def bootstrap(
    differences: Sequence[float], resamples: int = RESAMPLES, seed: int = SEED
) -> tuple[float | None, float | None]:
    """The 95 % interval of the mean of `differences` by a bootstrap: the
    means of `resamples` draws of as many differences with replacement,
    from the 250th lowest to the 250th highest of 10,000. None for no
    difference."""
    if not differences:
        return None, None
    rng = random.Random(seed)
    count = len(differences)
    means = sorted(
        sum(rng.choices(differences, k=count)) / count for _ in range(resamples)
    )
    tail = max(resamples // 40, 1)
    return means[tail - 1], means[resamples - tail]


def beats(
    bm25_ndcg: float | None,
    hybrid_ndcg: float | None,
    low: float | None,
    bm25_recall: float | None,
    hybrid_recall: float | None,
) -> bool | None:
    """Whether hybrid beats BM25 by the rule of ADR 0073, section 9, or None
    when a measure is missing."""
    found = (bm25_ndcg, hybrid_ndcg, low, bm25_recall, hybrid_recall)
    if any(value is None for value in found):
        return None
    return hybrid_ndcg > bm25_ndcg and low > 0 and hybrid_recall >= bm25_recall


def hit_rate(outcomes: dict[str, int]) -> float | None:
    """`hit / (hit + miss + stale + unavailable)` of the counts of the
    outcomes of the cache, or None for no lookup."""
    lookups = sum(outcomes.get(name, 0) for name in LOOKUPS)
    return outcomes.get("hit", 0) / lookups if lookups else None


def nearest(
    relevant: Sequence[frozenset[str]],
    neighbours: Sequence[Sequence[tuple[int, float]]],
    depth: int,
) -> dict:
    """The measure of the threshold of the answer cache, from the nearest
    questions of each question.

    `relevant[i]` holds the relevant documents of the question i.
    `neighbours[i]` holds the first `depth` questions nearest to the
    question i, as (j, cosine), by cosine from the highest. It can hold i.

    `wrong_max` is the highest cosine of two questions whose relevant
    documents differ. For a question whose `depth` neighbours all have its
    relevant documents, it takes the cosine of the last one: the cosine of
    its nearest wrong question is that or lower. `same_pairs` is the pairs
    of questions with the same relevant documents, and `same_above` those
    of them whose cosine is above `wrong_max`. A pair out of the
    neighbours of both questions counts as below."""
    wrong = []
    for i, found in enumerate(neighbours):
        others = [(j, cosine) for j, cosine in found if j != i]
        cosines = [cosine for j, cosine in others if relevant[j] != relevant[i]]
        if cosines:
            wrong.append(cosines[0])
        elif len(found) >= depth and others:
            wrong.append(others[-1][1])
    wrong_max = max(wrong) if wrong else None
    groups = Counter(relevant)
    same_pairs = sum(n * (n - 1) // 2 for n in groups.values())
    above = {
        (min(i, j), max(i, j))
        for i, found in enumerate(neighbours)
        for j, cosine in found
        if j != i
        and relevant[j] == relevant[i]
        and (wrong_max is None or cosine > wrong_max)
    }
    return {
        "depth": depth,
        "wrong_max": wrong_max,
        "same_pairs": same_pairs,
        "same_above": len(above),
    }
