"""The normalized scores of the brains of a reply with scores, as
`zoe.plone.catalog` gives them (ADR 0073, section 8).

A brain holds `100 * score / max`, with `max` the score of the first hit.
A vector search gives the cosine of each hit, so the first score can be 0
or less: then each normalized score is 0.
"""

import pytest

pytest.importorskip("ZTUtils")

from zoe.plone import catalog as backend  # noqa: E402


class Catalog:
    """A catalog whose brains are the rid and the scores of a hit."""

    data = {1: "one", 2: "two", 3: "three"}

    def instantiate(self, record, score_data):
        return record[0], score_data


def scores(sc):
    reply = {"r": [1, 2, 3], "a": 3, "n": 3, "sc": sc}
    return list(backend._result(Catalog(), reply, None, None, rows=False))


def test_the_score_of_the_first_hit_gives_the_normalized_scores():
    assert scores([400, 200, 100]) == [(1, (400, 100)), (2, (200, 50)), (3, (100, 25))]


def test_a_first_score_of_0_or_less_gives_normalized_scores_of_0():
    assert scores([0, -250, -500]) == [(1, (0, 0)), (2, (-250, 0)), (3, (-500, 0))]
    assert scores([-100, -250, -500]) == [
        (1, (-100, 0)),
        (2, (-250, 0)),
        (3, (-500, 0)),
    ]
