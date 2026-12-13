"""Write the texts of `SearchableText` of a B5 fixture plan, one JSON line each.

Usage: python3 -I corpus_texts.py PRESET OUT [--stats]

The plan comes from `plonebench.corpus`, which imports only the standard
library, so the texts are those of the fixture of the preset, entry for
entry. The text of an entry is what the indexer of `SearchableText` of
plone.app.contenttypes joins: the id, the title, the description, the text
of the body without its tags, and the subjects. The rid is the place of the
entry in the plan. The words are generated, never of a natural language.
"""

import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[3] / "bench" / "plone" / "src"))

from plonebench import corpus  # noqa: E402

TAG = re.compile(r"<[^>]+>")


def searchable(item: corpus.Item) -> str:
    body = TAG.sub(" ", item.text).strip()
    parts = [item.path.rsplit("/", 1)[-1], item.title, item.description, body, *item.subjects]
    return " ".join(part for part in parts if part)


def main() -> None:
    preset, out = sys.argv[1], sys.argv[2]
    plan = corpus.plan_site(corpus.PRESETS[preset])
    lengths: dict[str, list[int]] = {}
    with open(out, "w", encoding="utf-8") as stream:
        for rid, item in enumerate(plan.items):
            text = searchable(item)
            lengths.setdefault(item.portal_type, []).append(len(text))
            stream.write(json.dumps({"rid": rid, "type": item.portal_type, "text": text}) + "\n")
    if "--stats" in sys.argv:
        for kind, values in sorted(lengths.items()):
            values.sort()
            print(
                kind,
                len(values),
                "chars p50",
                values[len(values) // 2],
                "max",
                values[-1],
                "sum",
                sum(values),
            )


if __name__ == "__main__":
    main()
