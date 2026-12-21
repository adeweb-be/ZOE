"""Build the site of a set in the store of the Zope process: a Plone site
with `ZoeTextIndex` (`zoe.plone:text`), one Document for each document of
the set, and the policy of the vectors (`zoe.plone:vectors`) with the model
MODEL. Print the counts as one JSON line.

    run.py ZOPE_CONF standin.py CORPUS MODEL

CORPUS holds one JSON object for each document, in the form of BEIR:
`title` and `text`. The Document of the line i is `set/d<i>`, with the
title and the text of the line. Its creator gives the prefilters of the
benchmark (ADR 0073, section 9): `c1` for 1 % of the documents, `c30` for
29 % more, `c70` for the others. The creator is not in `SearchableText`,
so the prefilters do not change the texts or their vectors.
"""

import html
import json
import os
import sys
import time

import transaction
from AccessControl.SecurityManagement import newSecurityManager
from AccessControl.SpecialUsers import system
from plone.app.textfield.value import RichTextValue
from Products.CMFPlone.factory import addPloneSite
from zope.component.hooks import setSite

# The scripts of this directory share policy.py.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from policy import use_model  # noqa: E402

SITE_ID = "Plone"
FOLDER = "set"
BATCH = 500

corpus, model = sys.argv[1:]


def creator(i):
    """The creator of the document of the line `i`."""
    share = (i * 19) % 100
    return "c1" if share < 1 else "c30" if share < 30 else "c70"


started = time.time()
newSecurityManager(None, system)
if SITE_ID in app.objectIds():
    sys.exit("standin: the storage already holds a site; build into a new store")
site = addPloneSite(
    app,
    SITE_ID,
    title="Synthetic retrieval site",
    extension_ids=("plone.app.contenttypes:default", "plone.restapi:default"),
    setup_content=False,
)
setSite(site)
setup = site.portal_setup
setup.runAllImportStepsFromProfile("profile-zoe.plone:text")
site.invokeFactory("Folder", FOLDER, title="Set")
folder = site[FOLDER]
transaction.commit()

counts = {"c1": 0, "c30": 0, "c70": 0}
with open(corpus) as file:
    for i, line in enumerate(file):
        document = json.loads(line)
        paragraphs = "".join(
            f"<p>{html.escape(part)}</p>"
            for part in document.get("text", "").split("\n")
            if part.strip()
        )
        who = creator(i)
        folder.invokeFactory(
            "Document",
            f"d{i}",
            title=document.get("title") or f"d{i}",
            text=RichTextValue(paragraphs, "text/html", "text/x-html-safe"),
            creators=(who,),
        )
        if folder[f"d{i}"].Creator() != who:
            sys.exit("standin: the creator of a Document is not the one given")
        counts[who] += 1
        if (i + 1) % BATCH == 0:
            transaction.commit()
            folder._p_jar.cacheGC()
            print(f"standin: {i + 1} documents", flush=True)
transaction.commit()
setup.runAllImportStepsFromProfile("profile-zoe.plone:vectors")
use_model(site, model)
transaction.commit()
setSite(None)
documents = sum(counts.values())
print(f"standin: {documents} documents in {time.time() - started:.0f} s", flush=True)
print(
    json.dumps(
        {
            "documents": documents,
            "rows": {"30%": counts["c1"] + counts["c30"], "1%": counts["c1"]},
        }
    )
)
