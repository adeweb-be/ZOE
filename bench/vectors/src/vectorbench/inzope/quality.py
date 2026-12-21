"""Prepare the copy of the store of a fixture of a set for `quality`, in
the store of the Zope process. Print the counts as one JSON line.

    run.py ZOPE_CONF quality.py QUESTIONS MODEL USER PASSWORD

- A user USER with the role Manager in the user folder of the root, for
  the requests of `@search`: the Documents of the set are private.
- A second Plone site, `questions`, with `ZoeTextIndex`, one Document for
  each line of the file QUESTIONS (`q<i>` for the line i, its title the
  text of the line), and the policy of the vectors with the model MODEL,
  the index `Title` only and the encoding f32. Each Document has one
  passage, the text of its question, so a search in the mode `vector`
  scores two questions by the cosine of their embeddings.
"""

import json
import os
import sys

import transaction
from AccessControl.SecurityManagement import newSecurityManager
from AccessControl.SpecialUsers import system
from Products.CMFPlone.factory import addPloneSite
from zope.component.hooks import setSite

# The scripts of this directory share policy.py.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from policy import use_model  # noqa: E402

SITE_ID = "questions"
BATCH = 500

questions, model, user, password = sys.argv[1:]

newSecurityManager(None, system)
if SITE_ID in app.objectIds():
    sys.exit("quality: the store already holds the site of the questions")
app.acl_users._doAddUser(user, password, ["Manager"], [])
site = addPloneSite(
    app,
    SITE_ID,
    title="Questions",
    extension_ids=("plone.app.contenttypes:default", "plone.restapi:default"),
    setup_content=False,
)
# The import step of ZoeTextIndex needs a catalog that the database holds.
transaction.commit()
setSite(site)
setup = site.portal_setup
setup.runAllImportStepsFromProfile("profile-zoe.plone:text")
transaction.commit()
with open(questions, encoding="utf-8") as file:
    texts = [line.rstrip("\n") for line in file]
for i, text in enumerate(texts):
    site.invokeFactory("Document", f"q{i}", title=text)
    if (i + 1) % BATCH == 0:
        transaction.commit()
transaction.commit()
setup.runAllImportStepsFromProfile("profile-zoe.plone:vectors")
use_model(site, model, indexes=["Title"], encoding="f32")
transaction.commit()
setSite(None)
print(json.dumps({"questions": len(texts)}))
