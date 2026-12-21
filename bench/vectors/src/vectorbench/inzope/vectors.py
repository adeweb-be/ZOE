"""Give each Plone site of the store of the Zope process `ZoeTextIndex`
(`zoe.plone:text`) and the policy of the vectors (`zoe.plone:vectors`) with
the model MODEL. Print the entries of the catalogs as one JSON line.

    run.py ZOPE_CONF vectors.py MODEL
"""

import json
import os
import sys

import transaction
from AccessControl.SecurityManagement import newSecurityManager
from AccessControl.SpecialUsers import system
from Products.CMFCore.interfaces import ISiteRoot
from zope.component.hooks import setSite

# The scripts of this directory share policy.py.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from policy import use_model  # noqa: E402

(model,) = sys.argv[1:]

newSecurityManager(None, system)
documents = 0
for site in app.objectValues():
    if not ISiteRoot.providedBy(site):
        continue
    setSite(site)
    setup = site.portal_setup
    setup.runAllImportStepsFromProfile("profile-zoe.plone:text")
    transaction.commit()
    setup.runAllImportStepsFromProfile("profile-zoe.plone:vectors")
    use_model(site, model)
    transaction.commit()
    documents += len(site.portal_catalog)
setSite(None)
if not documents:
    sys.exit("vectors: the store holds no Plone site")
print(json.dumps({"documents": documents}))
