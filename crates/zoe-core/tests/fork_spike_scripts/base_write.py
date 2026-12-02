"""Change the registry of the site on the base after a fork: the base
moves on in the namespace of the registry. The last line is JSON."""

import json
import os
import sys

import transaction
from AccessControl.SecurityManagement import newSecurityManager

text = os.environ.get("ZOE_PLONE_ADMIN") or open(os.environ["ZOE_PLONE_ADMIN_FILE"]).read()
name = text.strip().split(":", 1)[0]
from Testing.makerequest import makerequest  # noqa: E402
from zope.component.hooks import setSite  # noqa: E402

app = makerequest(app)  # noqa: F821
users = app.acl_users
newSecurityManager(None, users.getUser(name).__of__(users))
site = app.Plone
setSite(site)
site.portal_registry["plone.site_title"] = "Moved on"
transaction.commit()
report = ({"title": site.portal_registry["plone.site_title"], "last_tid": site._p_jar.db().storage.lastTransaction().hex()})

# Close each database, so that the store closes cleanly.
for db in app._p_jar.db().databases.values():
    db.close()
print(json.dumps(report))
