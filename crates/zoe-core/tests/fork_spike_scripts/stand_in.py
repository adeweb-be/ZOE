"""Make the synthetic stand-in of a rehearsal in the site of create_site.py.

`ZOE_PLONE_BACKENDS=registry,catalog bin/instance run stand_in.py ITEMS
VERSION` moves the registry of the site to its durable namespace, adds
ITEMS Documents in folders of ten, and lowers the recorded version of the
profile of Products.CMFPlone to VERSION, so that the upgrade steps run
again. The last line of stdout is a JSON report.
"""

import json
import os
import sys

import transaction
from AccessControl.SecurityManagement import newSecurityManager

SCRIPT = sys._getframe().f_code.co_filename
ARGS = sys.argv[sys.argv.index(SCRIPT) + 1 :]
ITEMS, VERSION = int(ARGS[0]), ARGS[1]

text = os.environ.get("ZOE_PLONE_ADMIN") or open(os.environ["ZOE_PLONE_ADMIN_FILE"]).read()
name = text.strip().split(":", 1)[0]
from Testing.makerequest import makerequest  # noqa: E402
from zope.component.hooks import setSite  # noqa: E402

app = makerequest(app)  # noqa: F821
users = app.acl_users
newSecurityManager(None, users.getUser(name).__of__(users))

from zoe.plone import registry as zoe_registry  # noqa: E402

site = app.Plone
setSite(site)
zoe_registry.install()
zoe_registry.move(site.portal_registry)
transaction.commit()
for f in range(ITEMS // 10):
    folder_id = f"section-{f}"
    if folder_id not in site.objectIds():
        site.invokeFactory("Folder", folder_id, title=f"Section {f}")
    folder = site[folder_id]
    for d in range(10):
        folder.invokeFactory("Document", f"doc-{d}", title=f"Item {f} {d} alpha")
    transaction.commit()
from plone.namedfile.file import NamedBlobFile  # noqa: E402

for i in range(3):
    if f"file-{i}" not in site.objectIds():
        site.invokeFactory(
            "File", f"file-{i}", file=NamedBlobFile(data=bytes([i]) * 100_000, filename=f"f{i}.bin")
        )
transaction.commit()
setup = site.portal_setup
profile = "Products.CMFPlone:plone"
was = setup.getLastVersionForProfile(profile)
setup.setLastVersionForProfile(profile, VERSION)
transaction.commit()
storage = site._p_jar.db().storage
report = (
    {
            "registry": type(site.portal_registry.records).__name__,
            "profile_was": was,
            "profile_now": setup.getLastVersionForProfile(profile),
            "upgrades": len(setup.listUpgrades(profile)),
            "documents": len(site.portal_catalog(portal_type="Document")),
            "last_tid": storage.lastTransaction().hex(),
    }
)

# Close each database, so that the store closes cleanly.
for db in app._p_jar.db().databases.values():
    db.close()
print(json.dumps(report))
