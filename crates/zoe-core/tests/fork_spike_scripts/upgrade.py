"""Run the upgrade of the site on the storage of the instance: a fork.

`ZOE_PLONE_BACKENDS=registry,catalog bin/instance -C fork.conf run
upgrade.py` runs `portal_migration.upgrade()`, commits, then reads and
writes the registry and searches the catalog. The last line of stdout is a
JSON report.
"""

import json
import os
import sys
import time
import traceback

import transaction
from AccessControl.SecurityManagement import newSecurityManager

text = os.environ.get("ZOE_PLONE_ADMIN") or open(os.environ["ZOE_PLONE_ADMIN_FILE"]).read()
name = text.strip().split(":", 1)[0]
from Testing.makerequest import makerequest  # noqa: E402
from zope.component.hooks import setSite  # noqa: E402

app = makerequest(app)  # noqa: F821
users = app.acl_users
newSecurityManager(None, users.getUser(name).__of__(users))
report = {}
storage = app._p_jar.db().storage  # noqa: F821
report["storage"] = storage.getName()
report["last_tid_at_open"] = storage.lastTransaction().hex()
try:
    site = app.Plone
    setSite(site)
    setup = site.portal_setup
    profile = "Products.CMFPlone:plone"
    report["profile_before"] = setup.getLastVersionForProfile(profile)
    report["upgrades_before"] = len(setup.listUpgrades(profile))
    report["title_before"] = site.portal_registry["plone.site_title"]
    t = time.perf_counter()
    out = site.portal_migration.upgrade(dry_run=False)
    transaction.commit()
    report["upgrade_seconds"] = round(time.perf_counter() - t, 3)
    report["upgrade_report_errors"] = [line for line in str(out).splitlines() if "rror" in line][:10]
    report["profile_after"] = setup.getLastVersionForProfile(profile)
    report["upgrades_after"] = len(setup.listUpgrades(profile))
    site.portal_registry["plone.site_title"] = "Rehearsed"
    transaction.commit()
    report["title_after"] = site.portal_registry["plone.site_title"]
    t = time.perf_counter()
    report["documents"] = len(site.portal_catalog(portal_type="Document"))
    report["first_search_seconds"] = round(time.perf_counter() - t, 3)
    report["alpha"] = len(site.portal_catalog(SearchableText="alpha"))
    report["blob_bytes"] = [len(site[f"file-{i}"].file.data) for i in range(3)]
except Exception as e:  # noqa: BLE001
    transaction.abort()
    report["error"] = f"{type(e).__name__}: {e}"
    report["trace"] = traceback.format_exc().splitlines()[-6:]
report["last_tid_at_end"] = storage.lastTransaction().hex()

# Close each database, so that the store closes cleanly.
for db in app._p_jar.db().databases.values():
    db.close()
print(json.dumps(report))
