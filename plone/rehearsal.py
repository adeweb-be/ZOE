"""The rehearsal of an upgrade on a fork: the steps of `just plone zoe
rehearsal` that run Python.

Two commands run in the instance of the zoe scenario, with a store of the
recipe, as `instance run rehearsal.py COMMAND`. The instance gives the Zope
application as `app`. Each command closes the databases at its end, so the
store closes cleanly.

- `lower`: in each Plone site, lower the recorded version of the profile of
  Plone in portal_setup to the first version from which the steps of the
  installed plone.app.upgrade run again, and commit. That version is the
  lowest destination version of the steps. The recipe runs it on the
  stand-in only. It fails when a site gets no step to run.
- `upgrade WORK`: as the admin user, run `portal_migration.upgrade()` in
  each Plone site and commit. Count the transactions and the records that
  the upgrade wrote. Write the counts to WORK/upgrade.json, the paths of
  the sites to WORK/sites and the output of each upgrade to
  WORK/upgrade.log.

The other commands run with python3.13, outside the instance:

- `fixture`: print the folder of the B5 fixture `small`.
- `hash OUT DIR...`: write the SHA-256 hash of each file under each DIR to
  the JSON file OUT.
- `read WORK URL`: read each site of WORK/sites over HTTP as the admin
  user, as `just plone zoe check` reads its site: the page of the site, and
  its management page, which must hold `portal_catalog`. Wait until the
  instance answers. Write the count of the sites that answered to
  WORK/read.json.
- `report WORK STAND_IN`: print the JSON report of the rehearsal from the
  files of WORK, with STAND_IN 1 for the stand-in and 0 for a base of the
  caller. Exit with 1 when the rehearsal failed.

The report holds counts and booleans only: no path, no id, no title and no
user. WORK/sites and WORK/upgrade.log name the content of the sites. Only
the user can read them, and they stay in WORK.

ZOE_PLONE_ADMIN gives the admin user as user:password. Without it, the file
that ZOE_PLONE_ADMIN_FILE names holds that text.
"""

import base64
import hashlib
import json
import logging
import os
import sys
import time
import traceback
import urllib.error
import urllib.request
from pathlib import Path

# The profile of Plone, whose upgrade steps plone.app.upgrade gives.
PROFILE = "Products.CMFPlone:plone"
# The longest time that the instance takes to start, in seconds.
START_TIME = 300
# The kinds of findings of the JSON report of `zoe verify`: the lists of
# findings, then the findings that are an object or null.
FINDING_LISTS = ("checksums", "blobs", "references", "pickles", "unknown_classes")
FINDING_OBJECTS = ("log", "count")
# The instance runs the script with exec and gives the Zope application as
# `app`. There, sys.argv holds the path of the script, then the arguments
# of the script.
SCRIPT = sys._getframe().f_code.co_filename
IN_INSTANCE = "app" in globals()
ARGS = sys.argv[sys.argv.index(SCRIPT) + 1 :] if IN_INSTANCE else sys.argv[1:]


def admin():
    """Return the name and the password of the admin user."""
    text = os.environ.get("ZOE_PLONE_ADMIN")
    if not text:
        with open(os.environ["ZOE_PLONE_ADMIN_FILE"]) as file:
            text = file.read()
    name, password = text.strip().split(":", 1)
    return name, password


def write_private(path, text):
    """Write `text` to a new file at `path` that only the user can read."""
    path = Path(path)
    path.unlink(missing_ok=True)
    with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
        file.write(text)


def read_json(path, default):
    """Return the JSON value of the file `path`, or `default` when the file
    is missing or does not parse."""
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return default


# In the instance.


def plone_sites(folder):
    """Return the Plone sites in `folder` and in its folders, as the
    overview of Plone finds them."""
    from plone.base.interfaces import IPloneSiteRoot
    from ZODB.broken import Broken

    found = []
    for obj in folder.objectValues():
        if isinstance(obj, Broken):
            continue
        if IPloneSiteRoot.providedBy(obj):
            found.append(obj)
        elif obj.meta_type == "Folder":
            found.extend(plone_sites(obj))
    return found


def close(app):
    """Close each database, so that the store closes cleanly."""
    for db in app._p_jar.db().databases.values():
        db.close()


def first_version(setup):
    """Return the lowest destination version of the upgrade steps of the
    profile of Plone, or None when it has no step.

    This is the oldest version that the installed plone.app.upgrade brings
    a site to. The steps from that version on run again on a site of the
    installed release. A step into that version starts from the release
    before the oldest release of plone.app.upgrade, and needs the state of
    a site of that release."""
    from Products.GenericSetup.upgrade import normalize_version

    versions = []
    for info in setup.listUpgrades(PROFILE, show_old=True):
        for step in info if isinstance(info, list) else [info]:
            if step["dest"]:
                versions.append(step["dest"])
    if not versions:
        return None
    return ".".join(min(versions, key=normalize_version))


def steps_of(tool):
    """Return the number of upgrade steps that the migration tool lists."""
    return sum(
        len(info) if isinstance(info, list) else 1 for info in tool.listUpgrades()
    )


def lower(app):
    """Lower the recorded version of the profile of Plone in each site to
    the first version from which the steps of plone.app.upgrade run
    again."""
    import transaction
    from zope.component.hooks import setSite

    sites = plone_sites(app)
    if not sites:
        sys.exit("rehearsal: the stand-in holds no Plone site")
    steps = 0
    for site in sites:
        setSite(site)
        version = first_version(site.portal_setup)
        if version is None:
            sys.exit("rehearsal: plone.app.upgrade has no step for the Plone profile")
        site.portal_setup.setLastVersionForProfile(PROFILE, version)
        listed = steps_of(site.portal_migration)
        if listed == 0:
            sys.exit(f"rehearsal: no upgrade step runs from the version {version}")
        steps += listed
        setSite(None)
    transaction.commit()
    close(app)
    print(f"rehearsal: lowered the version of {len(sites)} sites: {steps} steps to run")


def upgrade(app, work):
    """Run the upgrade of each Plone site, and write the counts."""
    import transaction
    from AccessControl.SecurityManagement import newSecurityManager
    from ZODB.utils import p64, u64
    from zope.component.hooks import setSite

    name, _ = admin()
    users = app.acl_users
    newSecurityManager(None, users.getUser(name).__of__(users))
    # The upgrade gives the messages of these loggers as its output. The
    # instance sets no level for them.
    for logger in ("plone.app.upgrade", "GenericSetup"):
        logging.getLogger(logger).setLevel(logging.INFO)
    storage = app._p_jar.db().storage
    before = storage.lastTransaction()
    sites = plone_sites(app)
    counts = {
        "sites": len(sites),
        "sites_current": 0,
        "sites_failed": 0,
        "upgrade_steps": 0,
    }
    log = []
    for site in sites:
        setSite(site)
        tool = site.portal_migration
        listed = steps_of(tool)
        try:
            log.append(tool.upgrade(swallow_errors=False))
            transaction.commit()
        except Exception:
            # The abort keeps no step of the site.
            transaction.abort()
            counts["sites_failed"] += 1
            log.append(traceback.format_exc())
        else:
            counts["upgrade_steps"] += listed - steps_of(tool)
        if not tool.needUpgrading():
            counts["sites_current"] += 1
        setSite(None)
    # The transactions after `before` are those of the upgrade.
    counts["transactions"] = counts["records"] = 0
    if storage.lastTransaction() != before:
        for txn in storage.iterator(p64(u64(before) + 1)):
            counts["transactions"] += 1
            counts["records"] += sum(1 for _ in txn)
    paths = ["/".join(site.getPhysicalPath()) for site in sites]
    close(app)
    write_private(Path(work) / "sites", "".join(f"{path}\n" for path in paths))
    write_private(Path(work) / "upgrade.log", "\n".join(log))
    write_private(Path(work) / "upgrade.json", json.dumps(counts))
    print(
        f"rehearsal: {counts['sites']} sites, {counts['upgrade_steps']} upgrade "
        f"steps, {counts['sites_failed']} failed"
    )


# Outside the instance.


def fixture():
    """Print the folder of the B5 fixture `small`."""
    repo = Path(SCRIPT).resolve().parents[1]
    # plonebench.corpus imports only the standard library.
    sys.path.insert(0, str(repo / "bench" / "plone" / "src"))
    from plonebench import corpus

    name = f"small-{corpus.PRESETS['small'].digest()}"
    print(repo / "target" / "bench" / "plone" / "fixtures" / name)


def hash_files(out, folders):
    """Write the hash of each file under each folder to `out`."""
    hashes = []
    for number, folder in enumerate(folders):
        for top, dirs, names in os.walk(folder):
            dirs.sort()
            for name in sorted(names):
                path = Path(top) / name
                with open(path, "rb") as file:
                    digest = hashlib.file_digest(file, "sha256").hexdigest()
                hashes.append([number, str(path.relative_to(folder)), digest])
    write_private(out, json.dumps(hashes))


def get(url, token, deadline):
    """Return the status and the text of the page at `url`. Wait until the
    instance answers, at most until `deadline`."""
    request = urllib.request.Request(url, headers={"Authorization": f"Basic {token}"})
    while True:
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.status, response.read().decode(errors="replace")
        except urllib.error.HTTPError as error:
            return error.code, ""
        except OSError:
            # The instance does not listen yet.
            if time.monotonic() > deadline:
                return None, ""
            time.sleep(1)


def read(work, url):
    """Read each site over HTTP and write the count of the sites that
    answered. Name no site."""
    token = base64.b64encode(":".join(admin()).encode()).decode()
    deadline = time.monotonic() + START_TIME
    paths = (Path(work) / "sites").read_text().splitlines()
    answered = 0
    for path in paths:
        status, _ = get(f"{url}{path}", token, deadline)
        manage, page = get(f"{url}{path}/manage_main", token, deadline)
        if status == 200 and manage == 200 and "portal_catalog" in page:
            answered += 1
        else:
            print(
                f"rehearsal: a site gives the status {status}, and {manage} "
                "for its management page",
                file=sys.stderr,
            )
    write_private(Path(work) / "read.json", json.dumps({"sites_read": answered}))
    print(f"rehearsal: {answered} of {len(paths)} sites answered over HTTP")


def findings(work):
    """Return the findings of `zoe verify` on the fork as counts, with
    `ran` false when the command gave no report."""
    report = read_json(Path(work) / "verify.json", None)
    if not isinstance(report, dict):
        return {"ran": False, "findings": 0}
    counts = {"ran": True}
    for kind in FINDING_LISTS:
        counts[kind] = len(report.get(kind) or [])
    for kind in FINDING_OBJECTS:
        counts[kind] = int(report.get(kind) is not None)
    counts["findings"] = sum(counts[kind] for kind in FINDING_LISTS + FINDING_OBJECTS)
    return counts


def report(work, stand_in):
    """Print the report of the rehearsal. Return 1 when it failed."""
    work = Path(work)
    upgraded = read_json(work / "upgrade.json", {})
    before = read_json(work / "before.json", None)
    after = read_json(work / "after.json", None)
    result = {
        "stand_in": stand_in,
        "sites": upgraded.get("sites", 0),
        "sites_read": read_json(work / "read.json", {}).get("sites_read", 0),
        "sites_current": upgraded.get("sites_current", 0),
        "sites_failed": upgraded.get("sites_failed", 0),
        "upgrade_steps": upgraded.get("upgrade_steps", 0),
        "transactions": upgraded.get("transactions", 0),
        "records": upgraded.get("records", 0),
        "verify": findings(work),
        "fork_removed": not (work / "fork").exists(),
        "base_unchanged": before is not None and before == after,
    }
    sites = result["sites"]
    passed = (
        sites > 0
        and result["sites_read"] == sites
        and result["sites_current"] == sites
        and result["sites_failed"] == 0
        and result["verify"]["ran"]
        and result["verify"]["findings"] == 0
        and result["fork_removed"]
        and result["base_unchanged"]
    )
    print(json.dumps(result))
    return 0 if passed else 1


def main():
    if IN_INSTANCE:
        command = ARGS[0] if ARGS else ""
        if command == "lower" and len(ARGS) == 1:
            return lower(app)  # noqa: F821
        if command == "upgrade" and len(ARGS) == 2:
            return upgrade(app, ARGS[1])  # noqa: F821
        sys.exit("usage: instance run rehearsal.py lower | upgrade WORK")
    command = ARGS[0] if ARGS else ""
    if command == "fixture" and len(ARGS) == 1:
        return fixture()
    if command == "hash" and len(ARGS) >= 3:
        return hash_files(ARGS[1], ARGS[2:])
    if command == "read" and len(ARGS) == 3:
        return read(ARGS[1], ARGS[2])
    if command == "report" and len(ARGS) == 3:
        return report(ARGS[1], ARGS[2] == "1")
    sys.exit(
        "usage: rehearsal.py fixture | hash OUT DIR... | read WORK URL"
        " | report WORK STAND_IN"
    )


sys.exit(main())
