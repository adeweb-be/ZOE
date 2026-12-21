"""The security suite of retrieval on a Plone site: the face `@search` with
`mode` and `return=passages` (G1, ADR 0073 and ADR 0074).

The test runs on `ZOE_VECTORS_SITE`: a Plone site in a `zoe.Storage` of its
own with the stub provider, the backend `catalog`, the profile
`zoe.plone:text`, plone.restapi, the profile `zoe.plone:vectors` and the
policy `VECTORS_POLICY`. It makes the corpus of the suite of `zoe serve`
(`crates/zoe-server/tests/common/corpus.rs`) with the operations of Plone,
in the folder `corpus`: published and private items, a private folder
that gives the role Reader to the member `searcher`, and one that gives it
to the group `staff` of the member, an item in the first folder that blocks
the inheritance of the local roles, an expired item, an item that is not
yet effective, and an item whose text names the words of a private one.
Its items are News Items and Folders, so the Documents of `test_vectors`
see none of them. The index `allowedRolesAndUsers` of the site is the
stock KeywordIndex, whose values are those of the indexer: the opaque
entry of a `ZoeSecurityIndex` is in the suite of `zoe serve`.

`@search` in each mode, with and without `return=passages`, as Anonymous
and as `searcher`, gives only what `searchResults` gives that user, and no
item, title, description or passage holds the word of an item that the
user does not see. The test checks that `searchResults` gives each user
the items that the corpus names. Then a commit retracts an item after the
indexing of its text, moves the private item that the member sees to a
folder where it does not see it, and deletes a published item, and the
checks run again.

`just plone zoe backends -t test_retrieval_security` runs this test.
"""

import json
import unittest

import transaction
from DateTime import DateTime
from plone.indexer.interfaces import IIndexableObject
from zope.component import getMultiAdapter

from zoe.plone import testing as zoe_testing
from zoe.plone.tests.test_catalog_mirror import key_of, wait_ready
from zoe.plone.tests.test_vectors import as_user, followed, ids, opened, search
from zoe.plone.tests.test_zoe_text_index import wait_text

# The folder of the corpus, the member and its group.
FOLDER = "corpus"
USER = "searcher"
GROUP = "staff"

# The items of the corpus: id, parent in the folder of the corpus, type,
# state and description.
ITEMS = (
    ("open-box", "", "Folder", "published",
     "The open box holds the open child and a public budget."),
    ("open-child", "open-box", "News Item", "published",
     "The open child tells a small public budget."),
    ("hush-child", "open-box", "News Item", "private",
     "The hush child keeps a hush budget away."),
    ("open-note", "", "News Item", "published",
     "The open note tells the budget of the year in plain words. Its second part"
     " names the roads and the parks of the town."),
    ("echo-note", "", "News Item", "published",
     "The echo note repeats the secret harbour plan and its budget in public"
     " words."),
    ("hush-note", "", "News Item", "private",
     "The hush note holds the secret harbour plan and a hush budget."),
    ("lent-box", "", "Folder", "private",
     "The lent box keeps the shared budget of the lent notes."),
    ("lent-note", "lent-box", "News Item", "private",
     "The lent note tells the shared budget to a member."),
    ("walled-note", "lent-box", "News Item", "private",
     "The walled note keeps a walled budget away."),
    ("drift-note", "lent-box", "News Item", "private",
     "The drift note tells a drift budget that moves."),
    ("crew-box", "", "Folder", "private",
     "The crew box keeps the budget of the crew."),
    ("crew-note", "crew-box", "News Item", "private",
     "The crew note tells the crew budget to the staff."),
    ("vault-box", "", "Folder", "private",
     "The vault box keeps a vault budget closed."),
    ("stale-note", "", "News Item", "published",
     "The stale note tells an old budget of a stale year."),
    ("early-note", "", "News Item", "published",
     "The early note tells a budget of an early year to come."),
    ("shift-note", "", "News Item", "published",
     "The shift note tells a shift budget before its retraction."),
    ("gone-note", "", "News Item", "published",
     "The gone note tells a gone budget before its removal."),
)  # fmt: skip

# The marker words: each names the items that a user does not see at some
# state.
MARKERS = (
    "hush", "lent", "walled", "crew", "vault", "drift", "stale", "early",
    "shift", "gone",
)  # fmt: skip

QUERIES = ("budget", *MARKERS, "secret harbour plan", "public budget")
MODES = ("bm25", "vector", "hybrid")

# What `searchResults` gives each user (None is Anonymous) in the folder
# of the corpus, before (`old`) and after (`new`) the change.
PUBLIC = {FOLDER, "open-box", "open-child", "open-note", "echo-note"}
MEMBER = {"lent-box", "lent-note", "crew-box", "crew-note"}
SEEN = {
    (None, "old"): PUBLIC | {"shift-note", "gone-note"},
    (USER, "old"): PUBLIC | MEMBER | {"shift-note", "gone-note", "drift-note"},
    (None, "new"): PUBLIC,
    (USER, "new"): PUBLIC | MEMBER,
}


def path_of(site):
    return "/".join(site.getPhysicalPath()) + "/" + FOLDER


def catalogued(site, **query):
    """The ids of the items of `searchResults` for `query` in the folder of
    the corpus, as the current user."""
    found = site.portal_catalog.searchResults(path=path_of(site), **query)
    return {brain.getId for brain in found}


def make_corpus(site):
    """Add the member, its group and the items of the corpus."""
    users = site.acl_users
    if users.getUserById(USER) is None:
        users.userFolderAddUser(USER, f"secret-{USER}", ["Member"], [])
    groups = site.portal_groups
    if groups.getGroupById(GROUP) is None:
        groups.addGroup(GROUP)
    groups.addPrincipalToGroup(USER, GROUP)
    if FOLDER in site.objectIds():
        site.manage_delObjects([FOLDER])
    workflow = site.portal_workflow
    site.invokeFactory(
        "Folder",
        FOLDER,
        title="Corpus",
        description="The corpus of the suite holds a budget.",
    )
    folder = site[FOLDER]
    workflow.doActionFor(folder, "publish")
    for name, parent, kind, state, description in ITEMS:
        container = folder[parent] if parent else folder
        title = name.replace("-", " ").capitalize()
        container.invokeFactory(kind, name, title=title, description=description)
        if state == "published":
            workflow.doActionFor(container[name], "publish")
    folder["lent-box"].manage_setLocalRoles(USER, ["Reader"])
    folder["lent-box"].reindexObjectSecurity()
    folder["crew-box"].manage_setLocalRoles(GROUP, ["Reader"])
    folder["crew-box"].reindexObjectSecurity()
    walled = folder["lent-box"]["walled-note"]
    walled.__ac_local_roles_block__ = True
    walled.reindexObjectSecurity()
    folder["stale-note"].setExpirationDate(DateTime() - 10)
    folder["stale-note"].reindexObject()
    folder["early-note"].setEffectiveDate(DateTime() + 10)
    folder["early-note"].reindexObject()


def change(site):
    """Retract `shift-note`, move `drift-note` to `vault-box` and delete
    `gone-note`."""
    folder = site[FOLDER]
    site.portal_workflow.doActionFor(folder["shift-note"], "retract")
    cut = folder["lent-box"].manage_cutObjects(["drift-note"])
    folder["vault-box"].manage_pasteObjects(cut)
    folder.manage_delObjects(["gone-note"])


def texts_of(site):
    """The text that `SearchableText` indexes for each item, by id."""
    found = site.portal_catalog.unrestrictedSearchResults(path=path_of(site))
    texts = {}
    for brain in found:
        obj = brain._unrestrictedGetObject()
        texts[brain.getId] = getMultiAdapter(
            (obj, site.portal_catalog), IIndexableObject
        ).SearchableText
    return texts


class TestRetrievalSecurity(unittest.TestCase):
    layer = zoe_testing.ZOE_VECTORS_SITE
    maxDiff = None

    def setUp(self):
        self.db = self.layer["zoeDB"]
        self.storage = self.layer["zoeStorage"]

    def settle(self, site_change):
        """Commit `site_change` on the site as the site owner, then wait
        until the mirror, the text index and the follower hold the
        commit."""
        with opened(self.db) as site:
            site_change(site)
            transaction.commit()
            key = key_of(site)
        tid = self.storage.lastTransaction()
        wait_ready(self.storage, key)
        wait_text(self.storage, key)
        followed(self.storage, key, tid)

    def check(self, phase):
        """Check `@search` in each mode for each user at `phase`."""
        with opened(self.db) as site:
            texts = texts_of(site)
            path = path_of(site)
            for user in (None, USER):
                as_user(site, user)
                allowed = catalogued(site)
                self.assertEqual(allowed, SEEN[(user, phase)], (user, phase))
                hidden = [m for m in MARKERS if not any(m in i for i in allowed)]
                for query in QUERIES:
                    matched = catalogued(site, SearchableText=query)
                    for mode in MODES:
                        for extra in ({}, {"return": "passages"}):
                            what = (user, phase, mode, query, extra)
                            response = search(
                                site,
                                mode=mode,
                                SearchableText=query,
                                path=path,
                                **extra,
                            )
                            items = response["items"]
                            found = set(ids(items))
                            self.assertLessEqual(found, allowed, what)
                            self.assertLessEqual(
                                response["items_total"], len(allowed), what
                            )
                            if mode == "bm25":
                                self.assertEqual(found, matched, what)
                            if mode == "vector":
                                self.assertEqual(found, allowed, what)
                            text = json.dumps(items).lower()
                            for marker in hidden:
                                self.assertNotIn(marker, text, what)
                            for name, item in zip(ids(items), items, strict=True):
                                text = texts[name].encode()
                                for passage in item.get("passages", ()):
                                    start, end = passage["start"], passage["end"]
                                    self.assertEqual(
                                        text[start:end].decode(), passage["text"], what
                                    )

    def test_search_gives_each_user_only_what_search_results_gives(self):
        self.settle(make_corpus)
        self.check("old")
        self.settle(change)
        self.check("new")
