"""The tests of the repository tool of Products.CMFEditions on the
versioning backend of `zoe.plone` (ADR 0069), as a suite of its API.

Each class runs a class of `test_CopyModifyMergeRepositoryTool` of
CMFEditions on a site whose tools are those of the backend. The layer of
CMFEditions imports the profile of CMFEditions again, which gives the
site stock tools, so each test gives the site the tools of the backend
after the set up of the stock test. The tests run only when
ZOE_PLONE_BACKENDS names `versioning`:
`just plone zoe versioning -s zoe.plone -t test_cmfeditions_repository`.

`DEPARTURES` names the tests that check a behaviour that ADR 0069 does
not give, with the reason. They are skipped.
"""

from Products.CMFEditions.tests import test_CopyModifyMergeRepositoryTool as stock

from zoe.plone import versioning

# A version of the backend belongs to the object: it has no history id
# of CMFUid, and a delete releases it (ADR 0069, sections 1 and 7). A
# retrieve and a restore by history id run the stock code, which finds no
# history.
_BY_HISTORY_ID = (
    "the test gets the versions of a deleted object by its history id; the"
    " backend keeps the versions of an object with the object"
)

DEPARTURES = {
    "test06_retrieveWithNoMoreExistentObject": _BY_HISTORY_ID,
    "test07_restoreDeletedObject": _BY_HISTORY_ID,
    "test07_restoreDeletedObjectWithNewId": _BY_HISTORY_ID,
}


class OnTheBackend:
    def setUp(self):
        if not versioning.installed():
            self.skipTest("ZOE_PLONE_BACKENDS does not name versioning")
        reason = DEPARTURES.get(self._testMethodName)
        if reason is not None:
            self.skipTest(reason)
        super().setUp()
        versioning.install_site(self.portal)


class TestRepository(OnTheBackend, stock.TestCopyModifyMergeRepositoryTool):
    pass


class TestRegressions(OnTheBackend, stock.TestRegressionTests):
    pass


class TestPolicies(OnTheBackend, stock.TestPolicyVersioning):
    pass
