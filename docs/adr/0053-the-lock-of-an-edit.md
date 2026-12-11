# 0053. The lock of an edit: an edit of versioned content reads its object after the commit of the edit before it

Status: rejected, superseded by [ADR 0069](0069-versioning-from-history.md). Card ZOE-212.

The proposal kept an edit and its version in one transaction, and ordered the edits of one versioned object with the early write-intent locks of ADR 0045, so that an edit read its object after the commit of the edit before it. The acceptance test `test_versioned_saves.py` could not pass unchanged with either of its variants.

ADR 0069 makes a version a record of the object: two saves of different fields of one object merge at the vote, with no lock and no transaction of their own, and `test_versioned_saves.py` passes unchanged.

The full text of this record is on the branch `card/ZOE-212`, in the draft pull request #476. The findings [concurrent-versioned-saves.md](../spikes/concurrent-versioned-saves.md) and [versioned-saves-early-locks.md](../spikes/versioned-saves-early-locks.md) are in `docs/spikes/`, and the acceptance test `test_versioned_saves.py` is in `zoe.plone.tests`, unchanged (ZOE-344).
