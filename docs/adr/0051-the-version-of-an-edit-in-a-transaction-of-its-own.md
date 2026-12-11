# 0051. The version of an edit in a transaction of its own: `zoe.plone` saves it after the commit of the edit

Status: rejected, by a decision of the human. Card ZOE-212.

The proposal moved the version of an edit of versioned content into a transaction of its own, after the commit of the edit, so that tier 2 could merge two edits of one object from one snapshot. It breaks the atomicity of an edit with its version: a crash, or a version transaction that fails, leaves a committed edit without its version.

The full text of this record, the findings `docs/spikes/concurrent-versioned-saves.md` and `docs/spikes/versioned-saves-early-locks.md`, and the acceptance test `test_versioned_saves.py` are on the branch `card/ZOE-212`, in the draft pull request #476. [ADR 0069](0069-versioning-from-history.md) gives the decision on the concurrent saves of one versioned object.
