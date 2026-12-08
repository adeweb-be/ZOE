"""The vote of `zoe replay --python` (ADR 0068, section 5).

The console script `zoe` of the wheel runs the code of the `zoe` binary.
For `zoe replay --conflict ID --python`, that code makes the fork, prints
the record, then calls `vote` in the interpreter of the console script. So
the resolver of ZODB imports the classes of the site, as in the instance
that raised the conflict.

`vote` opens a `zoe.Storage` on the fork with the modes of tier 1 of the
record, and a ZODB database on it, so that the resolver uses the record
transforms of the database. It begins a transaction, stores each pickle of
the record over its serial, checks each read-current oid, and votes: the
vote of `zoe.Storage` runs tiers 1 and 2 of the core, then
`tryToResolveConflict` on each listed conflict, in the order of the list.
`--python-script SCRIPT` runs the Python file SCRIPT before the abort, with
the globals `db` (the database over the fork), `record` (the record as a
dict) and `raised` (the `ConflictError` of the vote, or `None`). Then the
transaction aborts, and the fork keeps no commit of the replay.
"""

import base64
import json
import os
import runpy
import sys

__all__ = ["vote"]


def _oid(text):
    """Return the 8 bytes of an oid or a tid as a record gives it."""
    return int(text, 16).to_bytes(8, "big")


def _settings(modes):
    """Return the arguments of `zoe.Storage` of the modes of a record."""
    settings = {
        "structural_merges": modes.get("structural-merges"),
        "structural_merge_classes": modes.get("structural-merge-class") or None,
        "posting_dicts": modes.get("posting-dicts"),
    }
    shadow = "shadow" in (
        settings["structural_merges"],
        settings["posting_dicts"],
        *(settings["structural_merge_classes"] or {}).values(),
    )
    # A shadow mode needs a resolution log. The replay keeps none.
    if shadow:
        settings["resolution_log"] = os.devnull
    return settings


def vote(fork, line, script=None):
    """Vote the record `line`, one line of a conflict log, on the fork in
    the directory `fork`, with the resolver of ZODB, then abort.

    Run the Python file `script` before the abort. Return `None` when the
    vote passes, else the conflict that it raised: the class of the
    exception as `module.name`, the oid, the class name of the object or
    `None`, and the serials `(current, read)` or `None`.
    """
    import ZODB
    from ZODB.Connection import TransactionMetaData
    from ZODB.POSException import ConflictError

    from zoe.storage import Storage

    record = json.loads(line)
    storage = Storage(os.fspath(fork), **_settings(record.get("modes") or {}))
    db = ZODB.DB(storage)
    try:
        meta = TransactionMetaData("", "zoe replay")
        storage.tpc_begin(meta)
        try:
            for stored in record["stores"]:
                oid, serial = _oid(stored["oid"]), _oid(stored["serial"])
                data = base64.b64decode(stored["data"])
                if data:
                    storage.store(oid, serial, data, "", meta)
                else:
                    storage.deleteObject(oid, serial, meta)
            for current in record["read_current"]:
                storage.checkCurrentSerialInTransaction(
                    _oid(current["oid"]), _oid(current["serial"]), meta
                )
            raised = None
            try:
                storage.tpc_vote(meta)
            except ConflictError as error:
                raised = error
            if script is not None:
                runpy.run_path(
                    os.fspath(script),
                    init_globals={"db": db, "record": record, "raised": raised},
                    run_name="__main__",
                )
        finally:
            storage.tpc_abort(meta)
    finally:
        db.close()
        # The report of the command goes to the file descriptor 1 after
        # this call: what the script printed comes first.
        sys.stdout.flush()
    if raised is None:
        return None
    kind = type(raised)
    serials = getattr(raised, "serials", None)
    return (
        f"{kind.__module__}.{kind.__qualname__}",
        getattr(raised, "oid", None),
        getattr(raised, "class_name", None),
        tuple(serials) if serials and len(serials) == 2 else None,
    )
