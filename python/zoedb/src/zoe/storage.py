"""The in-process storage: `zoe.Storage` implements the ZODB storage interfaces.

The extension class `zoe._zoe.Storage` calls the core. This module adds the
parts that need ZODB: the interface declarations, the history records, the
records of the iterator, the copy from another storage, the conflict
resolution, the undo log, the committed blob files and the `WrongThread`
exception.
"""

import base64
import binascii
import contextlib
import os
import shutil
import tempfile
import time

import zope.interface
from ZODB.BaseStorage import DataRecord, TransactionRecord
from ZODB.blob import BlobFile, is_blob_record, rename_or_copy_blob
from ZODB.ConflictResolution import ConflictResolvingStorage
from ZODB.Connection import TransactionMetaData
from ZODB.interfaces import (
    IBlobStorageRestoreable,
    IExternalGC,
    IStorageCurrentRecordIteration,
    IStorageIteration,
    IStorageUndoable,
)
from ZODB.POSException import (
    ConflictError,
    POSKeyError,
    StorageError,
    StorageTransactionError,
    UndoError,
)
from ZODB.TimeStamp import TimeStamp
from ZODB.utils import mktemp

from zoe import _zoe, zodb


class CorruptDerivation(StorageError):
    """A derivation does not read (ADR 0064).

    A part fails its checksum, a part is missing, or the parts do not give
    the length of the value. The text names the oid, the tid, the kind and
    the name of the value, never its bytes. `derivation_get` and
    `derivation_list` raise it, on `zoe.Storage` and on
    `zoe.zeo.ClientStorage`, never an absent value.
    """


class EncryptionKeyError(StorageError):
    """The wrapping key of an encrypted store does not open it (ADR 0065).

    The store is encrypted and no key was given, a key was given for a
    plain store, the key is not the key of the store, or its source failed:
    the file does not read, or the command fails, runs too long or prints
    no key. The text names the key ids and the source, never a key.
    `zoe.Storage` raises it at its open.
    """


class ConsumerDropped(StorageError):
    """A consumer of the outbox is dropped (ADR 0064, section 4).

    The sweep dropped the consumer: the oldest message of its topic after
    its position was older than `outbox-max-age`. The messages that only it
    held are gone. The text names the topic and the consumer. `outbox_read`
    and `outbox_acknowledge` raise it, on `zoe.Storage` and on
    `zoe.zeo.ClientStorage`, until `outbox_subscribe` makes the consumer
    live again or `outbox_unsubscribe` removes it.
    """


class Unavailable(StorageError):
    """The text index of a catalog cannot answer a text query (ADR 0060).

    The catalog has no text index, its open or a rebuild runs past
    `catalog-wait`, or the reply or the staged texts pass the cap of a call.
    `text_query`, `text_info` and `catalog_query` with a text clause raise
    it, on `zoe.Storage` and on `zoe.zeo.ClientStorage`.
    """


class WrongThread(StorageTransactionError):
    """A thread that did not begin a transaction called a method of it.

    Only the thread that calls `tpc_begin` can stage in the transaction and
    vote: `store`, `deleteObject`, `undo`, `restore`, `storeBlob`,
    `restoreBlob`, `checkCurrentSerialInTransaction`, `tpc_vote`, and each
    call that stages a write of a KV namespace, of the text index, of the
    outbox or of a mark. Any thread can call `tpc_finish` and `tpc_abort`. A
    refused call changes nothing.
    """


# The most transactions that one read of the undo log takes.
_UNDO_LOG_CHUNK = 256

# The value of the key `size` of a description of the undo log until the
# store gives it.
_NO_SIZE = object()

# The reason of an undo that a later transaction stops, as in FileStorage.
_CHANGED_LATER = "Some data were modified by a later transaction"


# `IBlobStorageRestoreable` extends `IBlobStorage` and
# `IStorageRestoreable`, and `IStorageCurrentRecordIteration`,
# `IStorageUndoable` and `IExternalGC` extend `IStorage`. `INTERFACES` of
# `zoe serve` lists these interfaces in the order of `__iro__`. A change
# here needs the same change there.
@zope.interface.implementer(
    IBlobStorageRestoreable,
    IStorageCurrentRecordIteration,
    IStorageIteration,
    IStorageUndoable,
    IExternalGC,
)
class Storage(_zoe.Storage, zodb._IntentOwners, ConflictResolvingStorage):
    """A ZODB storage in the directory `path`, in this process.

    `Storage(path, **options)` opens the store in `path` and creates the
    directory when it is missing. `docs/reference/python-api.md` lists the
    options, which are keyword arguments.
    `lock_timeout` is the longest time, in seconds, that a vote waits for the
    lock of an object. A longer wait raises `ConflictError`. `None` keeps the
    default of the store. A read-only storage refuses each write with
    `ReadOnlyError`, `tpc_begin`, `new_oid`, `pack` and
    `temporaryDirectory` among them, and it does not create a missing
    directory.

    `blob_dir` is the directory of the blob files, in ZODB's BushyLayout;
    `None` is `path/blobs`. The store does not record it, so each open must
    give the same one. A store with blobs refuses a `blob_dir` without the
    layout file of its blobs, and the blob directory of another store, with
    `StorageError`: the option is missing or wrong, or the directory is not
    mounted. A `blob_dir` that is not a directory raises `OSError`, and the
    storage creates nothing.

    `structural_merges` is the mode of the structural merges (tier 1) of
    BTree buckets, sets and `Length`: `"on"` (`None` keeps it), `"shadow"`
    or `"off"`. `structural_merge_classes` maps a class, as `module.name`,
    to its own mode. `posting_dicts` is the mode of the posting-dict rule and
    the first-key rule of ADR 0042, off by default. `resolution_log` is a
    file that gets one JSON line for each result of the structural merges. A
    shadow mode without `resolution_log` raises `ValueError`: nothing else
    would tell what it found.

    `storeBlob` moves the file into `temporaryDirectory()` with ZODB's
    `rename_or_copy_blob`, as ZODB's blob storages do, and the store takes
    it from there by rename. `loadBlob` returns the path of a read-only
    file. An encrypted store copies each file (see below). `loadBlob`,
    `openCommittedBlobFile` and `temporaryDirectory()` work after `close`,
    as on ZODB's blob storages: they read only the blob directory, and a
    missing blob file raises `POSKeyError`. `len()` of a closed storage
    gives 0. `getName`, `sortKey`, `isReadOnly`, `getSize` and the calls
    whose name ends with `_supported` still answer, and `tpc_abort` does
    nothing. Every other call that reads or writes the store raises
    `StorageError`.

    All the connections of a process share one storage. The thread that
    begins a transaction stores and votes in it; another thread gets
    `WrongThread`. A call into the store releases the GIL. Only `store` and
    the calls that stage a write of a KV namespace, of the text index, of
    the outbox or of a mark keep it, when no other call uses the
    transaction.

    The vote resolves a conflict in this process, through the
    `_p_resolveConflict` method of the class of the object, as ZODB's
    `ConflictResolvingStorage` does.

    `pack` runs the online pack of the store, with garbage collection.
    Reads and commits go on while it runs. With `pack_gc=False`, a pack
    removes old revisions only, as the `pack-gc` of FileStorage does: it
    keeps the newest record at or before the pack time of each object, also
    when no reader can reach the object. An object whose newest record at or
    before the pack time is a deletion goes. The store does not record
    `pack_gc`, so each open gives it.

    `pack_retention` is a number of days, 0 by default (ADR 0066). Above 0,
    a pack does not delete at once: it moves the records that it removes
    into a retention window, and `zoe pack --revert` gives them back until
    the window closes, `pack_retention` days after the pack. During the
    window, no read sees them. The storage closes each window whose close
    time passed, once a minute, whatever its own `pack_retention`. The store
    does not record `pack_retention`, so each open gives it.

    A pack runs in steps (ADR 0066, section 8): each step removes at most
    `pack_step` rows in one write, then the pack pauses `pack_pause`
    milliseconds, so the commits that wait for the step run. `None` keeps
    the default of the store: 100 rows and 2 milliseconds. `pack_step` is an
    int of 1 or more, and `pack_pause` an int of 0 to 1,000; another int
    raises `ValueError`. The close of the retention windows runs in the same
    steps, and `close` ends a pause of that close at once. The store does
    not record them, so each open gives them.

    `encryption_key_file` is a file that holds the wrapping key of an
    encrypted store, and `encryption_key_command` a command that prints it,
    which runs with no shell (ADR 0065). Without either, the key comes from
    the environment: `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND`
    or the key text in `ZOE_ENCRYPTION_KEY`. A new store with a key is
    encrypted: no payload reaches its files in plain bytes. An encrypted
    store opens only with its key. A missing key, a wrong key, a key for a
    plain store and a source that gives no key raise `EncryptionKeyError`.

    An encrypted store seals its blob files. ZODB opens a blob by its path,
    so an encrypted storage has a plain blob directory outside the store
    folder (ADR 0065, section 8): it makes a new directory with the mode
    `0700` in `plain_blob_dir`, else in `ZOE_PLAIN_BLOB_DIR`, else in
    `XDG_RUNTIME_DIR`, and removes it when Python frees the storage, not at
    `close`. Put it on a file system in memory: it holds plain blob bytes.
    Its open first removes each directory there that a storage which
    crashed left. `loadBlob` gives a read-only plain copy there, made once
    from the sealed file, and `plain_blob_cache_size` bounds the copies,
    256 MiB by default: the oldest go first, but not a copy whose path
    `loadBlob` gave in the last minute. `temporaryDirectory()` is its
    subdirectory `tmp`. `storeBlob` seals a file of it into the store, and
    keeps the plain file as the copy of the blob at the tid of the commit.
    After `close`, `loadBlob` gives a copy that the directory holds, and
    raises `StorageError` without one: a closed storage holds no key.
    Without a place for the directory, the open of an encrypted store with
    blobs raises `StorageError`, which names `plain-blob-dir`, and so does
    `temporaryDirectory()` of one without blobs.

    `compression` is the compression of the records that the store writes:
    `"none"`, `"zstd"` or `"zstd:LEVEL"`, such as `"zstd:3"`. `None` keeps
    the default of the store, none: the records are raw. `"zstd"`
    compresses each record with zstd at level 3. A store reads every
    compression, so the setting can change between opens. Another value
    raises `ValueError`.

    `deleteObject` writes a deletion, so the class declares `IExternalGC`.

    `undo` undoes a transaction in the transaction of the call: for each
    object of the undone transaction, it stores the state before it. When a
    later transaction changed an object, the undo is a three-way merge: the
    core merges the classes of tiers 1 and 2, and `_p_resolveConflict` of the
    class resolves the others in Python, as in FileStorage. An undo that does
    not merge raises `UndoError`, and so does an undo of a transaction at or
    before the last pack. A blob undo gives the blob file of the state before,
    by a hard link: no blob file is copied. `undoLog` and `undoInfo` give the
    transactions after the last pack, newest first. An undo id is the base64
    text of the tid, as in FileStorage.

    `sequence(name).next()` returns the next value of the sequence `name` of
    the store: an `int`, unique and strictly increasing per store and per
    name. It is not part of a transaction, so an abort does not give the
    value back. Each reopen of the store can skip up to 100 values.

    `iterator` gives the transactions in tid order, and `record_iternext`
    the current record of each object. `tpc_begin(transaction, tid,
    status)` begins a restore transaction, which commits under `tid`, and
    `restore` and `restoreBlob` copy a record into it unchanged.
    `copyTransactionsFrom` copies every transaction of another storage with
    them, as `zodbconvert` asks.

    `cleanup` closes the storage and removes the store directory and the
    blob directory, as `cleanup` of FileStorage removes its files.

    Each open, read-only too, puts the methods of `zoe.zodb` that fix the
    reads of a commit on the `Connection` of ZODB, once per process (ADR
    0070). So the commit of each connection of the process reads the
    states that its transaction wrote.

    `early_locks=True` turns on the early write-intent locks of ADR 0045 for
    the classes of `early_lock_classes`, each as `module.name`, which must
    be leaf records: `early_lock_classes` is then the frozenset of these hot
    classes (None on a read-only storage), and the
    storage puts the methods of `zoe.zodb.LockingConnection` on the
    `Connection` of ZODB. A class of tier 1 in the list raises `ValueError`.
    `lock_intent(oids, owner)` takes the intent lock of each oid, in
    ascending order, and returns their current serials; `unlock_intent`
    releases them. Without `owner`, the locks belong to the default owner of
    the storage, and the next `tpc_begin` adopts them. A connection names an
    owner of its own (`new_intent_owner`), and binds it to its thread for
    its `tpc_begin` (`bind_intent_owner`).

    The outbox (ADR 0064): `outbox_put(topic, payload, transaction)` stages
    a message that commits or aborts with the transaction, at most 1,000
    messages and 1 MiB of payloads in a transaction. A consumer subscribes
    to a topic (`outbox_subscribe`), reads the messages after its position
    in whole transactions (`outbox_read`), and moves its position after it
    handled them (`outbox_acknowledge`), so it gets each message at least
    once, in commit order. `outbox_max_age` is the bound of the outbox, in
    seconds, 7 days by default: the sweep drops a consumer that falls
    behind by more, and its reads then raise `ConsumerDropped`.
    `zoe.outbox` gives these calls to an application.

    The marks (ADR 0066, section 7): `keep_revision(oid, tid, owner,
    transaction)` marks the revision of `oid` at `tid` for `owner`, a name
    of 1 to 255 bytes of UTF-8, so that a pack keeps its record and its
    blob. `tid=None` names the record that the transaction writes for
    `oid`. The vote raises `POSKeyError` when the revision is not there.
    `release_revision(oid, tid, owner, transaction)` removes the mark; a
    mark that is not there is no error. A pack moves a marked revision that
    it would remove into the kept revisions, where `loadSerial` and
    `loadBlob` still read it, and no other read sees it.

    `native_reader` is the key `native-reader` of `<zoe>`: when it is true,
    the default, `zoe.reader.install` and `zoe.plone` give the reader of ZOE
    to the connections of a database on the storage (ADR 0057). The storage
    keeps it as `native_reader` and does not read it otherwise.

    The read sets and the records of conflicts (ADR 0068): `read_sets` is
    the share of the transactions, from 0 to 1, that send their read set,
    the oids that they read with their serials, in their extension under
    the key `zoe.zodb.READ_SET`; 0, the default, sends none. A writable
    storage with `read_sets` above 0 puts the methods of
    `zoe.zodb.ReadSetConnection` on the `Connection` of ZODB. A read-only
    storage samples nothing: its `read_sets` is 0. `read_sets_limit` is the
    most pairs of one read set, from 1 to 4,000, the default: a larger read
    set is not sent. `conflict_log` is a file that gets one record of each
    conflict of a vote, with the pickles that the transaction stored, for
    `zoe replay`; `conflict_log_size` is its bound in bytes, 1 GiB by
    default. An encrypted store, or a key source, refuses `conflict_log`
    with `ValueError` before the open: a record holds pickles in plain
    bytes.

    The embedding provider (ADR 0072): the `embed_*` arguments, as the
    `embed-*` keys of `<zoe>` give them, make the provider of the store.
    Without any of them, the store has no provider. The open checks them,
    reads their files and logs one line under the logger `zoe.storage`
    before it opens the store, and sends no request. Arguments that do not
    agree raise `ValueError`; an endpoint off the loopback without
    `embed_remote` or without `https` raises `StorageError`.
    `_catalog_counts()["embedding"]` gives the counts of the provider.

    The vector indexes (ADR 0073): `vector_backend` is `"builtin"`, the
    default; `"qdrant"` is a backend of `zoe serve` only and raises
    `ValueError`, which names `zoe serve`. `vector_memory` bounds the
    memory of the indexes, in bytes, 2 GiB by default. `vector_graph_rows`
    is the count of rows below which an index has no graph and each search
    is exact, 20,000 by default; 0 gives each index a graph. The indexes
    live in `vectors/` of the store directory, and a read-only storage
    writes nothing there.

    The follower of the vectors (ADR 0071, section 6): a writable, plain
    store with a provider starts it with the catalog mirrors, never at
    import. It puts the vectors of the passages of the texts of each
    catalog whose policy is in the namespace `zoe.vectors`, and logs under
    the logger `zoe.vectors`. `_catalog_counts()["vectors"]` gives its
    state and its counts, or the reason why it does not run.
    """

    def __new__(
        cls,
        path,
        *,
        early_locks=False,
        early_lock_classes=None,
        native_reader=True,
        read_sets=None,
        read_sets_limit=None,
        **options,
    ):
        # A bad list of hot classes or a bad setting of the read sets
        # raises before the store opens.
        zodb.hot_classes(early_locks, early_lock_classes)
        zodb.read_sets_rate(read_sets)
        zodb.read_sets_limit(read_sets_limit)
        return super().__new__(cls, path, **options)

    def __init__(
        self,
        path,
        *,
        blob_dir=None,
        early_locks=False,
        early_lock_classes=None,
        native_reader=True,
        read_sets=None,
        read_sets_limit=None,
        **options,
    ):
        self.native_reader = bool(native_reader)
        # A read-only storage commits nothing, so it samples nothing.
        rate = zodb.read_sets_rate(read_sets)
        self.read_sets = 0.0 if self.isReadOnly() else rate
        self.read_sets_limit = zodb.read_sets_limit(read_sets_limit)
        if self.read_sets > 0:
            zodb.install_read_sets()
        # The extension opens the store. Keep the blob directory for cleanup.
        self._blob_dir = None if blob_dir is None else os.path.abspath(blob_dir)
        # A fork of this storage makes its plain blob directory in the same
        # place. The path is absolute, so a change of the current directory
        # does not move it.
        plain_blob_dir = options.get("plain_blob_dir")
        self._plain_blob_dir = (
            None if plain_blob_dir is None else os.path.abspath(plain_blob_dir)
        )
        # A read-only storage writes nothing, so it takes no early lock.
        classes = zodb.hot_classes(early_locks, early_lock_classes)
        self.early_lock_classes = None if self.isReadOnly() else classes
        self._init_intents()
        # The commit of a connection reads the states that its transaction
        # wrote (ADR 0070). The early locks go on `Connection` after this
        # fix, so the methods of `LockingConnection` run it.
        zodb._install_commit_reads()
        if self.early_lock_classes:
            zodb.install()

    # The owners of the intent locks of `zodb._IntentOwners`.

    def _new_owner(self):
        return self._intents()

    def _take_intents(self, owner, oids):
        return self._lock_intent(owner, oids)

    def _release_intents(self, owner):
        self._unlock_intent(owner)

    def fork(self, path, *, durable=True):
        """Make a fork of the store of this storage at its last transaction,
        in the new folder `path`, and return the storage of the fork, of the
        class of this storage (ADR 0063). `path` must be missing or empty, and
        outside the directories of this store and of each base below it.

        The fork reads this store as of that transaction, the fork tid, and
        writes into `path` only. It shares the open store, so it takes no
        lock of it, and this storage goes on: its later commits stay out of
        the fork, and each pack of it stops at the fork tid while the fork
        is open. A durable namespace that this storage writes after the
        fork tid fails its reads in the fork until the fork writes it. The
        fork opens with the defaults of `zoe.Storage`, the `native_reader`
        of this storage, and its `plain_blob_dir` when it has one: a fork of
        an encrypted storage makes its own plain blob directory there, with
        its own lock. With `durable` false, the fork
        syncs no file and no directory: a crash can leave it in any state,
        so only a fork that a test throws away takes it. After this storage
        closes, `zoe.Storage(path)` opens the fork from its folder.
        """
        options = {}
        if self._plain_blob_dir is not None:
            options["plain_blob_dir"] = self._plain_blob_dir
        return type(self)(
            path,
            _fork_of=self,
            _durable=durable,
            native_reader=self.native_reader,
            **options,
        )

    def close(self):
        """Release the intent locks of the default owner, which hold a share
        of the store, then close the storage."""
        default = self.__dict__.get("_default_intents")
        if default is not None:
            self._unlock_intent(default)
        super().close()

    def tpc_begin(self, transaction, tid=None, status=None):
        """Begin a two-phase commit of `transaction`, as the extension does.
        The transaction adopts the early write-intent locks of the owner that
        the calling thread bound, or of the default owner."""
        return super().tpc_begin(transaction, tid, status, self._begin_owner())

    def cleanup(self):
        """Close the storage and remove the files of the store.

        The storage removes the store directory and the blob directory. A
        missing directory is not an error. The storage stays closed.
        """
        self.close()
        for directory in (self.getName(), self._blob_dir):
            if directory is not None:
                with contextlib.suppress(FileNotFoundError):
                    shutil.rmtree(directory)

    def tpc_vote(self, transaction):
        """Vote on `transaction`, and resolve its conflicts.

        The vote locks the objects of the transaction. The core merges the
        conflicts of BTree buckets, sets and `Length` (tier 1) and of the
        classes that the merge policy names (tier 2) in Rust, and a refusal
        of a tier raises `ConflictError`. Then, for each other object that
        another transaction changed, `tryToResolveConflict` runs the
        `_p_resolveConflict` method of its class. The vote keeps the locks
        while the method runs. It stores the resolved state over the committed
        serial and votes again. Return the oids of the resolved objects: those
        that the core merged, then those that Python resolved.

        An object that does not resolve raises `ConflictError`. The error
        names the class of the object. A read-current object is never
        resolved: it raises `ReadConflictError`. A failed first vote
        releases the locks. An error during the resolution or the second
        vote aborts the transaction, and that releases the locks.

        With `conflict_log`, a `ConflictError` of the resolution writes the
        record of the side `client`, with the oids that did not resolve.
        """
        conflicts = self._vote_resolving(transaction, self._crs_untransform_record_data)
        resolved = self._natively_resolved(transaction)
        if not conflicts:
            return resolved
        try:
            for place, (oid, committed, read, committed_data, data) in enumerate(
                conflicts
            ):
                try:
                    data = self._resolve(oid, committed, read, data, committed_data)
                except ConflictError as error:
                    unresolved = [conflict[0] for conflict in conflicts[place:]]
                    self._record_unresolved(transaction, error, unresolved)
                    raise
                self.store(oid, committed, data, "", transaction)
            super().tpc_vote(transaction)
        except BaseException:
            # Release the locks on every error, also on an error that comes
            # after the last store. ZODB aborts the transaction after a
            # failed vote, and a second abort does nothing.
            self.tpc_abort(transaction)
            raise
        return resolved + [conflict[0] for conflict in conflicts]

    def _record_unresolved(self, transaction, error, unresolved):
        """Write the record of the conflict `error` of the resolution of
        `transaction`, the side `client`, when the storage has a conflict
        log. `unresolved` gives the oids that did not resolve."""
        kind = type(error)
        serials = getattr(error, "serials", None)
        self._conflict_unresolved(
            transaction,
            f"{kind.__module__}.{kind.__qualname__}",
            getattr(error, "oid", None),
            getattr(error, "class_name", None),
            tuple(serials) if serials and len(serials) == 2 else None,
            unresolved,
        )

    def _resolve(self, oid, committed, read, data, committed_data):
        """Return the resolved pickle of `oid`, or raise `ConflictError`.

        `tryToResolveConflict` merges the committed pickle and `data`, the
        pickle of the transaction, from the pickle at the serial `read`. If
        ZODB cannot read the class name from `data`, the error comes without
        it.
        """
        try:
            return self.tryToResolveConflict(oid, committed, read, data, committed_data)
        except ConflictError:
            raise
        except Exception:
            raise ConflictError(oid=oid, serials=(committed, read)) from None

    def storeBlob(self, oid, serial, data, blobfilename, version, transaction):
        """Stage `data` for `oid` with the blob in the file `blobfilename`.

        The storage takes the file as ZODB's blob storages take it. First it
        moves the file into `temporaryDirectory()` with ZODB's
        `rename_or_copy_blob`: when the rename fails, it copies the file,
        logs the copy on `ZODB.blob.copied` and removes the file. Then the
        extension takes the file from there. A file of the store directory,
        or of the blob directory outside `temporaryDirectory()`, is refused
        with `StorageTransactionError` before it moves. When the extension
        refuses the call, the file goes back to its place.
        """
        taken = mktemp(dir=self._blob_directory(blobfilename))
        try:
            rename_or_copy_blob(blobfilename, taken, chmod=False)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.remove(taken)
            raise
        try:
            super().storeBlob(oid, serial, data, taken, version, transaction)
        except BaseException:
            # The extension leaves a file that it refuses where it was.
            if os.path.lexists(taken):
                with contextlib.suppress(OSError):
                    rename_or_copy_blob(taken, blobfilename, chmod=False)
            raise

    def openCommittedBlobFile(self, oid, serial, blob=None):
        """Open the blob file of `oid` at `serial` for reading.

        Return a `BlobFile` of `blob` when `blob` is given, otherwise a
        binary file. Raise `POSKeyError` when `serial` wrote no blob for
        `oid`. The call works after `close`, as `loadBlob` does. On a plain
        store, it does not check the file against the hash of its blob
        record.
        """
        path = self.loadBlob(oid, serial)
        if blob is None:
            return open(path, "rb")
        return BlobFile(path, "r", blob)

    def history(self, oid, size=1):
        """Return at most `size` entries of the history of `oid`, newest
        first.

        The entries are the records of `oid` and the revisions of `oid`
        that a pack kept for a mark (ADR 0069, section 6). A kept revision
        has empty `user_name` and `description` when a pack removed the
        row of its transaction. `loadSerial` reads each entry;
        `loadBefore` does not read a kept revision.
        """
        return [
            {
                "time": TimeStamp(tid).timeTime(),
                "tid": tid,
                "serial": tid,
                "user_name": user_name,
                "description": description,
                "size": length,
            }
            for tid, user_name, description, length in self._history(oid, size)
        ]

    def iterator(self, start=None, stop=None):
        """Return an iterator over the transactions from `start` to `stop`.

        Both bounds are included, and `None` leaves a bound open. The
        iterator gives the transactions in tid order, up to the last
        transaction at the time of this call. Each transaction gives its
        records in oid order. A record has the pickle as `data`, or `None`
        for a deletion. Its `data_txn` is `None`, because the store keeps
        every pickle whole. The status is `"p"` for a transaction at or
        before the last pack, as FileStorage gives it, and `" "` after it.

        The iterator holds one transaction and a slice of tids at a time,
        whatever the length of the range.
        """
        return _transactions(self._iterator(start, stop))

    def copyTransactionsFrom(self, other):
        """Copy every transaction of `other` into this storage.

        Each transaction keeps its tid, its metadata and its records,
        byte for byte. Each tid must be after the last tid of this storage.
        A record with a blob gets a copy of the blob file of `other`. A
        blob record whose file `other` does not have is copied without its
        blob, as ZODB's own copy does. An error aborts the transaction that
        it stops, and the transactions before it stay.

        The last pack of `other` is kept: the storage refuses the undo of
        each transaction up to the last one that has the status `"p"`. The
        time of that pack is written once, at the end of the copy or after
        an error. Do not pack this storage during the copy.
        """
        packed = None
        transactions = other.iterator()
        try:
            for txn in transactions:
                # `tpc_finish` of a transaction with the status "p" makes a
                # durable write of its own. One write at the end does the
                # work of all of them.
                is_packed = txn.status in ("p", b"p")
                self.tpc_begin(txn, txn.tid, " " if is_packed else txn.status)
                try:
                    for record in txn:
                        self._copy_record(other, record, txn)
                    self.tpc_vote(txn)
                    self.tpc_finish(txn)
                except BaseException:
                    self.tpc_abort(txn)
                    raise
                if is_packed:
                    packed = txn.tid
        finally:
            try:
                if packed is not None:
                    self._restore_pack_watermark(packed)
            finally:
                close = getattr(transactions, "close", None)
                if close is not None:
                    close()

    def _copy_record(self, other, record, transaction):
        """Restore `record` of the storage `other` into `transaction`.

        The blob file of `other` is copied into the temporary directory of
        this storage, and `restoreBlob` takes the copy by rename. A refused
        call removes the copy.
        """
        blob = None
        if is_blob_record(record.data):
            with contextlib.suppress(POSKeyError):
                blob = other.loadBlob(record.oid, record.tid)
        if blob is None:
            self.restore(
                record.oid, record.tid, record.data, "", record.data_txn, transaction
            )
            return
        fd, name = tempfile.mkstemp(suffix=".tmp", dir=self.temporaryDirectory())
        try:
            with open(fd, "wb") as target, open(blob, "rb") as source:
                shutil.copyfileobj(source, target)
            self.restoreBlob(
                record.oid, record.tid, record.data, name, record.data_txn, transaction
            )
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.remove(name)
            raise

    def pack(self, pack_time, referencesf):
        """Pack the store as of `pack_time`, in seconds since the epoch.

        The pack keeps every record after `pack_time`. For each object that
        a reader at `pack_time` or later can reach, it also keeps the newest
        record at or before `pack_time`. It removes the other records, with
        their blob files. The pack time becomes a tid as in ZODB's own
        storages: the `TimeStamp` of the time in UTC. The store finds the
        references in the records itself, so the pack ignores `referencesf`
        and never calls it.

        With `pack_gc=False`, the pack reads no reference. It keeps the
        newest record at or before `pack_time` of each object, also when no
        reader can reach the object, except a deletion: then the object
        goes.

        The whole pack runs without the GIL. Other threads read and commit
        while it runs. A pack at a time before the last pack does nothing.
        A record that the pack cannot read stops it with
        `StorageSystemError`. A read-only storage raises `ReadOnlyError`,
        and a closed storage raises `StorageError`.
        """
        stop = TimeStamp(*time.gmtime(pack_time)[:5] + (pack_time % 60,))
        self._pack(stop.raw())

    def registerDB(self, wrapper):
        """Accept the database.

        Only this process writes the store, and ZODB gets the
        invalidations of each commit from the `tpc_finish` callback. The
        conflict resolution takes the record transforms of the database.

        With a ZODB `MVCCAdapter`, the vote can write a record that the
        transaction did not store (ADR 0049): `tpc_finish` then gives every
        Connection every oid of the commit in one invalidation. Another
        database, as the one of a `ZEO.StorageServer`, does not get such
        records.
        """
        super().registerDB(wrapper)
        from ZODB.mvccadapter import MVCCAdapter

        self._server_writes_db = wrapper if isinstance(wrapper, MVCCAdapter) else None
        self._set_server_writes(self._server_writes_db is not None)

    def tpc_finish(self, transaction, func=None):
        """Commit `transaction` and return its tid. Call `func` with the
        tid before ZODB can see the commit.

        When the vote wrote a record that the transaction did not store,
        every Connection first gets every oid of the commit in one
        invalidation (ADR 0049).
        """
        oids = self._unstored_commit(transaction)
        db = getattr(self, "_server_writes_db", None)
        if oids is None or db is None:
            return super().tpc_finish(transaction, func)

        def published(tid):
            db.invalidate(tid, oids)
            if func is not None:
                func(tid)

        return super().tpc_finish(transaction, published)

    def supportsUndo(self):
        """Return True: the storage undoes transactions."""
        return True

    def getTid(self, oid):
        """Return the serial of the current record of `oid`. An object
        that has no record, or whose current record is a deletion, raises
        `POSKeyError`."""
        return self.load(oid)[1]

    def undo(self, transaction_id, transaction):
        """Undo the transaction of the undo id `transaction_id` in
        `transaction`. Return `(None, oids)`: the oids of the undone
        transaction. The commit of `transaction` gives them their state
        before the undone transaction.

        When a later transaction changed an object, the undo merges: tier 1
        of the core merges the classes of BTrees and `Length`, tier 2 the
        classes that the merge policy names, and `tryToResolveConflict` the
        others, with the state of the undone
        transaction as the base, the current state as the committed one,
        and the state before as the new one. An undo that no tier and no
        `_p_resolveConflict` merges raises `UndoError`. An undo id that
        names no transaction after the last pack raises `UndoError`.
        """
        tid = _undo_tid(transaction_id)
        oids, conflicts = self._undo(tid, transaction)
        for oid, serial, current, before in conflicts:
            try:
                data = self.tryToResolveConflict(oid, serial, tid, before, current)
            except ConflictError:
                raise UndoError(_CHANGED_LATER, oid) from None
            self.store(oid, serial, data, "", transaction)
        return None, oids

    def undoLog(self, first=0, last=-20, filter=None):
        """Return the transactions that an undo can undo, newest first,
        from the index `first` up to `last`, `last` excluded. A negative
        `last` gives at most `-last` transactions. `filter` keeps the
        descriptions for which it returns true.

        A description has the keys of FileStorage: `id`, `time`,
        `user_name`, `size` and `description`, with the keys of the
        extension of the transaction, which replace a key of the same name.
        `size` is the length of the record that FileStorage writes for the
        same transaction. The transactions at or before the last pack are
        not in the log.
        """
        return self._undo_entries(first, last, filter, filter is not None)

    def undoInfo(self, first=0, last=-20, specification=None):
        """Return the transactions of `undoLog(first, last)` whose
        description holds each key of `specification` with its value."""
        if not specification:
            return self._undo_entries(first, last, None, False)
        items = list(specification.items())

        def matches(info):
            return all(info.get(key) == value for key, value in items)

        return self._undo_entries(first, last, matches, "size" in specification)

    def _undo_entries(self, first, last, filter, sized):
        """Return the descriptions of `undoLog(first, last, filter)`.

        The read of `size` reads each record of the transaction. So it
        comes before `filter` only when `sized` is true. Else it comes
        only for a description that the list keeps, and `filter` must not
        read `size`.
        """
        if last < 0:
            last = first - last
        found = []
        index = 0
        before = None
        while index < last:
            rows = self._undo_log(before, _UNDO_LOG_CHUNK)
            if not rows:
                break
            for row in rows:
                tid, user, description, extension = row
                info = {
                    "id": undo_id(tid),
                    "time": TimeStamp(tid).timeTime(),
                    "user_name": user,
                    "size": _NO_SIZE,
                    "description": description,
                }
                # An extension that does not unpickle adds no key.
                try:
                    info.update(TransactionMetaData(extension=extension).extension)
                except Exception:
                    pass
                if sized:
                    self._undo_size_of(info, row)
                if filter is None or filter(info):
                    if index >= first:
                        self._undo_size_of(info, row)
                        found.append(info)
                    index += 1
                    if index >= last:
                        break
            before = rows[-1][0]
        return found

    def _undo_size_of(self, info, row):
        """Give the description `info` of the row `row` of `_undo_log` its
        size, when it does not have it yet. A key `size` of the extension
        replaces the size, as in FileStorage, so it stays."""
        if info.get("size") is _NO_SIZE:
            info["size"] = self._undo_size(*row)


def undo_id(tid):
    """Return the undo id of the transaction `tid`: the base64 text of its
    8 bytes, as FileStorage gives it."""
    return base64.encodebytes(tid).rstrip()


def _undo_tid(transaction_id):
    """Return the tid of the undo id `transaction_id`: the text of
    `undo_id`, or the 8 bytes of the tid. Another id raises `UndoError`."""
    if isinstance(transaction_id, str):
        transaction_id = transaction_id.encode("ascii", "replace")
    if len(transaction_id) == 8:
        return transaction_id
    try:
        tid = base64.b64decode(transaction_id.strip(), validate=True)
    except (binascii.Error, ValueError):
        tid = b""
    if len(tid) != 8:
        raise UndoError("the undo id names no transaction")
    return tid


class _Transaction(TransactionRecord):
    """A transaction that `Storage.iterator` gives.

    Each iteration gives its records as ZODB's `DataRecord`, with `None` as
    `data_txn`.
    """

    def __init__(self, tid, status, user, description, extension, records):
        super().__init__(tid, status, user, description, extension)
        self._records = records

    def __iter__(self):
        for oid, tid, data in self._records:
            yield DataRecord(oid, tid, data, None)


def _transactions(rows):
    """Give a `_Transaction` for each row of `Storage._iterator`."""
    for tid, user, description, extension, records in rows:
        status = "p" if rows.packed(tid) else " "
        yield _Transaction(tid, status, user, description, extension, records)
