# zoe-loupe

The Rust side of Loupe, the desktop inspector and editor. It reads a source: a store folder (`Folder`) or a running server (`Server`). It writes to a store in expert mode only. The window is `apps/loupe/`. Specification: "Loupe: desktop inspector and editor". This file holds the rules that you can break without seeing them in the code. The behaviour is in the module docs. `apps/loupe/README.md` gives the IPC commands and their errors, and `docs/guide/loupe.md` what a user sees.

## Layout

In `crates/zoe-loupe/src/`:

- `lib.rs`: the errors and the names that the crate exports.
- `source.rs`: the trait `Source`, and the calls of the screens on it.
- `folder.rs`: `Folder`, a store folder.
- `server.rs`: `Connection`, `Server` and their settings.
- `snapshot.rs`: the view of a source as of a tid.
- `model.rs`, `ids.rs`: the values and the ids that cross the IPC boundary.
- `text.rs`: the text forms of the pickle values.
- `state.rs`: the state of a record as JSON, and its references.
- `diff.rs`: the diff of two states.
- `path.rs`: the paths of a Plone site, and the catalog of a path.
- `space.rs`: the space of a store and of a path.
- `inbound.rs`: the reverse-reference index.
- `tail.rs`: the live tail. `report.rs`: the writes-on-GET report.
- `write.rs`: the trait `Editor`, the dry run and the commit.
- `edit/`: the edit of a record, and the typed values.
- `undo.rs`: the undo of a transaction.
- `crud.rs`: create, delete, move and copy. `container.rs`: the items of a Plone folder.
- `reindex.rs`: the keys of the reindex queue of `zoe.plone`.
- `operations.rs`: the panels of the operations screen on a folder. `admin.rs`: those on a server.

`examples/loupe_edit.rs` is the test binary that the Python tests run. The IPC commands are in `apps/loupe/src-tauri/`, a Cargo workspace of its own. `just check` does not build it. So run `just loupe check` after a change of a public name of this crate.

## The sources

- Loupe never opens a `Data.fs`.
- A screen reads through `Source`, so one code serves a folder and a server, and both give the same JSON. A new read of a screen is a method of `Source`, with an implementation for each source.
- `Folder::reclaimable` and `ReverseIndex::open` read the core. They have no server form.
- `Requests` gives the method of the request of a transaction. It is a trait of its own: a `Store`, the source of `zoe mcp`, gives no report.
- `zoe mcp` and `zoe export` read through this crate too. `zoe mcp` never calls `Editor`.
- `Folder::open` and its variants change no byte of a store that was closed cleanly. Only `Folder::into_writer` and `Folder::into_writer_with` open a store for writes.
- The folder holds no lock between the close of the reader and the open of the writer. So check first what a reader can check, and handle `Locked`.
- Each read of a view goes through `Snapshot::load`, each step of a path too. A direct `load_before` misses the kept revisions.
- A view does not tell if an object has a current record, because it gives a kept revision of an object that a pack removed. The write path asks `current_record`.
- Oids and tids cross the IPC boundary in ZODB form (`ids.rs`).

## The decode of a record

- Each decode goes through `zoe_pickle::decode_record`, with the default node budget. A record that zoe-pickle refuses gives an `Object` with the refusal in `error`, never a crash.
- Call `strong_references` only on a record that `decode_record` accepts. Its own decode has a budget of the length of the record, so the first decode is the bound. Drop the first tree before the call, so that one tree at a time is in memory.
- Make one `Tree::resolver()` for each tree and share it, because it reads the whole tree.
- A list of references is whole, or `error` says why it is not. A list that misses a reference and says nothing is false.
- The pane, the space and the index give the same references of a record. Do not give one of them a reading of its own.
- A crafted record must not exhaust the stack, the memory or the time of a call. New code over a tree uses an explicit stack or a depth limit, and takes from the budgets of its module.
- The diff compares the trees, not the JSON: the JSON gives a tuple and a list one form. Past its budget, a diff can show a change that is not one. It never misses a change.

## The walks and the index

- A long call takes a progress function and calls it after each item. On `Break`, it fails with `Stopped`.
- `path::items` lists the names that a step of `path::resolve` can take. A change of the rules of one needs the same change of the other.
- Only `ReverseIndex::open` writes `loupe-index`, and only the window calls it. `Folder::open`, `zoe mcp` and the tools never make it.
- A list of inbound references is whole or absent. A stop writes nothing, so the file keeps its earlier index.
- A catch-up gives the bytes of a build at the same tid.
- The index does not read a refused record with a larger budget, as pack does: Loupe is an online reader. It keeps the record in `unreadable_sources`, because the record can refer to any object. A delete refuses while that list is not empty.
- An encrypted store gets no index file. The pairs give the reference graph that the sealed records hold.
- A change of the layout of the file changes the version in `MAGIC`.

## Server mode

- `Connection::open` is the one place that connects.
- The settings hold paths, never key material or a password. No log line holds a setting. An error names a file, never its content.
- A caller can be a thread of another runtime. So run each call through `Connection::call`, which waits on a channel, and never wait in the drop.
- Map the error of a read of an oid with `read_failure`, and each other error with `failure`. Both sources then give the same `NotFound`.
- Call a method of an extension only when the server accepted the extension. A classic ZEO server gets no such call.
- A walk of the transactions goes through `ServerTransactions`, which removes its iterator on the server.
- A server has no reverse-reference index, so Loupe never sends `deleteObject`. It sends `new_oids` only for a plan that it commits, and `pack` only from `admin::pack`.

## The live tail and the report

- The tail holds no `Server`, and sends only `GET /feed`. So it lives on when the connection of Loupe is lost.
- The tail shows each commit once, in tid order, through a pause and a reconnect. Add a commit only under the mutex of the state, and only while no pause is set. So no commit comes in after `pause` returns.
- Compare the count of the pauses after each stream and in each wait, not only the flag. A pause and a resume can come before the follower wakes.
- Register the stream right after the connect. A pause or a stop then ends the write of the request and the read of the head.
- `WritesOnGet::add` is the one accumulator, for a range and for the tail. The report counts what the metric `zoe_writes_on_get_total` counts.
- The tail and the report hold no pickle bytes.

## The write path

- `Editor::write`, `write_undo` and `write_plan` each check expert mode and the description before they begin a transaction, because a caller can skip `commit`. On a server, they check the read-only connection first. A new write call starts with `check_commit`, or on a server with `check_write`.
- The write path never retries, and never commits a merge that the operator did not see. A vote that resolves or merges a record aborts, and gives `Conflict`.
- An undo merges only the objects that its preview marks `Merge`. So mark each object of the preview read-current before the undo.
- The fields of `Plan` and `UndoPreview` are public. A caller can build one by hand. So the write calls check it again: no delete of the root, no provisional oid, no undone object outside the preview.
- A node that an edit does not touch keeps its form and its bytes. The one opaque node that the editor changes is a date.
- When Loupe cannot tell, it refuses: a walk past its budget, annotations of another form, a key that it cannot compare as Python does.
- The BTree writes take their node forms and their sizes from `zoe_pickle::btrees`. The plan marks read-current each node that a lookup reads and the plan does not write.
- A dry run writes nothing and allocates no oid. It does not fail for the lock table, for the marker of the queue or for the references that it cannot check: a field `..._error` gives the reason.
- A dry run reads the lock table once for all its oids, never once for each oid.
- Read the marker of the reindex queue before the transaction begins, and stage one key for each object that the call writes, before the vote. An object whose local roles or permissions the call changes gets a second key, but not an object that the call creates or deletes. Loupe never writes the marker.

## The operations screens

- A panel calls the library of its tool and gives its report, with the ids in ZODB form. It adds no finding of its own.
- A panel that writes checks expert mode, then the word of the panel, before it reads anything. `check` and `check_writer` do it on a folder.
- `admin::check` checks the read-only connection first. The server lets a connection that registered read-only by its own choice pack, so this check is the only guard.
- What a tool refuses without a write gets a check that only reads, as `revert_window` and `class_map`. The window calls it before the folder opens for writes.
- A panel that writes a file or a folder calls `check_target` first. A caller that closes a folder to fork it calls `check_fork_target` before the close: `fork` does not know the bases below.
- A panel that reads changes no byte of the store.
- Each request to the admin port goes through `zoe_client::admin`, with `HOST`.

## The lists that must stay equal

- A variant of `Error`, its arm in `Failure::from` (`apps/loupe/src-tauri/src/failure.rs`), its string `error.<kind>` in `apps/loupe/src/i18n/en.json`, and its kind in `apps/loupe/README.md`. Without its arm, the error shows as `other`.
- A public struct that the window gets, and its type in `apps/loupe/src/api.ts`. `HISTORY_LIMIT`, `TAIL_LIMIT`, `OBJECT_LIMIT` and `CLASS_LIMIT` are there too.
- The variants of `Note`, and `NOTES` of `apps/loupe/src/Operations.tsx` with its strings.
- `Write::word`, and the words of the dialogs of `apps/loupe/src/ops/`.
- The rules of `undo_preview`, and those of `Txn::undo` of the core.
- `UNREAD_EXTENSION`, and the text of the error of `iterator_next` in `crates/zoe-server/src/protocol/session/session.rs`.
- `REQUEST_METHOD` and `is_get`, and `REQUEST_METHOD` and `of_get` of `crates/zoe-server/src/protocol/session/transaction.rs`.
- `EXCLUSIVE`, and the modes of `crates/zoe-server/src/protocol/status.rs`. `HOST`, and `LOUPE_HOST` of `crates/zoe-server/src/admin.rs`.
- `UNKNOWN_CLASS` of the tail, and `PackReport::UNKNOWN_CLASS`.
- The namespace, the marker, the two keys and the value of `reindex.rs`, and those of `python/zoedb/src/zoe/plone/reindex.py`.
- `pack_options`, and the defaults and the batches of `zoe pack`.

## Known limits

- The window takes no key, so it opens no encrypted store. `Folder::open_with` takes one.
- The type of a dict key or of a set item counts in a diff. Python finds `1`, `1.0` and `True` one key, and the diff finds three.
- A revert of a blob and `replace_blob` hold the whole file in memory.
- The walks of a move mark no record read-current. On a server, another client can move a container of the target below the object before the vote.
- Loupe does not find that a folder keeps an order when it has no `_ordering` and no order in its annotations yet. Then it writes in the folder.

## Tests

- A new refusal of the write path gets a case on a folder and one on a server, in the files `*_guards.rs`. The case on a server checks that no `tpc_begin` goes out.
- A test of server mode lives in `crates/zoe-server/tests/loupe_*.rs`, because `zoe-server` depends on this crate.
- Python must read what Loupe writes. A new form of a write gets a case in `python/zoedb/tests/test_loupe_*.py`, which run `loupe_edit`.
- A test of the tail waits on `Tail::wait`, never for a guessed time.
- A panel that only reads gets a comparison of each byte of the store before and after it.
- `tests/fixture/generate.py` writes `records.txt`. The tests of `zoe-server` read it too.
- The specs of `apps/loupe/tests/e2e/` run three Rust cases by name to get a store or another client: `the_fixture_store_opens`, `the_operations_fixture_store_opens` and `holder_of_the_end_to_end_test`. A new name breaks them. Only `just loupe e2e` runs the specs.
- `just plone zoe backends -t test_reindex` runs the test of the reindex queue on a Plone site.
