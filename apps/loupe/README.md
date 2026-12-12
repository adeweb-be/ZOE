# Loupe

Loupe is the desktop inspector and editor for ZOE stores and servers: a Tauri 2 application with a React and TypeScript window, built with Vite. Its Rust side is the `zoe-loupe` crate.

Loupe has folder mode and server mode, the object browser, time travel, the space screen and the writes-on-GET report, and on a server the live tail. The same screens read both. In folder mode, it opens a store folder read-only and holds the lock of the store, so a running instance and Loupe never share a store. In server mode, it connects to a running `zoe serve` through `zoe-client`, over the ZEO protocol, and sends a transaction only for a commit of the editor in expert mode. It shows the root, follows references and resolves Plone paths. For each object it shows the class, the oid, the serial, the size, the decoded state, the outbound references and the history, and in folder mode the inbound references. Outside the editor, it writes to the store only to repair a store that a writer left open (ADR 0032): then it writes the database file once, at the open, and the window says so with the same text as the commands, `<path>: the store was not closed cleanly: repaired the store`. It changes no byte of a store that was closed cleanly. It keeps its reverse-reference index, which gives the inbound references, in the directory `loupe-index` of the store folder.

Time travel has three parts:

- The "as of" field in the folder bar takes a tid in ZODB form. The tree and the pane then show each object as it was after the last transaction at or before that tid. An empty field shows the last transaction.
- The history of an object lists its revisions, newest first: the tid, the user, the description and the size of each. The button of a row sets the "as of" field to its tid.
- The diff view compares the decoded states of two revisions, which the operator picks in the "From" and "To" columns of the history. Each change shows its JSON pointer and the value before and after it.

The space screen measures the store as of its last transaction. The "as of" field does not apply to it. The buttons in the folder bar switch between the object browser and the space screen. The space screen starts its walks the first time it shows for an open folder, and it keeps its results while the operator goes back to the browser. It shows:

- the size per path: a treemap of the items of a path, from the Zope application down. The size of a path is the bytes of every object that it reaches through its references, itself included, each object once. Each item owns the objects that it reaches first, so the cells add up to the size of the path. A click on an item opens its path, and the path above the treemap goes back up.
- the size per class: the current records of each class, their bytes and their share, and the current blob files.
- the 10 largest objects. A click on an oid shows the object in the browser.
- the growth: a timeline of the bytes that the transactions wrote, added up over time.
- what a pack would reclaim: the dry run of the core, at a tid or at the last transaction, by class.

Each walk is a background job of the Rust side. The screen shows its progress while it runs, and a button stops the walks. On a server, the space screen walks every current record over the connection, and it does not offer the pack dry run, which needs the store folder.

Server mode has a connect dialog: the address, `HOST:PORT` or the path of a unix domain socket, the storage name, and the paths of the TLS files, as the `<zoeclient>` section takes them. The connection registers read-write first, and read-only when the server refuses; a badge shows which. The Rust side keeps the settings of the last connect that succeeded with the store plugin of Tauri, in `loupe.json` of the data directory of the app: an address, a name and paths, never key material or a password. When the connection is lost, the window shows an error line and a button that connects again; the "as of" switch and the object of the pane stay.

The connect dialog also takes the admin address of the server, `HOST:PORT` of its admin port. With it, the live tail shows each commit of the storage after the connect, from the change feed of the admin port (ADR 0062): the tid, the time, the objects with their classes, the method of the request, the user and the description. Filters by user, class and path hide commits, and a pause holds the tail without a loss: the resume reads the commits after the last one. The screen "Writes on GET" counts the records that the transactions of GET and HEAD requests wrote, by class, as the metric `zoe_writes_on_get_total` counts them: live from the tail, and over a range of tids on a folder and on a server. A click on an object of a commit or of the report opens it as of the tid of its transaction.

In expert mode, the editor changes the values of an object, reverts an object to an earlier revision, gives a blob a new file, or creates, deletes, moves or copies an object. Expert mode is a switch of the window, off at each open and each connect. A read-only connection and a classic ZEO server have no switch: Loupe only reads a server that is not `zoe serve`. Each change goes through a dry run, which shows the diff of the decoded states, and a commit of one transaction with a description that the operator types. On a folder, the first commit opens the store for writes, and the folder keeps the lock of a writer until it closes. The guide `docs/guide/loupe.md` gives the steps, and the specification, "Full CRUD", the rules.

## Recipes

The Tauri toolchain is in the `loupe` profile of the shell, not in the default shell. Run the recipes in it:

    devenv --profile loupe shell -- just loupe <command>

| Recipe | Does |
| --- | --- |
| `just loupe` | builds a release app into `target/loupe` and runs it |
| `just loupe dev` | runs the app on the Vite dev server, with reload |
| `just loupe check` | type-checks the window, checks the format of the Tauri crate, runs clippy on it and runs its tests |
| `just loupe e2e` | builds a debug app and runs the end-to-end tests under `xvfb-run` |

Outside the profile, the recipe stops and prints this command. The recipes run `npm ci` when `package-lock.json` is newer than the installed modules. `just check` does not check the window.

## Layout

| Path | Holds |
| --- | --- |
| `src/App.tsx` | the window: the source bar with the folder field or the connect dialog, the badge of a connection, the "as of" field and the screen buttons, the object browser, the space screen, the live tail and the report |
| `src/Connect.tsx` | the connect dialog of server mode |
| `src/ObjectTree.tsx` | the virtualised tree: the root, and below each object its outbound references |
| `src/ObjectPane.tsx` | the path bar and the facts, the state, the references and the history of one object |
| `src/History.tsx` | the history of one object and the diff view |
| `src/Editor.tsx` | the editor of expert mode and the commit dialog: the dry run, the description and the commit |
| `src/Operations.tsx` | the create, delete, move and copy of expert mode, and the plan dialog: the dry run of the plan, the description and the commit |
| `src/Undo.tsx` | the undo dialog of expert mode: the preview of each object, the description and the undo |
| `src/Inbound.tsx` | the inbound references of one object, from the reverse-reference index |
| `src/Space.tsx` | the space screen: paths, classes, blobs, largest objects, growth and the pack dry run |
| `src/Tail.tsx` | the live tail: the virtualised list of the commits, the filters, the pause and the objects of a commit |
| `src/Report.tsx` | the writes-on-GET report: live from the tail, and over a range of tids |
| `src/Treemap.tsx` | the treemap of the items of a path, laid out with d3 |
| `src/Timeline.tsx` | the timeline of the growth, with d3 scales and shapes |
| `src/size.ts` | byte counts in binary units, the time of a tid, and the width of an element |
| `src/format.ts` | the text of a state: JSON, with bytes as bytes literals, up to a limit |
| `src/api.ts` | the IPC calls, their types and the UI strings of their errors |
| `src/i18n/` | the translation catalog: `en.json` holds every UI string, and `t()` reads it |
| `src-tauri/` | the Tauri crate, its IPC commands and their errors |
| `tests/e2e/` | the end-to-end tests |
| `wdio.conf.ts` | the WebdriverIO configuration of the end-to-end tests |

`src-tauri/` is a Cargo workspace of its own. It links WebKitGTK, and the tests and lints of the main workspace must build without it. Its lock file keeps `tauri` and its companion crates on one release: a `tauri-runtime` of a later release does not build with this `tauri`. The bundle identifier is `dev.adeweb.zoe.loupe`, from the naming table of the specification.

## IPC commands

Oids and tids are strings in ZODB form, as `ZODB.utils.oid_repr` writes them: `0x00`, `0x0100`.

| Command | Arguments | Returns |
| --- | --- | --- |
| `open_folder` | `path` | `{ path, lastTid, repaired }`. It closes the open source first. `repaired` is true when the open repaired the store. |
| `pick_folder` | none | the folder that the native dialog gives, or null |
| `pick_file` | none | the file that the native dialog gives, or null |
| `connect` | `settings`, `admin`, an admin address or null | `{ address, storage, tls, readOnly, zoe, lastTid, admin, tail }`. It closes the open source first, connects, and keeps the settings and the admin address for the next connect. `zoe` is true when the server is `zoe serve`, and false for a classic ZEO server. `lastTid` is the last transaction at the connect. With an admin address, it starts the live tail after `lastTid`, or keeps the tail of the same admin address and storage when `lastTid` is not before the last tid of that tail; `admin` gives the address, and `tail` the number of the tail, or null without one. |
| `disconnect` | none | null. It closes the open source, a connection or a folder. |
| `connection` | none | `{ address, storage, tls, readOnly, connected }` for a connection to a server, or null |
| `saved_connection` | none | the settings of the last connect that succeeded with its `admin`, or null |
| `root` | none | the root object |
| `object` | `oid` | the object `oid` |
| `resolve` | `path` | the object that the Plone path leads to, from `root["Application"]` |
| `history` | `oid` | the revisions of the object, newest first |
| `set_as_of` | `tid`, a tid or null | null. It sets the "as of" switch: a tid, or null for the last transaction. |
| `diff` | `oid`, `tidA`, `tidB` | the changes from the state as of `tidA` to the state as of `tidB` |
| `space` | `largest` | the space of the store as of its last transaction. A background job. |
| `path_space` | `path` | the space of the Plone path and of its items, as of the last transaction. A background job. |
| `stop_jobs` | none | null. It stops the background jobs that run. The index job of a folder stops only at the close. |
| `reclaimable` | `tid`, a tid or null | what a pack at the tid, or at the last transaction, would remove. A background job. It needs a store folder. |
| `inbound` | `oid` | the inbound references of the object, from the reverse-reference index of the last transaction. It needs a store folder. |
| `tail_since` | `seq` | `{ number, state, commits }`: the commits of the tail after the number `seq`, oldest first, and its state. `number` is the number of the tail: another number is another tail. It needs a tail. |
| `tail_pause` | none | the state of the tail. It closes the stream, and no commit comes in until `tail_resume`. |
| `tail_resume` | none | the state of the tail. It reads the feed again after the last tid of the tail. |
| `tail_report` | none | the writes on GET of the commits of the tail since its start. |
| `writes_on_get` | `from`, `to`, tids or null | the writes on GET of the transactions from `from`, `0x00` when null, to `to`, the last transaction when null, both included. A background job. |
| `path_reach` | `path` | `{ path, tid, oid, oids, cut }`: the objects that the Plone path reaches as of the last transaction, `tid`, the object first, at most 100,000. A background job, for the filter of a path of the tail. |
| `set_expert` | `on` | null. It switches expert mode of the open source. A read-only connection fails with `readOnly`, a classic ZEO server with `classicServer`. |
| `field` | `oid`, `serial`, `at` | `{ kind, value, refused }`: what the editor can do with the value at the pointer `at` of the state that `serial` wrote. `refused` holds the reason when the value is not editable. |
| `dry_run` | `oid`, `serial`, `request`, `path`, a Plone path or null | the dry run of the change. |
| `commit` | `oid`, `serial`, `request`, `description` | `{ tid, writer }`: the tid of the commit, and true when the source is a folder open for writes. |
| `plan_dry_run` | `operation` | the dry run of the plan of a create, a delete, a move or a copy. |
| `plan_commit` | `operation`, `description` | `{ tid, writer }`, as `commit`. |
| `undo_floor` | none | the pack watermark of the open folder: a transaction at or before it has no undo. A server gives null. |
| `undo_preview` | `tid` | `{ tid, user, description, undoable, objects }`: the preview of the undo of the transaction. Each object is `{ oid, class, serial, kind, reason }`, `serial` the serial of its current record, `kind` `current`, `merge` or `fails`, and `reason` the reason of `fails`. |
| `undo` | `tid`, `shown`, `description` | `{ tid, writer }`, as `commit`. `shown` lists the `{ oid, serial }` of the objects of the preview that the window showed: the command reads the preview again, and a serial that changed fails with `conflict`. |

`root`, `object` and `resolve` read as of the tid of the switch. The switch includes its own tid, and every read of one call uses that tid. A switch of null reads the last transaction of the source at each call: on a server, a commit of another client shows at the next read. `open_folder` and `connect` set the switch to null.

The settings of `connect` are `{ address, storage, tls, readOnly }`. `storage` is `1` by default, and `readOnly` false: the connection registers read-write first, and read-only when the server refuses with `ReadOnlyError`. `tls` is null, or `{ certificate, key, authenticate, checkHostname, serverHostname }`: the paths of the PEM files of the client certificate, of its key, and of the CA certificates, a file or a directory, as the `<ssl>` section of `<zoeclient>` takes them; `checkHostname` is true by default.

Each read runs in a thread of the blocking pool, so a slow server does not stop the other commands. When the connection to the server closes and no command closed it, the Rust side sends the event `connection-lost` with `{ address }`, and each read fails with `disconnected`. A `connect` with the same settings connects again.

The window sends `open_folder`, `connect`, `disconnect` and `set_as_of` one at a time, in order, so the last call wins. A read of an object waits for these calls, so it reads as of the switch that the window asked for last. Once the switch moves, the window shows the new tid and a new tree, even when a newer request has started. It drops only the replies that are too late.

An object is `{ oid, serial, class, size, state, references, error }`. `state` is the decoded state as JSON; the module documentation of `crates/zoe-loupe/src/state.rs` gives the form of each value and the limits on its size. Each reference is `{ oid, at }`, where `at` is a JSON pointer into `state`. `error` holds the refusal of zoe-pickle when the record does not decode.

A revision is `{ tid, user, description, size }`. A deletion has size 0. `history` gives at most 4096 revisions, `HISTORY_LIMIT` of `zoe-loupe`.

A space is `{ by_class, blobs, largest, growth }`. `by_class` maps each class to `{ count, bytes }`: the current records of the class. The key `<unknown>` holds the records whose class pickle gives no name. `blobs` is `{ count, bytes }` for the current blob files. `largest` lists the largest current records, biggest first, as `{ oid, class, size }`. `growth` lists each transaction in tid order as `{ tid, bytes }`: the bytes of the records that it wrote.

A path space is `{ path, oid, class, reach, own, items, others }`. `reach` is `{ count, bytes }` for every object that the object reaches, itself included, each once. Each item is `{ name, oid, class, reach }`, where `reach` holds the objects that the item owns. `own` holds the object and the objects that no item owns. `items` holds at most 256 items, biggest first; `others` is `{ count, reach }` for the rest. `own`, the items and `others` add up to `reach`.

A reclaim is `{ tid, records, bytes, objects, blobs, blob_bytes, by_class }`: the report of the pack dry run of the core, at `tid`, the lower of the tid of the call and the last transaction. `by_class` maps each class to `{ count, bytes }` of the records that the pack would remove.

A background job runs in a thread of the blocking pool, so the window and the other commands go on. While it runs, the Rust side sends `job-progress` events, at most ten each second: `{ job, walk, done }`, where `job` is `space`, `pathSpace`, `reclaimable`, `writesOnGet` or `pathReach`, `walk` is `records`, `transactions` or `objects`, and `done` counts the items read. `open_folder`, `connect` and `disconnect` stop the jobs of the source that is open; for a folder, they wait until the jobs end, so that the store lock goes. `stop_jobs` stops the jobs that run, and the jobs that start later run. A stopped job fails with `stopped`. The pack dry run has no steps: it sends no event, it cannot stop, and a close of its folder waits for its end.

`open_folder` also starts the index job, a background job without a command: it opens the reverse-reference index of the folder in `loupe-index`. It reads the file, catches it up to the last transaction, or builds it, and writes it back (the module documentation of `crates/zoe-loupe/src/inbound.rs` gives the rules). It sends `job-progress` events with the job `index` and the walk `records`, and the event `index-state` when it ends. `inbound` gives `{ state: "building" }` while the job runs, `{ state: "ready", tid, sources }` with the tid of the index and the oids of the sources in ascending order, or `{ state: "failed", failure }` with the failure of the job. A list is whole or absent. The index is of the last transaction, whatever the switch holds. The close of the folder (`open_folder`, `connect` or `disconnect`) stops its index job, as it stops the other jobs; `stop_jobs` does not stop it. A stopped job writes nothing. A server has no index: `inbound` fails with `notOnServer`, and the window shows no inbound references.

A request of the editor is `{ kind: "update", edits }`, `{ kind: "revert", to }` with a tid, or `{ kind: "blob", file, size, hash }` with the path of the new blob file. An edit is `{ op: "set", at, value }`, `{ op: "add", at, value }` or `{ op: "remove", at }`, where `at` is a JSON pointer into the state and `value` a typed value `{ type, value }`; the module documentation of `crates/zoe-loupe/src/edit/value.rs` gives the types. Each command builds the draft again from `serial`, the serial that the pane read, so the window holds no record. A dry run is `{ oid, serial, current, changed, changes, bytes, size, blob, hash, catalog }`: `current` is the serial of the object now, and `changed` is true when it is not `serial`; `changes` are the changes of the diff; `bytes` counts the bytes between the common start and the common end of the two records, and `size` is the size of the new record; `blob` and `hash` are the size and the BLAKE3 hash of a new blob file; `catalog` is `{ catalog, indexes, reindex }` when a catalog on `path` holds the object. The window sends `size` and `hash` back with the commit of a new blob file. The commit reads the file again, a chunk at a time, and fails with `fileChanged` when they differ. The commit of a folder checks the draft before the folder opens for writes: a refused edit, a changed object and a changed file fail there, and the folder stays open read-only. A revert of a blob holds the old file in memory, and on a server it downloads the file once for the dry run and once for the commit.

An operation is `{ op: "create", class, state, link }`, `{ op: "delete", oid, serial, link, removal }`, `{ op: "move", oid, serial, from, to }` or `{ op: "copy", oid, serial, to }`. `class` is a dotted name, `state` a typed value, `serial` the serial that the pane read, and `removal` is `unlink`, `delete` or `cascade`. A link is `{ container, serial, place }`, a container at the serial that the window read, or null. A place is `{ kind: "attribute", at }`, a JSON pointer into the state of the container, or `{ kind: "item", id, meta_type }`, an item of a folder with `_tree`, `_count` and `_mt_index`, with a meta type or null. The dry run of a plan is `{ objects, changed, created, garbage, rooted, notes, provisional }`: each object is `{ oid, action, class, serial, current, changes, size }`, `action` is `create`, `update`, `delete` or `read`, the last for a read-current mark; `changed` is true when the current serial of an object is not the serial that the plan read; `created` lists the provisional oids of the new objects; `garbage` lists the objects of the operation that no path of references from the root reaches after it, or is null when Loupe cannot tell; `rooted` is true when the garbage comes from walks up to the root in a current index, and false when only the records of the operation count, as on a server or while the index job runs; each note is `{ kind, ...parameters }`, with the kinds `emptyBucket`, `emptyMetaType`, `sharedCopy` and `noId`, and the window shows the UI string `plan.note.<kind>`. `plan_dry_run` plans with provisional oids, so it allocates none. `plan_commit` checks the plan on the reader first, as `commit` checks a draft, then opens a folder for writes, plans again with new oids of the store, and commits. A delete and a cascade read the index of the open folder, and fail with `indexNotCurrent` while the index job runs and on a server, and with `unreadable` while the index holds objects whose references Loupe cannot read. A Plone-aware write in a folder that keeps an order of `plone.folder` fails with `orderedFolder`.

The live tail lives beside the open source. A `connect` with the same admin address and storage keeps it, with its number and its commits, also when the connect fails: so a reconnect after a lost connection, as at a restart of the server, loses no commit, because the tail connects again after its last tid by itself. A connect whose `lastTid` is before the last tid of the tail, as after the restore of a backup, starts a new tail instead. The connect reads the last tid of the tail before `lastTid`, so a commit that the tail gets during the connect keeps the tail. A `connect` with another admin address or storage, or without one, `open_folder` and `disconnect` stop it. Its thread sends the event `tail-changed` with `{ number, state }` after each change of its state, at most ten each second, and the window then reads the new commits with `tail_since`. A state is `{ status, after, last, received, held, connects, error, version }`: `status` is `connecting`, `following`, `paused`, `waiting`, `failed` or `stopped`; `after` is the tid of the start, `last` the tid of the last commit, `received` the commits since the start, `held` the commits that the tail holds, at most 10,000, `connects` the streams that started, and `error` the last error of a stream while the tail waits or failed. A commit is `{ seq, tid, user, description, method, count, classes, class_count, objects }`: `seq` counts the commits from 1, `method` is the method of the request or null, `count` the objects of the transaction, `classes` the first 64 distinct classes of all its objects in name order, `class_count` the count of its distinct classes, more than 64 when the list is cut, and `objects` the first 100 objects as `{ oid, class }`, with a null class for a deletion. A report is `{ from, to, transactions, records, unread, by_class }`: `unread` counts the transactions whose extension the source could not read, which count as transactions without the mark; `by_class` maps each class to `{ count, newest }`, and `newest` lists at most 20 transactions, newest first, as `{ tid, user, description, method, count, oids }` with at most 100 oids. The module documentation of `crates/zoe-loupe/src/tail.rs` and `crates/zoe-loupe/src/report.rs` gives the rules.

A change is `{ path, before, after }`. `path` is a JSON pointer into the two states, and `""` is the whole state. A side that does not have the value has no field. The diff compares the decoded trees, not the bytes: key order, memo puts and opcode width are not changes, and a reference compares by oid. The module documentation of `crates/zoe-loupe/src/diff.rs` gives the rules and the limits. A value that the state cuts can change in a part that does not show; then the two sides of the change look the same, and the view says so. The comparisons of one diff also have a work budget. Past it, each pair that the diff did not compare is a change: the diff can show a change that is not one, but it never misses a change. A deletion has no state: against a deletion, the diff is one change of the whole state without a value on the side of the deletion.

A command that fails gives `{ kind, ...parameters }`, for example `{ "kind": "noObject", "path": "/site/x", "segment": "x" }`. The kinds are `notOpen`, `noStore`, `locked`, `notRepaired`, `noRecord`, `noRecordAsOf`, `noObject`, `refused`, `badId`, `stopped`, `connect`, `disconnected`, `server`, `notOnServer`, `noTail`, `indexNotWritten`, `notExpert`, `emptyDescription`, `conflict`, `readOnly`, `classicServer`, `editRefused`, `file`, `fileChanged`, `busy`, `folderClosed`, `sourceChanged`, `undoRefused`, `indexNotCurrent`, `referenced`, `unreadable`, `orderedFolder` and `other`. `connect` has the `address` and the `message` of a connect that failed, without key material; `disconnected` has the `address` of a lost connection; `server` has the `address` and the `message` of an error that the server answered. `notOnServer` is a command that needs a store folder, such as `reclaimable` and `inbound`. `noTail` is a command of the tail without a tail: no connect with an admin address since the last `open_folder` or `disconnect`. `indexNotWritten` has the `message` of a failed write of the index, for example in a folder that Loupe cannot write. `notRepaired` has the `message` of a store that was not closed cleanly and whose repair failed, with the error of the system, for example on a read-only file system: Loupe must write the database file once to repair the store. `noRecordAsOf` has the oid and the tid of the view: a later transaction creates the object. The kinds of the editor: `notExpert` is a write while expert mode is off; `emptyDescription` a commit without a description; `conflict` has the `oid`, and the serials `committed` and `read` or null, of a commit that another transaction changed the object under, or whose vote resolved or merged the record: the commit wrote nothing; `readOnly` is a write on a read-only connection; `classicServer` has the `address` of a server that is not `zoe serve`; `editRefused` has the pointer `at` and the `message` of an edit that the editor refuses; `file` has the `path` and the `message` of a file that does not read; `fileChanged` has the `path` of a new blob file that changed after its dry run; `busy` is a read or a job that held the folder past the wait of the switch to a writer, and the folder stays open read-only; `folderClosed` has the `path` and the `message` of a folder that opened neither for writes nor read-only again, so no source is open, and the window shows the folder as closed; `sourceChanged` is a commit during whose switch to a writer the operator opened another folder or server: the commit goes only to the source that checked its draft, so it wrote nothing, and the other source stays open; `undoRefused` has the `oid`, or null, and the `reason` of an undo that the store refuses: the undo wrote nothing; `indexNotCurrent` has the tid `index` of the index, or null, and the `last` tid of a delete without a current index; `referenced` has the `oid` of a deleted object and the oids `sources` of the objects that stay and refer to it; `unreadable` has the `oids` of the objects whose references Loupe cannot read, which stop a delete; `orderedFolder` has the oid `folder` of a folder that keeps an order of `plone.folder`, which Loupe does not write. The window shows the UI string `error.<kind>` of the catalog, with the parameters.

The pane shows the start of a large state, and a button shows all of it.

## End-to-end tests

The tests use WebdriverIO, `tauri-driver` and WebKitWebDriver. The `loupe` profile of the shell has all three. `just loupe e2e` runs them under `xvfb-run`, so they need no display, and WebKitGTK renders with Mesa in software. The screen of Xvfb is 1920x1080 at 96 dots per inch: it holds the whole window, and WebKitGTK does not scale the page, so a WebDriver click hits its element. They need Linux; `just ci loupe-e2e` runs them in a Linux container, also on macOS. The window has a typed path field next to the native dialog, because a driver cannot reach a native dialog.

`wdio.conf.ts` picks two free ports for `tauri-driver` and WebKitWebDriver. `tauri-driver` leads a process group of its own, and the configuration stops the whole group after the session, so a failed run leaves no app behind.

Each run writes the fixture store of the `zoe-loupe` tests into a new temporary directory: the spec runs the test `the_fixture_store_opens` with `ZOE_LOUPE_FIXTURE` set to that directory. `server.spec.ts` builds the `zoe` binary and serves that store with `zoe serve` on a free port, then connects to it in the connect dialog. `tail.spec.ts` serves it with an admin port too, connects with the admin address, commits edits through the editor and checks the live tail: it scrolls on a commit, the pause holds it, and a filter hides a class.

## Not built yet

Lock waits, conflicts and sizes in the live tail, operations, the create and the copy of a blob, the undo of several transactions in one step and catalog paths; the pack dry run and the inbound references on a server. A classic ZEO server is tested only for its refusal of expert mode, against a scripted server.
