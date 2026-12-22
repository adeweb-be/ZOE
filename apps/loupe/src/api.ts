// The IPC commands of the Rust side. Oids and tids are ZODB-form strings,
// for example "0x00".

import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";

import { isMessageKey, t } from "./i18n";

/** An outbound reference: the oid and a JSON pointer into the state. */
export interface Reference {
  oid: string;
  at: string;
}

/** An object of the store, as the Rust side gives it. */
export interface LoupeObject {
  oid: string;
  serial: string;
  class: string | null;
  size: number;
  state: unknown;
  references: Reference[];
  error: string | null;
}

/** An open store folder. */
export interface FolderInfo {
  path: string;
  lastTid: string;
  /**
   * True when the open repaired the store: a writer left it open, and
   * Loupe wrote its database file once.
   */
  repaired: boolean;
  /** The base of a fork: its folder and the fork tid. Null for a store that is not a fork. */
  base: Base | null;
}

/** The base of a fork: the folder of the base and the fork tid. */
export interface Base {
  path: string;
  tid: string;
}

/** The TLS of a connection: the PEM files and the checks. */
export interface TlsSettings {
  /** The client certificate chain, or null to send no certificate. */
  certificate: string | null;
  /** The key, or null when the certificate file holds it. */
  key: string | null;
  /** The CA certificates, or null for those of the system. */
  authenticate: string | null;
  /** Check that the server certificate is valid for the server name. */
  checkHostname: boolean;
  /** The server name, or null for the host of the address. */
  serverHostname: string | null;
}

/**
 * The settings of a connection to a server, as `<zoeclient>` gives them:
 * an address, a storage name and the paths of the TLS files. They hold
 * no key material and no password.
 */
export interface Settings {
  /** `HOST:PORT`, or the path of a unix domain socket. */
  address: string;
  storage: string;
  /** The TLS of the connection, or null for a connection without TLS. */
  tls: TlsSettings | null;
  /**
   * Register read-only at once. The window leaves it out: the connection
   * then registers read-write first, and read-only when the server
   * refuses.
   */
  readOnly?: boolean;
}

/** A connection to a server. */
export interface ServerInfo {
  address: string;
  storage: string;
  tls: boolean;
  /** True when the server registered the connection read-only. */
  readOnly: boolean;
  /**
   * True when the server is `zoe serve`. Loupe only reads a classic ZEO
   * server, so the window shows no expert switch for it.
   */
  zoe: boolean;
  /** The last transaction at the connect. */
  lastTid: string;
  /** The admin address of the live tail, or null without a tail. */
  admin: string | null;
  /**
   * The number of the live tail, or null without a tail. A connect to the
   * same admin address and storage, such as a reconnect, keeps the tail
   * and its number.
   */
  tail: number | null;
}

/**
 * The settings of the last connect, as the Rust side keeps them: the
 * settings of the client and the admin address of the live tail.
 */
export interface SavedConnection extends Settings {
  admin: string | null;
}

/** The state of the connection to a server. */
export interface Connection {
  address: string;
  storage: string;
  tls: boolean;
  readOnly: boolean;
  /** False when the connection is lost. */
  connected: boolean;
}

/** One revision of an object: the transaction that wrote a record. */
export interface Revision {
  tid: string;
  user: string;
  description: string;
  /** The size of the record in bytes. A deletion has size 0. */
  size: number;
}

/**
 * One change of a diff: a JSON pointer into the two states, and the value
 * before and after. A side that does not have the value has no field.
 */
export interface Change {
  path: string;
  before?: unknown;
  after?: unknown;
}

/** The most revisions that `history` gives: `HISTORY_LIMIT` of zoe-loupe. */
export const HISTORY_LIMIT = 4096;

/** A number of records or objects and their bytes. */
export interface Totals {
  count: number;
  bytes: number;
}

/** One of the largest current records. */
export interface Large {
  oid: string;
  class: string | null;
  size: number;
}

/** What one transaction wrote. */
export interface Growth {
  tid: string;
  bytes: number;
}

/** The space of the store as of its last transaction. */
export interface Space {
  /** The current records of each class. The key `<unknown>` holds the
   * records whose class pickle gives no name. */
  by_class: Record<string, Totals>;
  /** The current blob files. */
  blobs: Totals;
  /** The largest current records, biggest first. */
  largest: Large[];
  /** What each transaction wrote, in tid order. */
  growth: Growth[];
}

/** One item of a path, with the objects that it owns. */
export interface PathItem {
  name: string;
  oid: string;
  class: string | null;
  reach: Totals;
}

/** The space of a path: what it reaches, shared by its items. */
export interface PathSpace {
  path: string;
  oid: string;
  class: string | null;
  /** Every object that the object reaches, itself included, each once. */
  reach: Totals;
  /** The object, and what it reaches that no item owns. */
  own: Totals;
  /** The largest items, biggest first, at most `ITEM_LIMIT` of zoe-loupe. */
  items: PathItem[];
  /** The items past that limit. */
  others: { count: number; reach: Totals };
}

/** What a pack at `tid` would remove: the dry run of the core. */
export interface Reclaim {
  tid: string;
  records: number;
  bytes: number;
  objects: number;
  blobs: number;
  blob_bytes: number;
  by_class: Record<string, Totals>;
}

/**
 * The inbound references of an object, from the reverse-reference index of
 * the open folder. While the index job runs, the reply is `building` and
 * has no list. A ready reply gives the tid of the index and the oids of
 * the objects whose current record refers to the object.
 */
export type InboundReply =
  | { state: "building" }
  | { state: "ready"; tid: string; sources: string[] }
  | { state: "failed"; failure: unknown };

/**
 * A value of the editor, with its Python type. An int is decimal text, or
 * hex text after `0x`. Bytes are hex digits. A date is ISO text: a date,
 * a date and a time for a `datetime`, or a time for a `time`. A reference
 * is an oid. A dict is a list of pairs.
 */
export type Typed =
  | { type: "none" }
  | { type: "bool"; value: boolean }
  | { type: "int"; value: string }
  | { type: "float"; value: number }
  | { type: "str"; value: string }
  | { type: "bytes"; value: string }
  | { type: "date"; value: string }
  | { type: "reference"; value: string }
  | { type: "list"; value: Typed[] }
  | { type: "tuple"; value: Typed[] }
  | { type: "dict"; value: [Typed, Typed][] };

/** The type of a value of the editor. */
export type TypedKind = Typed["type"];

/**
 * An edit of the state, at a JSON pointer: `set` replaces the value, `add`
 * adds an item to a list (at an index, or at the end with `-`) or a key to
 * a dict, `remove` removes an item or a key.
 */
export type Edit =
  | { op: "set"; at: string; value: Typed }
  | { op: "add"; at: string; value: Typed }
  | { op: "remove"; at: string };

/** What the editor can do with the value at a pointer. */
export interface Field {
  /** The kind of the value, or `other` for a value that no editor sets. */
  kind: TypedKind | "other";
  /** The value, for a kind that a typed editor sets. */
  value: Typed | null;
  /** Why the editor refuses a set of the value, or null. */
  refused: string | null;
}

/**
 * A change of one object: edits, a revert, or a new blob file. The commit
 * of a new blob file gives the size and the hash of its dry run.
 */
export type ChangeRequest =
  | { kind: "update"; edits: Edit[] }
  | { kind: "revert"; to: string }
  | { kind: "blob"; file: string; size?: number; hash?: string };

/**
 * The catalog that indexes an object. The commit writes no catalog. Without
 * the reindex queue of `zoe.plone`, the operator reindexes by hand.
 */
export interface Catalogued {
  /** The oid of the catalog tool. */
  catalog: string;
  /** The names of the indexes of the catalog. */
  indexes: string[];
  /** The oids to reindex after the commit. */
  reindex: string[];
}

/**
 * The reindex queue of `zoe.plone` in a store, as its marker gives it.
 * While the store holds the marker, a commit stages the oid of each object
 * that it writes, and Plone reindexes the object in the catalog of its
 * site.
 */
export interface ReindexQueue {
  /** The paths of the sites that the marker lists. */
  sites: string[];
}

/** What a commit would change. */
export interface DryRun {
  oid: string;
  /** The serial that the pane read. */
  serial: string;
  /** The serial of the current record, or null for none. */
  current: string | null;
  /** True when another transaction changed the object since the pane read it. */
  changed: boolean;
  /** The diff of the two decoded states. */
  changes: Change[];
  /** The record bytes that change. */
  bytes: number;
  /** The size of the new record. */
  size: number;
  /** The size of the new blob file, for a blob. */
  blob: number | null;
  /** The BLAKE3 hash of the new blob file in hex, for a blob. */
  hash: string | null;
  /**
   * The objects that the new record refers to and the current record does
   * not, and that have no current record. The commit stays possible.
   */
  dangling: string[];
  /**
   * Why the dry run cannot tell the objects of `dangling`, or null: the
   * references of a record or an object did not read.
   */
  dangling_error: string | null;
  /** The catalog of the object, when the window has its path. */
  catalog: Catalogued | null;
  /**
   * The locks that the voted transactions of other clients hold on the
   * object, as the admin port of the server lists them. The commit waits
   * for them. Null when the source cannot tell: a folder, a server
   * without its admin address, or a read of the lock table that failed.
   */
  locks: ServerLock[] | null;
  /**
   * The error of the read of the lock table, when the read failed or the
   * admin port gave no reply within 5 seconds. The connect can wait up to
   * 10 seconds more for each address of the admin address. Null when the
   * read passed or did not run.
   */
  locks_error: string | null;
  /**
   * The reindex queue of `zoe.plone`, when the store holds its marker: the
   * commit then stages the object, and Plone reindexes it. Null when the
   * store holds no marker.
   */
  reindex: ReindexQueue | null;
  /**
   * The error of the read of the marker of the reindex queue, when the read
   * failed. The commit reads the marker again. Null when the read passed.
   */
  reindex_error: string | null;
}

/** The outcome of a commit. */
export interface Committed {
  tid: string;
  /** True when the source is a folder open for writes. */
  writer: boolean;
}

/**
 * Where a container holds a reference: a JSON pointer of its state (an
 * attribute or the key of a mapping), or the item `id` of a folder with
 * the data structures of `BTreeFolder2`, Plone-aware.
 */
export type Place =
  | { kind: "attribute"; at: string }
  | { kind: "item"; id: string; meta_type?: string | null };

/** A container, at the serial that the pane read, and a place in it. */
export interface Link {
  container: string;
  serial: string;
  place: Place;
}

/**
 * What a delete does: remove the reference only, delete the object, or
 * delete it with the objects that the delete leaves without a reference.
 */
export type Removal = "unlink" | "delete" | "cascade";

/** A create, a delete, a move or a copy. */
export type Operation =
  | { op: "create"; class: string; state: Typed; link: Link | null }
  | {
      op: "delete";
      oid: string;
      serial: string;
      link: Link | null;
      removal: Removal;
    }
  | { op: "move"; oid: string; serial: string; from: Link; to: Link }
  | { op: "copy"; oid: string; serial: string; to: Link };

/** One object of the plan of an operation. */
export interface Planned {
  oid: string;
  action: "create" | "update" | "delete" | "read";
  class: string | null;
  /** The serial that the plan read, or null for a new object. */
  serial: string | null;
  /** The serial of the current record, or null for none. */
  current: string | null;
  changes: Change[];
  size: number;
}

/** What the commit of an operation would change. */
export interface PlanDryRun {
  objects: Planned[];
  /** True when another transaction changed an object of the plan. */
  changed: boolean;
  /** The new objects of the operation, with provisional oids. */
  created: string[];
  /** The objects that no path from the root reaches after the operation, or null when the plan cannot tell. */
  garbage: string[] | null;
  /**
   * True when the garbage comes from walks up to the root in a current
   * index. When false, only the records of the operation count.
   */
  rooted: boolean;
  /** What the operator must know. */
  notes: PlanNote[];
  provisional: boolean;
  /**
   * The locks that the voted transactions of other clients hold on the
   * objects that the commit stores or deletes, and their exclusive locks
   * on the objects that it marks read-current, as the admin port of the
   * server lists them. The commit waits for them. Null when the source
   * cannot tell: a folder, a server without its admin address, or a read
   * of the lock table that failed.
   */
  locks: ServerLock[] | null;
  /**
   * The error of the read of the lock table, when the read failed or the
   * admin port gave no reply within 5 seconds. Null when the read passed
   * or did not run.
   */
  locks_error: string | null;
  /**
   * The reindex queue of `zoe.plone`, when the store holds its marker: the
   * commit then stages each object that it writes, and Plone reindexes
   * them. Null when the store holds no marker.
   */
  reindex: ReindexQueue | null;
  /** The error of the read of the marker of the reindex queue, or null. */
  reindex_error: string | null;
}

/** A note of a plan: a kind with parameters. */
export type PlanNote =
  | { kind: "emptyBucket"; bucket: string; tree: string }
  | { kind: "emptyMetaType"; meta_type: string; ids: string }
  | { kind: "sharedCopy"; copy: string; original: string; references: number }
  | { kind: "noId"; oid: string };

/**
 * What the undo of a transaction does with one object: `current` is a
 * plain undo, `merge` goes through the merge tiers of the store, and
 * `fails` stops the undo.
 */
export type UndoKind = "current" | "merge" | "fails";

/** One object of the preview of an undo. */
export interface UndoObject {
  oid: string;
  /** The class of the record of the transaction, or null. */
  class: string | null;
  /** The serial of the current record of the object. */
  serial: string;
  kind: UndoKind;
  /** Why the undo of the object fails, for `fails` only. */
  reason: string | null;
}

/** The preview of the undo of one transaction. */
export interface UndoPreview {
  tid: string;
  user: string;
  description: string;
  /** False for a transaction at or before the last pack. */
  undoable: boolean;
  objects: UndoObject[];
  /**
   * The locks that the voted transactions of other clients hold on the
   * objects of the preview, as the admin port of the server lists them.
   * The undo waits for them. Null when the source cannot tell: a folder, a
   * server without its admin address, a transaction without an undo, or a
   * read of the lock table that failed.
   */
  locks: ServerLock[] | null;
  /**
   * The error of the read of the lock table, when the read failed or the
   * admin port gave no reply within 5 seconds. Null when the read passed
   * or did not run.
   */
  locks_error: string | null;
}

/** What the live tail does now. */
export type TailStatus =
  | "connecting"
  | "following"
  | "paused"
  | "waiting"
  | "failed"
  | "stopped";

/** The state of the live tail. */
export interface TailState {
  status: TailStatus;
  /** The tid of the start: the tail shows the commits after it. */
  after: string;
  /** The tid of the last commit that the tail holds. */
  last: string;
  /** The commits that the tail got since its start. */
  received: number;
  /** The commits that the tail holds now: at most `TAIL_LIMIT`. */
  held: number;
  /** The streams of the feed that started. */
  connects: number;
  /** The last error, while the tail waits or failed. */
  error: string | null;
  version: number;
}

/** An object of a commit of the tail. A deletion has no class. */
export interface TailObject {
  oid: string;
  class: string | null;
}

/** A commit of the live tail. */
export interface TailCommit {
  /** The number of the commit in the tail, from 1. */
  seq: number;
  tid: string;
  user: string;
  description: string;
  /** The method of the request of the transaction, if it has a mark. */
  method: string | null;
  /** The objects of the transaction. */
  count: number;
  /**
   * The distinct classes of every object of the transaction, in name
   * order: at most `CLASS_LIMIT`. The filter of a class reads them.
   */
  classes: string[];
  /**
   * The distinct classes of the transaction. When it is more than the
   * length of `classes`, that list is cut.
   */
  class_count: number;
  /** The first `OBJECT_LIMIT` objects of the transaction, in oid order. */
  objects: TailObject[];
}

/** The commits of the tail after a number, and its state. */
export interface TailPage {
  /** The number of the tail. Another number is another tail. */
  number: number;
  state: TailState;
  commits: TailCommit[];
}

/** The payload of a `tail-changed` event. */
export interface TailChanged {
  number: number;
  state: TailState;
}

/** The most commits that the tail holds: `TAIL_LIMIT` of zoe-loupe. */
export const TAIL_LIMIT = 10000;

/** The most objects of a commit that the tail holds: `OBJECT_LIMIT` of zoe-loupe. */
export const OBJECT_LIMIT = 100;

/** The most classes of a commit that the tail holds: `CLASS_LIMIT` of zoe-loupe. */
export const CLASS_LIMIT = 64;

/** A transaction of a GET or a HEAD request, and the records of one class that it wrote. */
export interface Write {
  tid: string;
  user: string;
  description: string;
  method: string;
  count: number;
  /** At most 100 oids, in oid order. */
  oids: string[];
}

/** The records of one class that the transactions of GET and HEAD requests wrote. */
export interface ClassWrites {
  count: number;
  /** The newest transactions, newest first: at most 20. */
  newest: Write[];
}

/** The writes on GET over a range of tids. */
export interface WritesOnGet {
  from: string;
  to: string;
  /** The transactions of GET and HEAD requests in the range. */
  transactions: number;
  /** The records that the report counts. */
  records: number;
  /**
   * The transactions whose extension the source could not read. They
   * count as transactions without the mark.
   */
  unread: number;
  by_class: Record<string, ClassWrites>;
}

/** The objects that a path reaches: the oids of the walk of its size. */
export interface PathReach {
  path: string;
  /** The tid of the view that the walk read: the last transaction then. */
  tid: string;
  oid: string;
  oids: string[];
  /** True when the walk stopped at its limit. */
  cut: boolean;
}

/** The progress of a background job of the Rust side. */
export interface JobProgress {
  job:
    | "space"
    | "pathSpace"
    | "reclaimable"
    | "index"
    | "writesOnGet"
    | "pathReach"
    | "integrity"
    | "scrub"
    | "pack"
    | "classes";
  walk: "records" | "transactions" | "objects" | "frames" | "steps";
  done: number;
}

/** The number of largest records that the space screen lists. */
export const LARGEST = 10;

// `open_folder`, `connect`, `disconnect` and `set_as_of` move the "as
// of" switch of the Rust side.
// They go through one queue, one call at a time and in order, so the last
// call wins. A read of an object waits for the calls before it, so it
// reads as of the switch that the window asked for last.
let switchCalls: Promise<unknown> = Promise.resolve();

/** Add a call that moves the switch to the queue. */
function moveSwitch<T>(call: () => Promise<T>): Promise<T> {
  const next = switchCalls.then(call);
  switchCalls = next.catch(() => undefined);
  return next;
}

/** Run a read after the calls in the queue. */
function afterSwitch<T>(call: () => Promise<T>): Promise<T> {
  return switchCalls.then(call);
}

export const openFolder = (path: string) =>
  moveSwitch(() => invoke<FolderInfo>("open_folder", { path }));

export const pickFolder = () => invoke<string | null>("pick_folder");

/** Ask for a file in the native dialog. Return null when the user cancels. */
export const pickFile = () => invoke<string | null>("pick_file");

/**
 * Connect to a server. With the admin address `admin`, start the live
 * tail. The "as of" switch then holds nothing.
 */
export const connect = (settings: Settings, admin: string | null) =>
  moveSwitch(() => invoke<ServerInfo>("connect", { settings, admin }));

/**
 * Connect again to a server, and set the "as of" switch back to `tid`, in
 * one call of the queue.
 */
export const reconnect = (
  settings: Settings,
  admin: string | null,
  tid: string | null,
) =>
  moveSwitch(async () => {
    const info = await invoke<ServerInfo>("connect", { settings, admin });
    if (tid !== null) {
      await invoke<null>("set_as_of", { tid });
    }
    return info;
  });

/** Close the source that is open: a connection, or a folder. */
export const disconnect = () => moveSwitch(() => invoke<null>("disconnect"));

/** Return the state of the connection, or null when no server is connected. */
export const connection = () => invoke<Connection | null>("connection");

/** Return the settings of the last connect that succeeded, or null. */
export const savedConnection = () =>
  invoke<SavedConnection | null>("saved_connection");

export const root = () => afterSwitch(() => invoke<LoupeObject>("root"));

export const object = (oid: string) =>
  afterSwitch(() => invoke<LoupeObject>("object", { oid }));

export const resolve = (path: string) =>
  afterSwitch(() => invoke<LoupeObject>("resolve", { path }));

export const history = (oid: string) =>
  invoke<Revision[]>("history", { oid });

/** Set the "as of" switch to a tid, or to null for the last transaction. */
export const setAsOf = (tid: string | null) =>
  moveSwitch(() => invoke<null>("set_as_of", { tid }));

export const diff = (oid: string, tidA: string, tidB: string) =>
  invoke<Change[]>("diff", { oid, tidA, tidB });

// The commands of the space screen read the last transaction, whatever the
// switch holds. Each one is a background job of the Rust side.

export const space = (largest: number) =>
  afterSwitch(() => invoke<Space>("space", { largest }));

export const pathSpace = (path: string) =>
  afterSwitch(() => invoke<PathSpace>("path_space", { path }));

/**
 * Stop the background jobs `jobs` that run. They fail with `stopped`. The
 * jobs of other names go on.
 */
export const stopJobs = (jobs: JobProgress["job"][]) => invoke<null>("stop_jobs", { jobs });

/** Return what a pack at a tid, or at the last transaction, would remove. */
export const reclaimable = (tid: string | null) =>
  afterSwitch(() => invoke<Reclaim>("reclaimable", { tid }));

// The commands of the live tail and of the writes-on-GET report. The tail
// reads the feed of the admin port, whatever the switch holds.

/** Return the state of the tail and its commits after the number `seq`. */
export const tailSince = (seq: number) =>
  invoke<TailPage>("tail_since", { seq });

/** Pause the tail. It takes no new commit until the resume. */
export const tailPause = () => invoke<TailState>("tail_pause");

/** Resume the tail after its last tid. */
export const tailResume = () => invoke<TailState>("tail_resume");

/** Return the writes on GET of the commits of the tail since its start. */
export const tailReport = () => invoke<WritesOnGet>("tail_report");

/**
 * Return the writes on GET of the transactions from `from` to `to`, both
 * included. Null is the first tid or the last transaction.
 */
export const writesOnGet = (from: string | null, to: string | null) =>
  invoke<WritesOnGet>("writes_on_get", { from, to });

/** Return the objects that a path reaches as of the last transaction. */
export const pathReach = (path: string) =>
  invoke<PathReach>("path_reach", { path });

/**
 * Call `handler` with each `tail-changed` event. Return a function that
 * stops the calls.
 */
export function onTailChanged(
  handler: (changed: TailChanged) => void,
): () => void {
  const stop = listen<TailChanged>("tail-changed", (event) =>
    handler(event.payload),
  );
  return () => {
    void stop.then((unlisten) => unlisten());
  };
}

/**
 * Return the inbound references of an object, from the index of the last
 * transaction, whatever the switch holds.
 */
export const inbound = (oid: string) =>
  afterSwitch(() => invoke<InboundReply>("inbound", { oid }));

// The commands of the editor. Expert mode is off at each open and each
// connect.

/** Switch expert mode on or off. A read-only connection fails with `readOnly`. */
export const setExpert = (on: boolean) => invoke<null>("set_expert", { on });

/** Return what the editor can do with the value at the pointer `at`. */
export const field = (oid: string, serial: string, at: string) =>
  invoke<Field>("field", { oid, serial, at });

/**
 * Return what the commit of `request` would change. With the path of the
 * object, the reply names the catalog that indexes it.
 */
export const dryRun = (
  oid: string,
  serial: string,
  request: ChangeRequest,
  path: string | null,
) => invoke<DryRun>("dry_run", { oid, serial, request, path });

/**
 * Commit `request` in one transaction with `description`. A change of the
 * object since the pane read it fails with `conflict`.
 */
export const commit = (
  oid: string,
  serial: string,
  request: ChangeRequest,
  description: string,
) => invoke<Committed>("commit", { oid, serial, request, description });

/**
 * Return what the commit of `operation` would change. The plan has
 * provisional oids. A delete fails with `indexNotCurrent` while the index
 * job runs, with `referenced` while other objects refer to the object, and
 * with `unreadable` while the index holds objects whose references Loupe
 * cannot read. A write in a folder that keeps an order of `plone.folder`
 * fails with `orderedFolder`.
 */
export const planDryRun = (operation: Operation) =>
  invoke<PlanDryRun>("plan_dry_run", { operation });

/**
 * Commit `operation` in one transaction with `description`. `shown` holds
 * the objects of the dry run that the window showed. A plan with other
 * objects, or a change of one of them since the dry run, fails with
 * `conflict`.
 */
export const planCommit = (
  operation: Operation,
  shown: Planned[],
  description: string,
) =>
  invoke<Committed>("plan_commit", {
    operation,
    shown: shown.map(({ action, oid, serial }) => ({ action, oid, serial })),
    description,
  });

/**
 * Return the pack watermark of the open folder: a transaction at or
 * before it has no undo. A server gives null.
 */
export const undoFloor = () => invoke<string | null>("undo_floor");

/** Return the preview of the undo of the transaction `tid`. */
export const undoPreview = (tid: string) =>
  invoke<UndoPreview>("undo_preview", { tid });

/**
 * Undo the transaction `tid` in one transaction with `description`.
 * `shown` holds the objects of the preview that the window showed. A
 * change of one of them since the preview fails with `conflict`.
 */
export const undo = (tid: string, shown: UndoObject[], description: string) =>
  invoke<Committed>("undo", {
    tid,
    shown: shown.map(({ oid, serial }) => ({ oid, serial })),
    description,
  });

// The commands of the operations screen, on a store folder. Each one gives
// the report of its tool. A panel that writes needs expert mode and the
// word of the panel in `confirm`.

/** A finding of `verify` about a frame, a blob file or a pickle. */
export interface ErrorFinding {
  /** The oid, or null for a frame of no object. */
  oid: string | null;
  tid: string | null;
  error: string;
}

/** A dangling reference: the object `oid` refers to `missing`. */
export interface DanglingFinding {
  oid: string;
  tid: string;
  missing: string;
}

/** The report of `verify`, as `zoe verify --format json` gives it. */
export interface Integrity {
  checksums: ErrorFinding[];
  blobs: ErrorFinding[];
  references: DanglingFinding[];
  pickles: ErrorFinding[];
  classes: Record<string, number>;
  unknown_classes: string[];
  log: { tid: string; error: string } | null;
  format: unknown;
  fork: unknown;
}

/** A fault of the scrub. */
export interface ScrubFault {
  space: string;
  oid: string | null;
  tid: string | null;
  problem: string;
  /** The whole fault, as `zoe scrub` writes it. */
  text: string;
}

/** The report of the scrub. */
export interface Scrub {
  frames: number;
  bytes: number;
  blob_files: number;
  log_entries: number;
  faults: ScrubFault[];
}

/** The report of a pack or of its dry run. */
export interface Packing extends Reclaim {
  text_deltas: number;
  clear_deltas: number;
  derivations: number;
  kept: number;
  kept_bytes: number;
  marks: number;
}

/** A retention window: what a revert gives back. */
export interface PackWindow {
  pack: string;
  /** The time of the pack in milliseconds, or null without a header. */
  packed: number | null;
  closes: number | null;
  state: "open" | "reverting" | null;
  rows: number;
  bytes: number;
  /** True for the window that a revert gives back: the last pack. */
  revert: boolean;
}

/** What a revert gave back. */
export interface Reverted {
  pack: string;
  records: number;
  txns: number;
  text_deltas: number;
  kept: number;
  marks: number;
}

/** A dump file of a backup directory. */
export interface Dump {
  path: string;
  after: string;
  last: string;
  sealed: boolean;
  bytes: number;
  /** The failed check of the hash of the file, or null. */
  problem: string | null;
}

/** What a new dump wrote. */
export interface Dumped {
  file: string | null;
  after: string;
  last: string;
  transactions: number;
  records: number;
  blobs: number;
  blob_bytes: number;
  sequences: number;
  durable_rows: number;
  deltas: number;
  marks: number;
  kept: number;
}

/** The check of the dumps against the store. */
export interface BackupState {
  dumps: number;
  last_tid: string;
  transactions: number;
  records: number;
  blobs: number;
  sequences: number;
  durable_rows: number;
  deltas: number;
  marks: number;
  kept: number;
  vectors: number;
  /** The vectors of the dumps that the copy leaves out: an encrypted store holds none. */
  vectors_left_out: number;
  differences: string[];
  /** The current records that a revert of a pack gave back and the dumps lack. */
  missing: number;
  /** True when the dumps restore the store up to their last tid. */
  same: boolean;
}

/** The report of a rename of classes, or of its dry run. */
export interface Renamed {
  dry_run: boolean;
  records: number;
  rewritten: number;
  transactions: number;
  classes: {
    old: string;
    new: string;
    records: number;
    states: number;
    references: number;
    unchanged: number;
  }[];
  unchanged: { oid: string; tid: string; classes: string[] }[];
  unreadable: { oid: string; tid: string; error: string }[];
}

/** What an export wrote. */
export interface ExportedFile {
  path: string;
  class: string;
  tid: string;
  rows: number;
  not_decoded: number;
  columns: { name: string; kind: string }[];
}

/** The report of a panel that wrote, with the folder after it. */
export interface Written<T> {
  report: T;
  lastTid: string;
  writer: boolean;
}

/** The mode and the last tid of the open folder. */
export interface FolderState {
  lastTid: string;
  writer: boolean;
}

/** Return the mode and the last tid of the open folder. */
export const folderState = () => afterSwitch(() => invoke<FolderState>("folder_state"));

export const integrity = () => invoke<Integrity>("integrity");

export const saveReport = (path: string, report: unknown) =>
  invoke<null>("save_report", { path, report });

export const pickSaveFile = (name: string) =>
  invoke<string | null>("pick_save_file", { name });

export const scrub = () => invoke<Scrub>("scrub");

export const packDryRun = (tid: string | null) =>
  invoke<Packing>("pack_dry_run", { tid });

/** Pack at `tid`, the tid of the dry run that the panel shows. */
export const pack = (tid: string, retention: number, confirm: string) =>
  invoke<Written<Packing>>("pack", { tid, retention, confirm });

export const packWindows = () => invoke<PackWindow[]>("windows");

export const revertPack = (confirm: string) =>
  invoke<Written<Reverted>>("revert", { confirm });

export const dumps = (dir: string) => invoke<Dump[]>("dumps", { dir });

export const dump = (dir: string, confirm: string) =>
  invoke<Dumped>("dump", { dir, confirm });

export const verifyBackup = (dir: string) =>
  invoke<BackupState>("verify_backup", { dir });

/**
 * Close the open folder and make a fork of it. No source is open after the
 * call, so it moves the switch.
 */
export const forkFolder = (target: string, tid: string | null) =>
  moveSwitch(() => invoke<string>("fork", { target, tid }));

export const renamePreview = (map: string) =>
  invoke<Renamed>("rename_preview", { map });

export const renameClasses = (map: string, description: string, confirm: string) =>
  invoke<Written<Renamed>>("rename", { map, description, confirm });

/** Return the classes of the current records, in name order. A job, `classes`. */
export const classes = () => invoke<string[]>("classes");

export const exportClass = (
  path: string,
  className: string,
  attributes: string[],
  tid: string | null,
) => invoke<ExportedFile>("export", { path, class: className, attributes, tid });

/**
 * Call `handler` once the listener is in place, and then each time the
 * index job of the open folder ends. A read of `inbound` after the first
 * call cannot miss the end of the job. Return a function that stops the
 * calls.
 */
export function onIndexState(handler: () => void): () => void {
  const stop = listen("index-state", () => handler()).then((unlisten) => {
    handler();
    return unlisten;
  });
  return () => {
    void stop.then((unlisten) => unlisten());
  };
}

/**
 * Call `handler` with each progress event of the background jobs. Return
 * a function that stops the calls.
 */
export function onProgress(handler: (progress: JobProgress) => void): () => void {
  const stop = listen<JobProgress>("job-progress", (event) =>
    handler(event.payload),
  );
  return () => {
    void stop.then((unlisten) => unlisten());
  };
}

// The commands of the operations screen of a server. The reads go to the
// admin port of the server, for the storage of the connection. The pack,
// the drain and the resume need a connection that is not read-only,
// expert mode, and the word of the panel in `confirm`.

/** The open transaction of a connected client. */
export interface ServerTransaction {
  /**
   * `open`, `voting` (the vote waits for its locks or takes them) or
   * `voted` (the transaction holds its locks).
   */
  state: "open" | "voting" | "voted";
  /** The time of `tpc_begin`, in seconds since the Unix epoch. */
  since: number;
  /** The seconds since `tpc_begin`. */
  age: number;
}

/** A registered connection of the storage, as `GET /admin/clients` gives it. */
export interface ServerClient {
  connection: number;
  /** The label of the client, else the address of its peer. */
  client: string;
  address: string | null;
  readOnly: boolean;
  /** The time of the register, in seconds since the Unix epoch. */
  connected: number;
  transaction: ServerTransaction | null;
}

/** A lock of a voted transaction, as `GET /admin/locks` gives it. */
export interface ServerLock {
  oid: string;
  mode: "exclusive" | "shared";
  /** The connection that holds the lock, and its client. */
  connection: number;
  client: string;
  /** The time at which the vote of the holder passed, in seconds since the Unix epoch. */
  since: number;
  /** The seconds since that vote. */
  age: number;
}

/** The maintenance mode of the storage, as `/readyz` shows it. */
export type Maintenance = "serving" | "draining" | "drained";

/** The gauges of the store in `/metrics`. A gauge that it lacks is null. */
export interface StoreMetrics {
  storeBytes: number | null;
  /** The quota of the store, 0 without a quota. */
  quotaBytes: number | null;
  /** The faults of the last whole walk of the scrub. */
  scrubFaults: number | null;
  /** The end of the last whole walk of the scrub, in seconds since the Unix epoch, 0 before the first one. */
  scrubLastEnd: number | null;
}

/** The maintenance mode and the gauges of the store. */
export interface ServerState {
  maintenance: Maintenance;
  metrics: StoreMetrics;
}

export const serverClients = () => invoke<ServerClient[]>("server_clients");

export const serverLocks = () => invoke<ServerLock[]>("server_locks");

export const serverState = () => invoke<ServerState>("server_state");

/** Pack the store at `days` days before now, with the ZEO call `pack`. */
export const serverPack = (confirm: string, days: number) =>
  invoke<null>("server_pack", { confirm, days });

/** Drain the storage. The drain closes the connection of Loupe. */
export const serverDrain = (confirm: string) =>
  invoke<unknown>("server_drain", { confirm });

export const serverResume = (confirm: string) =>
  invoke<unknown>("server_resume", { confirm });

/**
 * Call `handler` when the connection to the server closes and nothing
 * closed it on purpose. Return a function that stops the calls.
 */
export function onConnectionLost(handler: () => void): () => void {
  const stop = listen("connection-lost", () => handler());
  return () => {
    void stop.then((unlisten) => unlisten());
  };
}

/** Tell if an error of an IPC call has the kind `kind`. */
export function isKind(failure: unknown, kind: string): boolean {
  return (
    failure !== null &&
    typeof failure === "object" &&
    "kind" in failure &&
    (failure as { kind: unknown }).kind === kind
  );
}

/** Return the value at the JSON pointer `at` in `value`. */
export function pointer(value: unknown, at: string): unknown {
  let current = value;
  for (const raw of at.split("/").slice(1)) {
    const key = raw.replace(/~1/g, "/").replace(/~0/g, "~");
    if (current === null || typeof current !== "object") {
      return undefined;
    }
    current = (current as Record<string, unknown>)[key];
  }
  return current;
}

/** Return the class that a reference in a state names, if any. */
export function referenceClass(state: unknown, at: string): string | null {
  const target = pointer(state, at);
  if (target !== null && typeof target === "object" && "class" in target) {
    const name = (target as { class: unknown }).class;
    return typeof name === "string" ? name : null;
  }
  return null;
}

/**
 * Return the UI string of an error of an IPC call. The Rust side gives
 * `{ kind, ...parameters }`, and the catalog has the key `error.<kind>`.
 */
export function describe(failure: unknown): string {
  if (failure !== null && typeof failure === "object" && "kind" in failure) {
    const params = failure as Record<string, unknown>;
    const key = `error.${String(params.kind)}`;
    if (isMessageKey(key)) {
      return t(key, params);
    }
  }
  return t("error.other", { message: String(failure) });
}
