// The window of Loupe: the source bar with the "as of" switch, the switch
// of expert mode and the screens. The source is a store folder or a
// server, and the same screens read both. The object browser shows the
// object tree and the object pane. The space screen measures the store.
// The report screen counts the writes on GET. A server connected with its
// admin address also has the live tail of its commits. The operations
// screen of a store folder runs the operations tools. The operations
// screen of a server shows its clients, its locks and its maintenance
// mode from the admin port, and packs, drains and resumes in expert mode.
// After a resume of a storage that a drain closed, the window connects
// again.
//
// Expert mode is off at each open and each connect. A read-only
// connection and a classic ZEO server have no switch. In expert mode, the
// object pane shows the editor.

import { useEffect, useRef, useState } from "react";

import {
  type Committed,
  connect,
  connection,
  describe,
  disconnect,
  type FolderInfo,
  forkFolder,
  isKind,
  type LoupeObject,
  object,
  onConnectionLost,
  openFolder,
  pickFolder,
  reconnect,
  resolve,
  root,
  type ServerInfo,
  setAsOf,
  setExpert,
  type Settings,
} from "./api";
import { Connect } from "./Connect";
import { type MessageKey, t } from "./i18n";
import { ObjectPane } from "./ObjectPane";
import { ObjectTree } from "./ObjectTree";
import { OperationsScreen } from "./ops/OperationsScreen";
import { ServerScreen } from "./ops/ServerScreen";
import { ReportScreen } from "./Report";
import { SpaceScreen } from "./Space";
import { TailScreen } from "./Tail";

/** A screen of the window. */
type Screen = "browser" | "space" | "tail" | "report" | "operations";

/** The UI string of the tab of each screen. */
const SCREENS: Record<Screen, MessageKey> = {
  browser: "screen.browser",
  space: "screen.space",
  tail: "screen.tail",
  report: "screen.report",
  operations: "screen.operations",
};

/** The settings of a connect: the client and the admin address of the tail. */
interface Connected {
  settings: Settings;
  admin: string | null;
}

/** A kind of source. */
type Mode = "folder" | "server";

/**
 * The open source, as the window shows it. A folder writes after its
 * first commit.
 */
type Opened =
  | { mode: "folder"; lastTid: string; folder: FolderInfo; writer: boolean }
  | { mode: "server"; lastTid: string; server: ServerInfo };

export function App() {
  const [mode, setMode] = useState<Mode>("folder");
  const [folderPath, setFolderPath] = useState("");
  const [opened, setOpened] = useState<Opened | null>(null);
  // The settings of the open connection, for a reconnect. They hold
  // paths, never key material.
  const [connected, setConnected] = useState<Connected | null>(null);
  // True when the connection to the server is lost.
  const [lost, setLost] = useState(false);
  const [rootObject, setRootObject] = useState<LoupeObject | null>(null);
  // True when the view of the switch has no root.
  const [rootMissing, setRootMissing] = useState(false);
  const [current, setCurrent] = useState<LoupeObject | null>(null);
  const [objectPath, setObjectPath] = useState("");
  // The Plone path of the object in the pane, when the window reached it
  // by its path. The commit dialog reads its catalog.
  const [currentPath, setCurrentPath] = useState<string | null>(null);
  // Expert mode. It is off at each open and each connect.
  const [expert, setExpertOn] = useState(false);
  // The count of the commits and conflicts. Each one gets a new history.
  const [commits, setCommits] = useState(0);
  const [error, setError] = useState<string | null>(null);
  // The tid of the "as of" switch, or null for the last transaction, and
  // the text of its field.
  const [asOf, setAsOfTid] = useState<string | null>(null);
  const [asOfText, setAsOfText] = useState("");
  // Each open, connect and reconnect gets a new history pane and a new
  // space screen.
  const [opens, setOpens] = useState(0);
  // Each open, connect and move of the switch get a new tree, with
  // nothing loaded.
  const [views, setViews] = useState(0);
  // The number of the last request. A reply to an older request comes
  // too late, and the window drops it.
  const latest = useRef(0);
  // The number of the last move of the switch. A root that comes after a
  // newer move is too late, and the window drops it.
  const latestMove = useRef(0);
  const [screen, setScreen] = useState<Screen>("browser");
  // The open that the space screen measures. The screen walks the store
  // only once the operator shows it, and it stays mounted afterwards, so
  // that a move between the screens keeps its results.
  const [spaceOpen, setSpaceOpen] = useState<number | null>(null);
  // The tail that the tail screen shows, and the open that the report
  // screen shows. Each one starts when the operator shows it, and stays
  // mounted afterwards. A reconnect keeps the tail, so the tail screen
  // stays mounted through it, with its commits.
  const [tailOpen, setTailOpen] = useState<number | null>(null);
  const [reportOpen, setReportOpen] = useState<number | null>(null);
  const tailNumber = opened?.mode === "server" ? opened.server.tail : null;

  useEffect(() => {
    if (screen === "space") {
      setSpaceOpen(opens);
    } else if (screen === "tail") {
      setTailOpen(tailNumber);
    } else if (screen === "report") {
      setReportOpen(opens);
    }
  }, [screen, opens, tailNumber]);

  useEffect(() => onConnectionLost(() => setLost(true)), []);

  /** Show that no source is open. */
  const clearSource = () => {
    latestMove.current++;
    setOpened(null);
    setConnected(null);
    setLost(false);
    setRootObject(null);
    setRootMissing(false);
    setCurrent(null);
    setCurrentPath(null);
    setExpertOn(false);
    setAsOfTid(null);
    setAsOfText("");
  };

  /**
   * Show the error of an IPC call. A lost connection shows as the line of
   * the connection, with its reconnect button. A folder that a failed
   * commit closed shows as closed, with the error.
   */
  const fail = (failure: unknown) => {
    if (isKind(failure, "disconnected")) {
      setLost(true);
      return;
    }
    if (isKind(failure, "folderClosed")) {
      clearSource();
    }
    setError(describe(failure));
  };

  /** Run an IPC call. Show its error, unless a newer request started. */
  const run = async (call: (current: () => boolean) => Promise<void>) => {
    const ticket = ++latest.current;
    const current = () => ticket === latest.current;
    setError(null);
    try {
      await call(current);
    } catch (failure) {
      if (current()) {
        fail(failure);
      }
    }
  };

  /**
   * Read the root again after a move of the switch. Keep it only when no
   * newer move came. Return the root, or null with the failure.
   */
  const reloadRoot = async (
    move: number,
  ): Promise<[LoupeObject | null, unknown]> => {
    let found: LoupeObject | null = null;
    let failure: unknown = null;
    try {
      found = await root();
    } catch (rootFailure) {
      failure = rootFailure;
    }
    if (move === latestMove.current) {
      setRootObject(found);
      setRootMissing(found === null);
    }
    return [found, failure];
  };

  /**
   * Open a source with `call`, and show it with its root. The "as of"
   * switch then holds nothing.
   */
  const openWith = (
    call: () => Promise<Opened>,
    settings: Connected | null,
  ) =>
    run(async (current) => {
      setOpened(null);
      setConnected(null);
      setLost(false);
      setRootObject(null);
      setRootMissing(false);
      setCurrent(null);
      setCurrentPath(null);
      setExpertOn(false);
      const source = await call();
      // The Rust side has the source open, with the switch on the last
      // transaction. The window shows this even when a newer request
      // started. A move counts only once its call succeeds, so a failed
      // call drops no root.
      const move = ++latestMove.current;
      setOpened(source);
      setConnected(settings);
      setOpens((count) => count + 1);
      setViews((count) => count + 1);
      setAsOfTid(null);
      setAsOfText("");
      const [found, failure] = await reloadRoot(move);
      if (!current()) {
        return;
      }
      setCurrent(found);
      setObjectPath("");
      if (failure !== null) {
        throw failure;
      }
    });

  const open = (path: string) =>
    openWith(async () => {
      const folder = await openFolder(path);
      return { mode: "folder", lastTid: folder.lastTid, folder, writer: false };
    }, null);

  const connectTo = (settings: Settings, admin: string | null) =>
    openWith(async () => {
      const server = await connect(settings, admin);
      return { mode: "server", lastTid: server.lastTid, server };
    }, { settings, admin });

  /** Close the open source. */
  const close = () =>
    run(async () => {
      await disconnect();
      clearSource();
    });

  /**
   * Connect again with the settings of the lost connection. The "as of"
   * switch keeps its tid, and the pane reads its object again.
   */
  const reconnectTo = ({ settings, admin }: Connected) => {
    const before = current;
    const shown = before?.oid ?? null;
    return run(async (current) => {
      const server = await reconnect(settings, admin, asOf);
      const move = ++latestMove.current;
      setOpened({ mode: "server", lastTid: server.lastTid, server });
      setLost(false);
      // A new connection starts with expert mode off.
      setExpertOn(false);
      setOpens((count) => count + 1);
      setViews((count) => count + 1);
      setRootObject(null);
      setRootMissing(false);
      const [foundRoot, rootFailure] = await reloadRoot(move);
      let failure = rootFailure;
      if (!current()) {
        return;
      }
      let found: LoupeObject | null = foundRoot;
      try {
        if (shown !== null) {
          found = await object(shown);
        }
      } catch (objectFailure) {
        found = null;
        failure = objectFailure;
      }
      if (!current()) {
        return;
      }
      setCurrent(found);
      if (failure !== null) {
        throw failure;
      }
    });
  };

  const browse = async () => {
    try {
      const picked = await pickFolder();
      if (picked !== null) {
        setFolderPath(picked);
        await open(picked);
      }
    } catch (failure) {
      fail(failure);
    }
  };

  const show = (oid: string) =>
    run(async (current) => {
      const found = await object(oid);
      if (current()) {
        setCurrent(found);
        setCurrentPath(null);
      }
    });

  /** Read the object of the pane again. It keeps its path. */
  const reload = (oid: string) =>
    run(async (current) => {
      const found = await object(oid);
      if (current()) {
        setCurrent(found);
      }
    });

  /** Switch expert mode on or off on the Rust side, then in the window. */
  const switchExpert = async (on: boolean) => {
    try {
      await setExpert(on);
      setExpertOn(on);
    } catch (failure) {
      fail(failure);
    }
  };

  /** Show a commit: the new state, the new history, a folder that writes. */
  const committed = (oid: string, done: Committed) => {
    setCommits((count) => count + 1);
    setOpened((source) =>
      source?.mode === "folder"
        ? {
            ...source,
            lastTid: done.tid,
            folder: { ...source.folder, lastTid: done.tid },
            writer: done.writer,
          }
        : source,
    );
    void reload(oid);
  };

  /** Show the state after a conflict, so that the operator edits it again. */
  const conflicted = (oid: string) => {
    setCommits((count) => count + 1);
    void reload(oid);
  };

  /** Show the object `oid` in the object browser. */
  const showInBrowser = (oid: string) => {
    setScreen("browser");
    void show(oid);
  };

  /**
   * Show a write of the operations screen: the new last tid, a folder that
   * writes, and the object of the pane again.
   */
  const written = (lastTid: string, writer: boolean) => {
    setCommits((count) => count + 1);
    setOpened((source) =>
      source?.mode === "folder"
        ? { ...source, lastTid, folder: { ...source.folder, lastTid }, writer }
        : source,
    );
    if (current) {
      void reload(current.oid);
    }
  };

  /**
   * Make a fork of the open folder into `target` at `tid`, then open the
   * fork. The fork closes the folder: when it fails, the folder opens
   * again, and the window shows the error of the fork.
   */
  const forkTo = async (target: string, tid: string | null) => {
    if (opened?.mode !== "folder") {
      return;
    }
    const base = opened.folder.path;
    let failure: unknown = null;
    try {
      await forkFolder(target, tid);
    } catch (forkFailure) {
      failure = forkFailure;
    }
    const next = failure === null ? target : base;
    setFolderPath(next);
    await open(next);
    if (failure !== null) {
      fail(failure);
    }
  };

  const go = (path: string) =>
    run(async (current) => {
      const found = await resolve(path);
      if (current()) {
        setCurrent(found);
        setCurrentPath(path);
      }
    });

  /**
   * Set the "as of" switch to `text`, a tid, or to the last transaction
   * when `text` is empty. Then read the root and the shown object again,
   * or the object `oid` when it is given.
   */
  const travel = (text: string, oid: string | null = null) => {
    const before = current;
    const shown = oid ?? before?.oid ?? null;
    if (oid !== null) {
      setCurrentPath(null);
    }
    // When a newer request stops the travel, the pane drops the object
    // from before the move. An object that a newer request put in the
    // pane stays.
    const stop = () =>
      setCurrent((pane) => (pane === before ? null : pane));
    return run(async (current) => {
      const tid = text.trim() === "" ? null : text.trim();
      await setAsOf(tid);
      // The switch of the Rust side has moved. The window shows the move
      // even when a newer request started, so it never shows two tids. A
      // move counts only once its call succeeds, so a failed call drops no
      // root.
      const move = ++latestMove.current;
      setAsOfTid(tid);
      setAsOfText(tid ?? "");
      setRootObject(null);
      setRootMissing(false);
      setViews((count) => count + 1);
      if (!current()) {
        stop();
      }
      // A view before the first transaction has no root. The tree then
      // shows a note.
      const [foundRoot, rootFailure] = await reloadRoot(move);
      let failure = rootFailure;
      if (!current()) {
        stop();
        return;
      }
      // The pane keeps the object until its new revision comes. An object
      // with no record as of the tid leaves the pane empty.
      let found: LoupeObject | null = foundRoot;
      try {
        if (shown !== null) {
          found = await object(shown);
        }
      } catch (objectFailure) {
        found = null;
        failure = objectFailure;
      }
      if (!current()) {
        stop();
        return;
      }
      setCurrent(found);
      if (failure !== null) {
        throw failure;
      }
    });
  };

  /**
   * Connect again after a resume, when the drain closed the connection.
   * The new connection starts with expert mode off.
   */
  const resumed = () =>
    void connection()
      .then((state) => {
        if (state !== null && !state.connected && connected) {
          return reconnectTo(connected);
        }
      })
      .catch(fail);

  /** Show the object `oid` as of the tid `tid` in the object browser. */
  const showAt = (oid: string, tid: string) => {
    setScreen("browser");
    void travel(tid, oid);
  };

  const server = opened?.mode === "server" ? opened.server : null;
  const screens: Screen[] = server
    ? ["browser", "space", "tail", "report", "operations"]
    : ["browser", "space", "report", "operations"];
  // A folder has no tail, so the window shows the objects in its place.
  const shownScreen: Screen = screens.includes(screen) ? screen : "browser";

  return (
    <div className="app">
      <header className="folder">
        <h1>{t("app.title")}</h1>
        <nav className="modes" aria-label={t("source.label")}>
          {(["folder", "server"] as const).map((name) => (
            <button
              key={name}
              type="button"
              data-testid={`mode-${name}`}
              aria-pressed={mode === name}
              onClick={() => setMode(name)}
            >
              {t(name === "folder" ? "source.folder" : "source.server")}
            </button>
          ))}
        </nav>
        {mode === "folder" ? (
          <form
            onSubmit={(event) => {
              event.preventDefault();
              void open(folderPath);
            }}
          >
            <label>
              <span>{t("folder.label")}</span>
              <input
                data-testid="folder-path"
                type="text"
                value={folderPath}
                placeholder={t("folder.placeholder")}
                spellCheck={false}
                onChange={(event) => setFolderPath(event.target.value)}
              />
            </label>
            <button data-testid="open-folder" type="submit">
              {t("folder.open")}
            </button>
            <button type="button" onClick={() => void browse()}>
              {t("folder.browse")}
            </button>
          </form>
        ) : (
          <Connect
            onConnect={(settings, admin) => void connectTo(settings, admin)}
            onError={fail}
          />
        )}
        {opened?.mode === "folder" && (
          <p className="status">
            {t("folder.opened", {
              path: opened.folder.path,
              tid: opened.folder.lastTid,
            })}{" "}
            <span
              className={`badge ${opened.writer ? "read-write" : "read-only"}`}
              data-testid="folder-badge"
              data-writer={String(opened.writer)}
            >
              {t(opened.writer ? "folder.writer" : "folder.reader")}
            </span>
          </p>
        )}
        {opened?.mode === "folder" && opened.folder.base && (
          <p className="status" data-testid="fork-base">
            {t("folder.fork", {
              base: opened.folder.base.path,
              tid: opened.folder.base.tid,
            })}
          </p>
        )}
        {opened?.mode === "folder" && opened.folder.repaired && (
          <p className="status" role="status" data-testid="repaired">
            {t("folder.repaired", { path: opened.folder.path })}
          </p>
        )}
        {server && (
          <p className="status" data-testid="server-status">
            {t(server.tls ? "server.connectedTls" : "server.connected", {
              address: server.address,
              storage: server.storage,
              tid: server.lastTid,
            })}{" "}
            <span
              className={`badge ${server.readOnly ? "read-only" : "read-write"}`}
              data-testid="connection-badge"
              data-read-only={String(server.readOnly)}
              title={t(
                server.readOnly ? "server.readOnlyNote" : "server.readWriteNote",
              )}
            >
              {t(server.readOnly ? "server.readOnly" : "server.readWrite")}
            </span>{" "}
            <button
              type="button"
              data-testid="disconnect"
              onClick={() => void close()}
            >
              {t("server.disconnect")}
            </button>
          </p>
        )}
        {opened && (
          <div className="as-of">
            <label>
              <span>{t("asOf.label")}</span>
              <input
                data-testid="as-of"
                type="text"
                value={asOfText}
                placeholder={t("asOf.placeholder")}
                spellCheck={false}
                onChange={(event) => setAsOfText(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key === "Enter") {
                    void travel(event.currentTarget.value);
                  }
                }}
                // The field also applies a new value when it loses the
                // focus.
                onBlur={(event) => {
                  if (event.currentTarget.value.trim() !== (asOf ?? "")) {
                    void travel(event.currentTarget.value);
                  }
                }}
              />
            </label>
            <span className="status">
              {asOf === null
                ? t("asOf.latest")
                : t("asOf.shown", { tid: asOf })}
            </span>
          </div>
        )}
        {opened && !(server && (server.readOnly || !server.zoe)) && (
          <div className="expert">
            <label>
              <input
                data-testid="expert"
                type="checkbox"
                checked={expert}
                onChange={(event) => void switchExpert(event.target.checked)}
              />
              <span>{t("expert.label")}</span>
            </label>
            {expert && (
              <span className="error" data-testid="expert-warning">
                {t("expert.warning")}
              </span>
            )}
          </div>
        )}
        {opened && (
          <nav className="screens" role="tablist" aria-label={t("screen.label")}>
            {screens.map((name) => (
              <button
                key={name}
                type="button"
                role="tab"
                data-testid={`screen-${name}`}
                aria-selected={shownScreen === name}
                onClick={() => setScreen(name)}
              >
                {t(SCREENS[name])}
              </button>
            ))}
          </nav>
        )}
      </header>
      {server && lost && (
        <p className="error" role="alert" data-testid="connection-lost">
          {t("server.lost", { address: server.address })}{" "}
          {connected && (
            <button
              type="button"
              data-testid="reconnect"
              onClick={() => void reconnectTo(connected)}
            >
              {t("server.reconnect")}
            </button>
          )}
        </p>
      )}
      {error && (
        <p className="error" role="alert">
          {t("error.shown", { message: error })}
        </p>
      )}
      {opened?.mode === "folder" && (
        <div className="screen" hidden={shownScreen !== "operations"}>
          <OperationsScreen
            key={opens}
            lastTid={opened.lastTid}
            asOf={asOf}
            expert={expert}
            onShow={showInBrowser}
            onWritten={written}
            onFork={forkTo}
            onError={fail}
          />
        </div>
      )}
      {server && (
        <div className="screen" hidden={shownScreen !== "operations"}>
          <ServerScreen
            key={opens}
            admin={server.admin !== null}
            readOnly={server.readOnly}
            expert={expert}
            onShow={showInBrowser}
            onPacked={() => written(server.lastTid, false)}
            onResumed={resumed}
            onError={fail}
          />
        </div>
      )}
      {opened && spaceOpen === opens && (
        <div className="screen" hidden={shownScreen !== "space"}>
          <SpaceScreen
            key={opens}
            lastTid={opened.lastTid}
            server={opened.mode === "server"}
            onShow={showInBrowser}
            onError={fail}
          />
        </div>
      )}
      {server && server.tail === null && (
        <div className="screen" hidden={shownScreen !== "tail"}>
          <p className="empty">{t("tail.none")}</p>
        </div>
      )}
      {server && server.tail !== null && tailOpen === server.tail && (
        <div className="screen tail-screen" hidden={shownScreen !== "tail"}>
          <TailScreen
            key={server.tail}
            admin={server.admin ?? ""}
            onOpen={showAt}
            onError={fail}
          />
        </div>
      )}
      {opened && reportOpen === opens && (
        <div className="screen" hidden={shownScreen !== "report"}>
          <ReportScreen
            key={opens}
            tail={server != null && server.tail !== null}
            onOpen={showAt}
            onError={fail}
          />
        </div>
      )}
      {opened ? (
        <main hidden={shownScreen !== "browser"}>
          {rootObject ? (
            <ObjectTree
              key={views}
              root={rootObject}
              selected={current?.oid ?? null}
              onSelect={(oid) => void show(oid)}
              onError={fail}
            />
          ) : rootMissing ? (
            <p className="tree empty">
              {t("asOf.noRoot", { tid: asOf ?? opened.lastTid })}
            </p>
          ) : (
            <div className="tree" />
          )}
          <ObjectPane
            object={current}
            store={opens}
            server={opened.mode === "server"}
            path={objectPath}
            expert={expert}
            latest={asOf === null}
            objectPath={currentPath}
            commits={commits}
            onPathChange={setObjectPath}
            onGo={(path) => void go(path)}
            onSelect={(oid) => void show(oid)}
            onAsOf={(tid) => void travel(tid)}
            onCommitted={(done) => current && committed(current.oid, done)}
            onConflict={() => current && conflicted(current.oid)}
            onError={fail}
          />
        </main>
      ) : (
        <p className="empty">
          {t(mode === "folder" ? "folder.none" : "server.none")}
        </p>
      )}
    </div>
  );
}
