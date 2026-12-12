// The live tail: the commits of the storage as they come, from the feed of
// the admin port of the server, after the tid of the connect. Each row is
// one commit: its tid, its time, its objects with their classes, its user
// and its description. The newest commit is at the bottom, and the list
// follows it while it shows its end. A click on a row lists the objects of
// the commit, and a click on an object opens it as of the tid of the
// commit.
//
// The filters hide commits: by user, by class, and by a path. The filter
// of a class reads the classes of every object of a commit, and keeps a
// commit whose list of classes the tail cuts. The filter of a path reads
// the objects that the path reaches as of the last transaction when the
// operator applies it, and checks the objects that the tail holds of each
// commit: an Enter in its field reads the objects again. A filter of a
// class or a path shows only the objects that it keeps. The pause closes
// the stream of the feed. The resume reads the commits after the last
// one, so the pause loses no commit.

import { useVirtualizer } from "@tanstack/react-virtual";
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";

import {
  isKind,
  OBJECT_LIMIT,
  onTailChanged,
  pathReach,
  TAIL_LIMIT,
  type TailCommit,
  type TailObject,
  type TailState,
  tailPause,
  tailResume,
  tailSince,
} from "./api";
import { type MessageKey, t } from "./i18n";
import { formatTime, tidTime } from "./size";

const ROW_HEIGHT = 26;

/** The most objects that a row shows. The detail shows each one. */
const ROW_OBJECTS = 3;

/** The UI string of each status of the tail. */
const STATUS: Record<TailState["status"], MessageKey> = {
  connecting: "tail.connecting",
  following: "tail.following",
  paused: "tail.paused",
  waiting: "tail.waiting",
  failed: "tail.failed",
  stopped: "tail.stopped",
};

/** A commit that the filters keep, with the objects that they keep. */
interface Shown {
  commit: TailCommit;
  objects: TailObject[];
}

/**
 * Tell if the commit holds a class whose name holds `text`. `text` is in
 * lower case.
 */
function holdsClass(commit: TailCommit, text: string): boolean {
  return commit.classes.some((name) => name.toLowerCase().includes(text));
}

/** Tell if the tail holds only the first classes of the commit. */
function classesCut(commit: TailCommit): boolean {
  return commit.class_count > commit.classes.length;
}

/** The objects of the filter of a path, as of the tid `tid`. */
interface Scope {
  path: string;
  tid: string;
  oids: Set<string>;
  cut: boolean;
}

interface Props {
  /** The admin address of the tail. */
  admin: string;
  /** Open the object `oid` in the object browser as of the tid `tid`. */
  onOpen: (oid: string, tid: string) => void;
  onError: (failure: unknown) => void;
}

/** Return the time of a tid in UTC. */
function timeOf(tid: string): string {
  return formatTime(tidTime(tid));
}

export function TailScreen({ admin, onOpen, onError }: Props) {
  const [commits, setCommits] = useState<TailCommit[]>([]);
  const [state, setState] = useState<TailState | null>(null);
  const [user, setUser] = useState("");
  const [className, setClassName] = useState("");
  const [path, setPath] = useState("");
  const [scope, setScope] = useState<Scope | null>(null);
  // The path whose objects the window reads, or null.
  const [reading, setReading] = useState<string | null>(null);
  // The path of the last request of the filter. A reply for another path
  // comes too late, and the window drops it.
  const wanted = useRef<string | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const scroller = useRef<HTMLDivElement>(null);
  // True while the list shows its end: a new commit then scrolls it.
  const atEnd = useRef(true);
  // The number of the tail and of its last commit that the window holds.
  const tailNumber = useRef<number | null>(null);
  const lastSeq = useRef(0);
  // One read of the new commits at a time. A change during a read asks
  // for one more.
  const fetching = useRef(false);
  const again = useRef(false);
  const errors = useRef(onError);
  errors.current = onError;

  /** Read the commits after the last one that the window holds. */
  const fetchNew = useCallback(async () => {
    if (fetching.current) {
      again.current = true;
      return;
    }
    fetching.current = true;
    try {
      do {
        again.current = false;
        const page = await tailSince(lastSeq.current);
        if (page.number !== tailNumber.current) {
          const first = tailNumber.current === null && lastSeq.current === 0;
          tailNumber.current = page.number;
          if (!first) {
            // Another tail: read it from its start.
            lastSeq.current = 0;
            setCommits([]);
            again.current = true;
            continue;
          }
        }
        setState(page.state);
        const count = page.commits.length;
        if (count > 0) {
          lastSeq.current = page.commits[count - 1].seq;
          setCommits((held) => {
            const next = held.concat(page.commits);
            return next.length > TAIL_LIMIT
              ? next.slice(next.length - TAIL_LIMIT)
              : next;
          });
        }
      } while (again.current);
    } catch (failure) {
      errors.current(failure);
    } finally {
      fetching.current = false;
    }
  }, []);

  useEffect(() => {
    const stop = onTailChanged(() => void fetchNew());
    void fetchNew();
    return stop;
  }, [fetchNew]);

  const shown = useMemo(() => {
    const byUser = user.trim().toLowerCase();
    const byClass = className.trim().toLowerCase();
    const kept: Shown[] = [];
    for (const commit of commits) {
      if (byUser !== "" && !commit.user.toLowerCase().includes(byUser)) {
        continue;
      }
      let objects = commit.objects;
      if (byClass !== "") {
        // The classes of the commit come from every object, also from
        // the objects past those that the tail holds. A cut list keeps
        // the commit, because the class can be past the list.
        if (!classesCut(commit) && !holdsClass(commit, byClass)) {
          continue;
        }
        objects = objects.filter(
          (object) =>
            object.class !== null &&
            object.class.toLowerCase().includes(byClass),
        );
      }
      if (scope !== null) {
        objects = objects.filter((object) => scope.oids.has(object.oid));
        if (objects.length === 0) {
          continue;
        }
      }
      kept.push({ commit, objects });
    }
    return kept;
  }, [commits, user, className, scope]);

  const virtualizer = useVirtualizer({
    count: shown.length,
    getScrollElement: () => scroller.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 12,
  });

  // A new commit scrolls the list to its end while the list shows it.
  useLayoutEffect(() => {
    if (atEnd.current && shown.length > 0) {
      virtualizer.scrollToIndex(shown.length - 1, { align: "end" });
    }
  }, [shown, virtualizer]);

  const onScroll = () => {
    const element = scroller.current;
    if (element !== null) {
      atEnd.current =
        element.scrollTop + element.clientHeight >=
        element.scrollHeight - ROW_HEIGHT;
    }
  };

  const pause = async () => {
    try {
      setState(await tailPause());
    } catch (failure) {
      onError(failure);
    }
  };

  const resume = async () => {
    try {
      setState(await tailResume());
    } catch (failure) {
      onError(failure);
    }
  };

  /**
   * Read the objects that `text` reaches, or clear the filter of a path.
   * With `again`, read them again also for the path of the filter.
   */
  const applyPath = async (text: string, again = false) => {
    const asked = text.trim();
    if (asked === "") {
      wanted.current = null;
      setScope(null);
      setReading(null);
      return;
    }
    if (wanted.current === asked && !again) {
      return;
    }
    wanted.current = asked;
    setReading(asked);
    try {
      const reach = await pathReach(asked);
      if (wanted.current === asked) {
        setScope({
          path: asked,
          tid: reach.tid,
          oids: new Set(reach.oids),
          cut: reach.cut,
        });
        setReading(null);
      }
    } catch (failure) {
      if (wanted.current !== asked) {
        return;
      }
      wanted.current = null;
      setScope(null);
      setReading(null);
      if (!isKind(failure, "stopped")) {
        onError(failure);
      }
    }
  };

  const detail = shown.find((row) => row.commit.tid === selected) ?? null;

  return (
    <div className="tail">
      <div className="tail-bar">
        {state && (
          <p
            className="status"
            role="status"
            data-testid="tail-state"
            data-status={state.status}
          >
            {t(STATUS[state.status], {
              admin,
              after: state.after,
              last: state.last,
              received: state.received,
              error: state.error ?? "",
            })}{" "}
            {t("tail.held", { held: state.held })}
          </p>
        )}
        {state?.status === "paused" || state?.status === "failed" ? (
          <button
            type="button"
            data-testid="tail-resume"
            onClick={() => void resume()}
          >
            {t("tail.resume")}
          </button>
        ) : (
          <button
            type="button"
            data-testid="tail-pause"
            disabled={state === null || state.status === "stopped"}
            onClick={() => void pause()}
          >
            {t("tail.pause")}
          </button>
        )}
      </div>
      <div className="tail-filters">
        <label>
          <span>{t("tail.filterUser")}</span>
          <input
            data-testid="tail-filter-user"
            type="text"
            value={user}
            placeholder={t("tail.filterUserPlaceholder")}
            spellCheck={false}
            onChange={(event) => setUser(event.target.value)}
          />
        </label>
        <label>
          <span>{t("tail.filterClass")}</span>
          <input
            data-testid="tail-filter-class"
            type="text"
            value={className}
            placeholder={t("tail.filterClassPlaceholder")}
            spellCheck={false}
            onChange={(event) => setClassName(event.target.value)}
          />
        </label>
        <label>
          <span>{t("tail.filterPath")}</span>
          <input
            data-testid="tail-filter-path"
            type="text"
            value={path}
            placeholder={t("tail.filterPathPlaceholder")}
            spellCheck={false}
            onChange={(event) => {
              setPath(event.target.value);
              if (event.target.value.trim() === "") {
                void applyPath("");
              }
            }}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                void applyPath(event.currentTarget.value, true);
              }
            }}
            onBlur={(event) => void applyPath(event.currentTarget.value)}
          />
        </label>
      </div>
      <p className="status" data-testid="tail-shown">
        {reading !== null
          ? t("tail.scopeReading", { path: reading })
          : scope !== null
            ? t(scope.cut ? "tail.scopeCut" : "tail.scope", {
                path: scope.path,
                count: scope.oids.size,
                tid: scope.tid,
                limit: OBJECT_LIMIT,
              })
            : ""}{" "}
        {t("tail.shown", { shown: shown.length, held: commits.length })}
      </p>
      <div className="tail-main">
        <div
          ref={scroller}
          className="tail-list"
          data-testid="tail-list"
          role="list"
          aria-label={t("tail.list")}
          onScroll={onScroll}
        >
          {commits.length === 0 && <p className="empty">{t("tail.empty")}</p>}
          <div style={{ height: virtualizer.getTotalSize(), position: "relative" }}>
            {virtualizer.getVirtualItems().map((item) => {
              const { commit, objects } = shown[item.index];
              const rest = commit.count - Math.min(objects.length, ROW_OBJECTS);
              return (
                <div
                  key={commit.tid}
                  className={commit.tid === selected ? "row selected" : "row"}
                  role="listitem"
                  data-testid="tail-row"
                  data-tid={commit.tid}
                  style={{
                    height: item.size,
                    transform: `translateY(${item.start}px)`,
                  }}
                >
                  <button
                    type="button"
                    className="label"
                    aria-pressed={commit.tid === selected}
                    onClick={() => setSelected(commit.tid)}
                  >
                    <span className="at">{commit.tid}</span>
                    <span className="class">{timeOf(commit.tid)}</span>
                    {objects.slice(0, ROW_OBJECTS).map((object) => (
                      <span key={object.oid} className="tail-object">
                        <span className="oid">{object.oid}</span>{" "}
                        <span className="class-name">
                          {object.class ?? t("tail.deleted")}
                        </span>
                      </span>
                    ))}
                    {rest > 0 && (
                      <span className="class">
                        {t("tail.moreObjects", { count: rest })}
                      </span>
                    )}
                    {commit.method && <span className="class">{commit.method}</span>}
                    <span>{commit.user}</span>
                    <span className="class">{commit.description}</span>
                  </button>
                </div>
              );
            })}
          </div>
        </div>
        <section className="pane" data-testid="tail-detail">
          {detail === null ? (
            <p className="status">{t("tail.select")}</p>
          ) : (
            <>
              <h2>{t("tail.detail", { tid: detail.commit.tid })}</h2>
              <p className="status">
                {t("tail.facts", {
                  time: timeOf(detail.commit.tid),
                  user: detail.commit.user,
                  method: detail.commit.method ?? t("tail.noMethod"),
                  count: detail.commit.count,
                })}
              </p>
              <p>{detail.commit.description}</p>
              {className.trim() !== "" &&
                detail.objects.length === 0 &&
                holdsClass(detail.commit, className.trim().toLowerCase()) && (
                  <p className="status">
                    {t("tail.classLater", {
                      limit: detail.commit.objects.length,
                    })}
                  </p>
                )}
              {classesCut(detail.commit) && (
                <p className="status" data-testid="tail-classes-cut">
                  {t("tail.classesCut", {
                    count: detail.commit.class_count,
                    limit: detail.commit.classes.length,
                  })}
                </p>
              )}
              <ul className="tail-objects">
                {detail.commit.objects.map((object) => (
                  <li key={object.oid}>
                    {object.class === null ? (
                      <>
                        <span className="oid">{object.oid}</span>{" "}
                        <span className="class">{t("tail.deleted")}</span>
                      </>
                    ) : (
                      <>
                        <button
                          type="button"
                          className="oid-link"
                          data-testid="tail-open"
                          title={t("tail.open", { tid: detail.commit.tid })}
                          onClick={() => onOpen(object.oid, detail.commit.tid)}
                        >
                          {object.oid}
                        </button>{" "}
                        <span className="class-name">{object.class}</span>
                      </>
                    )}
                  </li>
                ))}
              </ul>
              {detail.commit.count > detail.commit.objects.length && (
                <p className="status">
                  {t("tail.more", {
                    count: detail.commit.count - detail.commit.objects.length,
                    limit: detail.commit.objects.length,
                  })}
                </p>
              )}
            </>
          )}
        </section>
      </div>
    </div>
  );
}
