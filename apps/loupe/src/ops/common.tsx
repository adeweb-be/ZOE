// The parts that the panels of the operations screens share: the tabs of
// the panels, the state of a call, the progress of a job with its stop,
// the error of a panel, the dialog of a typed confirmation and the link
// to an object.

import { type ReactNode, useEffect, useRef, useState } from "react";

import {
  describe,
  isKind,
  type JobProgress,
  onProgress,
  stopJobs,
} from "../api";
import { type MessageKey, t } from "../i18n";

/** The UI string of each walk of a job. */
const WALKS: Record<JobProgress["walk"], MessageKey> = {
  records: "ops.walkRecords",
  transactions: "ops.walkTransactions",
  objects: "ops.walkObjects",
  frames: "ops.walkFrames",
  steps: "ops.walkSteps",
};

interface PanelsProps<P extends string> {
  /** The panels, in the order of their tabs, with their titles. */
  panels: readonly (readonly [P, MessageKey])[];
  /** Return the content of the panel `name`. */
  content: (name: P) => ReactNode;
}

/**
 * The tabs of the panels of an operations screen, and the panels. The
 * first panel shows first. Each panel stays mounted, so a move between
 * the tabs keeps its reports.
 */
export function Panels<P extends string>({ panels, content }: PanelsProps<P>) {
  const [panel, setPanel] = useState<P>(panels[0][0]);
  return (
    <div className="space ops">
      <nav className="screens" role="tablist" aria-label={t("ops.label")}>
        {panels.map(([name, title]) => (
          <button
            key={name}
            type="button"
            role="tab"
            data-testid="ops-tab"
            data-panel={name}
            aria-selected={panel === name}
            onClick={() => setPanel(name)}
          >
            {t(title)}
          </button>
        ))}
      </nav>
      {panels.map(([name, title]) => (
        <section
          key={name}
          role="tabpanel"
          aria-label={t(title)}
          data-testid="ops-panel"
          data-panel={name}
          hidden={panel !== name}
        >
          {content(name)}
        </section>
      ))}
    </div>
  );
}

/** The state of a call of a panel. */
export interface Call<T> {
  /** True while the call runs. */
  running: boolean;
  /** The reply of the last call that succeeded. */
  result: T | null;
  /** The error of the last call that failed. */
  failure: unknown;
  /** Run `call`. The reply or the error replaces the earlier one. */
  run: (call: () => Promise<T>) => Promise<T | null>;
}

/**
 * Return the state of the calls of a panel. A reply that comes after the
 * panel goes is dropped. A folder that a failed write closed goes to
 * `onError`, so that the window shows it as closed.
 */
export function useCall<T>(onError: (failure: unknown) => void): Call<T> {
  const [running, setRunning] = useState(false);
  const [result, setResult] = useState<T | null>(null);
  const [failure, setFailure] = useState<unknown>(null);
  const live = useRef(true);
  useEffect(() => {
    live.current = true;
    return () => {
      live.current = false;
    };
  }, []);
  const run = async (call: () => Promise<T>) => {
    setRunning(true);
    setResult(null);
    setFailure(null);
    try {
      const reply = await call();
      if (live.current) {
        setResult(reply);
      }
      return reply;
    } catch (error) {
      if (isKind(error, "folderClosed")) {
        onError(error);
      } else if (live.current) {
        setFailure(error);
      }
      return null;
    } finally {
      if (live.current) {
        setRunning(false);
      }
    }
  };
  return { running, result, failure, run };
}

/**
 * Show the progress of the job `job` while it runs, with a button that
 * stops that job and no other.
 */
export function Running({ job }: { job: JobProgress["job"] }) {
  const [progress, setProgress] = useState<JobProgress | null>(null);
  useEffect(
    () =>
      onProgress((event) => {
        if (event.job === job) {
          setProgress(event);
        }
      }),
    [job],
  );
  return (
    <p className="note" role="status" data-testid="ops-running">
      {progress
        ? t(WALKS[progress.walk], { done: progress.done })
        : t("ops.running")}{" "}
      <button
        type="button"
        data-testid="ops-stop"
        onClick={() => void stopJobs([job]).catch(() => undefined)}
      >
        {t("ops.stop")}
      </button>
    </p>
  );
}

/** Show the error of a call. A stop shows as a note. */
export function Failed({ failure }: { failure: unknown }) {
  if (failure === null) {
    return null;
  }
  if (isKind(failure, "stopped")) {
    return (
      <p className="note" role="status" data-testid="ops-stopped">
        {t("ops.stopped")}
      </p>
    );
  }
  return (
    <p className="error" role="alert" data-testid="ops-error">
      {describe(failure)}
    </p>
  );
}

/** Show an oid as a link to its object in the object browser. */
export function OidLink({
  oid,
  testId,
  onShow,
}: {
  oid: string;
  testId: string;
  onShow: (oid: string) => void;
}) {
  return (
    <button
      type="button"
      className="oid-link"
      data-testid={testId}
      aria-label={t("ops.showObject", { oid })}
      onClick={() => onShow(oid)}
    >
      {oid}
    </button>
  );
}

interface ConfirmProps {
  /** The word that the operator types. */
  word: string;
  /** The title of the dialog. */
  title: string;
  /** What the operation writes. */
  children: ReactNode;
  /** Run the operation with the word that the operator typed. */
  onConfirm: (typed: string) => void;
  onClose: () => void;
}

/**
 * The dialog of a panel that writes. Its button stays disabled until the
 * operator types the word of the panel.
 */
export function Confirm({ word, title, children, onConfirm, onClose }: ConfirmProps) {
  const [typed, setTyped] = useState("");
  return (
    <div className="overlay">
      <section
        className="dialog"
        role="dialog"
        aria-modal="true"
        aria-label={title}
        data-testid="confirm-dialog"
      >
        <h2>{title}</h2>
        {children}
        <label className="description">
          <span>{t("ops.confirmWord", { word })}</span>
          <input
            data-testid="confirm-word"
            type="text"
            value={typed}
            spellCheck={false}
            autoComplete="off"
            onChange={(event) => setTyped(event.target.value)}
          />
        </label>
        <div className="edit-row">
          <button
            type="button"
            data-testid="confirm-ok"
            disabled={typed !== word}
            onClick={() => onConfirm(typed)}
          >
            {t("ops.confirm")}
          </button>
          <button type="button" data-testid="confirm-cancel" onClick={onClose}>
            {t("commit.cancel")}
          </button>
        </div>
      </section>
    </div>
  );
}
