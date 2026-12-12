// The writes-on-GET report: the records that the transactions of GET and
// HEAD requests wrote, by class. A transaction counts when its extension
// holds `zoe.request_method` with GET or HEAD, as the metric
// `zoe_writes_on_get_total` of `zoe serve` counts it.
//
// On a server connected with its admin address, the live section counts
// the commits of the tail since the connect, from the messages of the
// feed. On a folder and on a server, the range section reads the
// transactions from a tid to a tid with the iterator, as a background job.
// A click on a class lists its newest transactions. A click on an oid
// opens the object as of the tid of its transaction. A transaction whose
// extension the source could not read counts as a transaction without the
// mark, and the report gives their number.

import { useEffect, useState } from "react";

import {
  isKind,
  type JobProgress,
  onProgress,
  onTailChanged,
  stopJobs,
  tailReport,
  type WritesOnGet,
  writesOnGet,
} from "./api";
import { t } from "./i18n";
import { formatTime, tidTime } from "./size";

interface Props {
  /** True when the open source has a live tail. */
  tail: boolean;
  /** Open the object `oid` in the object browser as of the tid `tid`. */
  onOpen: (oid: string, tid: string) => void;
  onError: (failure: unknown) => void;
}

/** Return the time of a tid in UTC. */
function timeOf(tid: string): string {
  return formatTime(tidTime(tid));
}

/** Return the text of a field, or null when it is empty. */
function given(text: string): string | null {
  const trimmed = text.trim();
  return trimmed === "" ? null : trimmed;
}

/** The table of a report: the classes, most records first. */
function Writes({
  report,
  name,
  onOpen,
}: {
  report: WritesOnGet;
  name: string;
  onOpen: (oid: string, tid: string) => void;
}) {
  const [open, setOpen] = useState<string | null>(null);
  const classes = Object.entries(report.by_class).sort(
    ([a, x], [b, y]) => y.count - x.count || a.localeCompare(b),
  );
  return (
    <>
      <p className="status" data-testid={`report-${name}-summary`}>
        {t("report.summary", {
          transactions: report.transactions,
          records: report.records,
          from: report.from,
          to: report.to,
        })}
      </p>
      {report.unread > 0 && (
        <p className="status" data-testid={`report-${name}-unread`}>
          {t("report.unread", { unread: report.unread })}
        </p>
      )}
      {classes.length === 0 ? (
        <p className="status">{t("report.none")}</p>
      ) : (
        <table className="sizes" data-testid={`report-${name}`}>
          <thead>
            <tr>
              <th>{t("report.class")}</th>
              <th className="number">{t("report.records")}</th>
            </tr>
          </thead>
          <tbody>
            {classes.map(([className, writes]) => (
              <tr
                key={className}
                data-testid="report-class"
                data-class={className}
              >
                <td>
                  <button
                    type="button"
                    className="oid-link class-name"
                    aria-expanded={open === className}
                    onClick={() =>
                      setOpen((now) => (now === className ? null : className))
                    }
                  >
                    {className}
                  </button>
                  {open === className && (
                    <ul className="report-writes">
                      {writes.newest.map((write) => (
                        <li key={write.tid} data-testid="report-write">
                          {t("report.write", {
                            tid: write.tid,
                            time: timeOf(write.tid),
                            method: write.method,
                            user: write.user,
                            count: write.count,
                          })}{" "}
                          <span className="class">{write.description}</span>{" "}
                          {write.oids.map((oid) => (
                            <button
                              key={oid}
                              type="button"
                              className="oid-link"
                              title={t("tail.open", { tid: write.tid })}
                              onClick={() => onOpen(oid, write.tid)}
                            >
                              {oid}
                            </button>
                          ))}
                        </li>
                      ))}
                    </ul>
                  )}
                </td>
                <td className="number">{writes.count}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}

export function ReportScreen({ tail, onOpen, onError }: Props) {
  const [live, setLive] = useState<WritesOnGet | null>(null);
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [range, setRange] = useState<WritesOnGet | null>(null);
  const [running, setRunning] = useState(false);
  const [stopped, setStopped] = useState(false);
  const [progress, setProgress] = useState<JobProgress | null>(null);

  // The parent gives a new `onError` at each render, so no effect depends
  // on it.
  useEffect(() => {
    if (!tail) {
      return;
    }
    let active = true;
    // One read at a time, so an older reply never replaces a newer one. A
    // change during a read asks for one more.
    let reading = false;
    let again = false;
    const read = async () => {
      if (reading) {
        again = true;
        return;
      }
      reading = true;
      try {
        do {
          again = false;
          const report = await tailReport();
          if (!active) {
            return;
          }
          setLive(report);
        } while (again);
      } catch (failure) {
        if (active) {
          onError(failure);
        }
      } finally {
        reading = false;
      }
    };
    const stop = onTailChanged(() => void read());
    void read();
    return () => {
      active = false;
      stop();
    };
  }, [tail]);

  useEffect(
    () =>
      onProgress((event) => {
        if (event.job === "writesOnGet") {
          setProgress(event);
        }
      }),
    [],
  );

  const run = async () => {
    setRunning(true);
    setStopped(false);
    setRange(null);
    setProgress(null);
    try {
      setRange(await writesOnGet(given(from), given(to)));
    } catch (failure) {
      if (isKind(failure, "stopped")) {
        setStopped(true);
      } else {
        onError(failure);
      }
    } finally {
      setRunning(false);
    }
  };

  return (
    <div className="space report">
      <p className="note">{t("report.note")}</p>
      <section data-testid="report-live-section">
        <h2>{t("report.live")}</h2>
        {!tail ? (
          <p className="status">{t("report.noTail")}</p>
        ) : live === null ? (
          <p className="status">{t("space.running")}</p>
        ) : (
          <Writes report={live} name="live" onOpen={onOpen} />
        )}
      </section>
      <section>
        <h2>{t("report.range")}</h2>
        <form
          className="path"
          onSubmit={(event) => {
            event.preventDefault();
            void run();
          }}
        >
          <label>
            <span>{t("report.from")}</span>
            <input
              data-testid="report-from"
              type="text"
              value={from}
              placeholder={t("report.fromPlaceholder")}
              spellCheck={false}
              onChange={(event) => setFrom(event.target.value)}
            />
          </label>
          <label>
            <span>{t("report.to")}</span>
            <input
              data-testid="report-to"
              type="text"
              value={to}
              placeholder={t("report.toPlaceholder")}
              spellCheck={false}
              onChange={(event) => setTo(event.target.value)}
            />
          </label>
          <button type="submit" data-testid="report-run" disabled={running}>
            {t("report.run")}
          </button>
          {running && (
            <button type="button" onClick={() => void stopJobs(["writesOnGet"])}>
              {t("report.stop")}
            </button>
          )}
        </form>
        {running && (
          <p className="note" role="status">
            {progress
              ? t("report.running", { done: progress.done })
              : t("space.running")}
          </p>
        )}
        {stopped && <p className="note">{t("space.stopped")}</p>}
        {range && <Writes report={range} name="range" onOpen={onOpen} />}
      </section>
    </div>
  );
}
