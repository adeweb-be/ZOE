// The pack panel: the dry run of a pack as a treemap of its classes, the
// pack with its typed confirmation, the retention windows, and the revert
// of the last pack. The pack and the revert need expert mode. A pack needs
// a dry run first, and runs at the tid of that dry run, so it removes what
// the panel showed. A revert gives back only the window of the last pack.

import { useState } from "react";

import {
  pack,
  type Packing,
  packDryRun,
  type PackWindow,
  packWindows,
  type Reverted,
  revertPack,
  type Written,
} from "../api";
import { t } from "../i18n";
import { exactBytes, formatBytes, formatTime } from "../size";
import { type Cell, CellMap } from "../Treemap";
import { Confirm, Failed, Running, useCall } from "./common";

interface Props {
  /** The tid of the "as of" switch, or null for the last transaction. */
  asOf: string | null;
  expert: boolean;
  /** Read the folder again after a write, whatever its outcome. */
  onWritten: () => void;
  onError: (failure: unknown) => void;
}

/** Return the cells of the classes that a pack removes. */
function cells(report: Packing): Cell[] {
  return Object.entries(report.by_class)
    .filter(([, totals]) => totals.bytes > 0)
    .map(([name, totals]) => ({
      kind: "class",
      label: name,
      detail: t("ops.pack.cell", {
        class: name,
        count: totals.count,
        size: exactBytes(totals.bytes),
      }),
      bytes: totals.bytes,
    }));
}

/** Show what a pack removes, or what it removed. */
function Totals({ report, testId }: { report: Packing; testId: string }) {
  return (
    <>
      <p data-testid={testId}>
        {t("ops.pack.total", {
          tid: report.tid,
          records: report.records,
          size: formatBytes(report.bytes),
          objects: report.objects,
          blobs: report.blobs,
          blobSize: formatBytes(report.blob_bytes),
        })}
      </p>
      <p className="note">
        {t("ops.pack.more", {
          texts: report.text_deltas,
          clears: report.clear_deltas,
          derivations: report.derivations,
          kept: report.kept,
          keptSize: formatBytes(report.kept_bytes),
          marks: report.marks,
        })}
      </p>
    </>
  );
}

export function PackPanel({ asOf, expert, onWritten, onError }: Props) {
  const [tid, setTid] = useState(asOf ?? "");
  const [days, setDays] = useState("0");
  const [asking, setAsking] = useState<"pack" | "revert" | null>(null);
  const preview = useCall<Packing>(onError);
  const packed = useCall<Written<Packing>>(onError);
  const windows = useCall<PackWindow[]>(onError);
  const reverted = useCall<Written<Reverted>>(onError);
  // The dry run that the panel shows. The pack runs at its tid, and a
  // pack, a revert or another tid needs a new dry run.
  const [shown, setShown] = useState<Packing | null>(null);

  const at = tid.trim() === "" ? null : tid.trim();
  const retention = /^\d+$/.test(days.trim()) ? Number(days.trim()) : null;

  const runPreview = async () => {
    setShown(null);
    const report = await preview.run(() => packDryRun(at));
    if (report) {
      setShown(report);
    }
  };

  const runPack = async (typed: string) => {
    setAsking(null);
    if (retention === null || shown === null) {
      return;
    }
    const packAt = shown.tid;
    await packed.run(() => pack(packAt, retention, typed));
    setShown(null);
    onWritten();
    void windows.run(packWindows);
  };

  const runRevert = async (typed: string) => {
    setAsking(null);
    await reverted.run(() => revertPack(typed));
    setShown(null);
    onWritten();
    void windows.run(packWindows);
  };

  return (
    <>
      <p className="note">{t("ops.pack.intro")}</p>
      <form
        className="edit-row"
        onSubmit={(event) => {
          event.preventDefault();
          void runPreview();
        }}
      >
        <label>
          <span>{t("space.packAt")}</span>
          <input
            data-testid="pack-tid"
            type="text"
            value={tid}
            placeholder={t("space.packPlaceholder")}
            spellCheck={false}
            onChange={(event) => {
              setTid(event.target.value);
              setShown(null);
            }}
          />
        </label>
        <label>
          <span>{t("ops.pack.retention")}</span>
          <input
            data-testid="pack-retention"
            type="number"
            min={0}
            step={1}
            value={days}
            onChange={(event) => setDays(event.target.value)}
          />
        </label>
        <button data-testid="pack-preview" type="submit" disabled={preview.running}>
          {t("ops.pack.preview")}
        </button>
        {expert && shown !== null && (
          <button
            type="button"
            data-testid="pack-run"
            disabled={packed.running || retention === null}
            onClick={() => setAsking("pack")}
          >
            {t("ops.pack.run")}
          </button>
        )}
      </form>
      {!expert && <p className="note">{t("ops.expertNote")}</p>}
      {expert && shown === null && <p className="note">{t("ops.pack.needDryRun")}</p>}
      {preview.running && <p className="note">{t("ops.running")}</p>}
      <Failed failure={preview.failure} />
      {shown && (
        <section>
          <h2>{t("ops.pack.dryRun")}</h2>
          <Totals report={shown} testId="pack-records" />
          <CellMap
            cells={cells(shown)}
            testId="pack-treemap"
            label={t("ops.pack.treemapLabel", { tid: shown.tid })}
          />
        </section>
      )}
      {packed.running && <Running job="pack" />}
      <Failed failure={packed.failure} />
      {packed.result && (
        <section data-testid="pack-done">
          <h2>{t("ops.pack.done")}</h2>
          <Totals report={packed.result.report} testId="pack-done-records" />
        </section>
      )}

      <section>
        <h2>{t("ops.pack.windows")}</h2>
        <p className="note">{t("ops.pack.windowsNote")}</p>
        <div className="edit-row">
          <button
            type="button"
            data-testid="pack-windows"
            disabled={windows.running}
            onClick={() => void windows.run(packWindows)}
          >
            {t("ops.pack.readWindows")}
          </button>
        </div>
        <Failed failure={windows.failure} />
        {windows.result !== null &&
          (windows.result.length === 0 ? (
            <p data-testid="pack-no-window">{t("ops.pack.noWindow")}</p>
          ) : (
            <table className="sizes">
              <thead>
                <tr>
                  <th>{t("ops.pack.packTid")}</th>
                  <th>{t("ops.pack.packed")}</th>
                  <th>{t("ops.pack.closes")}</th>
                  <th>{t("ops.pack.state")}</th>
                  <th className="number">{t("ops.pack.rows")}</th>
                  <th className="number">{t("space.bytes")}</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {windows.result.map((window) => (
                  <tr key={window.pack} data-testid="pack-window" data-pack={window.pack}>
                    <td className="tid">{window.pack}</td>
                    <td>{window.packed === null ? "" : formatTime(window.packed)}</td>
                    <td>{window.closes === null ? "" : formatTime(window.closes)}</td>
                    <td>{window.state ?? t("ops.pack.noHeader")}</td>
                    <td className="number">{window.rows}</td>
                    <td className="number">{formatBytes(window.bytes)}</td>
                    <td>
                      {expert && window.revert && (
                        <button
                          type="button"
                          data-testid="pack-revert"
                          disabled={reverted.running}
                          onClick={() => setAsking("revert")}
                        >
                          {t("ops.pack.revert")}
                        </button>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          ))}
        <Failed failure={reverted.failure} />
        {reverted.result && (
          <>
            <p data-testid="revert-done">
              {t("ops.pack.reverted", {
                tid: reverted.result.report.pack,
                records: reverted.result.report.records,
                txns: reverted.result.report.txns,
                texts: reverted.result.report.text_deltas,
                kept: reverted.result.report.kept,
                marks: reverted.result.report.marks,
              })}
            </p>
            <p data-testid="revert-chain">{t("ops.pack.revertedChain")}</p>
          </>
        )}
      </section>

      {asking === "pack" && shown !== null && (
        <Confirm
          word="pack"
          title={t("ops.pack.confirmTitle")}
          onConfirm={(typed) => void runPack(typed)}
          onClose={() => setAsking(null)}
        >
          <p>
            {t("ops.pack.confirmText", {
              tid: shown.tid,
              days: retention ?? 0,
            })}
          </p>
          <Totals report={shown} testId="confirm-records" />
        </Confirm>
      )}
      {asking === "revert" && (
        <Confirm
          word="revert"
          title={t("ops.pack.revertTitle")}
          onConfirm={(typed) => void runRevert(typed)}
          onClose={() => setAsking(null)}
        >
          <p>{t("ops.pack.revertText")}</p>
        </Confirm>
      )}
    </>
  );
}
