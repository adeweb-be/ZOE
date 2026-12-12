// The rename panel: a map of classes, the dry run of `zoe rename-class`
// as a preview, then the rename with a description and its typed
// confirmation. The rename needs expert mode.

import { useState } from "react";

import { type Renamed, renameClasses, renamePreview, type Written } from "../api";
import { t } from "../i18n";
import { Confirm, Failed, useCall } from "./common";

interface Props {
  expert: boolean;
  /** Read the folder again after a write, whatever its outcome. */
  onWritten: () => void;
  onError: (failure: unknown) => void;
}

/** Show the report of a rename or of its dry run. */
function Report({ report, testId }: { report: Renamed; testId: string }) {
  return (
    <section data-testid={testId}>
      <p>
        {t(report.dry_run ? "ops.rename.previewTotal" : "ops.rename.doneTotal", {
          records: report.records,
          rewritten: report.rewritten,
          transactions: report.transactions,
        })}
      </p>
      <table className="sizes">
        <thead>
          <tr>
            <th>{t("ops.rename.old")}</th>
            <th>{t("ops.rename.new")}</th>
            <th className="number">{t("space.records")}</th>
            <th className="number">{t("ops.rename.states")}</th>
            <th className="number">{t("ops.rename.references")}</th>
            <th className="number">{t("ops.rename.unchanged")}</th>
          </tr>
        </thead>
        <tbody>
          {report.classes.map((counts) => (
            <tr key={counts.old} data-testid="rename-class" data-class={counts.old}>
              <td className="class-name">{counts.old}</td>
              <td className="class-name">{counts.new}</td>
              <td className="number">{counts.records}</td>
              <td className="number">{counts.states}</td>
              <td className="number">{counts.references}</td>
              <td className="number">{counts.unchanged}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {report.unchanged.length > 0 && (
        <>
          <h2>{t("ops.rename.unchangedRecords", { count: report.unchanged.length })}</h2>
          <ul>
            {report.unchanged.map((record) => (
              <li key={`${record.oid}:${record.tid}`}>
                {t("ops.rename.unchangedRecord", {
                  oid: record.oid,
                  tid: record.tid,
                  classes: record.classes.join(", "),
                })}
              </li>
            ))}
          </ul>
        </>
      )}
      {report.unreadable.length > 0 && (
        <>
          <h2>{t("ops.rename.unreadable", { count: report.unreadable.length })}</h2>
          <ul className="error">
            {report.unreadable.map((record) => (
              <li key={`${record.oid}:${record.tid}`}>
                {t("ops.rename.unreadableRecord", {
                  oid: record.oid,
                  tid: record.tid,
                  error: record.error,
                })}
              </li>
            ))}
          </ul>
        </>
      )}
    </section>
  );
}

export function RenamePanel({ expert, onWritten, onError }: Props) {
  const [map, setMap] = useState("");
  const [description, setDescription] = useState("");
  const [asking, setAsking] = useState(false);
  const preview = useCall<Renamed>(onError);
  const renamed = useCall<Written<Renamed>>(onError);
  // The rename runs only the map of the preview that the panel shows.
  const [previewed, setPreviewed] = useState<string | null>(null);

  const runPreview = async () => {
    const shown = map;
    setPreviewed(null);
    const report = await preview.run(() => renamePreview(shown));
    if (report) {
      setPreviewed(shown);
    }
  };

  const runRename = async (typed: string) => {
    setAsking(false);
    if (previewed === null) {
      return;
    }
    const done = await renamed.run(() => renameClasses(previewed, description, typed));
    onWritten();
    if (done) {
      setPreviewed(null);
    }
  };

  return (
    <>
      <p className="note">{t("ops.rename.intro")}</p>
      <label className="description">
        <span>{t("ops.rename.map")}</span>
        <textarea
          data-testid="rename-map"
          value={map}
          rows={4}
          spellCheck={false}
          placeholder={t("ops.rename.mapPlaceholder")}
          onChange={(event) => {
            setMap(event.target.value);
            setPreviewed(null);
          }}
        />
      </label>
      <div className="edit-row">
        <button
          type="button"
          data-testid="rename-preview"
          disabled={map.trim() === "" || preview.running}
          onClick={() => void runPreview()}
        >
          {t("ops.rename.preview")}
        </button>
      </div>
      <Failed failure={preview.failure} />
      {preview.result && previewed !== null && (
        <Report report={preview.result} testId="rename-report" />
      )}
      {expert && previewed !== null && preview.result && preview.result.rewritten > 0 && (
        <div className="edit-row">
          <label className="description">
            <span>{t("commit.description")}</span>
            <input
              data-testid="rename-description"
              type="text"
              value={description}
              onChange={(event) => setDescription(event.target.value)}
            />
          </label>
          <button
            type="button"
            data-testid="rename-run"
            disabled={description.trim() === "" || renamed.running}
            onClick={() => setAsking(true)}
          >
            {t("ops.rename.run")}
          </button>
        </div>
      )}
      {!expert && <p className="note">{t("ops.expertNote")}</p>}
      {renamed.running && <p className="note">{t("ops.running")}</p>}
      <Failed failure={renamed.failure} />
      {renamed.result && <Report report={renamed.result.report} testId="rename-done" />}
      {asking && (
        <Confirm
          word="rename"
          title={t("ops.rename.confirmTitle")}
          onConfirm={(typed) => void runRename(typed)}
          onClose={() => setAsking(false)}
        >
          <p>
            {t("ops.rename.confirmText", {
              rewritten: preview.result?.rewritten ?? 0,
              transactions: preview.result?.transactions ?? 0,
            })}
          </p>
        </Confirm>
      )}
    </>
  );
}
