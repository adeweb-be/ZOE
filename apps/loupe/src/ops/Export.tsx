// The export panel: the current records of one class, with the named
// attributes, into a Parquet file, as `zoe export --parquet` does. The
// classes come from the walk of the space screen. The view is the tid of
// the "as of" switch, or the last transaction. The export changes no byte
// of the store.

import { useState } from "react";

import {
  exportClass,
  type ExportedFile,
  LARGEST,
  pickSaveFile,
  type Space,
  space,
} from "../api";
import { t } from "../i18n";
import { Failed, Running, useCall } from "./common";

interface Props {
  /** The tid of the "as of" switch, or null for the last transaction. */
  asOf: string | null;
  lastTid: string;
  onError: (failure: unknown) => void;
}

/** Return the names of a list of attributes: commas or spaces part them. */
function names(text: string): string[] {
  return text.split(/[\s,]+/).filter((name) => name !== "");
}

export function ExportPanel({ asOf, lastTid, onError }: Props) {
  const [className, setClassName] = useState("");
  const [attributes, setAttributes] = useState("");
  const [file, setFile] = useState("");
  const classes = useCall<Space>(onError);
  const exported = useCall<ExportedFile>(onError);
  const picked = useCall<null>(onError);
  const listed = classes.result ? Object.keys(classes.result.by_class).sort() : [];
  const path = file.trim();

  const browse = () =>
    picked.run(async () => {
      const name = className === "" ? "export.parquet" : `${className}.parquet`;
      const chosen = await pickSaveFile(name);
      if (chosen !== null) {
        setFile(chosen);
      }
      return null;
    });

  return (
    <>
      <p className="note">{t("ops.export.intro")}</p>
      <div className="edit-row">
        <button
          type="button"
          data-testid="export-classes"
          disabled={classes.running}
          onClick={() => void classes.run(() => space(LARGEST))}
        >
          {t("ops.export.readClasses")}
        </button>
      </div>
      {classes.running && <Running job="space" />}
      <Failed failure={classes.failure} />
      <form
        className="edit-row"
        onSubmit={(event) => {
          event.preventDefault();
          void exported.run(() => exportClass(path, className, names(attributes), asOf));
        }}
      >
        <label>
          <span>{t("space.class")}</span>
          <select
            data-testid="export-class"
            value={className}
            onChange={(event) => setClassName(event.target.value)}
          >
            <option value="">{t("ops.export.pickClass")}</option>
            {listed.map((name) => (
              <option key={name} value={name}>
                {name}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span>{t("ops.export.attributes")}</span>
          <input
            data-testid="export-attributes"
            type="text"
            value={attributes}
            placeholder={t("ops.export.attributesPlaceholder")}
            spellCheck={false}
            onChange={(event) => setAttributes(event.target.value)}
          />
        </label>
        <label>
          <span>{t("ops.export.file")}</span>
          <input
            data-testid="export-file"
            type="text"
            value={file}
            spellCheck={false}
            onChange={(event) => setFile(event.target.value)}
          />
        </label>
        <button type="button" onClick={() => void browse()}>
          {t("folder.browse")}
        </button>
        <button
          data-testid="export-run"
          type="submit"
          disabled={
            className === "" || names(attributes).length === 0 || path === "" || exported.running
          }
        >
          {t("ops.export.run")}
        </button>
      </form>
      <p className="note">{t("ops.export.at", { tid: asOf ?? lastTid })}</p>
      <Failed failure={picked.failure} />
      {exported.running && <p className="note">{t("ops.running")}</p>}
      <Failed failure={exported.failure} />
      {exported.result && (
        <section data-testid="export-done">
          <p>
            {t("ops.export.done", {
              rows: exported.result.rows,
              class: exported.result.class,
              tid: exported.result.tid,
              path: exported.result.path,
            })}
          </p>
          {exported.result.not_decoded > 0 && (
            <p className="error" data-testid="export-not-decoded">
              {t("ops.export.notDecoded", { count: exported.result.not_decoded })}
            </p>
          )}
          <table className="sizes">
            <thead>
              <tr>
                <th>{t("ops.export.column")}</th>
                <th>{t("ops.export.type")}</th>
              </tr>
            </thead>
            <tbody>
              {exported.result.columns.map((column) => (
                <tr key={column.name}>
                  <td className="class-name">{column.name}</td>
                  <td>{column.kind}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}
    </>
  );
}
