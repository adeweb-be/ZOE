// The integrity panel: the report of `verify` on the open folder, its
// findings by kind, a jump from a finding to its object, and an export of
// the report as JSON. The panel adds no finding of its own.

import {
  type DanglingFinding,
  type ErrorFinding,
  integrity,
  type Integrity,
  pickSaveFile,
  saveReport,
} from "../api";
import { type MessageKey, t } from "../i18n";
import { Failed, OidLink, Running, useCall } from "./common";

/** The most findings of each kind that the report lists. */
const FINDING_LIMIT = 10_000;

/** The kinds of findings that name a record, with their titles. */
const KINDS: { kind: "checksums" | "blobs" | "references" | "pickles"; title: MessageKey }[] = [
  { kind: "checksums", title: "ops.integrity.checksums" },
  { kind: "blobs", title: "ops.integrity.blobs" },
  { kind: "references", title: "ops.integrity.references" },
  { kind: "pickles", title: "ops.integrity.pickles" },
];

interface Props {
  onShow: (oid: string) => void;
  onError: (failure: unknown) => void;
}

/** Return the text of a finding. */
function detail(finding: ErrorFinding | DanglingFinding): string {
  return "missing" in finding
    ? t("ops.integrity.dangling", { missing: finding.missing })
    : finding.error;
}

/** Tell if the report has no finding. */
function clean(report: Integrity): boolean {
  return (
    KINDS.every(({ kind }) => report[kind].length === 0) &&
    report.unknown_classes.length === 0 &&
    report.log === null
  );
}

export function IntegrityPanel({ onShow, onError }: Props) {
  const check = useCall<Integrity>(onError);
  const save = useCall<null>(onError);
  const report = check.result;

  const saveAs = () =>
    save.run(async () => {
      const path = await pickSaveFile("verify.json");
      if (path !== null) {
        await saveReport(path, report);
      }
      return null;
    });

  return (
    <>
      <p className="note">{t("ops.integrity.intro")}</p>
      <div className="edit-row">
        <button
          type="button"
          data-testid="integrity-run"
          disabled={check.running}
          onClick={() => void check.run(integrity)}
        >
          {t("ops.integrity.run")}
        </button>
        {report && (
          <button
            type="button"
            data-testid="integrity-save"
            disabled={save.running}
            onClick={() => void saveAs()}
          >
            {t("ops.integrity.save")}
          </button>
        )}
      </div>
      {check.running && <Running job="integrity" />}
      <Failed failure={check.failure} />
      <Failed failure={save.failure} />
      {report && clean(report) && (
        <p data-testid="integrity-clean">{t("ops.integrity.clean")}</p>
      )}
      {report?.log && (
        <p className="error" data-testid="integrity-log">
          {t("ops.integrity.log", { tid: report.log.tid, error: report.log.error })}
        </p>
      )}
      {report?.unknown_classes.length ? (
        <p data-testid="integrity-unknown">
          {t("ops.integrity.unknown", { classes: report.unknown_classes.join(", ") })}
        </p>
      ) : null}
      {report &&
        KINDS.filter(({ kind }) => report[kind].length > 0).map(({ kind, title }) => {
          const findings: (ErrorFinding | DanglingFinding)[] = report[kind];
          return (
            <section key={kind}>
              <h2>{t(title, { count: findings.length })}</h2>
              {findings.length >= FINDING_LIMIT && (
                <p className="note">{t("ops.integrity.limit", { limit: FINDING_LIMIT })}</p>
              )}
              <table className="sizes">
                <thead>
                  <tr>
                    <th>{t("object.oid")}</th>
                    <th>{t("ops.tid")}</th>
                    <th>{t("ops.finding")}</th>
                  </tr>
                </thead>
                <tbody>
                  {findings.map((finding, index) => (
                    <tr
                      key={index}
                      data-testid="integrity-finding"
                      data-kind={kind}
                      data-oid={finding.oid ?? ""}
                    >
                      <td>
                        {finding.oid === null ? (
                          <span className="muted">{t("ops.none")}</span>
                        ) : (
                          <OidLink
                            oid={finding.oid}
                            testId="integrity-jump"
                            onShow={onShow}
                          />
                        )}
                      </td>
                      <td className="tid">{finding.tid ?? ""}</td>
                      <td>{detail(finding)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          );
        })}
    </>
  );
}
