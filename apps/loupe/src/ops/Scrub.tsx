// The scrub panel: the walk of the scrub over every frame and blob file of
// the open folder, with its faults and a jump from a fault to its object.

import { type Scrub, scrub } from "../api";
import { t } from "../i18n";
import { formatBytes } from "../size";
import { Failed, OidLink, Running, useCall } from "./common";

interface Props {
  onShow: (oid: string) => void;
  onError: (failure: unknown) => void;
}

export function ScrubPanel({ onShow, onError }: Props) {
  const walk = useCall<Scrub>(onError);
  const report = walk.result;
  return (
    <>
      <p className="note">{t("ops.scrub.intro")}</p>
      <div className="edit-row">
        <button
          type="button"
          data-testid="scrub-run"
          disabled={walk.running}
          onClick={() => void walk.run(scrub)}
        >
          {t("ops.scrub.run")}
        </button>
      </div>
      {walk.running && <Running job="scrub" />}
      <Failed failure={walk.failure} />
      {report && (
        <>
          <p data-testid="scrub-summary">
            {t("ops.scrub.summary", {
              frames: report.frames,
              size: formatBytes(report.bytes),
              blobs: report.blob_files,
              entries: report.log_entries,
            })}
          </p>
          {report.faults.length === 0 ? (
            <p data-testid="scrub-clean">{t("ops.scrub.clean")}</p>
          ) : (
            <section>
              <h2>{t("ops.scrub.faults", { count: report.faults.length })}</h2>
              <table className="sizes">
                <thead>
                  <tr>
                    <th>{t("ops.scrub.space")}</th>
                    <th>{t("object.oid")}</th>
                    <th>{t("ops.tid")}</th>
                    <th>{t("ops.finding")}</th>
                  </tr>
                </thead>
                <tbody>
                  {report.faults.map((fault, index) => (
                    <tr
                      key={index}
                      data-testid="scrub-fault"
                      data-space={fault.space}
                    >
                      <td>{fault.space}</td>
                      <td>
                        {fault.oid !== null && (
                          <OidLink oid={fault.oid} testId="scrub-jump" onShow={onShow} />
                        )}
                      </td>
                      <td className="tid">{fault.tid ?? ""}</td>
                      <td>{fault.text}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          )}
        </>
      )}
    </>
  );
}
