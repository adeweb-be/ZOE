// The backup panel: the dumps of a backup directory with their tids and
// the check of their hashes, a new dump, and the check of the dumps
// against the store, as `zoe verify --backup` does. The check also gives
// the records that a revert of a pack gave back and the dumps lack. Its
// result shows with the directory of the check, until the directory, the
// dumps or the store change. A new dump needs expert mode and its typed
// confirmation. It only reads the store.

import { useState } from "react";

import {
  type BackupState,
  dump,
  type Dump,
  type Dumped,
  dumps,
  pickFolder,
  verifyBackup,
} from "../api";
import { t } from "../i18n";
import { formatBytes } from "../size";
import { Confirm, Failed, useCall } from "./common";

interface Props {
  expert: boolean;
  /** The count of the writes of the other panels to the store. */
  writes: number;
  onError: (failure: unknown) => void;
}

/** Return the name of the file of a path. */
function fileName(path: string): string {
  return path.split(/[\\/]/).pop() ?? path;
}

/** Show the result of the check of the dumps in `dir`. */
function Checked({ dir, state }: { dir: string; state: BackupState }) {
  return (
    <section data-testid="backup-checked" data-dir={dir}>
      <p>
        {t("ops.backup.checked", {
          dir,
          dumps: state.dumps,
          tid: state.last_tid,
          transactions: state.transactions,
          records: state.records,
          vectors: state.vectors,
        })}
      </p>
      {state.vectors_left_out > 0 && (
        <p data-testid="backup-vectors-left-out">
          {t("ops.backup.vectorsLeftOut", { vectors: state.vectors_left_out })}
        </p>
      )}
      {state.same && <p data-testid="backup-same">{t("ops.backup.same")}</p>}
      {state.differences.length > 0 && (
        <ul className="error">
          {state.differences.map((difference, index) => (
            <li key={index} data-testid="backup-difference">
              {difference}
            </li>
          ))}
        </ul>
      )}
      {state.missing > 0 && (
        <p className="error" data-testid="backup-missing">
          {t("ops.backup.missing", { missing: state.missing })}
        </p>
      )}
    </section>
  );
}

export function BackupPanel({ expert, writes, onError }: Props) {
  const [dir, setDir] = useState("");
  // The changes of the field of the directory, and the dumps that ended.
  const [changes, setChanges] = useState(0);
  // The directory of the last check, and the version at its start.
  const [check, setCheck] = useState<{ dir: string; version: number } | null>(null);
  const [asking, setAsking] = useState(false);
  const listed = useCall<Dump[]>(onError);
  const dumped = useCall<Dumped>(onError);
  const checked = useCall<BackupState>(onError);
  const picked = useCall<null>(onError);
  const target = dir.trim();
  // Both counts only grow, so each change gives a new version. The result
  // of a check shows while the version is the one at its start: a check
  // that ends after a change shows no result.
  const version = changes + writes;

  const changeDir = (path: string) => {
    setDir(path);
    setChanges((count) => count + 1);
  };

  const verify = () => {
    setCheck({ dir: target, version });
    void checked.run(() => verifyBackup(target));
  };

  const browse = () =>
    picked.run(async () => {
      const path = await pickFolder();
      if (path !== null) {
        changeDir(path);
        void listed.run(() => dumps(path));
      }
      return null;
    });

  const runDump = async (typed: string) => {
    setAsking(false);
    const done = await dumped.run(() => dump(target, typed));
    setChanges((count) => count + 1);
    if (done) {
      void listed.run(() => dumps(target));
    }
  };

  return (
    <>
      <p className="note">{t("ops.backup.intro")}</p>
      <form
        className="edit-row"
        onSubmit={(event) => {
          event.preventDefault();
          void listed.run(() => dumps(target));
        }}
      >
        <label>
          <span>{t("ops.backup.dir")}</span>
          <input
            data-testid="backup-dir"
            type="text"
            value={dir}
            spellCheck={false}
            onChange={(event) => changeDir(event.target.value)}
          />
        </label>
        <button type="button" onClick={() => void browse()}>
          {t("folder.browse")}
        </button>
        <button
          data-testid="backup-list"
          type="submit"
          disabled={target === "" || listed.running}
        >
          {t("ops.backup.list")}
        </button>
        <button
          type="button"
          data-testid="backup-verify"
          disabled={target === "" || checked.running}
          onClick={verify}
        >
          {t("ops.backup.verify")}
        </button>
        {expert && (
          <button
            type="button"
            data-testid="backup-dump"
            disabled={target === "" || dumped.running}
            onClick={() => setAsking(true)}
          >
            {t("ops.backup.dump")}
          </button>
        )}
      </form>
      {!expert && <p className="note">{t("ops.backup.expertNote")}</p>}
      <Failed failure={picked.failure} />
      <Failed failure={listed.failure} />
      {listed.result !== null &&
        (listed.result.length === 0 ? (
          <p data-testid="backup-empty">{t("ops.backup.empty")}</p>
        ) : (
          <table className="sizes">
            <thead>
              <tr>
                <th>{t("ops.backup.file")}</th>
                <th>{t("ops.backup.after")}</th>
                <th>{t("ops.backup.last")}</th>
                <th className="number">{t("space.bytes")}</th>
                <th>{t("ops.backup.check")}</th>
              </tr>
            </thead>
            <tbody>
              {listed.result.map((file) => (
                <tr
                  key={file.path}
                  data-testid="backup-dump-file"
                  data-last={file.last}
                  title={file.path}
                >
                  <td>
                    {fileName(file.path)}
                    {file.sealed && <span className="muted"> {t("ops.backup.sealed")}</span>}
                  </td>
                  <td className="tid">{file.after}</td>
                  <td className="tid">{file.last}</td>
                  <td className="number">{formatBytes(file.bytes)}</td>
                  <td className={file.problem === null ? undefined : "error"}>
                    {file.problem ?? t("ops.backup.hashOk")}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ))}
      <Failed failure={dumped.failure} />
      {dumped.result && (
        <p data-testid="backup-dumped">
          {dumped.result.file === null
            ? t("ops.backup.nothing", { tid: dumped.result.last })
            : t("ops.backup.dumped", {
                file: fileName(dumped.result.file),
                after: dumped.result.after,
                last: dumped.result.last,
                transactions: dumped.result.transactions,
                records: dumped.result.records,
                blobs: dumped.result.blobs,
              })}
        </p>
      )}
      {checked.running && <p className="note">{t("ops.running")}</p>}
      {check?.version === version && (
        <>
          <Failed failure={checked.failure} />
          {checked.result && <Checked dir={check.dir} state={checked.result} />}
        </>
      )}
      {asking && (
        <Confirm
          word="dump"
          title={t("ops.backup.confirmTitle")}
          onConfirm={(typed) => void runDump(typed)}
          onClose={() => setAsking(false)}
        >
          <p>{t("ops.backup.confirmText", { dir: target })}</p>
        </Confirm>
      )}
    </>
  );
}
