// The fork panel: a fork of the open store at the tid of the "as of"
// switch, into a new folder, as `zoe fork` does. The window then opens the
// fork. A fork writes only its own folder, and no byte of the store.

import { useState } from "react";

import { pickFolder } from "../api";
import { t } from "../i18n";
import { Failed, useCall } from "./common";

interface Props {
  /** The tid of the "as of" switch, or null for the last transaction. */
  asOf: string | null;
  lastTid: string;
  /** Make the fork into `target` at `tid`, then open it. */
  onFork: (target: string, tid: string | null) => Promise<void>;
  onError: (failure: unknown) => void;
}

export function ForkPanel({ asOf, lastTid, onFork, onError }: Props) {
  const [target, setTarget] = useState("");
  const picked = useCall<null>(onError);
  const [running, setRunning] = useState(false);
  const folder = target.trim();

  const browse = () =>
    picked.run(async () => {
      const path = await pickFolder();
      if (path !== null) {
        setTarget(path);
      }
      return null;
    });

  return (
    <>
      <p className="note">{t("ops.fork.intro")}</p>
      <p data-testid="fork-tid">
        {t("ops.fork.at", { tid: asOf ?? lastTid })}{" "}
        {asOf === null && <span className="muted">{t("ops.lastTransaction")}</span>}
      </p>
      <form
        className="edit-row"
        onSubmit={(event) => {
          event.preventDefault();
          setRunning(true);
          void onFork(folder, asOf).finally(() => setRunning(false));
        }}
      >
        <label>
          <span>{t("ops.fork.target")}</span>
          <input
            data-testid="fork-target"
            type="text"
            value={target}
            spellCheck={false}
            onChange={(event) => setTarget(event.target.value)}
          />
        </label>
        <button type="button" onClick={() => void browse()}>
          {t("folder.browse")}
        </button>
        <button data-testid="fork-run" type="submit" disabled={folder === "" || running}>
          {t("ops.fork.run")}
        </button>
      </form>
      <p className="note">{t("ops.fork.note")}</p>
      <Failed failure={picked.failure} />
    </>
  );
}
