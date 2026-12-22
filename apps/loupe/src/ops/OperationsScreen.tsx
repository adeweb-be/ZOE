// The operations screen of a store folder: one panel for each operations
// tool. Each panel calls the library of its tool through the Rust side
// and shows its report. A panel that writes needs expert mode and a typed
// confirmation. A panel that reads changes no byte of the store.

import { useState } from "react";

import { folderState } from "../api";
import type { MessageKey } from "../i18n";
import { BackupPanel } from "./Backup";
import { Panels } from "./common";
import { ExportPanel } from "./Export";
import { ForkPanel } from "./Fork";
import { IntegrityPanel } from "./Integrity";
import { PackPanel } from "./Pack";
import { RenamePanel } from "./Rename";
import { ScrubPanel } from "./Scrub";

/** The panels, in the order of their tabs, with their titles. */
const PANELS = [
  ["integrity", "ops.panel.integrity"],
  ["scrub", "ops.panel.scrub"],
  ["pack", "ops.panel.pack"],
  ["backup", "ops.panel.backup"],
  ["fork", "ops.panel.fork"],
  ["rename", "ops.panel.rename"],
  ["export", "ops.panel.export"],
] as const satisfies readonly (readonly [string, MessageKey])[];

/** A panel of the screen. */
type Panel = (typeof PANELS)[number][0];

interface Props {
  /** The tid of the last transaction of the folder. */
  lastTid: string;
  /** The tid of the "as of" switch, or null for the last transaction. */
  asOf: string | null;
  expert: boolean;
  /** Show the object `oid` in the object browser. */
  onShow: (oid: string) => void;
  /** Show the folder after a write: its last tid and its mode. */
  onWritten: (lastTid: string, writer: boolean) => void;
  /** Make a fork of the folder into `target` at `tid`, then open it. */
  onFork: (target: string, tid: string | null) => Promise<void>;
  onError: (failure: unknown) => void;
}

export function OperationsScreen({
  lastTid,
  asOf,
  expert,
  onShow,
  onWritten,
  onFork,
  onError,
}: Props) {
  // The writes of the panels that change the store.
  const [writes, setWrites] = useState(0);

  /**
   * Count the write of a panel that changes the store, whatever its
   * outcome, then read the mode and the last tid of the folder and show
   * them. A pack that stopped, or a failure after the open for writes, can
   * leave a folder that writes and a store that changed. A folder that is
   * gone shows nothing.
   */
  const refresh = () => {
    setWrites((count) => count + 1);
    void folderState()
      .then((state) => onWritten(state.lastTid, state.writer))
      .catch(() => undefined);
  };

  /** Return the content of the panel `name`. */
  const content = (name: Panel) => {
    switch (name) {
      case "integrity":
        return <IntegrityPanel onShow={onShow} onError={onError} />;
      case "scrub":
        return <ScrubPanel onShow={onShow} onError={onError} />;
      case "pack":
        return (
          <PackPanel asOf={asOf} expert={expert} onWritten={refresh} onError={onError} />
        );
      case "backup":
        return <BackupPanel expert={expert} writes={writes} onError={onError} />;
      case "fork":
        return <ForkPanel asOf={asOf} lastTid={lastTid} onFork={onFork} onError={onError} />;
      case "rename":
        return <RenamePanel expert={expert} onWritten={refresh} onError={onError} />;
      case "export":
        return <ExportPanel asOf={asOf} lastTid={lastTid} onError={onError} />;
    }
  };

  return <Panels panels={PANELS} content={content} />;
}
