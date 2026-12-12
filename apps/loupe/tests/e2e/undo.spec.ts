// Acceptance test of the undo of a transaction in the window, through
// tauri-driver. The test opens the fixture store of the zoe-loupe tests and
// goes to a document. The history has no undo button until the operator
// switches expert mode on. Then the test commits an edit, opens the undo of
// that transaction from the history, sees that the record is current, types
// a description and undoes it. The pane shows the old title, and the
// history shows the undo with the user of Loupe and its `loupe:undo`
// description. A second undo of the same transaction goes through the merge
// tiers, which refuse it: the dialog shows the oid and the reason, and
// nothing is written. An undo whose preview changed is a conflict. Expert
// mode off hides the undo buttons again.
//
// The test needs the built app, tauri-driver and WebKitWebDriver.

import { execFileSync } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { $, $$, browser, expect } from "@wdio/globals";

const REPO = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../../..",
);
const DOC = "/plone/folder/doc";
const EDIT = "Retitle the document";
const UNDO = "Put the title back";

/** An object as the IPC commands return it. */
interface LoupeObject {
  oid: string;
  serial: string;
  state: Record<string, unknown>;
}

/** One revision of an object, newest first. */
interface Revision {
  tid: string;
  user: string;
  description: string;
}

/** The preview of an undo. */
interface UndoPreview {
  tid: string;
  undoable: boolean;
  objects: { oid: string; serial: string; kind: string }[];
}

/** A failure of an IPC command. */
interface Failure {
  kind: string;
}

/** Write the fixture store of the zoe-loupe tests into a new directory. */
function fixtureStore(): string {
  const dir = mkdtempSync(path.join(tmpdir(), "loupe-e2e-"));
  execFileSync(
    "cargo",
    [
      "test",
      "--locked",
      "--quiet",
      "--package",
      "zoe-loupe",
      "--test",
      "browse",
      "--",
      "--exact",
      "the_fixture_store_opens",
    ],
    {
      cwd: REPO,
      env: { ...process.env, ZOE_LOUPE_FIXTURE: dir },
      stdio: "inherit",
    },
  );
  return dir;
}

/** Call an IPC command of the app from the window. */
async function invoke<T>(
  command: string,
  args: Record<string, unknown> = {},
): Promise<T> {
  return (await browser.execute(
    (command: string, args: Record<string, unknown>) =>
      (window as any).__TAURI_INTERNALS__.invoke(command, args),
    command,
    args,
  )) as T;
}

/** Call an IPC command that must fail, and return its failure. */
async function failure(
  command: string,
  args: Record<string, unknown>,
): Promise<Failure | null> {
  return (await browser.execute(
    (command: string, args: Record<string, unknown>) =>
      (window as any).__TAURI_INTERNALS__.invoke(command, args).then(
        () => null,
        (error: unknown) => error,
      ),
    command,
    args,
  )) as Failure | null;
}

describe("undo", () => {
  let doc: LoupeObject;
  let edited: string;

  before(async () => {
    const store = fixtureStore();
    await $('[data-testid="folder-path"]').setValue(store);
    await $('[data-testid="open-folder"]').click();
    await $('[data-testid="object-path"]').setValue(DOC);
    await browser.keys("Enter");
    doc = await invoke<LoupeObject>("resolve", { path: DOC });
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
  });

  it("has no undo before expert mode", async () => {
    await expect($$('[data-testid="history-row"]')).toBeElementsArrayOfSize(3);
    await expect($('[data-testid="history-undo"]')).not.toBeExisting();
    const refused = await failure("undo_preview", { tid: doc.serial });
    expect(refused?.kind).toBe("notExpert");
    const undo = await failure("undo", {
      tid: doc.serial,
      shown: [{ oid: doc.oid, serial: doc.serial }],
      description: UNDO,
    });
    expect(undo?.kind).toBe("notExpert");
  });

  it("shows an undo button in each row in expert mode", async () => {
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    // The fixture store was never packed, so each row has its undo.
    await expect($$('[data-testid="history-undo"]')).toBeElementsArrayOfSize(3);
  });

  it("commits an edit to undo", async () => {
    await $('[data-testid="edit-at"]').setValue("/title");
    await $('[data-testid="edit-read"]').click();
    await expect($('[data-testid="edit-value"]')).toHaveValue("Doc, second");
    await $('[data-testid="edit-value"]').setValue("Doc, to undo");
    await $('[data-testid="edit-push"]').click();
    await $('[data-testid="edit-review"]').click();
    const dialog = $('[data-testid="commit-dialog"]');
    await expect(dialog).toBeDisplayed();
    await dialog.$('[data-testid="commit-description"]').setValue(EDIT);
    await dialog.$('[data-testid="commit-confirm"]').click();
    await expect(dialog).not.toBeExisting();
    await expect($('[data-testid="object-state"]')).toHaveText(
      expect.stringContaining("Doc, to undo"),
    );
    await expect($$('[data-testid="history-row"]')).toBeElementsArrayOfSize(4);
    edited = (await invoke<Revision[]>("history", { oid: doc.oid }))[0].tid;
  });

  it("previews and undoes the transaction of the edit", async () => {
    const preview = await invoke<UndoPreview>("undo_preview", { tid: edited });
    expect(preview.undoable).toBe(true);
    expect(preview.objects).toEqual([
      expect.objectContaining({ oid: doc.oid, serial: edited, kind: "current" }),
    ]);

    // The newest row is the row of the edit.
    await $$('[data-testid="history-undo"]')[0].click();
    const dialog = $('[data-testid="undo-dialog"]');
    await expect(dialog).toBeDisplayed();
    const objects = dialog.$$('[data-testid="undo-object"]');
    await expect(objects).toBeElementsArrayOfSize(1);
    await expect(objects[0]).toHaveAttribute("data-kind", "current");
    await expect(objects[0]).toHaveText(expect.stringContaining(doc.oid));
    await expect(dialog.$('[data-testid="undo-confirm"]')).toBeDisabled();
    await dialog.$('[data-testid="undo-description"]').setValue(UNDO);
    await expect(dialog.$('[data-testid="undo-confirm"]')).toBeEnabled();
    await dialog.$('[data-testid="undo-confirm"]').click();
    await expect(dialog).not.toBeExisting();

    await expect($('[data-testid="object-state"]')).toHaveText(
      expect.stringContaining("Doc, second"),
    );
    await expect($$('[data-testid="history-row"]')).toBeElementsArrayOfSize(5);
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history).toHaveLength(5);
    expect(history[0].user).toMatch(/^loupe:/);
    expect(history[0].description).toBe(`loupe:undo ${edited}: ${UNDO}`);
    expect(history[1].tid).toBe(edited);
    const undone = await invoke<LoupeObject>("resolve", { path: DOC });
    expect(undone.state.title).toBe("Doc, second");
    await expect($('[data-testid="folder-badge"]')).toHaveAttribute(
      "data-writer",
      "true",
    );
  });

  it("shows the oid and the reason of an undo that the tiers refuse", async () => {
    // The undo changed the document later, so a second undo of the edit
    // goes through the merge tiers. No tier merges a document.
    await $$('[data-testid="history-undo"]')[1].click();
    const dialog = $('[data-testid="undo-dialog"]');
    await expect(dialog).toBeDisplayed();
    const objects = dialog.$$('[data-testid="undo-object"]');
    await expect(objects).toBeElementsArrayOfSize(1);
    await expect(objects[0]).toHaveAttribute("data-kind", "merge");
    await dialog.$('[data-testid="undo-description"]').setValue(UNDO);
    await dialog.$('[data-testid="undo-confirm"]').click();
    await expect(dialog.$('[data-testid="undo-failure"]')).toBeDisplayed();
    await expect(dialog.$('[data-testid="undo-refused-oid"]')).toHaveText(
      expect.stringContaining(doc.oid),
    );
    await dialog.$('[data-testid="undo-cancel"]').click();
    await expect(dialog).not.toBeExisting();
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history).toHaveLength(5);
  });

  it("refuses an undo whose preview changed", async () => {
    const conflict = await failure("undo", {
      tid: edited,
      shown: [{ oid: doc.oid, serial: edited }],
      description: UNDO,
    });
    expect(conflict?.kind).toBe("conflict");
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history).toHaveLength(5);
  });

  it("hides the undo buttons when expert mode is off", async () => {
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).not.toBeSelected();
    await expect($('[data-testid="history-undo"]')).not.toBeExisting();
    const refused = await failure("undo_preview", { tid: edited });
    expect(refused?.kind).toBe("notExpert");
  });
});
