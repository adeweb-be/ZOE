// Acceptance test of the editor in the window, through tauri-driver. The
// test opens the fixture store of the zoe-loupe tests and goes to a
// document. The editor is absent until the operator switches expert mode
// on. Then the test sets the title, sees the diff in the commit dialog,
// types a description and commits. The pane shows the new title, and the
// history shows the commit with the user of Loupe. A commit from the serial
// that the pane read before is a conflict. Expert mode off hides the
// editor again.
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
const DESCRIPTION = "Set the title of the document";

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

/** The request of a commit that sets the title to `title`. */
function setTitle(title: string) {
  return {
    kind: "update",
    edits: [{ op: "set", at: "/title", value: { type: "str", value: title } }],
  };
}

describe("editor", () => {
  let doc: LoupeObject;

  before(async () => {
    const store = fixtureStore();
    await $('[data-testid="folder-path"]').setValue(store);
    await $('[data-testid="open-folder"]').click();
    await $('[data-testid="object-path"]').setValue(DOC);
    await browser.keys("Enter");
    doc = await invoke<LoupeObject>("resolve", { path: DOC });
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
  });

  it("has no editor and no write before expert mode", async () => {
    await expect($('[data-testid="expert"]')).toBeDisplayed();
    await expect($('[data-testid="expert"]')).not.toBeSelected();
    await expect($('[data-testid="editor"]')).not.toBeExisting();
    await expect($('[data-testid="history-revert"]')).not.toBeExisting();
    const refused = await failure("commit", {
      oid: doc.oid,
      serial: doc.serial,
      request: setTitle("Doc, never"),
      description: DESCRIPTION,
    });
    expect(refused?.kind).toBe("notExpert");
    await expect($('[data-testid="folder-badge"]')).toHaveAttribute(
      "data-writer",
      "false",
    );
  });

  it("shows the editor in expert mode", async () => {
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    await expect($('[data-testid="expert-warning"]')).toBeDisplayed();
    await expect($('[data-testid="editor"]')).toBeDisplayed();
    await expect($$('[data-testid="history-revert"]')).toBeElementsArrayOfSize(
      2,
    );
  });

  it("shows the diff of an edit before the commit", async () => {
    await $('[data-testid="edit-at"]').setValue("/title");
    await $('[data-testid="edit-read"]').click();
    await expect($('[data-testid="edit-field"]')).toHaveText(
      expect.stringContaining("str"),
    );
    await expect($('[data-testid="edit-value"]')).toHaveValue("Doc, second");
    await $('[data-testid="edit-value"]').setValue("Doc, edited");
    await $('[data-testid="edit-push"]').click();
    await expect($('[data-testid="edit-list"]')).toHaveText(
      expect.stringContaining("/title"),
    );
    await $('[data-testid="edit-review"]').click();

    const dialog = $('[data-testid="commit-dialog"]');
    await expect(dialog).toBeDisplayed();
    const rows = dialog.$$('[data-testid="diff-change"]');
    await expect(rows).toBeElementsArrayOfSize(1);
    await expect(rows[0]).toHaveText(expect.stringContaining("/title"));
    await expect(rows[0]).toHaveText(expect.stringContaining("Doc, second"));
    await expect(rows[0]).toHaveText(expect.stringContaining("Doc, edited"));
    await expect(dialog.$('[data-testid="dry-bytes"]')).toBeDisplayed();
    await expect(dialog.$('[data-testid="dry-changed"]')).not.toBeExisting();
    await expect(dialog.$('[data-testid="commit-confirm"]')).toBeDisabled();
  });

  it("commits the edit in one transaction with its description", async () => {
    const dialog = $('[data-testid="commit-dialog"]');
    await dialog.$('[data-testid="commit-description"]').setValue(DESCRIPTION);
    await expect(dialog.$('[data-testid="commit-confirm"]')).toBeEnabled();
    await dialog.$('[data-testid="commit-confirm"]').click();
    await expect(dialog).not.toBeExisting();

    await expect($('[data-testid="object-state"]')).toHaveText(
      expect.stringContaining("Doc, edited"),
    );
    await expect($$('[data-testid="history-row"]')).toBeElementsArrayOfSize(4);
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history).toHaveLength(4);
    expect(history[0].user).toMatch(/^loupe:/);
    expect(history[0].description).toBe(DESCRIPTION);
    expect(history[1].tid).toBe(doc.serial);
    const edited = await invoke<LoupeObject>("resolve", { path: DOC });
    expect(edited.serial).toBe(history[0].tid);
    expect(edited.state.title).toBe("Doc, edited");
    await expect($('[data-testid="object-serial"]')).toHaveText(
      edited.serial,
    );
    await expect($('[data-testid="folder-badge"]')).toHaveAttribute(
      "data-writer",
      "true",
    );
  });

  it("refuses a commit from a serial that is not current", async () => {
    const conflict = await failure("commit", {
      oid: doc.oid,
      serial: doc.serial,
      request: setTitle("Doc, late"),
      description: DESCRIPTION,
    });
    expect(conflict?.kind).toBe("conflict");
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history).toHaveLength(4);
    const current = await invoke<LoupeObject>("resolve", { path: DOC });
    expect(current.state.title).toBe("Doc, edited");
  });

  it("hides the editor when expert mode is off", async () => {
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).not.toBeSelected();
    await expect($('[data-testid="editor"]')).not.toBeExisting();
    await expect($('[data-testid="history-revert"]')).not.toBeExisting();
    const refused = await failure("commit", {
      oid: doc.oid,
      serial: (await invoke<LoupeObject>("resolve", { path: DOC })).serial,
      request: setTitle("Doc, never"),
      description: DESCRIPTION,
    });
    expect(refused?.kind).toBe("notExpert");
  });
});
