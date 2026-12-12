// Acceptance test of create and delete in the window, through
// tauri-driver. The test opens the fixture store of the zoe-loupe tests
// and goes to a document. The pane has no operations until the operator
// switches expert mode on. Then the test creates an object with the empty
// state of the form, which the document refers to under a new attribute:
// the plan dialog shows the new object and the new record of the
// document, and the commit writes both.
// When the index of inbound references is current again, the test deletes
// the new object from the pane of the object: the plan dialog shows that
// the delete leaves no garbage, and the pane then shows the document
// without the attribute. A delete of an object that another object refers
// to fails with `referenced`, and writes nothing.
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
const CREATE = "Add a note to the document";
const DELETE = "Remove the note";

/** An object as the IPC commands return it. */
interface LoupeObject {
  oid: string;
  serial: string;
  state: Record<string, unknown>;
  references: { oid: string; at: string }[];
}

/** One revision of an object, newest first. */
interface Revision {
  tid: string;
  description: string;
}

/** The dry run of an operation. */
interface PlanDryRun {
  objects: { oid: string; action: string }[];
  garbage: string[] | null;
}

/** A failure of an IPC command. */
interface Failure {
  kind: string;
  sources?: string[];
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

/** Wait until the index of inbound references is at the last tid. */
async function indexReady(oid: string): Promise<void> {
  await browser.waitUntil(
    async () =>
      (await invoke<{ state: string }>("inbound", { oid })).state === "ready",
    { timeout: 30_000, timeoutMsg: "the index job did not end" },
  );
}

/**
 * Return the element of the operations panel with the test id `id`,
 * scrolled to the middle of the pane. The panel is below the state and
 * the editor, out of view.
 */
async function panel(id: string) {
  const element = $(`[data-testid="${id}"]`);
  await element.scrollIntoView({ block: "center" });
  return element;
}

describe("create and delete", () => {
  let doc: LoupeObject;
  let note: string;

  before(async () => {
    const store = fixtureStore();
    await $('[data-testid="folder-path"]').setValue(store);
    await $('[data-testid="open-folder"]').click();
    await $('[data-testid="object-path"]').setValue(DOC);
    await browser.keys("Enter");
    doc = await invoke<LoupeObject>("resolve", { path: DOC });
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
  });

  it("has no operations before expert mode", async () => {
    await expect($('[data-testid="operations"]')).not.toBeExisting();
    const refused = await failure("plan_dry_run", {
      operation: {
        op: "create",
        class: "app.content.Document",
        state: { type: "dict", value: [] },
        link: null,
      },
    });
    expect(refused?.kind).toBe("notExpert");
  });

  it("creates an object that the document refers to", async () => {
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="operations"]')).toBeDisplayed();
    await (await panel("crud-class")).setValue("app.content.Document");
    // The state field holds an empty dict at the start: the test keeps it.
    await expect(await panel("crud-state")).toHaveValue(
      expect.stringContaining('"dict"'),
    );
    await (await panel("crud-here-text")).setValue("/note");
    await (await panel("crud-review")).click();
    const dialog = $('[data-testid="plan-dialog"]');
    await expect(dialog).toBeDisplayed();
    await expect(dialog.$('[data-testid="plan-created"]')).toBeDisplayed();
    await expect(
      dialog.$$('[data-testid="plan-objects"] details'),
    ).toBeElementsArrayOfSize(2);
    await expect(dialog.$('[data-testid="plan-confirm"]')).toBeDisabled();
    await dialog.$('[data-testid="plan-description"]').setValue(CREATE);
    await dialog.$('[data-testid="plan-confirm"]').click();
    await expect(dialog).not.toBeExisting();

    const after = await invoke<LoupeObject>("resolve", { path: DOC });
    const reference = after.references.find(({ at }) => at === "/note");
    expect(reference).toBeDefined();
    note = reference!.oid;
    const created = await invoke<LoupeObject>("object", { oid: note });
    expect(created.state).toEqual({});
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history[0].description).toContain(CREATE);
    await expect($('[data-testid="folder-badge"]')).toHaveAttribute(
      "data-writer",
      "true",
    );
  });

  it("refuses the delete of an object that the document refers to", async () => {
    await indexReady(doc.oid);
    const current = await invoke<LoupeObject>("object", { oid: note });
    const refused = await failure("plan_dry_run", {
      operation: {
        op: "delete",
        oid: note,
        serial: current.serial,
        link: null,
        removal: "delete",
      },
    });
    expect(refused?.kind).toBe("referenced");
    expect(refused?.sources).toEqual([doc.oid]);
  });

  it("deletes the new object and its reference", async () => {
    await indexReady(doc.oid);
    const container = await invoke<LoupeObject>("resolve", { path: DOC });
    const dry = await invoke<PlanDryRun>("plan_dry_run", {
      operation: {
        op: "delete",
        oid: note,
        serial: (await invoke<LoupeObject>("object", { oid: note })).serial,
        link: {
          container: container.oid,
          serial: container.serial,
          place: { kind: "attribute", at: "/note" },
        },
        removal: "delete",
      },
    });
    expect(dry.garbage).toEqual([]);
    expect(dry.objects).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ oid: note, action: "delete" }),
        expect.objectContaining({ oid: container.oid, action: "update" }),
      ]),
    );

    // Follow the outbound reference of the document to the new object,
    // then delete it from its pane. The second list is of the inbound
    // references.
    const reference = $$(".references")[0].$("button*=/note");
    await reference.scrollIntoView({ block: "center" });
    await reference.click();
    await expect($('[data-testid="object-oid"]')).toHaveText(note);
    await (await panel("crud-kind")).selectByAttribute("value", "delete");
    await (await panel("crud-from")).setValue(container.oid);
    await (await panel("crud-from-place-text")).setValue("/note");
    await (await panel("crud-removal")).selectByAttribute("value", "delete");
    await (await panel("crud-review")).click();
    const dialog = $('[data-testid="plan-dialog"]');
    await expect(dialog).toBeDisplayed();
    await expect(dialog.$('[data-testid="plan-garbage"]')).toBeDisplayed();
    await dialog.$('[data-testid="plan-description"]').setValue(DELETE);
    await dialog.$('[data-testid="plan-confirm"]').click();
    await expect(dialog).not.toBeExisting();

    // The pane shows the container of the deleted object.
    await expect($('[data-testid="object-oid"]')).toHaveText(container.oid);
    const after = await invoke<LoupeObject>("resolve", { path: DOC });
    expect(after.references.find(({ at }) => at === "/note")).toBeUndefined();
    const gone = await failure("object", { oid: note });
    expect(gone?.kind).toBe("noRecord");
  });
});
