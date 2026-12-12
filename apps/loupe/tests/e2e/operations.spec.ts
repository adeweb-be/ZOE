// Acceptance test of the operations screen in the window, through
// tauri-driver. The test opens the store of the operations tests of
// zoe-loupe: the fixture store with one dangling reference. It opens each
// panel of the operations screen, runs the integrity panel, and jumps from
// the finding of the dangling reference to its source object. Then it
// runs the dry run of pack, and the pack asks for its typed confirmation:
// the confirm button stays disabled until the operator types the word.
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

/** The panels of the operations screen. */
const PANELS = [
  "integrity",
  "scrub",
  "pack",
  "backup",
  "fork",
  "rename",
  "export",
];

/** A dangling reference of the report of `verify`. */
interface Dangling {
  oid: string;
  tid: string;
  missing: string;
}

/** The report of `verify`, as the integrity panel gets it. */
interface Integrity {
  references: Dangling[];
}

/** A failure of an IPC command. */
interface Failure {
  kind: string;
}

/** Write the store of the operations tests into a new directory. */
function operationsStore(): string {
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
      "operations",
      "--",
      "--exact",
      "the_operations_fixture_store_opens",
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

/** Show the panel `name` of the operations screen. */
async function showPanel(name: string): Promise<void> {
  await $(`[data-testid="ops-tab"][data-panel="${name}"]`).click();
  await expect(
    $(`[data-testid="ops-panel"][data-panel="${name}"]`),
  ).toBeDisplayed();
}

describe("the operations screen", () => {
  before(async () => {
    const store = operationsStore();
    await $('[data-testid="folder-path"]').setValue(store);
    await $('[data-testid="open-folder"]').click();
    await expect($('[data-testid="folder-badge"]')).toBeDisplayed();
    await $('[data-testid="screen-operations"]').click();
  });

  it("opens each panel", async () => {
    for (const name of PANELS) {
      await showPanel(name);
    }
  });

  it("jumps from a verify finding to its object", async () => {
    const report = await invoke<Integrity>("integrity");
    expect(report.references).toHaveLength(1);
    const source = report.references[0].oid;

    await showPanel("integrity");
    await $('[data-testid="integrity-run"]').click();
    const finding = $(
      '[data-testid="integrity-finding"][data-kind="references"]',
    );
    await expect(finding).toBeDisplayed();
    await expect(finding).toHaveAttribute("data-oid", source);
    await finding.$('[data-testid="integrity-jump"]').click();

    await expect($('[data-testid="object-oid"]')).toHaveText(
      expect.stringContaining(source),
    );
    await $('[data-testid="screen-operations"]').click();
  });

  it("asks for the confirmation of a pack", async () => {
    await showPanel("pack");
    await $('[data-testid="pack-preview"]').click();
    await expect($('[data-testid="pack-treemap"]')).toBeDisplayed();
    await expect($('[data-testid="pack-records"]')).toHaveText(
      expect.stringMatching(/\d/),
    );

    // Without expert mode the panel has no pack, and the command refuses.
    await expect($('[data-testid="pack-run"]')).not.toBeExisting();
    const refused = await failure("pack", {
      tid: null,
      retention: 0,
      confirm: "pack",
    });
    expect(refused?.kind).toBe("notExpert");

    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    await $('[data-testid="pack-run"]').click();
    const dialog = $('[data-testid="confirm-dialog"]');
    await expect(dialog).toBeDisplayed();
    const confirm = dialog.$('[data-testid="confirm-ok"]');
    await expect(confirm).toBeDisabled();
    await dialog.$('[data-testid="confirm-word"]').setValue("pac");
    await expect(confirm).toBeDisabled();
    await dialog.$('[data-testid="confirm-word"]').setValue("pack");
    await expect(confirm).toBeEnabled();
    await confirm.click();
    await expect(dialog).not.toBeExisting();

    await expect($('[data-testid="pack-done"]')).toBeDisplayed();
    await expect($('[data-testid="folder-badge"]')).toHaveAttribute(
      "data-writer",
      "true",
    );
    await expect($$('[data-testid="ops-error"]')).toBeElementsArrayOfSize(0);
  });
});
