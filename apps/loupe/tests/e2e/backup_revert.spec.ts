// Acceptance test of the backup panel after a revert of a pack, in the
// window, through tauri-driver. The test opens the store of the operations
// tests of zoe-loupe. A chain of dumps starts after a pack, and the revert
// of the pack makes the chain incomplete. The pack panel says that the next
// backup needs a new directory. The backup panel shows the count of the
// records that the dumps lack, and does not say that the dumps give the
// store back.
//
// The test needs the built app, tauri-driver and WebKitWebDriver.

import { execFileSync } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { $, browser, expect } from "@wdio/globals";

const REPO = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../../..",
);

/** The comparison of the dumps, as the backup panel gets it. */
interface BackupState {
  differences: string[];
  missing: number;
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

/** Return the comparison of the dumps in `dir` with the open store. */
async function verifyBackup(dir: string): Promise<BackupState> {
  return (await browser.execute(
    (dir: string) =>
      (window as any).__TAURI_INTERNALS__.invoke("verify_backup", { dir }),
    dir,
  )) as BackupState;
}

/** Show the panel `name` of the operations screen. */
async function showPanel(name: string): Promise<void> {
  await $(`[data-testid="ops-tab"][data-panel="${name}"]`).click();
  await expect(
    $(`[data-testid="ops-panel"][data-panel="${name}"]`),
  ).toBeDisplayed();
}

/** Type `word` in the dialog of a typed confirmation, and confirm. */
async function confirmWith(word: string): Promise<void> {
  const dialog = $('[data-testid="confirm-dialog"]');
  await expect(dialog).toBeDisplayed();
  await dialog.$('[data-testid="confirm-word"]').setValue(word);
  await dialog.$('[data-testid="confirm-ok"]').click();
  await expect(dialog).not.toBeExisting();
}

describe("the backup panel after a revert of a pack", () => {
  const dumps = mkdtempSync(path.join(tmpdir(), "loupe-e2e-dumps-"));

  before(async () => {
    const store = operationsStore();
    await $('[data-testid="folder-path"]').setValue(store);
    await $('[data-testid="open-folder"]').click();
    await expect($('[data-testid="folder-badge"]')).toBeDisplayed();
    await $('[data-testid="screen-operations"]').click();
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
  });

  it("says that a chain after the pack gives the store back", async () => {
    await showPanel("pack");
    await $('[data-testid="pack-retention"]').setValue("1");
    await $('[data-testid="pack-preview"]').click();
    await $('[data-testid="pack-run"]').click();
    await confirmWith("pack");
    await expect($('[data-testid="pack-done"]')).toBeDisplayed();

    await showPanel("backup");
    await $('[data-testid="backup-dir"]').setValue(dumps);
    await $('[data-testid="backup-dump"]').click();
    await confirmWith("dump");
    await expect($('[data-testid="backup-dumped"]')).toBeDisplayed();
    await $('[data-testid="backup-verify"]').click();
    await expect($('[data-testid="backup-same"]')).toBeDisplayed();
    await expect($('[data-testid="backup-missing"]')).not.toBeExisting();
  });

  it("says after the revert that the chain needs a new directory", async () => {
    await showPanel("pack");
    await $('[data-testid="pack-revert"]').click();
    await confirmWith("revert");
    await expect($('[data-testid="revert-done"]')).toBeDisplayed();
    await expect($('[data-testid="revert-chain"]')).toHaveText(
      expect.stringContaining("needs a new directory"),
    );
  });

  it("counts the records that the chain lacks", async () => {
    const check = await verifyBackup(dumps);
    expect(check.differences).toHaveLength(0);
    expect(check.missing).toBeGreaterThan(0);

    await showPanel("backup");
    await $('[data-testid="backup-verify"]').click();
    await expect($('[data-testid="backup-missing"]')).toHaveText(
      expect.stringContaining(`: ${check.missing}. `),
    );
    await expect($('[data-testid="backup-same"]')).not.toBeExisting();
    await expect($('[data-testid="backup-difference"]')).not.toBeExisting();
    await expect($('[data-testid="ops-error"]')).not.toBeExisting();
  });
});
