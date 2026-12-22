// Acceptance test of the result of a check in the backup panel, in the
// window, through tauri-driver. The test opens the store of the operations
// tests of zoe-loupe and writes a dump. The result of the check of the
// dumps names their directory. The panel drops the result when the
// operator types another directory, when a new dump ends, and when the
// pack panel packs the store.
//
// The test needs the built app, tauri-driver and WebKitWebDriver.

import { execFileSync } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { $, expect } from "@wdio/globals";

const REPO = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../../..",
);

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

describe("the result of a check in the backup panel", () => {
  const dumps = mkdtempSync(path.join(tmpdir(), "loupe-e2e-dumps-"));
  const other = mkdtempSync(path.join(tmpdir(), "loupe-e2e-dumps-"));

  /** Check the directory `dumps`, and wait for the result. */
  async function verify(): Promise<void> {
    await $('[data-testid="backup-verify"]').click();
    const result = $('[data-testid="backup-checked"]');
    await expect(result).toBeDisplayed();
    await expect(result).toHaveAttribute("data-dir", dumps);
    await expect(result).toHaveText(expect.stringContaining(dumps));
    await expect($('[data-testid="backup-same"]')).toBeDisplayed();
    await expect($('[data-testid="backup-vectors-left-out"]')).not.toBeExisting();
  }

  before(async () => {
    const store = operationsStore();
    await $('[data-testid="folder-path"]').setValue(store);
    await $('[data-testid="open-folder"]').click();
    await expect($('[data-testid="folder-badge"]')).toBeDisplayed();
    await $('[data-testid="screen-operations"]').click();
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();

    await showPanel("backup");
    await $('[data-testid="backup-dir"]').setValue(dumps);
    await $('[data-testid="backup-dump"]').click();
    await confirmWith("dump");
    await expect($('[data-testid="backup-dumped"]')).toBeDisplayed();
  });

  it("goes when the operator types another directory", async () => {
    await verify();
    await $('[data-testid="backup-dir"]').setValue(other);
    await expect($('[data-testid="backup-checked"]')).not.toBeExisting();
    await expect($('[data-testid="backup-same"]')).not.toBeExisting();

    // The field names the first directory again, and the result stays away
    // until the next check.
    await $('[data-testid="backup-dir"]').setValue(dumps);
    await expect($('[data-testid="backup-checked"]')).not.toBeExisting();
  });

  it("goes when a new dump ends", async () => {
    await verify();
    await $('[data-testid="backup-dump"]').click();
    await confirmWith("dump");
    await expect($('[data-testid="backup-dumped"]')).toBeDisplayed();
    await expect($('[data-testid="backup-checked"]')).not.toBeExisting();
  });

  it("goes when the pack panel packs the store", async () => {
    await verify();
    await showPanel("pack");
    await $('[data-testid="pack-preview"]').click();
    await $('[data-testid="pack-run"]').click();
    await confirmWith("pack");
    await expect($('[data-testid="pack-done"]')).toBeDisplayed();

    await showPanel("backup");
    await expect($('[data-testid="backup-checked"]')).not.toBeExisting();
    await expect($('[data-testid="ops-error"]')).not.toBeExisting();
  });
});
