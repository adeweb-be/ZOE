// Acceptance test of the operations screen of a server in the window,
// through tauri-driver. The test serves the fixture store of the zoe-loupe
// tests with `zoe serve` and its admin port, and connects to it in the
// connect dialog with the admin address. Another client, the case
// `holder_of_the_end_to_end_test` of `crates/zoe-server/tests/
// loupe_operations.rs`, votes a change of a document and holds its lock.
// The screen lists the connected clients and the lock table, with the
// holder; the dry run of an edit of the document names the holder; the
// store bytes, the quota and the last scrub show from `/metrics`. Without
// expert mode, the screen shows no control that writes. In expert mode, a
// pack and a drain need their typed word, and after a resume the window
// connects again.
//
// The test needs the built app, tauri-driver, WebKitWebDriver and cargo,
// which builds the `zoe` binary and the test of the holder.

import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface, type Interface } from "node:readline";
import { fileURLToPath } from "node:url";

import { $, $$, browser, expect } from "@wdio/globals";

const REPO = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../../..",
);
const DOC = "/plone/folder/doc";

/** An object as the IPC commands return it. */
interface LoupeObject {
  oid: string;
  serial: string;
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

/** Build the `zoe` binary, and return its path. */
function zoeBinary(): string {
  execFileSync(
    "cargo",
    ["build", "--locked", "--quiet", "--package", "zoe-server", "--bin", "zoe"],
    { cwd: REPO, stdio: "inherit" },
  );
  const target = process.env.CARGO_TARGET_DIR ?? path.join(REPO, "target");
  return path.join(target, "debug", "zoe");
}

/**
 * Serve `store` with `zoe serve` and an admin port, on free ports of
 * 127.0.0.1. Return the process, the address of its line `listening
 * <address>` and the address of its line `admin <address>`.
 */
async function serve(store: string): Promise<[ChildProcess, string, string]> {
  const server = spawn(
    zoeBinary(),
    [
      "serve",
      "--path",
      store,
      "--listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
    ],
    { stdio: ["ignore", "pipe", "inherit"] },
  );
  // stdout carries the line `admin <address>`, then `listening <address>`.
  let admin = "";
  for await (const line of createInterface({ input: server.stdout! })) {
    if (line.startsWith("admin ")) {
      admin = line.slice("admin ".length);
    } else if (line.startsWith("listening ")) {
      return [server, line.slice("listening ".length), admin];
    }
  }
  throw new Error("zoe serve stopped before it listened");
}

/**
 * Wait for the line `wanted` of `lines`. The wait listens to the events
 * of the interface, because a loop of `for await` that stops early closes
 * the interface, and a later wait would then see no line.
 */
async function lineOf(lines: Interface, wanted: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const onLine = (line: string) => {
      if (line.trim() === wanted) {
        stopListening();
        resolve();
      }
    };
    const onClose = () => {
      stopListening();
      reject(new Error(`the holder ended before the line ${wanted}`));
    };
    const stopListening = () => {
      lines.off("line", onLine);
      lines.off("close", onClose);
    };
    lines.on("line", onLine);
    lines.on("close", onClose);
  });
}

/**
 * Start the holder: a client of `address` that votes a change of `oid`
 * and holds its lock until a line on its stdin. Return the process and
 * the lines of its stdout, after its line `voted`.
 */
async function holder(
  address: string,
  oid: string,
): Promise<[ChildProcess, Interface]> {
  const child = spawn(
    "cargo",
    [
      "test",
      "--locked",
      "--quiet",
      "--package",
      "zoe-server",
      "--test",
      "loupe_operations",
      "--",
      "--exact",
      "holder_of_the_end_to_end_test",
      "--nocapture",
    ],
    {
      cwd: REPO,
      env: {
        ...process.env,
        ZOE_LOUPE_HOLDER: address,
        ZOE_LOUPE_HOLDER_OID: oid,
      },
      stdio: ["pipe", "pipe", "inherit"],
    },
  );
  const lines = createInterface({ input: child.stdout! });
  await lineOf(lines, "voted");
  return [child, lines];
}

/** Send `signal` to `child`, and wait until it exits. */
async function stop(child: ChildProcess, signal: NodeJS.Signals): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = new Promise((resolve) => child.once("exit", resolve));
  child.kill(signal);
  await exited;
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

/** Show the panel `name` of the operations screen. */
async function panel(name: string) {
  await $('[data-testid="screen-operations"]').click();
  await $(`[data-testid="ops-tab"][data-panel="${name}"]`).click();
  const shown = $(`[data-testid="ops-panel"][data-panel="${name}"]`);
  await expect(shown).toBeDisplayed();
  return shown;
}

/** Type `word` in the dialog of a typed confirmation, and confirm. */
async function confirmWith(word: string): Promise<void> {
  const dialog = $('[data-testid="confirm-dialog"]');
  await expect(dialog).toBeDisplayed();
  const confirm = dialog.$('[data-testid="confirm-ok"]');
  await expect(confirm).toBeDisabled();
  await dialog.$('[data-testid="confirm-word"]').setValue(word);
  await expect(confirm).toBeEnabled();
  await confirm.click();
  await expect(dialog).not.toBeExisting();
}

describe("the operations screen of a server", () => {
  let server: ChildProcess;
  let held: ChildProcess;
  let heldLines: Interface;
  let doc: LoupeObject;

  before(async () => {
    const store = fixtureStore();
    let address: string;
    let admin: string;
    [server, address, admin] = await serve(store);
    await $('[data-testid="mode-server"]').click();
    await $('[data-testid="server-address"]').setValue(address);
    await $('[data-testid="server-admin"]').setValue(admin);
    await $('[data-testid="connect"]').click();
    await $('[data-testid="connection-badge"]').waitForDisplayed();
    doc = await invoke<LoupeObject>("resolve", { path: DOC });
    [held, heldLines] = await holder(address, doc.oid);
  });

  after(async () => {
    if (held) {
      await stop(held, "SIGTERM");
    }
    await invoke("disconnect");
    await stop(server, "SIGTERM");
  });

  it("lists the connected clients and the lock table", async () => {
    const clients = await panel("clients");
    await clients.$('[data-testid="ops-refresh"]').click();
    const holderRow = clients.$('[data-testid="server-client"][data-client="holder"]');
    await holderRow.waitForDisplayed();
    await expect(holderRow).toHaveAttribute("data-state", "voted");
    await expect(
      clients.$('[data-testid="server-client"][data-client="loupe"]'),
    ).toBeDisplayed();

    const locks = await panel("locks");
    await locks.$('[data-testid="ops-refresh"]').click();
    const lock = locks.$(`[data-testid="server-lock"][data-oid="${doc.oid}"]`);
    await lock.waitForDisplayed();
    await expect(lock).toHaveText(expect.stringContaining("holder"));
    await expect(lock).toHaveAttribute("data-mode", "exclusive");
  });

  it("shows the store bytes, the quota, the last scrub and the mode", async () => {
    const state = await panel("maintenance");
    await state.$('[data-testid="ops-refresh"]').click();
    await expect(state.$('[data-testid="server-state"]')).toHaveAttribute(
      "data-state",
      "serving",
    );
    await expect(state.$('[data-testid="server-store-bytes"]')).toBeDisplayed();
    await expect(state.$('[data-testid="server-quota"]')).toBeDisplayed();
    await expect(state.$('[data-testid="server-scrub"]')).toBeDisplayed();
  });

  it("shows no control that writes without expert mode", async () => {
    await expect($('[data-testid="expert"]')).not.toBeSelected();
    await panel("maintenance");
    await expect($('[data-testid="server-drain"]')).not.toBeExisting();
    await expect($('[data-testid="server-resume"]')).not.toBeExisting();
    await panel("pack");
    await expect($('[data-testid="server-pack"]')).not.toBeExisting();
    const refused = await browser.execute(() =>
      (window as any).__TAURI_INTERNALS__
        .invoke("server_pack", { confirm: "pack", days: 0 })
        .then(
          () => null,
          (failure: { kind: string }) => failure.kind,
        ),
    );
    expect(refused).toBe("notExpert");
  });

  it("names the holder of a lock in the dry run of an edit", async () => {
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    await $('[data-testid="screen-browser"]').click();
    await $('[data-testid="object-path"]').setValue(DOC);
    await browser.keys("Enter");
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
    await $('[data-testid="edit-at"]').setValue("/title");
    await $('[data-testid="edit-read"]').click();
    await $('[data-testid="edit-value"]').setValue("Doc, locked");
    await $('[data-testid="edit-push"]').click();
    await $('[data-testid="edit-review"]').click();
    const dialog = $('[data-testid="commit-dialog"]');
    await expect(dialog).toBeDisplayed();
    const locks = dialog.$$('[data-testid="dry-lock"]');
    await expect(locks).toBeElementsArrayOfSize(1);
    await expect(locks[0]).toHaveText(expect.stringContaining("holder"));
    await dialog.$('[data-testid="commit-cancel"]').click();
    await expect(dialog).not.toBeExisting();
  });

  it("shows no lock after the holder ends", async () => {
    held.stdin!.write("end\n");
    await lineOf(heldLines, "ended");
    const locks = await panel("locks");
    await locks.$('[data-testid="ops-refresh"]').click();
    await expect(locks.$('[data-testid="server-locks-empty"]')).toBeDisplayed();
    await expect($$('[data-testid="server-lock"]')).toBeElementsArrayOfSize(0);
  });

  it("packs with the typed word", async () => {
    const pack = await panel("pack");
    await pack.$('[data-testid="server-pack"]').click();
    await confirmWith("pack");
    await expect(pack.$('[data-testid="server-packed"]')).toBeDisplayed();
  });

  it("drains and resumes with the typed words, then connects again", async () => {
    const state = await panel("maintenance");
    await state.$('[data-testid="server-drain"]').click();
    await confirmWith("drain");
    await expect(state.$('[data-testid="server-state"]')).toHaveAttribute(
      "data-state",
      "drained",
    );
    // The drain closes the connection of the window.
    await $('[data-testid="connection-lost"]').waitForDisplayed();

    await state.$('[data-testid="server-resume"]').click();
    await confirmWith("resume");
    // The window connects again by itself.
    await $('[data-testid="connection-lost"]').waitForDisplayed({
      reverse: true,
    });
    await $('[data-testid="connection-badge"]').waitForDisplayed();
    const again = await panel("maintenance");
    await again.$('[data-testid="ops-refresh"]').click();
    await expect(again.$('[data-testid="server-state"]')).toHaveAttribute(
      "data-state",
      "serving",
    );
    // A new connection starts with expert mode off.
    await expect($('[data-testid="expert"]')).not.toBeSelected();
  });
});
