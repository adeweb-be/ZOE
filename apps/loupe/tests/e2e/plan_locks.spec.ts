// Acceptance test of the locks of other clients in the plan dialog and in
// the preview of an undo, in the window, through tauri-driver. The test
// serves the fixture store of the zoe-loupe tests with `zoe serve` and its
// admin port, and connects to it in the connect dialog with the admin
// address. Another client, the case `holder_of_the_end_to_end_test` of
// `crates/zoe-server/tests/loupe_operations.rs`, votes a change of a
// document and holds its lock. The plan dialog of a create that the
// document refers to lists that lock with its holder, and so does the
// preview of the undo of a transaction that wrote the document.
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

describe("the locks of other clients in the plan dialog and the undo", () => {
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
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    await $('[data-testid="object-path"]').setValue(DOC);
    await browser.keys("Enter");
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
  });

  after(async () => {
    if (held) {
      held.stdin!.write("end\n");
      await lineOf(heldLines, "ended").catch(() => undefined);
      await stop(held, "SIGTERM");
    }
    await invoke("disconnect");
    await stop(server, "SIGTERM");
  });

  it("names the holder of a lock on the document in the plan dialog", async () => {
    // A create that the document refers to under a new attribute writes
    // the document.
    await (await panel("crud-class")).setValue("app.content.Document");
    await (await panel("crud-here-text")).setValue("/note");
    await (await panel("crud-review")).click();
    const dialog = $('[data-testid="plan-dialog"]');
    await expect(dialog).toBeDisplayed();
    const locks = dialog.$$('[data-testid="plan-lock"]');
    await expect(locks).toBeElementsArrayOfSize(1);
    await expect(locks[0]).toHaveAttribute("data-oid", doc.oid);
    await expect(locks[0]).toHaveText(expect.stringContaining("holder"));
    await expect(dialog.$('[data-testid="plan-lock-error"]')).not.toBeExisting();
    await dialog.$('[data-testid="plan-cancel"]').click();
    await expect(dialog).not.toBeExisting();
  });

  it("names the holder of a lock on the document in the preview of an undo", async () => {
    // The newest row of the history is the last transaction that wrote
    // the document.
    const undo = $$('[data-testid="history-undo"]')[0];
    await undo.scrollIntoView({ block: "center" });
    await undo.click();
    const dialog = $('[data-testid="undo-dialog"]');
    await expect(dialog).toBeDisplayed();
    const locks = dialog.$$('[data-testid="undo-lock"]');
    await expect(locks).toBeElementsArrayOfSize(1);
    await expect(locks[0]).toHaveAttribute("data-oid", doc.oid);
    await expect(locks[0]).toHaveText(expect.stringContaining("holder"));
    await dialog.$('[data-testid="undo-cancel"]').click();
    await expect(dialog).not.toBeExisting();
  });
});
