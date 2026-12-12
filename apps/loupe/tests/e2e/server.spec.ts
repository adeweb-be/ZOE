// Acceptance test of server mode in the window, through tauri-driver. The
// test serves the fixture store of the zoe-loupe tests with `zoe serve`,
// connects to it in the connect dialog, sees the badge of the connection,
// browses to a document by its path, switches "as of" to an older tid and
// sees the older value, then switches back.
//
// The test needs the built app, tauri-driver, WebKitWebDriver and cargo,
// which builds the `zoe` binary.

import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import { $, browser, expect } from "@wdio/globals";

const REPO = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../../..",
);
const DOC = "/plone/folder/doc";

/** An object as the IPC commands return it. */
interface LoupeObject {
  oid: string;
  serial: string;
  state: Record<string, unknown>;
}

/** One revision of an object, newest first. */
interface Revision {
  tid: string;
  description: string;
}

/** The state of the connection, as `connection` returns it. */
interface Connection {
  address: string;
  storage: string;
  tls: boolean;
  readOnly: boolean;
  connected: boolean;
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
 * Serve `store` with `zoe serve` on a free port of 127.0.0.1. Return the
 * process and the address of its line `listening <address>`.
 */
async function serve(store: string): Promise<[ChildProcess, string]> {
  const server = spawn(
    zoeBinary(),
    ["serve", "--path", store, "--listen", "127.0.0.1:0"],
    { stdio: ["ignore", "pipe", "inherit"] },
  );
  // stdout carries only the line `listening <address>`.
  for await (const line of createInterface({ input: server.stdout! })) {
    if (line.startsWith("listening ")) {
      return [server, line.slice("listening ".length)];
    }
  }
  throw new Error("zoe serve stopped before it listened");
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

/** Type a tid into the "as of" switch, or nothing for the latest tid. */
async function asOf(tid: string): Promise<void> {
  const input = $('[data-testid="as-of"]');
  await input.clearValue();
  if (tid) {
    await input.setValue(tid);
  }
  await browser.keys("Enter");
}

describe("server mode", () => {
  let server: ChildProcess;
  let address: string;
  let doc: LoupeObject;

  before(async () => {
    [server, address] = await serve(fixtureStore());
    await $('[data-testid="mode-server"]').click();
    await $('[data-testid="server-address"]').setValue(address);
    await $('[data-testid="connect"]').click();
    await $('[data-testid="connection-badge"]').waitForDisplayed();
  });

  after(async () => {
    await invoke("disconnect");
    server.kill("SIGTERM");
  });

  it("shows that the connection is read-write", async () => {
    await expect($('[data-testid="connection-badge"]')).toHaveText(
      "read-write",
    );
    const state = await invoke<Connection>("connection");
    expect(state).toEqual({
      address,
      storage: "1",
      tls: false,
      readOnly: false,
      connected: true,
    });
  });

  it("browses to an object by its path", async () => {
    await $('[data-testid="object-path"]').setValue(DOC);
    await browser.keys("Enter");
    doc = await invoke<LoupeObject>("resolve", { path: DOC });
    await expect($('[data-testid="object-oid"]')).toHaveText(doc.oid);
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
    await expect($('[data-testid="object-state"]')).toHaveText(
      expect.stringContaining("Doc, second"),
    );
  });

  it("shows an older value as of an older tid", async () => {
    const history = await invoke<Revision[]>("history", { oid: doc.oid });
    expect(history.map((r) => r.description)).toEqual([
      "annotate the document",
      "edit the document",
      "create the site",
    ]);
    const first = history[2].tid;
    await asOf(first);
    await expect($('[data-testid="object-serial"]')).toHaveText(first);
    await expect($('[data-testid="object-state"]')).toHaveText(
      expect.stringContaining("Doc, first"),
    );

    await asOf("");
    await expect($('[data-testid="object-serial"]')).toHaveText(doc.serial);
    await expect($('[data-testid="object-state"]')).toHaveText(
      expect.stringContaining("Doc, second"),
    );
    await expect($('[data-testid="connection-badge"]')).toHaveText(
      "read-write",
    );
  });
});
