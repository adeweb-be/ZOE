// Acceptance test of the live tail in the window, through tauri-driver.
// The test serves the fixture store of the zoe-loupe tests with `zoe serve`
// and its admin port, and connects to it in the connect dialog with the
// admin address. The tail then shows each commit of the feed after the tid
// of the connect. The test commits edits through the editor of expert
// mode. The tail scrolls to each new commit. A pause holds the tail: a
// commit during the pause shows only after the resume. A filter on a class
// hides the commits of the other classes. A restart of the server and a
// reconnect keep the tail and its commits.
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
const FOLDER = "/plone/folder";
const DOCUMENT_CLASS = "app.content.Document";

/** An object as the IPC commands return it. */
interface LoupeObject {
  oid: string;
  serial: string;
  class: string | null;
}

/** A commit of the tail, as `tail_since` returns it. */
interface TailCommit {
  seq: number;
  tid: string;
}

/** The commits of the tail and its number, as `tail_since` returns them. */
interface TailPage {
  number: number;
  commits: TailCommit[];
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

let built: string | null = null;

/** Build the `zoe` binary once, and return its path. */
function zoeBinary(): string {
  if (built !== null) {
    return built;
  }
  execFileSync(
    "cargo",
    ["build", "--locked", "--quiet", "--package", "zoe-server", "--bin", "zoe"],
    { cwd: REPO, stdio: "inherit" },
  );
  const target = process.env.CARGO_TARGET_DIR ?? path.join(REPO, "target");
  built = path.join(target, "debug", "zoe");
  return built;
}

/**
 * Serve `store` with `zoe serve` and an admin port, on `listen` and
 * `adminListen`, free ports of 127.0.0.1 by default. Return the process,
 * the address of its line `listening <address>` and the address of its
 * line `admin <address>`.
 */
async function serve(
  store: string,
  listen = "127.0.0.1:0",
  adminListen = "127.0.0.1:0",
): Promise<[ChildProcess, string, string]> {
  const server = spawn(
    zoeBinary(),
    ["serve", "--path", store, "--listen", listen, "--admin-listen", adminListen],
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
 * Commit a new title for the object at `objectPath` through the editor,
 * and return the tid of the commit.
 */
async function retitle(objectPath: string, title: string): Promise<string> {
  const found = await invoke<LoupeObject>("resolve", { path: objectPath });
  const done = await invoke<{ tid: string }>("commit", {
    oid: found.oid,
    serial: found.serial,
    request: {
      kind: "update",
      edits: [{ op: "set", at: "/title", value: { type: "str", value: title } }],
    },
    description: `Retitle ${objectPath}`,
  });
  return done.tid;
}

/** The row of the tail that shows the commit `tid`. */
function row(tid: string) {
  return $(`[data-testid="tail-row"][data-tid="${tid}"]`);
}

describe("live tail", () => {
  let server: ChildProcess;
  let store: string;
  let address: string;
  let admin: string;

  before(async () => {
    store = fixtureStore();
    [server, address, admin] = await serve(store);
    await $('[data-testid="mode-server"]').click();
    await $('[data-testid="server-address"]').setValue(address);
    await $('[data-testid="server-admin"]').setValue(admin);
    await $('[data-testid="connect"]').click();
    await $('[data-testid="connection-badge"]').waitForDisplayed();
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    await $('[data-testid="screen-tail"]').click();
    await expect($('[data-testid="tail-state"]')).toHaveAttribute(
      "data-status",
      "following",
    );
  });

  after(async () => {
    await invoke("disconnect");
    await stop(server, "SIGTERM");
  });

  it("scrolls on a commit", async () => {
    const doc = await invoke<LoupeObject>("resolve", { path: DOC });
    expect(doc.class).toBe(DOCUMENT_CLASS);
    let last = "";
    for (let i = 0; i < 40; i++) {
      last = await retitle(DOC, `Doc, tail ${i}`);
    }
    await row(last).waitForExist();
    await expect(row(last)).toBeDisplayedInViewport();
    await expect(row(last)).toHaveText(expect.stringContaining(doc.oid));
    // Forty rows are higher than the list, so the list scrolled down to
    // the newest one.
    const scrolled = await browser.execute(
      () => document.querySelector('[data-testid="tail-list"]')!.scrollTop,
    );
    expect(scrolled).toBeGreaterThan(0);
  });

  it("holds the tail during a pause", async () => {
    await $('[data-testid="tail-pause"]').click();
    await expect($('[data-testid="tail-state"]')).toHaveAttribute(
      "data-status",
      "paused",
    );
    const held = await retitle(DOC, "Doc, during the pause");
    // The pause closed the stream before the commit, so the tail holds no
    // row of it.
    const since = await invoke<{ commits: TailCommit[] }>("tail_since", {
      seq: 0,
    });
    expect(since.commits.map((commit) => commit.tid)).not.toContain(held);
    await expect(row(held)).not.toBeExisting();

    await $('[data-testid="tail-resume"]').click();
    await row(held).waitForDisplayed();
    await expect($('[data-testid="tail-state"]')).toHaveAttribute(
      "data-status",
      "following",
    );
    const after = await invoke<{ commits: TailCommit[] }>("tail_since", {
      seq: 0,
    });
    const tids = after.commits.map((commit) => commit.tid);
    expect(tids.filter((tid) => tid === held)).toHaveLength(1);
  });

  it("hides a class with a filter", async () => {
    const folder = await invoke<LoupeObject>("resolve", { path: FOLDER });
    expect(folder.class).not.toBe(DOCUMENT_CLASS);
    const ofFolder = await retitle(FOLDER, "Folder, in the tail");
    const ofDoc = await retitle(DOC, "Doc, after the folder");
    await row(ofDoc).waitForDisplayed();
    await expect(row(ofFolder)).toBeDisplayed();

    await $('[data-testid="tail-filter-class"]').setValue(DOCUMENT_CLASS);
    await expect(row(ofFolder)).not.toBeExisting();
    await expect(row(ofDoc)).toBeDisplayed();

    // A text that both classes hold shows both again.
    await $('[data-testid="tail-filter-class"]').setValue("app.content.");
    await expect(row(ofFolder)).toBeDisplayed();
    await expect(row(ofDoc)).toBeDisplayed();
  });

  it("keeps the tail through a restart of the server and a reconnect", async () => {
    const before = await invoke<TailPage>("tail_since", { seq: 0 });
    const held = before.commits.map((commit) => commit.tid);
    const last = held[held.length - 1];

    // A kill stops the server as a crash does. The next start repairs the
    // store, on the same ports.
    await stop(server, "SIGKILL");
    await $('[data-testid="connection-lost"]').waitForDisplayed();
    [server] = await serve(store, address, admin);
    await $('[data-testid="reconnect"]').click();
    await $('[data-testid="connection-lost"]').waitForDisplayed({
      reverse: true,
    });
    // The reconnect keeps the tail, so its rows stay.
    await expect(row(last)).toBeExisting();

    // A new connection starts with expert mode off.
    await $('[data-testid="expert"]').click();
    await expect($('[data-testid="expert"]')).toBeSelected();
    const next = await retitle(DOC, "Doc, after the restart");
    // The tail connects again by itself, after a wait of at most 10
    // seconds, and reads the commits after its last one.
    await row(next).waitForExist({ timeout: 60_000 });

    const after = await invoke<TailPage>("tail_since", { seq: 0 });
    expect(after.number).toBe(before.number);
    const tids = after.commits.map((commit) => commit.tid);
    expect(tids.slice(0, held.length)).toEqual(held);
    expect(tids.filter((tid) => tid === next)).toHaveLength(1);
    expect(after.commits.map((commit) => commit.seq)).toEqual(
      tids.map((_, at) => at + 1),
    );
  });
});
