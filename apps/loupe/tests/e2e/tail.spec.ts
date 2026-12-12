// Acceptance test of the live tail in the window, through tauri-driver.
// The test serves the fixture store of the zoe-loupe tests with `zoe serve`
// and its admin port, and connects to it in the connect dialog with the
// admin address. The tail then shows each commit of the feed after the tid
// of the connect. The test commits edits through the editor of expert
// mode. The tail scrolls to each new commit. A pause holds the tail: a
// commit during the pause shows only after the resume. A filter on a class
// hides the commits of the other classes.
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
 * Serve `store` with `zoe serve` and an admin port, both on free ports of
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

  before(async () => {
    let address: string;
    let admin: string;
    [server, address, admin] = await serve(fixtureStore());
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
    server.kill("SIGTERM");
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
});
