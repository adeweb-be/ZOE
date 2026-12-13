// The operations screen of a server: the connected clients, the lock
// table, the maintenance mode with the gauges of the store, and the pack.
// The reads go to the admin port of the server, for the storage of the
// connection. The pack, the drain and the resume need a connection that
// is not read-only, expert mode and a typed confirmation. Without them,
// the screen shows no control that writes.

import { useState } from "react";

import {
  type ServerClient,
  type ServerLock,
  type ServerState,
  serverClients,
  serverDrain,
  serverLocks,
  serverPack,
  serverResume,
  serverState,
} from "../api";
import { type MessageKey, t } from "../i18n";
import { formatBytes, formatTime } from "../size";
import { Confirm, Failed, OidLink, Panels, useCall } from "./common";

/** The panels, in the order of their tabs, with their titles. */
const PANELS = [
  ["clients", "ops.panel.clients"],
  ["locks", "ops.panel.locks"],
  ["maintenance", "ops.panel.maintenance"],
  ["pack", "ops.panel.pack"],
] as const satisfies readonly (readonly [string, MessageKey])[];

/** A panel of the screen. */
type Panel = (typeof PANELS)[number][0];

interface Props {
  /** True when the window connected with the admin address. */
  admin: boolean;
  /** True when the server registered the connection read-only. */
  readOnly: boolean;
  expert: boolean;
  /** Show the object `oid` in the object browser. */
  onShow: (oid: string) => void;
  /** Show the store after a pack. */
  onPacked: () => void;
  /** Connect again after a resume, when the drain closed the connection. */
  onResumed: () => void;
  onError: (failure: unknown) => void;
}

export function ServerScreen({
  admin,
  readOnly,
  expert,
  onShow,
  onPacked,
  onResumed,
  onError,
}: Props) {
  // A read-only connection never writes, whatever the switch.
  const writes = expert && !readOnly;
  const content = (name: Panel) => {
    if (!admin && name !== "pack") {
      return <p className="note">{t("ops.server.noAdmin")}</p>;
    }
    switch (name) {
      case "clients":
        return <ClientsPanel onError={onError} />;
      case "locks":
        return <LocksPanel onShow={onShow} onError={onError} />;
      case "maintenance":
        return (
          <MaintenancePanel
            readOnly={readOnly}
            writes={writes}
            onResumed={onResumed}
            onError={onError}
          />
        );
      case "pack":
        return (
          <PackPanel
            readOnly={readOnly}
            writes={writes}
            onPacked={onPacked}
            onError={onError}
          />
        );
    }
  };
  return <Panels panels={PANELS} content={content} />;
}

/** Write a time in seconds since the Unix epoch in UTC. */
function epochTime(seconds: number): string {
  return formatTime(seconds * 1000);
}

/** Write a duration in seconds, with one decimal. */
function seconds(value: number): string {
  return t("ops.server.seconds", { seconds: value.toFixed(1) });
}

/** The button that reads a panel again. */
function Refresh({ running, onClick }: { running: boolean; onClick: () => void }) {
  return (
    <div className="edit-row">
      <button type="button" data-testid="ops-refresh" disabled={running} onClick={onClick}>
        {t("ops.server.refresh")}
      </button>
    </div>
  );
}

/** The connected clients of the storage, each with its open transaction. */
function ClientsPanel({ onError }: { onError: (failure: unknown) => void }) {
  const read = useCall<ServerClient[]>(onError);
  const clients = read.result;
  return (
    <>
      <p className="note">{t("ops.server.clientsIntro")}</p>
      <Refresh running={read.running} onClick={() => void read.run(serverClients)} />
      <Failed failure={read.failure} />
      {clients &&
        (clients.length === 0 ? (
          <p data-testid="server-clients-empty">{t("ops.server.noClient")}</p>
        ) : (
          <table className="sizes">
            <thead>
              <tr>
                <th>{t("ops.server.connection")}</th>
                <th>{t("ops.server.client")}</th>
                <th>{t("ops.server.address")}</th>
                <th>{t("ops.server.mode")}</th>
                <th>{t("ops.server.connected")}</th>
                <th>{t("ops.server.transaction")}</th>
              </tr>
            </thead>
            <tbody>
              {clients.map((client) => (
                <tr
                  key={client.connection}
                  data-testid="server-client"
                  data-client={client.client}
                  data-state={client.transaction?.state ?? "none"}
                >
                  <td>{client.connection}</td>
                  <td>{client.client}</td>
                  <td>{client.address ?? t("ops.none")}</td>
                  <td>
                    {t(client.readOnly ? "server.readOnly" : "server.readWrite")}
                  </td>
                  <td>{epochTime(client.connected)}</td>
                  <td>
                    {client.transaction
                      ? t("ops.server.open", {
                          state: t(STATES[client.transaction.state]),
                          since: epochTime(client.transaction.since),
                          age: seconds(client.transaction.age),
                        })
                      : t("ops.none")}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ))}
    </>
  );
}

/** The UI string of each state of a transaction. */
const STATES: Record<NonNullable<ServerClient["transaction"]>["state"], MessageKey> = {
  open: "ops.server.stateOpen",
  voting: "ops.server.stateVoting",
  voted: "ops.server.stateVoted",
};

/** The locks of the voted transactions, each with its holder. */
function LocksPanel({
  onShow,
  onError,
}: {
  onShow: (oid: string) => void;
  onError: (failure: unknown) => void;
}) {
  const read = useCall<ServerLock[]>(onError);
  const locks = read.result;
  return (
    <>
      <p className="note">{t("ops.server.locksIntro")}</p>
      <Refresh running={read.running} onClick={() => void read.run(serverLocks)} />
      <Failed failure={read.failure} />
      {locks &&
        (locks.length === 0 ? (
          <p data-testid="server-locks-empty">{t("ops.server.noLock")}</p>
        ) : (
          <table className="sizes">
            <thead>
              <tr>
                <th>{t("object.oid")}</th>
                <th>{t("ops.server.lockMode")}</th>
                <th>{t("ops.server.holder")}</th>
                <th>{t("ops.server.since")}</th>
              </tr>
            </thead>
            <tbody>
              {locks.map((lock) => (
                <tr
                  key={`${lock.oid} ${lock.connection}`}
                  data-testid="server-lock"
                  data-oid={lock.oid}
                  data-mode={lock.mode}
                >
                  <td>
                    <OidLink oid={lock.oid} testId="server-lock-oid" onShow={onShow} />
                  </td>
                  <td>{t(lock.mode === "shared" ? "ops.server.shared" : "ops.server.exclusive")}</td>
                  <td>
                    {t("ops.server.heldBy", {
                      client: lock.client,
                      connection: lock.connection,
                    })}
                  </td>
                  <td>
                    {t("ops.server.heldSince", {
                      since: epochTime(lock.since),
                      age: seconds(lock.age),
                    })}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ))}
    </>
  );
}

/** A write of the maintenance panel that waits for its typed word. */
type Asked = "drain" | "resume";

/**
 * The maintenance mode of the storage with the gauges of its store, and
 * the drain and the resume in expert mode.
 */
function MaintenancePanel({
  readOnly,
  writes,
  onResumed,
  onError,
}: {
  readOnly: boolean;
  writes: boolean;
  onResumed: () => void;
  onError: (failure: unknown) => void;
}) {
  const read = useCall<ServerState>(onError);
  const write = useCall<unknown>(onError);
  const [asked, setAsked] = useState<Asked | null>(null);
  const state = read.result;
  const metrics = state?.metrics;

  /** Run the drain or the resume, then read the mode again. */
  const run = async (asking: Asked, typed: string) => {
    setAsked(null);
    const reply = await write.run(() =>
      asking === "drain" ? serverDrain(typed) : serverResume(typed),
    );
    await read.run(serverState);
    if (reply !== null && asking === "resume") {
      onResumed();
    }
  };

  const gauge = (value: number | null | undefined, shown: (value: number) => string) =>
    value === null || value === undefined ? t("ops.server.unknown") : shown(value);

  return (
    <>
      <p className="note">{t("ops.server.maintenanceIntro")}</p>
      <Refresh running={read.running} onClick={() => void read.run(serverState)} />
      <Failed failure={read.failure} />
      {state && (
        <>
          <p data-testid="server-state" data-state={state.maintenance}>
            {t("ops.server.state", { state: t(MODES[state.maintenance]) })}
          </p>
          <p data-testid="server-store-bytes">
            {t("ops.server.storeBytes", {
              size: gauge(metrics?.storeBytes, formatBytes),
            })}
          </p>
          <p data-testid="server-quota">
            {metrics?.quotaBytes === 0
              ? t("ops.server.noQuota")
              : t("ops.server.quota", { size: gauge(metrics?.quotaBytes, formatBytes) })}
          </p>
          <p data-testid="server-scrub">
            {metrics?.scrubLastEnd === 0
              ? t("ops.server.noScrub")
              : t("ops.server.scrub", {
                  end: gauge(metrics?.scrubLastEnd, epochTime),
                  faults: gauge(metrics?.scrubFaults, String),
                })}
          </p>
        </>
      )}
      {writes ? (
        <div className="edit-row">
          <button
            type="button"
            data-testid="server-drain"
            disabled={write.running}
            onClick={() => setAsked("drain")}
          >
            {t("ops.server.drain")}
          </button>
          <button
            type="button"
            data-testid="server-resume"
            disabled={write.running}
            onClick={() => setAsked("resume")}
          >
            {t("ops.server.resume")}
          </button>
        </div>
      ) : (
        <p className="note">{t(readOnly ? "ops.server.readOnlyNote" : "ops.expertNote")}</p>
      )}
      {write.running && (
        <p className="note" role="status" data-testid="ops-running">
          {t("ops.running")}
        </p>
      )}
      <Failed failure={write.failure} />
      {asked && (
        <Confirm
          word={asked}
          title={t(asked === "drain" ? "ops.server.drainTitle" : "ops.server.resumeTitle")}
          onConfirm={(typed) => void run(asked, typed)}
          onClose={() => setAsked(null)}
        >
          <p>{t(asked === "drain" ? "ops.server.drainText" : "ops.server.resumeText")}</p>
        </Confirm>
      )}
    </>
  );
}

/** The UI string of each maintenance mode. */
const MODES: Record<ServerState["maintenance"], MessageKey> = {
  serving: "ops.server.serving",
  draining: "ops.server.draining",
  drained: "ops.server.drained",
};

/** The pack of the store through the connection, in expert mode. */
function PackPanel({
  readOnly,
  writes,
  onPacked,
  onError,
}: {
  readOnly: boolean;
  writes: boolean;
  onPacked: () => void;
  onError: (failure: unknown) => void;
}) {
  const write = useCall<true>(onError);
  const [days, setDays] = useState("0");
  const [asked, setAsked] = useState(false);
  const count = Number(days);
  const valid = days.trim() !== "" && Number.isFinite(count) && count >= 0;

  const run = async (typed: string) => {
    setAsked(false);
    await write.run(async () => {
      await serverPack(typed, count);
      return true;
    });
    // A pack that failed can still have removed rows, so the store shows
    // again whatever the outcome.
    onPacked();
  };

  return (
    <>
      <p className="note">{t("ops.server.packIntro")}</p>
      {writes ? (
        <div className="edit-row">
          <label>
            <span>{t("ops.server.packDays")}</span>
            <input
              data-testid="server-pack-days"
              type="number"
              min={0}
              step="any"
              value={days}
              onChange={(event) => setDays(event.target.value)}
            />
          </label>
          <button
            type="button"
            data-testid="server-pack"
            disabled={write.running || !valid}
            onClick={() => setAsked(true)}
          >
            {t("ops.pack.run")}
          </button>
        </div>
      ) : (
        <p className="note">{t(readOnly ? "ops.server.readOnlyNote" : "ops.expertNote")}</p>
      )}
      {write.running && (
        <p className="note" role="status" data-testid="ops-running">
          {t("ops.running")}
        </p>
      )}
      <Failed failure={write.failure} />
      {write.result && (
        <p data-testid="server-packed">{t("ops.server.packed", { days: count })}</p>
      )}
      {asked && (
        <Confirm
          word="pack"
          title={t("ops.pack.confirmTitle")}
          onConfirm={(typed) => void run(typed)}
          onClose={() => setAsked(false)}
        >
          <p>{t("ops.server.packText", { days: count })}</p>
        </Confirm>
      )}
    </>
  );
}
