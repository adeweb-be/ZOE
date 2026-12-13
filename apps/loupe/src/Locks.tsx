// The locks of other clients on the objects that a commit writes, in the
// plan dialog and in the preview of an undo. On a server connected with
// its admin address, the dialog lists each lock with its object and its
// holder: the commit waits for them. A read of the lock table that failed
// shows its error, and the commit stays possible.

import type { ServerLock } from "./api";
import { type MessageKey, t } from "./i18n";

interface Props {
  /** The locks, or null when the source cannot tell. */
  locks: ServerLock[] | null;
  /** The error of the read of the lock table, or null. */
  error: string | null;
  /** The prefix of the test ids of the dialog: `plan` or `undo`. */
  prefix: string;
  /** The UI strings of the dialog: no lock, the locks, and the error. */
  messages: { none: MessageKey; locked: MessageKey; error: MessageKey };
}

export function LockList({ locks, error, prefix, messages }: Props) {
  return (
    <>
      {error !== null && (
        <p className="note" data-testid={`${prefix}-lock-error`}>
          {t(messages.error, { message: error })}
        </p>
      )}
      {locks !== null &&
        (locks.length === 0 ? (
          <p className="note" data-testid={`${prefix}-no-lock`}>
            {t(messages.none)}
          </p>
        ) : (
          <div className="error" data-testid={`${prefix}-locks`}>
            <p>{t(messages.locked)}</p>
            <ul>
              {locks.map((lock) => (
                <li
                  key={`${lock.oid} ${lock.connection} ${lock.mode}`}
                  data-testid={`${prefix}-lock`}
                  data-oid={lock.oid}
                >
                  {t("commit.lockOn", {
                    oid: lock.oid,
                    client: lock.client,
                    connection: lock.connection,
                    mode: t(
                      lock.mode === "shared" ? "ops.server.shared" : "ops.server.exclusive",
                    ),
                    age: lock.age.toFixed(1),
                  })}
                </li>
              ))}
            </ul>
          </div>
        ))}
    </>
  );
}
