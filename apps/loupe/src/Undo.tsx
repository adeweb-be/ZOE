// The undo of a transaction in expert mode: the preview of each object of
// the transaction, the locks of other clients on them, the description and
// the undo. A transaction at or before the last pack, and a transaction
// with an object that fails, show why and have no undo button.

import { useEffect, useState } from "react";

import {
  type Committed,
  describe,
  isKind,
  undo,
  type UndoKind,
  undoPreview,
  type UndoPreview,
} from "./api";
import { t } from "./i18n";
import { LockList } from "./Locks";

interface Props {
  /** The tid of the transaction to undo. */
  tid: string;
  /** The undo succeeded. */
  onUndone: (committed: Committed) => void;
  /** The undo met a conflict. The pane reads the object again. */
  onConflict: () => void;
  /**
   * The folder opened neither for writes nor for reads again, so no
   * source is open. The window shows the folder as closed.
   */
  onFolderClosed: (failure: unknown) => void;
  onClose: () => void;
}

/** The UI string of each kind of the preview. */
const KINDS: Record<UndoKind, "undo.current" | "undo.merge" | "undo.fails"> = {
  current: "undo.current",
  merge: "undo.merge",
  fails: "undo.fails",
};

export function UndoDialog({
  tid,
  onUndone,
  onConflict,
  onFolderClosed,
  onClose,
}: Props) {
  const [preview, setPreview] = useState<UndoPreview | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [refusedOid, setRefusedOid] = useState<string | null>(null);
  const [conflict, setConflict] = useState<string | null>(null);
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    let live = true;
    setPreview(null);
    setFailure(null);
    undoPreview(tid).then(
      (found) => live && setPreview(found),
      (error) => live && setFailure(describe(error)),
    );
    return () => {
      live = false;
    };
  }, [tid]);

  const fails =
    preview !== null && preview.objects.some((object) => object.kind === "fails");
  const undoable = preview !== null && preview.undoable && !fails;

  const confirm = async () => {
    if (preview === null) {
      return;
    }
    setBusy(true);
    setFailure(null);
    setRefusedOid(null);
    try {
      onUndone(await undo(tid, preview.objects, description));
    } catch (error) {
      if (isKind(error, "conflict")) {
        setConflict(String((error as { oid: unknown }).oid));
        onConflict();
      } else if (isKind(error, "folderClosed")) {
        onFolderClosed(error);
      } else {
        if (isKind(error, "undoRefused")) {
          const oid = (error as { oid: unknown }).oid;
          setRefusedOid(typeof oid === "string" ? oid : null);
        }
        setFailure(describe(error));
      }
    } finally {
      setBusy(false);
    }
  };

  const title = t("undo.title", { tid });
  return (
    <div className="overlay">
      <section
        className="dialog"
        role="dialog"
        aria-modal="true"
        aria-label={title}
        data-testid="undo-dialog"
      >
        <h2>{title}</h2>
        {conflict !== null ? (
          <p className="error" role="alert" data-testid="undo-conflict">
            {t("undo.conflict", { oid: conflict })}
          </p>
        ) : (
          <>
            {failure && (
              <p className="error" role="alert" data-testid="undo-failure">
                {failure}
                {refusedOid !== null && (
                  <>
                    {" "}
                    <span data-testid="undo-refused-oid">
                      {t("undo.refusedOid", { oid: refusedOid })}
                    </span>
                  </>
                )}
              </p>
            )}
            {preview === null ? (
              !failure && <p>{t("undo.loading")}</p>
            ) : (
              <>
                <p data-testid="undo-transaction">
                  {t("undo.transaction", {
                    user: preview.user === "" ? t("history.noUser") : preview.user,
                    description: preview.description,
                  })}
                </p>
                {!preview.undoable ? (
                  <p className="error" data-testid="undo-packed">
                    {t("undo.packed")}
                  </p>
                ) : (
                  <>
                    <table className="changes" data-testid="undo-objects">
                      <thead>
                        <tr>
                          <th>{t("undo.oid")}</th>
                          <th>{t("undo.class")}</th>
                          <th>{t("undo.serial")}</th>
                          <th>{t("undo.kind")}</th>
                        </tr>
                      </thead>
                      <tbody>
                        {preview.objects.map((object) => (
                          <tr
                            key={object.oid}
                            data-testid="undo-object"
                            data-kind={object.kind}
                          >
                            <td className="oid">{object.oid}</td>
                            <td>{object.class ?? t("object.noClass")}</td>
                            <td className="tid">{object.serial}</td>
                            <td className={object.kind === "fails" ? "error" : undefined}>
                              {t(KINDS[object.kind], { reason: object.reason ?? "" })}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                    <LockList
                      locks={preview.locks}
                      error={preview.locks_error}
                      prefix="undo"
                      messages={{
                        none: "undo.noLock",
                        locked: "undo.locked",
                        error: "undo.lockError",
                      }}
                    />
                    {fails ? (
                      <p className="error" data-testid="undo-fails">
                        {t("undo.failsNote")}
                      </p>
                    ) : (
                      <>
                        <p className="note">{t("undo.note")}</p>
                        <label className="description">
                          <span>{t("commit.description")}</span>
                          <textarea
                            data-testid="undo-description"
                            value={description}
                            rows={2}
                            placeholder={t("undo.descriptionPlaceholder")}
                            onChange={(event) => setDescription(event.target.value)}
                          />
                        </label>
                      </>
                    )}
                  </>
                )}
              </>
            )}
          </>
        )}
        <div className="edit-row">
          {conflict === null && undoable && (
            <button
              type="button"
              data-testid="undo-confirm"
              disabled={busy || description.trim() === ""}
              onClick={() => void confirm()}
            >
              {t("undo.confirm")}
            </button>
          )}
          <button type="button" data-testid="undo-cancel" onClick={onClose}>
            {t(conflict !== null ? "commit.close" : "commit.cancel")}
          </button>
        </div>
      </section>
    </div>
  );
}
