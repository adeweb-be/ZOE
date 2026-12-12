// The object pane: the path bar, then the class, the oid, the serial,
// the size, the decoded state, the outbound and inbound references and
// the history of one object. A server has no reverse-reference index, so
// the pane shows the inbound references for a store folder only.
//
// In expert mode, the pane also shows the editor of the object, the
// operations that create an object in it or delete, move or copy it, and a
// revert button and an undo button in the rows of the history. The editor
// works only on the last transaction, so the "as of" field must be empty.

import { useMemo, useState } from "react";

import type { ChangeRequest, Committed, LoupeObject, Operation } from "./api";
import { referenceClass } from "./api";
import { CommitDialog, EditPanel } from "./Editor";
import { formatState } from "./format";
import { History } from "./History";
import { Inbound } from "./Inbound";
import { OperationPanel, PlanDialog } from "./Operations";
import { t } from "./i18n";
import { UndoDialog } from "./Undo";

/** The most characters of state that the pane shows before "Show all". */
const STATE_LIMIT = 200_000;

interface Props {
  object: LoupeObject | null;
  /** The count of the opens of a source. A new open gets a new history. */
  store: number;
  /** True when the source is a server. */
  server: boolean;
  path: string;
  /** True when expert mode is on. */
  expert: boolean;
  /** True when the window shows the last transaction. */
  latest: boolean;
  /** The Plone path of the object, when the window reached it by its path. */
  objectPath: string | null;
  /** The count of the commits and conflicts. Each one gets a new history. */
  commits: number;
  onPathChange: (path: string) => void;
  onGo: (path: string) => void;
  onSelect: (oid: string) => void;
  onAsOf: (tid: string) => void;
  /** A commit succeeded. */
  onCommitted: (committed: Committed) => void;
  /** A commit met a conflict: the pane must read the object again. */
  onConflict: () => void;
  onError: (failure: unknown) => void;
}

/** A change under review: the object as the pane read it, and the request. */
interface Review {
  object: LoupeObject;
  request: ChangeRequest;
}

export function ObjectPane({
  object,
  store,
  server,
  path,
  expert,
  latest,
  objectPath,
  commits,
  onPathChange,
  onGo,
  onSelect,
  onAsOf,
  onCommitted,
  onConflict,
  onError,
}: Props) {
  // The object whose whole state shows. Another object shows its start.
  const [shownWhole, setShownWhole] = useState<LoupeObject | null>(null);
  const [review, setReview] = useState<Review | null>(null);
  // The tid of the transaction whose undo the dialog shows.
  const [undoing, setUndoing] = useState<string | null>(null);
  // The operation whose plan the dialog shows.
  const [operation, setOperation] = useState<Operation | null>(null);
  const editable = expert && latest && object !== null && object.error === null;
  const state = useMemo(
    () =>
      object &&
      formatState(object.state, shownWhole === object ? Infinity : STATE_LIMIT),
    [object, shownWhole],
  );
  return (
    <section className="pane">
      <label className="path">
        <span>{t("object.path")}</span>
        <input
          data-testid="object-path"
          type="text"
          value={path}
          placeholder={t("object.pathPlaceholder")}
          spellCheck={false}
          onChange={(event) => onPathChange(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Enter") {
              onGo(path);
            }
          }}
        />
      </label>
      {object && (
        <>
          <dl className="facts">
            <dt>{t("object.class")}</dt>
            <dd data-testid="object-class">
              {object.class ?? t("object.noClass")}
            </dd>
            <dt>{t("object.oid")}</dt>
            <dd data-testid="object-oid">{object.oid}</dd>
            <dt>{t("object.serial")}</dt>
            <dd data-testid="object-serial">{object.serial}</dd>
            <dt>{t("object.size")}</dt>
            <dd>{t("object.sizeBytes", { size: object.size })}</dd>
          </dl>
          <h2>{t("object.state")}</h2>
          {object.error && (
            <p className="error">
              {t("object.refused", { error: object.error })}
            </p>
          )}
          <pre className="state" data-testid="object-state">
            {state?.text}
          </pre>
          {state && !state.complete && (
            <p>
              {t("state.partial")}{" "}
              <button type="button" onClick={() => setShownWhole(object)}>
                {t("state.showAll")}
              </button>
            </p>
          )}
          {editable && (
            <EditPanel
              // A new serial starts a new change: the operator makes the
              // edits again on the state that the pane shows.
              key={`${store}:${object.oid}:${object.serial}`}
              object={object}
              onReview={(request) => setReview({ object, request })}
              onError={onError}
            />
          )}
          {editable && (
            <OperationPanel
              key={`operations:${store}:${object.oid}:${object.serial}`}
              object={object}
              onReview={setOperation}
              onError={onError}
            />
          )}
          {expert && !latest && <p className="note">{t("edit.notLatest")}</p>}
          <h2>{t("object.references")}</h2>
          {object.references.length === 0 ? (
            <p>{t("object.noReferences")}</p>
          ) : (
            <ul className="references">
              {object.references.map((reference) => (
                <li key={`${reference.oid}@${reference.at}`}>
                  <button
                    type="button"
                    onClick={() => onSelect(reference.oid)}
                  >
                    <span className="at">{reference.at}</span>
                    <span className="class">
                      {referenceClass(object.state, reference.at) ?? ""}
                    </span>
                    <span className="oid">{reference.oid}</span>
                  </button>
                </li>
              ))}
            </ul>
          )}
          {!server && (
            <Inbound
              key={`inbound:${store}:${object.oid}`}
              oid={object.oid}
              onSelect={onSelect}
              onError={onError}
            />
          )}
          <History
            key={`${store}:${object.oid}:${commits}`}
            oid={object.oid}
            serial={object.serial}
            onAsOf={onAsOf}
            onRevert={
              editable
                ? (tid) =>
                    setReview({ object, request: { kind: "revert", to: tid } })
                : undefined
            }
            onUndo={expert && latest ? setUndoing : undefined}
            onError={onError}
          />
        </>
      )}
      {review && expert && (
        <CommitDialog
          object={review.object}
          request={review.request}
          path={review.object.oid === object?.oid ? objectPath : null}
          onCommitted={(committed) => {
            setReview(null);
            onCommitted(committed);
          }}
          onConflict={onConflict}
          onFolderClosed={(failure) => {
            setReview(null);
            onError(failure);
          }}
          onClose={() => setReview(null)}
        />
      )}
      {operation !== null && expert && (
        <PlanDialog
          operation={operation}
          onCommitted={(committed) => {
            setOperation(null);
            onCommitted(committed);
            // A deleted object has no record now: show its container.
            if (
              operation.op === "delete" &&
              operation.removal !== "unlink" &&
              operation.link !== null
            ) {
              onSelect(operation.link.container);
            }
          }}
          onConflict={onConflict}
          onFolderClosed={(failure) => {
            setOperation(null);
            onError(failure);
          }}
          onClose={() => setOperation(null)}
        />
      )}
      {undoing !== null && expert && (
        <UndoDialog
          tid={undoing}
          onUndone={(committed) => {
            setUndoing(null);
            onCommitted(committed);
          }}
          onConflict={onConflict}
          onFolderClosed={(failure) => {
            setUndoing(null);
            onError(failure);
          }}
          onClose={() => setUndoing(null)}
        />
      )}
    </section>
  );
}
