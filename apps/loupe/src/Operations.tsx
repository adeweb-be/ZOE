// The operations of expert mode that write more than one record: create
// an object in the object of the pane, and delete, move or copy the
// object of the pane.
//
// A container is the object of the pane, or an object that the operator
// names by its oid: the window reads it, and the operation takes the
// serial that it read. A place is a JSON pointer of the state of the
// container (an attribute or the key of a mapping), or the id of an item
// of a folder with the data structures of `BTreeFolder2`, Plone-aware.
// The plan dialog shows each object that the commit writes, deletes or
// marks, the garbage that the operation leaves, the notes of the plan,
// such as a bucket that a removal empties, and on a server the locks of
// other clients that the commit waits for.

import { useEffect, useState } from "react";

import {
  type Committed,
  describe,
  isKind,
  type Link,
  type LoupeObject,
  object as readObject,
  type Operation,
  type Place,
  planCommit,
  planDryRun,
  type PlanDryRun,
  type PlanNote,
  type Removal,
  type Typed,
} from "./api";
import { ChangeTable } from "./History";
import { type MessageKey, t } from "./i18n";
import { LockList } from "./Locks";

/** The operations of the panel. */
type Kind = "create" | "delete" | "move" | "copy";

/** The fields of a place, as the operator types them. */
interface PlaceText {
  kind: Place["kind"];
  /** The JSON pointer, or the id of the item. */
  text: string;
  /** The meta type of an item, or empty. */
  metaType: string;
}

const EMPTY_PLACE: PlaceText = { kind: "attribute", text: "", metaType: "" };

/** Return the place of `fields`, or null when it is not complete. */
function place(fields: PlaceText): Place | null {
  if (fields.text.trim() === "") {
    return null;
  }
  return fields.kind === "attribute"
    ? { kind: "attribute", at: fields.text }
    : {
        kind: "item",
        id: fields.text,
        meta_type: fields.metaType.trim() === "" ? null : fields.metaType,
      };
}

/** Read the container `oid`, and return its link at `fields`. */
async function link(oid: string, fields: PlaceText): Promise<Link | null> {
  const where = place(fields);
  if (where === null || oid.trim() === "") {
    return null;
  }
  const container = await readObject(oid.trim());
  return { container: container.oid, serial: container.serial, place: where };
}

interface PlaceProps {
  label: MessageKey;
  testId: string;
  fields: PlaceText;
  onChange: (fields: PlaceText) => void;
}

/** The fields of a place in a container. */
function PlaceInput({ label, testId, fields, onChange }: PlaceProps) {
  return (
    <div className="edit-row">
      <label>
        <span>{t(label)}</span>
        <select
          data-testid={`${testId}-kind`}
          value={fields.kind}
          onChange={(event) =>
            onChange({ ...fields, kind: event.target.value as Place["kind"] })
          }
        >
          <option value="attribute">{t("crud.attribute")}</option>
          <option value="item">{t("crud.item")}</option>
        </select>
      </label>
      <label>
        <span>{t(fields.kind === "attribute" ? "crud.at" : "crud.id")}</span>
        <input
          data-testid={`${testId}-text`}
          type="text"
          spellCheck={false}
          value={fields.text}
          placeholder={t(
            fields.kind === "attribute" ? "crud.atPlaceholder" : "crud.idPlaceholder",
          )}
          onChange={(event) => onChange({ ...fields, text: event.target.value })}
        />
      </label>
      {fields.kind === "item" && (
        <label>
          <span>{t("crud.metaType")}</span>
          <input
            data-testid={`${testId}-meta-type`}
            type="text"
            spellCheck={false}
            value={fields.metaType}
            placeholder={t("crud.metaTypePlaceholder")}
            onChange={(event) => onChange({ ...fields, metaType: event.target.value })}
          />
        </label>
      )}
    </div>
  );
}

interface PanelProps {
  object: LoupeObject;
  /** Open the plan dialog for an operation. */
  onReview: (operation: Operation) => void;
  onError: (failure: unknown) => void;
}

/** The create, delete, move and copy forms, before the plan dialog. */
export function OperationPanel({ object, onReview, onError }: PanelProps) {
  const [kind, setKind] = useState<Kind>("create");
  const [className, setClassName] = useState("");
  const [stateText, setStateText] = useState('{"type": "dict", "value": []}');
  const [unlinked, setUnlinked] = useState(false);
  const [here, setHere] = useState<PlaceText>(EMPTY_PLACE);
  const [from, setFrom] = useState("");
  const [fromPlace, setFromPlace] = useState<PlaceText>(EMPTY_PLACE);
  const [to, setTo] = useState("");
  const [toPlace, setToPlace] = useState<PlaceText>(EMPTY_PLACE);
  const [removal, setRemoval] = useState<Removal>("unlink");
  const [bad, setBad] = useState<MessageKey | null>(null);

  /** Build the operation of the fields, and open the plan dialog. */
  const review = async () => {
    setBad(null);
    try {
      let operation: Operation | null = null;
      if (kind === "create") {
        let state: Typed;
        try {
          state = JSON.parse(stateText) as Typed;
        } catch {
          setBad("crud.badState");
          return;
        }
        const target = unlinked ? null : await link(object.oid, here);
        if (!unlinked && target === null) {
          setBad("crud.badPlace");
          return;
        }
        operation = { op: "create", class: className.trim(), state, link: target };
      } else if (kind === "delete") {
        const source = from.trim() === "" ? null : await link(from, fromPlace);
        if (from.trim() !== "" && source === null) {
          setBad("crud.badPlace");
          return;
        }
        operation = {
          op: "delete",
          oid: object.oid,
          serial: object.serial,
          link: source,
          removal,
        };
      } else {
        const target = await link(to, toPlace);
        const source = kind === "move" ? await link(from, fromPlace) : null;
        if (target === null || (kind === "move" && source === null)) {
          setBad("crud.badPlace");
          return;
        }
        operation =
          kind === "move" && source !== null
            ? { op: "move", oid: object.oid, serial: object.serial, from: source, to: target }
            : { op: "copy", oid: object.oid, serial: object.serial, to: target };
      }
      onReview(operation);
    } catch (failure) {
      onError(failure);
    }
  };

  return (
    <section className="editor" data-testid="operations">
      <h2>{t("crud.title")}</h2>
      <p className="note">{t("crud.intro")}</p>
      <div className="edit-row">
        <label>
          <span>{t("crud.operation")}</span>
          <select
            data-testid="crud-kind"
            value={kind}
            onChange={(event) => setKind(event.target.value as Kind)}
          >
            <option value="create">{t("crud.create")}</option>
            <option value="delete">{t("crud.delete")}</option>
            <option value="move">{t("crud.move")}</option>
            <option value="copy">{t("crud.copy")}</option>
          </select>
        </label>
      </div>
      {kind === "create" && (
        <>
          <div className="edit-row">
            <label>
              <span>{t("crud.class")}</span>
              <input
                data-testid="crud-class"
                type="text"
                spellCheck={false}
                value={className}
                placeholder={t("crud.classPlaceholder")}
                onChange={(event) => setClassName(event.target.value)}
              />
            </label>
          </div>
          <div className="edit-row">
            <label className="edit-value">
              <span>{t("crud.state")}</span>
              <textarea
                data-testid="crud-state"
                rows={3}
                spellCheck={false}
                value={stateText}
                onChange={(event) => setStateText(event.target.value)}
              />
            </label>
          </div>
          <div className="edit-row">
            <label>
              <input
                data-testid="crud-unlinked"
                type="checkbox"
                checked={unlinked}
                onChange={(event) => setUnlinked(event.target.checked)}
              />
              <span>{t("crud.unlinked")}</span>
            </label>
          </div>
          {!unlinked && (
            <PlaceInput
              label="crud.here"
              testId="crud-here"
              fields={here}
              onChange={setHere}
            />
          )}
        </>
      )}
      {(kind === "delete" || kind === "move") && (
        <>
          <div className="edit-row">
            <label>
              <span>{t(kind === "delete" ? "crud.container" : "crud.from")}</span>
              <input
                data-testid="crud-from"
                type="text"
                spellCheck={false}
                value={from}
                placeholder={t("crud.oidPlaceholder")}
                onChange={(event) => setFrom(event.target.value)}
              />
            </label>
          </div>
          <PlaceInput
            label="crud.place"
            testId="crud-from-place"
            fields={fromPlace}
            onChange={setFromPlace}
          />
        </>
      )}
      {kind === "delete" && (
        <div className="edit-row">
          <label>
            <span>{t("crud.removal")}</span>
            <select
              data-testid="crud-removal"
              value={removal}
              onChange={(event) => setRemoval(event.target.value as Removal)}
            >
              <option value="unlink">{t("crud.unlink")}</option>
              <option value="delete">{t("crud.deleteObject")}</option>
              <option value="cascade">{t("crud.cascade")}</option>
            </select>
          </label>
        </div>
      )}
      {(kind === "move" || kind === "copy") && (
        <>
          <div className="edit-row">
            <label>
              <span>{t("crud.to")}</span>
              <input
                data-testid="crud-to"
                type="text"
                spellCheck={false}
                value={to}
                placeholder={t("crud.oidPlaceholder")}
                onChange={(event) => setTo(event.target.value)}
              />
            </label>
          </div>
          <PlaceInput
            label="crud.place"
            testId="crud-to-place"
            fields={toPlace}
            onChange={setToPlace}
          />
        </>
      )}
      {bad && <p className="error">{t(bad)}</p>}
      <div className="edit-row">
        <button type="button" data-testid="crud-review" onClick={() => void review()}>
          {t("crud.review")}
        </button>
      </div>
    </section>
  );
}

interface DialogProps {
  operation: Operation;
  onCommitted: (committed: Committed) => void;
  /** The commit met a conflict. The pane reads the object again. */
  onConflict: () => void;
  /**
   * The folder opened neither for writes nor for reads again, so no
   * source is open.
   */
  onFolderClosed: (failure: unknown) => void;
  onClose: () => void;
}

/** The title key of each operation. */
const TITLES: Record<Operation["op"], MessageKey> = {
  create: "plan.titleCreate",
  delete: "plan.titleDelete",
  move: "plan.titleMove",
  copy: "plan.titleCopy",
};

/** The key of each action of a planned object. */
const ACTIONS: Record<PlanDryRun["objects"][number]["action"], MessageKey> = {
  create: "plan.create",
  update: "plan.update",
  delete: "plan.delete",
  read: "plan.read",
};

/** The key of each note of a plan. */
const NOTES: Record<PlanNote["kind"], MessageKey> = {
  emptyBucket: "plan.note.emptyBucket",
  emptyMetaType: "plan.note.emptyMetaType",
  sharedCopy: "plan.note.sharedCopy",
  noId: "plan.note.noId",
};

/** Return the UI string of a note of a plan. */
function noteText(note: PlanNote): string {
  return t(NOTES[note.kind], note as unknown as Record<string, unknown>);
}

/** The dry run of an operation, its description and its commit. */
export function PlanDialog({
  operation,
  onCommitted,
  onConflict,
  onFolderClosed,
  onClose,
}: DialogProps) {
  const [dry, setDry] = useState<PlanDryRun | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [conflict, setConflict] = useState(false);
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    let live = true;
    setDry(null);
    setFailure(null);
    planDryRun(operation).then(
      (found) => live && setDry(found),
      (error) => live && setFailure(describe(error)),
    );
    return () => {
      live = false;
    };
  }, [operation]);

  const confirm = async () => {
    if (dry === null) {
      return;
    }
    setBusy(true);
    setFailure(null);
    try {
      onCommitted(await planCommit(operation, dry.objects, description));
    } catch (error) {
      if (isKind(error, "conflict")) {
        setConflict(true);
        onConflict();
      } else if (isKind(error, "folderClosed")) {
        onFolderClosed(error);
      } else {
        setFailure(describe(error));
      }
    } finally {
      setBusy(false);
    }
  };

  const title = t(TITLES[operation.op], {
    oid: "oid" in operation ? operation.oid : "",
    class: operation.op === "create" ? operation.class : "",
  });
  return (
    <div className="overlay">
      <section
        className="dialog"
        role="dialog"
        aria-modal="true"
        aria-label={title}
        data-testid="plan-dialog"
      >
        <h2>{title}</h2>
        {conflict ? (
          <p className="error" role="alert" data-testid="plan-conflict">
            {t("plan.conflict")}
          </p>
        ) : (
          <>
            {failure && (
              <p className="error" role="alert" data-testid="plan-failure">
                {failure}
              </p>
            )}
            {dry === null ? (
              !failure && <p>{t("commit.loading")}</p>
            ) : (
              <>
                {dry.changed && (
                  <p className="error" data-testid="plan-changed">
                    {t("plan.changed")}
                  </p>
                )}
                {dry.created.length > 0 && (
                  <p className="note" data-testid="plan-created">
                    {t("plan.created", { oids: dry.created.join(", ") })}
                  </p>
                )}
                <p className={dry.garbage?.length ? "error" : "note"} data-testid="plan-garbage">
                  {dry.garbage === null
                    ? t("plan.garbageUnknown")
                    : dry.garbage.length > 0
                      ? t("plan.garbage", { oids: dry.garbage.join(", ") })
                      : dry.rooted
                        ? t("plan.noGarbage")
                        : t("plan.noGarbageUnchecked")}
                </p>
                {dry.notes.length > 0 && (
                  <ul className="note" data-testid="plan-notes">
                    {dry.notes.map((note) => (
                      <li key={JSON.stringify(note)}>{noteText(note)}</li>
                    ))}
                  </ul>
                )}
                <p className="note" data-testid="plan-reindex">
                  {dry.reindex === null
                    ? t("plan.plone")
                    : t("plan.queue", { sites: dry.reindex.sites.join(", ") })}
                </p>
                {dry.reindex_error !== null && (
                  <p className="note" data-testid="plan-reindex-error">
                    {t("plan.queueError", { message: dry.reindex_error })}
                  </p>
                )}
                <LockList
                  locks={dry.locks}
                  error={dry.locks_error}
                  prefix="plan"
                  messages={{
                    none: "plan.noLock",
                    locked: "plan.locked",
                    error: "plan.lockError",
                  }}
                />
                <div data-testid="plan-objects">
                  {dry.objects.map((planned) => (
                    <details key={`${planned.action}:${planned.oid}`}>
                      <summary>
                        {t(ACTIONS[planned.action], {
                          oid: planned.oid,
                          class: planned.class ?? t("object.noClass"),
                        })}
                      </summary>
                      <ChangeTable changes={planned.changes} />
                    </details>
                  ))}
                </div>
                <label className="description">
                  <span>{t("commit.description")}</span>
                  <textarea
                    data-testid="plan-description"
                    value={description}
                    rows={2}
                    placeholder={t("commit.descriptionPlaceholder")}
                    onChange={(event) => setDescription(event.target.value)}
                  />
                </label>
              </>
            )}
          </>
        )}
        <div className="edit-row">
          {!conflict && (
            <button
              type="button"
              data-testid="plan-confirm"
              disabled={dry === null || busy || description.trim() === ""}
              onClick={() => void confirm()}
            >
              {t("commit.confirm")}
            </button>
          )}
          <button type="button" data-testid="plan-cancel" onClick={onClose}>
            {t(conflict ? "commit.close" : "commit.cancel")}
          </button>
        </div>
      </section>
    </div>
  );
}
