// The editor of expert mode: the edits of one object, and the commit
// dialog of an edit, a revert or a new blob file.
//
// The operator names a value by its JSON pointer in the state, reads it,
// and adds a set, an add or a remove to the change. The typed editor of
// the value follows its kind. The commit dialog shows the diff of the
// decoded states, the bytes that change, a change of the object since the
// pane read it, the catalog of the object, and on a server connected with
// its admin address the transactions of other clients that hold a lock on
// the object. The commit needs a
// description. A conflict shows: the pane then reads the new state, and
// the operator makes the edit again.

import { useEffect, useState } from "react";

import {
  type ChangeRequest,
  commit,
  type Committed,
  describe,
  dryRun,
  type DryRun,
  type Edit,
  field,
  type Field,
  isKind,
  type LoupeObject,
  pickFile,
  type Typed,
  type TypedKind,
} from "./api";
import { ChangeTable } from "./History";
import { type MessageKey, t } from "./i18n";

/** The class of a blob record. */
const BLOB_CLASS = "ZODB.blob.Blob";

/** The types that the value field of the editor writes. */
const KINDS: TypedKind[] = [
  "none",
  "bool",
  "int",
  "float",
  "str",
  "bytes",
  "date",
  "reference",
  "list",
  "tuple",
  "dict",
];

/** The operations of an edit. */
type Op = Edit["op"];

/**
 * Read the value field as a typed value of `kind`. A list, a tuple and a
 * dict take JSON: a list of typed values, or a list of pairs of typed
 * values. Return null when the text does not read.
 */
function typedValue(kind: TypedKind, text: string, flag: boolean): Typed | null {
  switch (kind) {
    case "none":
      return { type: "none" };
    case "bool":
      return { type: "bool", value: flag };
    case "float": {
      const value = Number(text.trim());
      return text.trim() === "" || Number.isNaN(value)
        ? null
        : { type: "float", value };
    }
    case "list":
    case "tuple":
    case "dict":
      try {
        const value: unknown = JSON.parse(text);
        return Array.isArray(value) ? ({ type: kind, value } as Typed) : null;
      } catch {
        return null;
      }
    default:
      return { type: kind, value: text };
  }
}

/** Return the text of a typed value for the value field. */
function valueText(value: Typed | null): string {
  if (value === null || value.type === "none" || value.type === "bool") {
    return "";
  }
  if (value.type === "float") {
    return String(value.value);
  }
  if (typeof value.value === "string") {
    return value.value;
  }
  return JSON.stringify(value.value);
}

/** Return a line of text for an edit of the change. */
function editText(edit: Edit): string {
  if (edit.op === "remove") {
    return t("edit.removeLine", { at: edit.at });
  }
  const value =
    edit.value.type === "none"
      ? "None"
      : edit.value.type === "bool"
        ? String(edit.value.value)
        : valueText(edit.value);
  return t(edit.op === "set" ? "edit.setLine" : "edit.addLine", {
    at: edit.at,
    type: edit.value.type,
    value,
  });
}

interface PanelProps {
  object: LoupeObject;
  /** Open the commit dialog for a change. */
  onReview: (request: ChangeRequest) => void;
  onError: (failure: unknown) => void;
}

/** The edits of one object, before the commit dialog. */
export function EditPanel({ object, onReview, onError }: PanelProps) {
  const [at, setAt] = useState("");
  const [read, setRead] = useState<Field | null>(null);
  const [op, setOp] = useState<Op>("set");
  const [kind, setKind] = useState<TypedKind>("str");
  const [text, setText] = useState("");
  const [flag, setFlag] = useState(false);
  const [edits, setEdits] = useState<Edit[]>([]);
  const [bad, setBad] = useState(false);

  /** Read the value at the pointer, and put it in the value field. */
  const readValue = async () => {
    setRead(null);
    try {
      const found = await field(object.oid, object.serial, at);
      setRead(found);
      if (found.value !== null) {
        setKind(found.value.type);
        setText(valueText(found.value));
        setFlag(found.value.type === "bool" && found.value.value);
      }
    } catch (failure) {
      onError(failure);
    }
  };

  /** Add the edit of the fields to the change. */
  const push = () => {
    let edit: Edit;
    if (op === "remove") {
      edit = { op, at };
    } else {
      const value = typedValue(kind, text, flag);
      if (value === null) {
        setBad(true);
        return;
      }
      edit = { op, at, value };
    }
    setBad(false);
    setEdits((list) => [...list, edit]);
    setRead(null);
  };

  /** Ask for a file, and open the commit dialog for it as the new blob file. */
  const replaceFile = async () => {
    try {
      const file = await pickFile();
      if (file !== null) {
        onReview({ kind: "blob", file });
      }
    } catch (failure) {
      onError(failure);
    }
  };

  return (
    <section className="editor" data-testid="editor">
      <h2>{t("edit.title")}</h2>
      <p className="note">{t("edit.intro")}</p>
      <div className="edit-row">
        <label>
          <span>{t("edit.at")}</span>
          <input
            data-testid="edit-at"
            type="text"
            value={at}
            placeholder={t("edit.atPlaceholder")}
            spellCheck={false}
            onChange={(event) => setAt(event.target.value)}
          />
        </label>
        <button type="button" data-testid="edit-read" onClick={() => void readValue()}>
          {t("edit.read")}
        </button>
      </div>
      {read && (
        <p className="note" data-testid="edit-field">
          {read.refused !== null
            ? t("edit.refused", { message: read.refused })
            : t("edit.kind", { kind: read.kind })}
        </p>
      )}
      <div className="edit-row">
        <label>
          <span>{t("edit.op")}</span>
          <select
            data-testid="edit-op"
            value={op}
            onChange={(event) => setOp(event.target.value as Op)}
          >
            <option value="set">{t("edit.opSet")}</option>
            <option value="add">{t("edit.opAdd")}</option>
            <option value="remove">{t("edit.opRemove")}</option>
          </select>
        </label>
        {op !== "remove" && (
          <label>
            <span>{t("edit.type")}</span>
            <select
              data-testid="edit-type"
              value={kind}
              onChange={(event) => setKind(event.target.value as TypedKind)}
            >
              {KINDS.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </label>
        )}
        {op !== "remove" && kind === "bool" && (
          <label>
            <input
              data-testid="edit-flag"
              type="checkbox"
              checked={flag}
              onChange={(event) => setFlag(event.target.checked)}
            />
            <span>{t("edit.true")}</span>
          </label>
        )}
        {op !== "remove" && kind !== "none" && kind !== "bool" && (
          <label className="edit-value">
            <span>{t("edit.value")}</span>
            <textarea
              data-testid="edit-value"
              value={text}
              rows={kind === "str" || kind === "list" || kind === "tuple" || kind === "dict" ? 3 : 1}
              placeholder={t(`edit.hint.${kind}` as MessageKey)}
              spellCheck={false}
              onChange={(event) => setText(event.target.value)}
            />
          </label>
        )}
        <button type="button" data-testid="edit-push" onClick={push} disabled={at === ""}>
          {t("edit.push")}
        </button>
      </div>
      {bad && <p className="error">{t("edit.bad", { type: kind })}</p>}
      {edits.length > 0 && (
        <ol className="edits" data-testid="edit-list">
          {edits.map((edit, index) => (
            // The edits apply in order, so the index names one.
            <li key={index}>
              <span>{editText(edit)}</span>{" "}
              <button
                type="button"
                onClick={() => setEdits((list) => list.filter((_, i) => i !== index))}
              >
                {t("edit.drop")}
              </button>
            </li>
          ))}
        </ol>
      )}
      <div className="edit-row">
        <button
          type="button"
          data-testid="edit-review"
          disabled={edits.length === 0}
          onClick={() => onReview({ kind: "update", edits })}
        >
          {t("edit.review")}
        </button>
        {edits.length > 0 && (
          <button type="button" onClick={() => setEdits([])}>
            {t("edit.clear")}
          </button>
        )}
        {object.class === BLOB_CLASS && (
          <button
            type="button"
            data-testid="edit-blob"
            onClick={() => void replaceFile()}
          >
            {t("edit.blob")}
          </button>
        )}
      </div>
    </section>
  );
}

interface DialogProps {
  object: LoupeObject;
  request: ChangeRequest;
  /** The path of the object, for its catalog, or null. */
  path: string | null;
  /** The commit succeeded. */
  onCommitted: (committed: Committed) => void;
  /** The commit met a conflict. The pane reads the object again. */
  onConflict: () => void;
  /**
   * The folder opened neither for writes nor for reads again, so no
   * source is open. The window shows the folder as closed.
   */
  onFolderClosed: (failure: unknown) => void;
  onClose: () => void;
}

/** The dry run of a change, its description and its commit. */
export function CommitDialog({
  object,
  request,
  path,
  onCommitted,
  onConflict,
  onFolderClosed,
  onClose,
}: DialogProps) {
  const [dry, setDry] = useState<DryRun | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [conflict, setConflict] = useState(false);
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    let live = true;
    setDry(null);
    setFailure(null);
    dryRun(object.oid, object.serial, request, path).then(
      (found) => live && setDry(found),
      (error) => live && setFailure(describe(error)),
    );
    return () => {
      live = false;
    };
  }, [object, request, path]);

  const confirm = async () => {
    setBusy(true);
    setFailure(null);
    // The commit of a new blob file checks that the file is the one of
    // the dry run: its size and its hash.
    const change: ChangeRequest =
      request.kind === "blob" && dry !== null
        ? { ...request, size: dry.blob ?? undefined, hash: dry.hash ?? undefined }
        : request;
    try {
      onCommitted(await commit(object.oid, object.serial, change, description));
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

  const title =
    request.kind === "revert"
      ? t("commit.titleRevert", { oid: object.oid, tid: request.to })
      : request.kind === "blob"
        ? t("commit.titleBlob", { oid: object.oid, file: request.file })
        : t("commit.title", { oid: object.oid });
  return (
    <div className="overlay">
      <section
        className="dialog"
        role="dialog"
        aria-modal="true"
        aria-label={title}
        data-testid="commit-dialog"
      >
        <h2>{title}</h2>
        {conflict ? (
          <p className="error" role="alert" data-testid="commit-conflict">
            {t("commit.conflict", { oid: object.oid })}
          </p>
        ) : (
          <>
            {failure && (
              <p className="error" role="alert" data-testid="commit-failure">
                {failure}
              </p>
            )}
            {dry === null ? (
              !failure && <p>{t("commit.loading")}</p>
            ) : (
              <>
                {dry.changed && (
                  <p className="error" data-testid="dry-changed">
                    {t("commit.changed", {
                      serial: dry.serial,
                      current: dry.current ?? t("commit.noRecord"),
                    })}
                  </p>
                )}
                {dry.dangling.length > 0 && (
                  <p className="error" data-testid="dry-dangling">
                    {t("commit.dangling", { oids: dry.dangling.join(", ") })}
                  </p>
                )}
                {dry.dangling_error !== null && (
                  <p className="note" data-testid="dry-dangling-error">
                    {t("commit.danglingError", { message: dry.dangling_error })}
                  </p>
                )}
                <p data-testid="dry-bytes">
                  {t("commit.bytes", { bytes: dry.bytes, size: dry.size })}
                </p>
                {dry.blob !== null && (
                  <p data-testid="dry-blob">{t("commit.blob", { size: dry.blob })}</p>
                )}
                {dry.catalog ? (
                  <div className="catalog" data-testid="catalog-badge">
                    <span className="badge read-write">{t("commit.catalogued")}</span>{" "}
                    {t("commit.indexes", {
                      catalog: dry.catalog.catalog,
                      indexes: dry.catalog.indexes.join(", "),
                    })}
                    {dry.reindex === null && (
                      <p className="note">
                        {t("commit.reindex", { oids: dry.catalog.reindex.join(", ") })}
                      </p>
                    )}
                  </div>
                ) : (
                  <p className="note">
                    {path === null ? t("commit.noPath") : t("commit.notCatalogued")}
                  </p>
                )}
                <p className="note" data-testid="dry-reindex">
                  {dry.reindex_error !== null
                    ? t("commit.queueError", { message: dry.reindex_error })
                    : dry.reindex === null
                      ? t("commit.noQueue")
                      : t(dry.catalog ? "commit.queue" : "commit.queueUncatalogued", {
                          sites: dry.reindex.sites.join(", "),
                        })}
                </p>
                {dry.locks_error !== null && (
                  <p className="note" data-testid="dry-lock-error">
                    {t("commit.lockError", { message: dry.locks_error })}
                  </p>
                )}
                {dry.locks !== null &&
                  (dry.locks.length === 0 ? (
                    <p className="note" data-testid="dry-no-lock">
                      {t("commit.noLock")}
                    </p>
                  ) : (
                    <div className="error" data-testid="dry-locks">
                      <p>{t("commit.locked")}</p>
                      <ul>
                        {dry.locks.map((lock) => (
                          <li key={`${lock.connection} ${lock.mode}`} data-testid="dry-lock">
                            {t("commit.lockHolder", {
                              client: lock.client,
                              connection: lock.connection,
                              mode: t(
                                lock.mode === "shared"
                                  ? "ops.server.shared"
                                  : "ops.server.exclusive",
                              ),
                              age: lock.age.toFixed(1),
                            })}
                          </li>
                        ))}
                      </ul>
                    </div>
                  ))}
                <div data-testid="dry-changes">
                  <ChangeTable changes={dry.changes} />
                </div>
                <label className="description">
                  <span>{t("commit.description")}</span>
                  <textarea
                    data-testid="commit-description"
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
              data-testid="commit-confirm"
              disabled={dry === null || busy || description.trim() === ""}
              onClick={() => void confirm()}
            >
              {t("commit.confirm")}
            </button>
          )}
          <button type="button" data-testid="commit-cancel" onClick={onClose}>
            {t(conflict ? "commit.close" : "commit.cancel")}
          </button>
        </div>
      </section>
    </div>
  );
}
