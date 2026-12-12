// The connect dialog: the address of a server, the storage and the TLS
// files, as `<zoeclient>` takes them, and the admin address of the live
// tail. The fields hold paths, never key material. The dialog starts with
// the settings of the last connect that succeeded, which the Rust side
// keeps.

import { type FormEvent, useEffect, useState } from "react";

import {
  pickFile,
  type SavedConnection,
  savedConnection,
  type Settings,
} from "./api";
import { type MessageKey, t } from "./i18n";

/** The fields of the dialog. */
interface Fields {
  address: string;
  storage: string;
  admin: string;
  tls: boolean;
  certificate: string;
  key: string;
  authenticate: string;
  checkHostname: boolean;
  serverHostname: string;
}

/** The fields of the TLS files. */
type FileField = "certificate" | "key" | "authenticate";

const EMPTY: Fields = {
  address: "",
  storage: "1",
  admin: "",
  tls: false,
  certificate: "",
  key: "",
  authenticate: "",
  checkHostname: true,
  serverHostname: "",
};

/** Return the fields of `settings`. */
function fieldsOf(settings: SavedConnection): Fields {
  const tls = settings.tls;
  return {
    address: settings.address,
    storage: settings.storage,
    admin: settings.admin ?? "",
    tls: tls !== null,
    certificate: tls?.certificate ?? "",
    key: tls?.key ?? "",
    authenticate: tls?.authenticate ?? "",
    checkHostname: tls?.checkHostname ?? true,
    serverHostname: tls?.serverHostname ?? "",
  };
}

/** Return the text of a field, or null when it is empty. */
function given(text: string): string | null {
  const trimmed = text.trim();
  return trimmed === "" ? null : trimmed;
}

/** Return the settings of `fields`. */
function settingsOf(fields: Fields): Settings {
  return {
    address: fields.address.trim(),
    storage: given(fields.storage) ?? "1",
    tls: fields.tls
      ? {
          certificate: given(fields.certificate),
          key: given(fields.key),
          authenticate: given(fields.authenticate),
          checkHostname: fields.checkHostname,
          serverHostname: given(fields.serverHostname),
        }
      : null,
  };
}

/** The label and the placeholder of each file field. */
const FILES: [FileField, MessageKey, MessageKey][] = [
  ["certificate", "server.certificate", "server.certificatePlaceholder"],
  ["key", "server.key", "server.keyPlaceholder"],
  ["authenticate", "server.authenticate", "server.authenticatePlaceholder"],
];

interface Props {
  /** Connect with `settings`, and the admin address `admin` of the tail. */
  onConnect: (settings: Settings, admin: string | null) => void;
  onError: (failure: unknown) => void;
}

export function Connect({ onConnect, onError }: Props) {
  const [fields, setFields] = useState<Fields>(EMPTY);

  // The saved settings fill the dialog only while the operator has typed
  // no address.
  useEffect(() => {
    let live = true;
    savedConnection().then(
      (saved) => {
        if (live && saved !== null) {
          setFields((now) => (now.address === "" ? fieldsOf(saved) : now));
        }
      },
      (failure) => live && onError(failure),
    );
    return () => {
      live = false;
    };
  }, []);

  const set = (change: Partial<Fields>) =>
    setFields((now) => ({ ...now, ...change }));

  const browse = async (field: FileField) => {
    try {
      const picked = await pickFile();
      if (picked !== null) {
        set({ [field]: picked });
      }
    } catch (failure) {
      onError(failure);
    }
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    onConnect(settingsOf(fields), given(fields.admin));
  };

  return (
    <form className="connect" onSubmit={submit}>
      <label>
        <span>{t("server.address")}</span>
        <input
          data-testid="server-address"
          type="text"
          value={fields.address}
          placeholder={t("server.addressPlaceholder")}
          spellCheck={false}
          onChange={(event) => set({ address: event.target.value })}
        />
      </label>
      <label>
        <span>{t("server.storage")}</span>
        <input
          className="short"
          data-testid="server-storage"
          type="text"
          value={fields.storage}
          spellCheck={false}
          onChange={(event) => set({ storage: event.target.value })}
        />
      </label>
      <label>
        <span>{t("server.admin")}</span>
        <input
          data-testid="server-admin"
          type="text"
          value={fields.admin}
          placeholder={t("server.adminPlaceholder")}
          spellCheck={false}
          onChange={(event) => set({ admin: event.target.value })}
        />
      </label>
      <label>
        <input
          data-testid="server-tls"
          type="checkbox"
          checked={fields.tls}
          onChange={(event) => set({ tls: event.target.checked })}
        />
        <span>{t("server.tls")}</span>
      </label>
      <button data-testid="connect" type="submit">
        {t("server.connect")}
      </button>
      {fields.tls && (
        <div className="tls">
          {FILES.map(([field, label, placeholder]) => (
            <label key={field}>
              <span>{t(label)}</span>
              <input
                data-testid={`server-${field}`}
                type="text"
                value={fields[field]}
                placeholder={t(placeholder)}
                spellCheck={false}
                onChange={(event) => set({ [field]: event.target.value })}
              />
              <button type="button" onClick={() => void browse(field)}>
                {t("server.browse")}
              </button>
            </label>
          ))}
          <label>
            <input
              data-testid="server-check-hostname"
              type="checkbox"
              checked={fields.checkHostname}
              onChange={(event) => set({ checkHostname: event.target.checked })}
            />
            <span>{t("server.checkHostname")}</span>
          </label>
          <label>
            <span>{t("server.hostname")}</span>
            <input
              data-testid="server-hostname"
              type="text"
              value={fields.serverHostname}
              placeholder={t("server.hostnamePlaceholder")}
              spellCheck={false}
              onChange={(event) => set({ serverHostname: event.target.value })}
            />
          </label>
        </div>
      )}
    </form>
  );
}
