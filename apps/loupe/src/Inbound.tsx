// The inbound references of one object: the objects whose current record
// refers to it, from the reverse-reference index of the open folder. The
// index is of the last transaction, whatever the "as of" switch holds.
// While the index job runs, the pane shows its progress and no list, so a
// list is whole or absent.

import { useEffect, useState } from "react";

import {
  describe,
  inbound,
  type InboundReply,
  onIndexState,
  onProgress,
} from "./api";
import { t } from "./i18n";

/** The most sources that the list shows before "Show all". */
const SOURCE_LIMIT = 1_000;

interface Props {
  oid: string;
  onSelect: (oid: string) => void;
  onError: (failure: unknown) => void;
}

export function Inbound({ oid, onSelect, onError }: Props) {
  const [reply, setReply] = useState<InboundReply | null>(null);
  // The records that the index job has read, from its progress events.
  const [done, setDone] = useState<number | null>(null);
  const [all, setAll] = useState(false);
  // Each end of the index job reads the list again.
  const [ends, setEnds] = useState(0);

  useEffect(() => {
    const stopState = onIndexState(() => setEnds((count) => count + 1));
    const stopProgress = onProgress((event) => {
      if (event.job === "index") {
        setDone(event.done);
      }
    });
    return () => {
      stopState();
      stopProgress();
    };
  }, []);

  // The effect drops a reply that comes after a newer read starts. The
  // parent gives a new `onError` at each render, so the effect does not
  // depend on it. The parent gives each object a new list.
  useEffect(() => {
    let live = true;
    inbound(oid).then(
      (found) => live && setReply(found),
      (failure) => {
        if (live) {
          onError(failure);
        }
      },
    );
    return () => {
      live = false;
    };
  }, [oid, ends]);

  let body;
  if (reply === null) {
    body = <p>{t("inbound.loading")}</p>;
  } else if (reply.state === "building") {
    body = (
      <p role="status" data-testid="inbound-building">
        {done === null
          ? t("inbound.building")
          : t("inbound.buildingDone", { done })}
      </p>
    );
  } else if (reply.state === "failed") {
    body = (
      <p className="error">
        {t("inbound.failed", { message: describe(reply.failure) })}
      </p>
    );
  } else {
    const shown = all ? reply.sources : reply.sources.slice(0, SOURCE_LIMIT);
    body = (
      <>
        <p className="status">{t("inbound.asOf", { tid: reply.tid })}</p>
        {reply.sources.length === 0 ? (
          <p>{t("inbound.none")}</p>
        ) : (
          <ul className="references" data-testid="inbound">
            {shown.map((source) => (
              <li key={source}>
                <button type="button" onClick={() => onSelect(source)}>
                  <span className="at">{source}</span>
                </button>
              </li>
            ))}
          </ul>
        )}
        {shown.length < reply.sources.length && (
          <p>
            {t("inbound.partial", {
              shown: shown.length,
              count: reply.sources.length,
            })}{" "}
            <button type="button" onClick={() => setAll(true)}>
              {t("state.showAll")}
            </button>
          </p>
        )}
      </>
    );
  }
  return (
    <>
      <h2>{t("inbound.title")}</h2>
      {body}
    </>
  );
}
