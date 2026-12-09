//! The message of one transaction: one JSON object on one line (ADR 0062,
//! section 3).
//!
//! The keys come in this order: `tid`, `user`, `description`, `extension`
//! and `objects`. The ids are in ZODB form. The user and the description
//! are text: each byte sequence that is not UTF-8 becomes U+FFFD. The
//! extension is the JSON of the decoded extension dict, or `null` when it
//! does not decode. Each pair of `objects` holds the oid of a record of the
//! transaction and its class, `module.name`, from the class pickle of the
//! record. A deletion has no class. A message holds no pickle bytes. The
//! extension leaves out the read set of the transaction, the key
//! `zoe.read_set` (ADR 0068, section 2).

use rmpv::Value;
use zoe_core::{PackReport, TxnInfo};

use crate::conflicts::READ_SET;
use crate::protocol::extension;

/// Return the line of `transaction`, with its `\n`.
pub(crate) fn line(transaction: &TxnInfo) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        128 + transaction.user.len()
            + transaction.description.len()
            + transaction.extension.len()
            + 48 * transaction.records.len(),
    );
    out.extend_from_slice(b"{\"tid\":\"");
    out.extend_from_slice(transaction.tid.repr().as_bytes());
    out.extend_from_slice(b"\",\"user\":");
    text(&mut out, &transaction.user);
    out.extend_from_slice(b",\"description\":");
    text(&mut out, &transaction.description);
    out.extend_from_slice(b",\"extension\":");
    match extension::unpickle(&transaction.extension) {
        Ok(value) => json(&mut out, &without_read_set(value)),
        Err(_) => out.extend_from_slice(b"null"),
    }
    out.extend_from_slice(b",\"objects\":[");
    for (n, record) in transaction.records.iter().enumerate() {
        if n > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"[\"");
        out.extend_from_slice(record.oid.repr().as_bytes());
        out.extend_from_slice(b"\",");
        match &record.data {
            Some(data) => string(&mut out, &class_of(data)),
            None => out.extend_from_slice(b"null"),
        }
        out.push(b']');
    }
    out.extend_from_slice(b"]}\n");
    out
}

/// Return the extension map `value` without the key of the read set.
fn without_read_set(value: Value) -> Value {
    match value {
        Value::Map(pairs) => Value::Map(
            pairs
                .into_iter()
                .filter(|(key, _)| key.as_str() != Some(READ_SET))
                .collect(),
        ),
        value => value,
    }
}

/// Return the class of the record `data` as `module.name`, from its class
/// pickle alone. A class pickle that names no class, or does not decode,
/// gives `PackReport::UNKNOWN_CLASS`, as `zoe pack --dry-run` names it.
fn class_of(data: &[u8]) -> String {
    match zoe_pickle::decode_class_key(data) {
        Ok(Some(class)) => class,
        Ok(None) | Err(_) => PackReport::UNKNOWN_CLASS.to_owned(),
    }
}

/// Write `bytes` as a JSON string. Each byte sequence that is not UTF-8
/// becomes U+FFFD.
fn text(out: &mut Vec<u8>, bytes: &[u8]) {
    string(out, &String::from_utf8_lossy(bytes));
}

/// Write `value` as a JSON string, with its escapes.
fn string(out: &mut Vec<u8>, value: &str) {
    serde_json::to_writer(out, value).expect("a write to memory does not fail");
}

/// Write `value`, a value of the decoded extension, as JSON. `None` gives
/// `null`, a bool a bool, an int and a finite float a number, a float that
/// is not finite `null`, a `str` and `bytes` a string, a tuple or a list an
/// array, and a dict an object. The keys of an object keep the order of
/// the dict.
fn json(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Nil | Value::Ext(..) => out.extend_from_slice(b"null"),
        Value::Boolean(true) => out.extend_from_slice(b"true"),
        Value::Boolean(false) => out.extend_from_slice(b"false"),
        Value::Integer(n) => match (n.as_i64(), n.as_u64()) {
            (Some(n), _) => out.extend_from_slice(n.to_string().as_bytes()),
            (None, Some(n)) => out.extend_from_slice(n.to_string().as_bytes()),
            (None, None) => out.extend_from_slice(b"null"),
        },
        Value::F32(f) => float(out, f64::from(*f)),
        Value::F64(f) => float(out, *f),
        Value::String(s) => text(out, s.as_bytes()),
        Value::Binary(bytes) => text(out, bytes),
        Value::Array(items) => {
            out.push(b'[');
            for (n, item) in items.iter().enumerate() {
                if n > 0 {
                    out.push(b',');
                }
                json(out, item);
            }
            out.push(b']');
        }
        Value::Map(pairs) => {
            out.push(b'{');
            for (n, (key, item)) in pairs.iter().enumerate() {
                if n > 0 {
                    out.push(b',');
                }
                match key {
                    Value::String(s) => text(out, s.as_bytes()),
                    Value::Binary(bytes) => text(out, bytes),
                    // The decode gives only `str` and `bytes` keys. Another
                    // key becomes the text of its JSON.
                    other => {
                        let mut key = Vec::new();
                        json(&mut key, other);
                        text(out, &key);
                    }
                }
                out.push(b':');
                json(out, item);
            }
            out.push(b'}');
        }
    }
}

/// Write `f` as a JSON number, or `null` when it is not finite.
fn float(out: &mut Vec<u8>, f: f64) {
    if f.is_finite() {
        serde_json::to_writer(out, &f).expect("a write to memory does not fail");
    } else {
        out.extend_from_slice(b"null");
    }
}

#[cfg(test)]
mod tests {
    use zoe_core::{Oid, RecordInfo, Tid};

    use super::*;

    fn transaction(extension: Vec<u8>, records: Vec<RecordInfo>) -> TxnInfo {
        TxnInfo {
            tid: Tid(0x03f1_a2b3_c4d5_e6f7),
            user: b"admin".to_vec(),
            description: b"/site/front-page".to_vec(),
            extension,
            records,
        }
    }

    fn record(oid: u64, data: Option<&[u8]>) -> RecordInfo {
        RecordInfo {
            oid: Oid(oid),
            tid: Tid(0x03f1_a2b3_c4d5_e6f7),
            data: data.map(<[u8]>::to_vec),
        }
    }

    #[test]
    fn a_message_has_its_keys_in_order_on_one_line() {
        let mapping = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01.";
        let ext = extension::pickle(&Value::Map(vec![(
            Value::from("zoe.request_method"),
            Value::from("POST"),
        )]))
        .unwrap();
        let line = line(&transaction(
            ext,
            vec![record(0, Some(mapping)), record(0x1f, None)],
        ));
        assert_eq!(
            String::from_utf8(line).unwrap(),
            "{\"tid\":\"0x03f1a2b3c4d5e6f7\",\"user\":\"admin\",\"description\":\"/site/front-page\",\
             \"extension\":{\"zoe.request_method\":\"POST\"},\
             \"objects\":[[\"0x00\",\"persistent.mapping.PersistentMapping\"],[\"0x1f\",null]]}\n"
        );
    }

    #[test]
    fn text_that_is_not_utf8_escapes_and_bad_classes_have_a_name() {
        let mut txn = transaction(Vec::new(), vec![record(1, Some(b"not a pickle"))]);
        txn.user = b"caf\xe9 \"q\"\n".to_vec();
        let line = String::from_utf8(line(&txn)).unwrap();
        assert!(
            line.contains("\"user\":\"caf\u{fffd} \\\"q\\\"\\n\""),
            "{line}"
        );
        assert!(line.contains("\"extension\":{}"), "{line}");
        assert!(line.contains("[\"0x01\",\"<unknown>\"]"), "{line}");
        assert_eq!(line.matches('\n').count(), 1);
    }

    #[test]
    fn the_extension_maps_each_value_and_null_when_it_does_not_decode() {
        let mut out = Vec::new();
        json(
            &mut out,
            &Value::Map(vec![
                (Value::from("n"), Value::from(-3)),
                (Value::from("u"), Value::from(u64::MAX)),
                (Value::from("f"), Value::F64(0.5)),
                (Value::from("inf"), Value::F64(f64::INFINITY)),
                (
                    Value::Binary(b"k\xff".to_vec()),
                    Value::Binary(b"v".to_vec()),
                ),
                (
                    Value::from("l"),
                    Value::Array(vec![Value::Nil, Value::Boolean(true)]),
                ),
            ]),
        );
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "{\"n\":-3,\"u\":18446744073709551615,\"f\":0.5,\"inf\":null,\"k\u{fffd}\":\"v\",\"l\":[null,true]}"
        );
        let line = String::from_utf8(line(&transaction(b"\x80\x03N.".to_vec(), vec![]))).unwrap();
        assert!(
            line.contains("\"extension\":null,\"objects\":[]}"),
            "{line}"
        );
    }

    #[test]
    fn the_extension_leaves_out_the_read_set() {
        let pickle = extension::pickle(&Value::Map(vec![
            (Value::from(READ_SET), Value::Binary(vec![0; 16])),
            (Value::from("a"), Value::from(1)),
        ]))
        .unwrap();
        let line = String::from_utf8(line(&transaction(pickle, vec![]))).unwrap();
        assert!(line.contains("\"extension\":{\"a\":1},"), "{line}");
    }
}
