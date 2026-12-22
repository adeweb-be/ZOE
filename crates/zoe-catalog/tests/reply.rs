//! Acceptance test of the codec of a reply (ADR 0059, section 8): each form
//! that `encode_reply` gives comes back from `decode_reply` as the same
//! value.
//!
//! - An answer with and without scores, rows, paths, passages, a pending
//!   count and the reason of a failure of the vector side.
//! - Each error of a text clause or of a vector clause.
//! - Each reason of a fallback.
//! - A key and a reason that this version does not know: the key is left
//!   out, the reason keeps its name.
//! - A reply of another form is an error.

use rmpv::Value;
use zoe_catalog::cell::{self, EXT_DATE_TIME, EXT_MISSING};
use zoe_catalog::text::{TextError, TextErrorKind};
use zoe_catalog::vector::Passage;
use zoe_catalog::{Answer, Fallback, Reason, Reply, Wire, decode_reply, encode_reply};

const TID: u64 = 0x0102_0304_0506_0708;

/// The value on the wire of `answer`.
fn on_the_wire(answer: &Result<Reply, Fallback>) -> Value {
    let value = encode_reply(TID, answer).into_value();
    // The bytes of the msgpack value, as a client reads them.
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, &value).unwrap();
    rmpv::decode::read_value(&mut bytes.as_slice()).unwrap()
}

/// `answer` after the codec, with the name of the reason of a fallback.
fn read(answer: &Result<Reply, Fallback>) -> Answer {
    let (tid, found) = decode_reply(&on_the_wire(answer)).expect("a reply");
    assert_eq!(tid, TID);
    found
}

fn passage(number: u32, score: Option<i32>) -> Passage {
    Passage {
        index: "SearchableText".into(),
        number,
        start: number * 800,
        end: number * 800 + 6,
        score,
        text: "b\u{e9}ton".into(),
    }
}

/// A row of msgpack: the array of an int, a str and nil.
fn row() -> Vec<u8> {
    vec![0x93, 0x07, 0xa1, b'a', 0xc0]
}

#[test]
fn an_answer_comes_back_as_it_is() {
    let plain = Reply {
        rids: vec![5, -7, i32::MIN, i32::MAX],
        len: 4,
        actual: 1 << 40,
        ..Reply::default()
    };
    let with_rows = Reply {
        rows: Some(vec![Some(row()), None]),
        paths: Some(vec![Some("/site/\u{e9}".into()), None]),
        ..plain.clone()
    };
    let searched = Reply {
        scores: Some(vec![900, 12, 0, -3]),
        passages: Some(vec![
            vec![passage(0, Some(-250_000)), passage(3, None)],
            Vec::new(),
        ]),
        pending: Some(3),
        vx: Some("lag".into()),
        ..with_rows.clone()
    };
    let empty_lists = Reply {
        scores: Some(Vec::new()),
        rows: Some(Vec::new()),
        paths: Some(Vec::new()),
        passages: Some(Vec::new()),
        pending: Some(0),
        ..Reply::default()
    };
    for reply in [Reply::default(), plain, with_rows, searched, empty_lists] {
        assert_eq!(read(&Ok(reply.clone())), Ok(reply));
    }
}

#[test]
fn the_cells_of_a_row_come_back_as_they_are() {
    // An int, a `Missing.Value` and a `DateTime` that msgpack writes in
    // more than one form.
    let mut bytes = vec![0x93, 0xd1, 0x00, 0xc8, 0xc7, 0x00, EXT_MISSING as u8];
    bytes.extend([0xc7, 0x10, EXT_DATE_TIME as u8]);
    bytes.extend(1_500_000_000_000_000i64.to_be_bytes());
    bytes.extend(b"\x00GMT+0+0");
    let cells = cell::decode(&bytes).expect("the cells");
    assert!(matches!(&cells, Wire::Array(items) if items.len() == 3));
    let reply = Reply {
        rids: vec![1],
        rows: Some(vec![Some(bytes)]),
        paths: Some(vec![None]),
        ..Reply::default()
    };
    let rows = read(&Ok(reply)).unwrap().rows.unwrap();
    assert_eq!(cell::decode(rows[0].as_deref().unwrap()), Some(cells));
}

#[test]
fn each_error_comes_back_as_it_is() {
    for kind in [
        TextErrorKind::Unavailable,
        TextErrorKind::Packed,
        TextErrorKind::Cleared,
        TextErrorKind::Corrupt,
        TextErrorKind::TooLarge,
        TextErrorKind::Lag,
        TextErrorKind::NoVector,
        TextErrorKind::Unsupported,
    ] {
        let reply = Reply {
            error: Some(TextError::new(kind, "the text")),
            ..Reply::default()
        };
        assert_eq!(read(&Ok(reply.clone())), Ok(reply));
    }
}

#[test]
fn each_fallback_comes_back_with_its_name_and_its_text() {
    for reason in Reason::ALL {
        let found = read(&Err(Fallback::new(reason, "the text"))).unwrap_err();
        assert_eq!(found, (reason.name().to_owned(), "the text".to_owned()));
        assert_eq!(Reason::from_name(&found.0), Some(reason));
    }
}

#[test]
fn a_reply_of_a_newer_server_reads() {
    let mut value = on_the_wire(&Ok(Reply::default()));
    let Value::Map(items) = &mut value else {
        panic!("a reply is a map");
    };
    items.push(("new".into(), Value::Boolean(true)));
    assert_eq!(decode_reply(&value), Ok((TID, Ok(Reply::default()))));

    let refused = Value::Map(vec![
        ("tid".into(), Value::Binary(TID.to_be_bytes().to_vec())),
        ("f".into(), "a_new_reason".into()),
        ("why".into(), "the text".into()),
    ]);
    assert_eq!(
        decode_reply(&refused),
        Ok((TID, Err(("a_new_reason".into(), "the text".into()))))
    );
}

#[test]
fn a_reply_of_another_form_is_an_error() {
    let good = on_the_wire(&Ok(Reply {
        rids: vec![1],
        scores: Some(vec![1]),
        rows: Some(vec![Some(row())]),
        paths: Some(vec![None]),
        passages: Some(vec![vec![passage(0, None)]]),
        pending: Some(0),
        vx: Some("lag".into()),
        ..Reply::default()
    }));
    let Value::Map(items) = &good else {
        panic!("a reply is a map");
    };
    assert!(decode_reply(&good).is_ok());
    assert!(decode_reply(&Value::Nil).is_err());
    for at in 0..items.len() {
        // Each known key with a value of another type.
        let mut other = items.clone();
        other[at].1 = Value::Boolean(true);
        assert!(decode_reply(&Value::Map(other)).is_err(), "{}", items[at].0);
    }
    for key in ["tid", "r", "n", "a"] {
        let without = items.iter().filter(|(k, _)| k.as_str() != Some(key));
        let without = Value::Map(without.cloned().collect());
        assert!(decode_reply(&without).is_err(), "without {key}");
    }
    for key in ["r", "sc"] {
        let mut cut = items.clone();
        for (k, v) in &mut cut {
            if k.as_str() == Some(key) {
                *v = Value::Binary(vec![0; 5]);
            }
        }
        assert!(decode_reply(&Value::Map(cut)).is_err(), "5 bytes of {key}");
    }
}
