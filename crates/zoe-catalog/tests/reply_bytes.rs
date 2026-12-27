//! Tests of the codec of a reply on its msgpack bytes (ADR 0059, section 8).
//!
//! - `encode_reply_bytes` gives the bytes of the value of `encode_reply`.
//! - `decode_reply_bytes` reads them as `decode_reply` reads the value, and
//!   each row keeps its bytes.
//! - A row that is not one msgpack value goes out as nil.
//! - Cut bytes, bytes after the reply and a reply of another form are
//!   errors.

use rmpv::Value;
use zoe_catalog::cell::EXT_DATE_TIME;
use zoe_catalog::text::{TextError, TextErrorKind};
use zoe_catalog::vector::Passage;
use zoe_catalog::{
    Fallback, Reason, Reply, decode_reply, decode_reply_bytes, encode_reply, encode_reply_bytes,
};

const TID: u64 = 0x0102_0304_0506_0708;

fn packed(value: &Value) -> Vec<u8> {
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, value).unwrap();
    bytes
}

/// The bytes of a row whose cells are `cells`.
fn row(cells: Vec<Value>) -> Vec<u8> {
    packed(&Value::Array(cells))
}

/// A row with a cell of each type.
fn wide_row() -> Vec<u8> {
    row(vec![
        Value::Nil,
        Value::from(true),
        Value::from(200),
        Value::from(-40_000),
        Value::F64(1.5),
        Value::from("caf\u{e9}"),
        Value::Binary(vec![1; 300]),
        Value::Array(vec![Value::from("a"), Value::Array(Vec::new())]),
        Value::Map(vec![(Value::from("k"), Value::from(1))]),
        Value::Ext(1, Vec::new()),
        Value::Ext(EXT_DATE_TIME, vec![7; 16]),
        Value::Ext(EXT_DATE_TIME, vec![7; 12]),
    ])
}

/// A reply with each key, and rows of more than one width.
fn full() -> Reply {
    Reply {
        rids: vec![5, -7, i32::MIN],
        scores: Some(vec![900, 12, -3]),
        len: 3,
        actual: 1 << 40,
        rows: Some(vec![Some(wide_row()), None, Some(row(Vec::new()))]),
        paths: Some(vec![Some("/site/\u{e9}".into()), None, Some("/b".into())]),
        passages: Some(vec![vec![Passage {
            index: "SearchableText".into(),
            number: 3,
            start: 0,
            end: 6,
            score: None,
            text: "b\u{e9}ton".into(),
        }]]),
        pending: Some(3),
        vx: Some("lag".into()),
        ..Reply::default()
    }
}

#[test]
fn the_bytes_are_those_of_the_value_and_read_as_the_same_answer() {
    let many = Reply {
        rids: (0..300).collect(),
        len: 300,
        actual: 300,
        rows: Some(vec![Some(wide_row()); 300]),
        paths: Some(vec![Some("/site/a".into()); 300]),
        ..Reply::default()
    };
    let empty = Reply {
        rows: Some(Vec::new()),
        paths: Some(Vec::new()),
        ..Reply::default()
    };
    let error = Reply {
        error: Some(TextError::new(TextErrorKind::Lag, "the text")),
        ..Reply::default()
    };
    let mut answers: Vec<_> = [Reply::default(), full(), many, empty, error]
        .map(Ok)
        .into();
    answers.push(Err(Fallback::new(Reason::NotReady, "the text")));
    for answer in answers {
        let bytes = encode_reply_bytes(TID, &answer);
        let value = encode_reply(TID, &answer).into_value();
        assert!(bytes == packed(&value), "{value}");
        let read = decode_reply_bytes(&bytes);
        assert_eq!(read, decode_reply(&value));
        let (tid, read) = read.unwrap();
        assert_eq!(tid, TID);
        assert_eq!(
            read,
            answer.map_err(|f| (f.reason.name().to_owned(), f.why))
        );
    }
}

#[test]
fn a_row_that_is_not_one_value_goes_out_as_nil() {
    let mut long = wide_row();
    long.push(0xc0);
    let cut = wide_row()[..20].to_vec();
    let reply = Reply {
        rows: Some(vec![
            Some(cut),
            Some(Vec::new()),
            Some(long),
            Some(wide_row()),
        ]),
        paths: Some(vec![None; 4]),
        ..Reply::default()
    };
    let (_, read) = decode_reply_bytes(&encode_reply_bytes(TID, &Ok(reply))).unwrap();
    let rows = read.unwrap().rows.unwrap();
    assert_eq!(rows, [None, None, None, Some(wide_row())]);
}

#[test]
fn bytes_of_another_form_are_an_error() {
    let good = encode_reply_bytes(TID, &Ok(full()));
    assert!(decode_reply_bytes(&good).is_ok());
    for end in 0..good.len() {
        assert!(decode_reply_bytes(&good[..end]).is_err(), "cut at {end}");
    }
    let mut long = good.clone();
    long.push(0xc0);
    assert!(decode_reply_bytes(&long).is_err());
    assert!(decode_reply_bytes(&packed(&Value::Nil)).is_err());

    let Value::Map(items) = rmpv::decode::read_value(&mut good.as_slice()).unwrap() else {
        panic!("a reply is a map");
    };
    for at in 0..items.len() {
        let mut other = items.clone();
        other[at].1 = Value::Boolean(true);
        let bytes = packed(&Value::Map(other));
        assert!(decode_reply_bytes(&bytes).is_err(), "{}", items[at].0);
    }
    // A row that is neither nil nor an array.
    let at = items.iter().position(|(k, _)| k.as_str() == Some("rows"));
    let mut other = items.clone();
    other[at.unwrap()].1 = Value::Array(vec![Value::from(1)]);
    assert!(decode_reply_bytes(&packed(&Value::Map(other))).is_err());
    // Rows that are nil are no rows, and an unknown key is left out.
    let mut other = items;
    other[at.unwrap()].1 = Value::Nil;
    other.push(("new".into(), Value::Array(vec![Value::from(1)])));
    let (_, read) = decode_reply_bytes(&packed(&Value::Map(other))).unwrap();
    let expected = Reply {
        rows: None,
        ..full()
    };
    assert_eq!(read, Ok(expected));
}
