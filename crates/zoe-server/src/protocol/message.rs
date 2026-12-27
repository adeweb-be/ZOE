//! The messages of ZEO 6 with msgpack: `[message_id, flags, method, args]`.
//!
//! A call of a client that declared the extension `trace_context` can have
//! a fifth element: its trace context, a map. Its key `traceparent` holds
//! a W3C traceparent.
//!
//! A reply has the method `.reply`. Its flags are 0, or 2 when it carries
//! an error. The args of an error are `[class, args]`, as ZEO's
//! `reduce_exception` gives them.

use rmpv::Value;
use zoe_core::{Oid, Tid};
use zoe_wire::{ERROR, HEARTBEAT, REPLY, TRACEPARENT, msgpack, p64};

/// The decode budget for one frame. rmpv spends about two steps on each
/// level of arrays or maps, so this allows about 60 levels. A deeper frame
/// is not a call. The bound keeps the decode far from the end of the stack
/// of a runtime thread. A stock server takes deeper frames. A ZEO message
/// nests at most about 3 levels, and the extension of a transaction as deep
/// as its dict.
const MAX_DEPTH: usize = 128;

/// The most msgpack values in one frame, the message itself included. rmpv
/// makes a `Value` of 40 bytes for each value, and an array or a map takes
/// more. So without this bound, a frame of 1-byte values costs about 40
/// times its size in memory. With it, the values of one frame take at most
/// about 16.2 MiB. The worst case is chains of arrays of one element: rmpv
/// gives each array room for 4 values, so a value takes about 176 bytes. A
/// message of a stock client has fewer than 20 values: a record is one
/// `bin` value, whatever its size.
const MAX_VALUES: usize = 100_000;

/// A call from the client.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Call {
    /// The message id. The reply carries it back, whatever its type.
    pub(crate) id: Value,
    /// True for a call that gets no reply, as `storea` and `tpc_begin`.
    pub(crate) oneway: bool,
    /// The name of the method.
    pub(crate) method: String,
    /// The arguments.
    pub(crate) args: Vec<Value>,
    /// The trace context: the fifth element of the message, a map. Only a
    /// connection that declared `trace_context` can send it.
    pub(crate) context: Option<Vec<(Value, Value)>>,
}

impl Call {
    /// Tell if the call is a heartbeat.
    pub(crate) fn is_heartbeat(&self) -> bool {
        self.id.as_i64() == Some(HEARTBEAT)
    }

    /// Return the text of the key `traceparent` of the trace context, if
    /// the call has one.
    pub(crate) fn traceparent(&self) -> Option<&str> {
        self.context
            .as_ref()?
            .iter()
            .find(|(key, _)| key.as_str() == Some(TRACEPARENT))?
            .1
            .as_str()
    }
}

/// Decode the frame of a call. Return a text that says why the frame is
/// not a call.
pub(crate) fn decode(frame: &[u8]) -> Result<Call, String> {
    let value = decode_value(frame)?;
    let Value::Array(parts) = value else {
        return Err("a message is not an array".into());
    };
    let (id, flags, method, args, context) = match <[Value; 5]>::try_from(parts) {
        Ok([id, flags, method, args, context]) => (id, flags, method, args, Some(context)),
        Err(parts) => match <[Value; 4]>::try_from(parts) {
            Ok([id, flags, method, args]) => (id, flags, method, args, None),
            Err(_) => return Err("a message does not have four or five parts".into()),
        },
    };
    let context = match context {
        None => None,
        Some(Value::Map(pairs)) => Some(pairs),
        Some(_) => return Err("the trace context is not a map".into()),
    };
    // The stock client sends its heartbeat with nil args. A heartbeat gets
    // no reply, so its other parts do not matter. It keeps its trace
    // context, because only a connection that declared `trace_context`
    // can send one.
    if id.as_i64() == Some(HEARTBEAT) {
        return Ok(Call {
            id,
            oneway: true,
            method: String::new(),
            args: Vec::new(),
            context,
        });
    }
    let oneway = match flags {
        Value::Boolean(flag) => flag,
        Value::Integer(n) => n.as_u64() != Some(0),
        Value::Nil => false,
        _ => return Err("the flags are not a bool or an int".into()),
    };
    let method = match method {
        Value::String(text) => text.into_str().ok_or("the method is not UTF-8")?,
        _ => return Err("the method is not a string".into()),
    };
    let args = match args {
        Value::Array(args) => args,
        _ => return Err("the args are not an array".into()),
    };
    Ok(Call {
        id,
        oneway,
        method,
        args,
        context,
    })
}

/// Decode the msgpack value of `frame` within the bounds of a frame: its
/// values and its depth. The bounds hold before rmpv builds a value.
/// Return a text that says why the bytes are not one value.
pub(crate) fn decode_value(frame: &[u8]) -> Result<Value, String> {
    let (value, rest) = decode_first(frame)?;
    if !rest.is_empty() {
        return Err("bytes after the message".into());
    }
    Ok(value)
}

/// Decode the first msgpack value of `bytes` within the bounds of a frame,
/// as `decode_value` does. Return it and the bytes after it.
pub(crate) fn decode_first(bytes: &[u8]) -> Result<(Value, &[u8]), String> {
    check_values(bytes, MAX_VALUES)?;
    let mut rest = bytes;
    let value =
        rmpv::decode::read_value_with_max_depth(&mut rest, MAX_DEPTH).map_err(|e| e.to_string())?;
    Ok((value, rest))
}

/// Encode the reply to the call `id` with `result`.
pub(crate) fn reply(id: Value, result: Value) -> Vec<u8> {
    reply_of(&id, &result)
}

/// Encode the reply to the call `id` with `result`, as `reply` does, from
/// borrowed values.
pub(crate) fn reply_of(id: &Value, result: &Value) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16 + size_hint(id) + size_hint(result));
    reply_head(&mut bytes, id);
    write(&mut bytes, result);
    bytes
}

/// Encode the reply to the call `id`, as `reply` does. `result` holds the
/// msgpack bytes of one value.
pub(crate) fn encoded_reply(id: &Value, result: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16 + size_hint(id) + result.len());
    reply_head(&mut bytes, id);
    bytes.extend_from_slice(result);
    bytes
}

/// Write the bytes of a reply to the call `id` before its result: an
/// array of 4 values, then the id, the flags 0 and the method.
fn reply_head(bytes: &mut Vec<u8>, id: &Value) {
    bytes.push(0x94);
    write(bytes, id);
    bytes.push(0x00);
    bytes.push(0xa6);
    bytes.extend_from_slice(REPLY.as_bytes());
}

/// Encode the reply to the call `id` of a load that found a record:
/// `[data, serial, next]`. Return it in three parts: the bytes before
/// `data`, `data` itself in its own buffer, and the bytes after it. The
/// parts one after the other are the bytes of `reply_of` with the same
/// values, so a stock client gets the same frame. `data` is not copied.
pub(crate) fn load_reply(id: &Value, data: Vec<u8>, serial: &Value, next: &Value) -> Vec<Vec<u8>> {
    let mut head = Vec::with_capacity(32 + size_hint(id));
    reply_head(&mut head, id);
    // The result: an array of 3 values, the first of them bin data.
    head.push(0x93);
    // A record is shorter than 4 GiB: the core refuses a longer one.
    let len = u32::try_from(data.len()).expect("a record of less than 4 GiB");
    msgpack::write_bin_head(&mut head, len);
    let mut tail = Vec::with_capacity(size_hint(serial) + size_hint(next));
    write(&mut tail, serial);
    write(&mut tail, next);
    vec![head, data, tail]
}

/// The size of `value` in msgpack, or a little more. A buffer of this
/// capacity holds the value without a copy.
fn size_hint(value: &Value) -> usize {
    match value {
        Value::Binary(bytes) | Value::Ext(_, bytes) => 6 + bytes.len(),
        Value::String(text) => 5 + text.as_bytes().len(),
        Value::Array(items) => 5 + items.iter().map(size_hint).sum::<usize>(),
        Value::Map(items) => {
            5 + items
                .iter()
                .map(|(key, value)| size_hint(key) + size_hint(value))
                .sum::<usize>()
        }
        _ => 9,
    }
}

/// Write `value` to `bytes`.
fn write(bytes: &mut Vec<u8>, value: &Value) {
    // A write to a vector never fails.
    rmpv::encode::write_value(bytes, value).expect("write to a vector");
}

/// Encode the error reply to the call `id`: the exception `class` with
/// `args`.
pub(crate) fn error(id: Value, class: &str, args: Value) -> Vec<u8> {
    encode(Value::Array(vec![
        id,
        Value::from(ERROR),
        Value::from(REPLY),
        Value::Array(vec![Value::from(class), args]),
    ]))
}

/// Encode the invalidation of the commit `tid`, which wrote `oids`.
pub(crate) fn invalidation(tid: Tid, oids: Vec<Oid>) -> Vec<u8> {
    let oids = oids.into_iter().map(|oid| p64(oid.0)).collect();
    notify(
        "invalidateTransaction",
        vec![p64(tid.0), Value::Array(oids)],
    )
}

/// Encode a call of the server to the client: `method` with `args`. It
/// has the id 0 and the flags true, and it gets no reply.
pub(crate) fn notify(method: &str, args: Vec<Value>) -> Vec<u8> {
    encode(Value::Array(vec![
        Value::from(0),
        Value::Boolean(true),
        Value::from(method),
        Value::Array(args),
    ]))
}

fn encode(value: Value) -> Vec<u8> {
    let mut bytes = Vec::new();
    write(&mut bytes, &value);
    bytes
}

/// Check that the first msgpack value of `frame` has at most `max` values,
/// itself included, before rmpv builds them. The scan reads only the
/// markers and the lengths, and it allocates nothing. It counts each value
/// that an array or a map announces, so a false count over `max` fails at
/// once. A frame that ends too early passes, and rmpv refuses it.
fn check_values(frame: &[u8], max: usize) -> Result<(), String> {
    let too_many = || format!("a message has more than {max} values");
    let max = max as u64;
    // The values that the scan read, and the values that it must still read.
    let (mut read, mut pending) = (0u64, 1u64);
    let mut at = 0usize;
    while pending > 0 {
        let Some(&marker) = frame.get(at) else {
            return Ok(());
        };
        at += 1;
        pending -= 1;
        read += 1;
        // The bytes after the marker, and the values that it announces.
        let (skip, values) = match marker {
            0x80..=0x8f => (0, 2 * u64::from(marker & 0x0f)),
            0x90..=0x9f => (0, u64::from(marker & 0x0f)),
            0xa0..=0xbf => (u64::from(marker & 0x1f), 0),
            0xc4 | 0xd9 => (1 + length(frame, at, 1), 0),
            0xc5 | 0xda => (2 + length(frame, at, 2), 0),
            0xc6 | 0xdb => (4 + length(frame, at, 4), 0),
            0xc7 => (2 + length(frame, at, 1), 0),
            0xc8 => (3 + length(frame, at, 2), 0),
            0xc9 => (5 + length(frame, at, 4), 0),
            0xcc | 0xd0 => (1, 0),
            0xcd | 0xd1 | 0xd4 => (2, 0),
            0xd5 => (3, 0),
            0xca | 0xce | 0xd2 => (4, 0),
            0xd6 => (5, 0),
            0xcb | 0xcf | 0xd3 => (8, 0),
            0xd7 => (9, 0),
            0xd8 => (17, 0),
            0xdc => (2, length(frame, at, 2)),
            0xdd => (4, length(frame, at, 4)),
            0xde => (2, 2 * length(frame, at, 2)),
            0xdf => (4, 2 * length(frame, at, 4)),
            // A fixint, nil, a bool, or the reserved marker, which rmpv
            // reads as nil.
            _ => (0, 0),
        };
        pending += values;
        if read + pending > max {
            return Err(too_many());
        }
        at = at.saturating_add(usize::try_from(skip).unwrap_or(usize::MAX));
    }
    Ok(())
}

/// Return the big-endian number of `size` bytes at `at` in `frame`, or 0
/// when the frame ends before it.
fn length(frame: &[u8], at: usize, size: usize) -> u64 {
    frame
        .get(at..)
        .and_then(|rest| msgpack::big_endian(rest, size))
        .map_or(0, |n| n as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(value: Value) -> Vec<u8> {
        encode(value)
    }

    #[test]
    fn a_call_decodes_with_any_message_id() {
        let id = Value::Array(vec![Value::Binary(vec![0; 8]), Value::Binary(vec![1; 8])]);
        let bytes = frame(Value::Array(vec![
            id.clone(),
            Value::Boolean(false),
            Value::from("loadBefore"),
            Value::Array(vec![Value::Nil]),
        ]));
        let call = decode(&bytes).unwrap();
        assert_eq!(call.id, id);
        assert!(!call.oneway);
        assert_eq!(call.method, "loadBefore");
        assert_eq!(call.args, vec![Value::Nil]);
    }

    #[test]
    fn a_reply_is_the_array_of_the_id_the_flags_the_method_and_the_result() {
        let load = Value::Array(vec![
            Value::Binary(vec![7; 1000]),
            Value::Binary(vec![0; 8]),
            Value::Nil,
        ]);
        for id in [Value::from(1), Value::from(70_000), Value::from("id")] {
            for result in [
                load.clone(),
                Value::Nil,
                Value::Map(vec![(Value::from("k"), load.clone())]),
            ] {
                let expected = frame(Value::Array(vec![
                    id.clone(),
                    Value::from(0),
                    Value::from(".reply"),
                    result.clone(),
                ]));
                assert_eq!(reply_of(&id, &result), expected);
                assert_eq!(reply(id.clone(), result.clone()), expected);
                assert!(size_hint(&result) + 16 + size_hint(&id) >= expected.len());
            }
        }
    }

    #[test]
    fn a_load_reply_in_parts_is_the_reply_of_the_same_values() {
        let serial = Value::Binary(vec![3; 8]);
        for len in [0, 1, 255, 256, 65_535, 65_536, 100_003] {
            let data: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
            for next in [Value::Nil, Value::Binary(vec![4; 8])] {
                for id in [Value::from(7), Value::from(70_000), Value::from("id")] {
                    let parts = load_reply(&id, data.clone(), &serial, &next);
                    assert_eq!(parts[1], data);
                    let result = Value::Array(vec![
                        Value::Binary(data.clone()),
                        serial.clone(),
                        next.clone(),
                    ]);
                    assert_eq!(parts.concat(), reply_of(&id, &result));
                }
            }
        }
    }

    #[test]
    fn a_heartbeat_has_the_id_minus_one() {
        let bytes = frame(Value::Array(vec![
            Value::from(-1),
            Value::from(0),
            Value::from(".reply"),
            Value::Array(vec![]),
        ]));
        assert!(decode(&bytes).unwrap().is_heartbeat());
    }

    #[test]
    fn the_heartbeat_of_a_stock_client_with_nil_args_is_a_heartbeat() {
        // [-1, 0, ".reply", nil], as ZEO 6.2 sends it.
        let bytes = [
            0x94, 0xff, 0x00, 0xa6, b'.', b'r', b'e', b'p', b'l', b'y', 0xc0,
        ];
        assert!(decode(&bytes).unwrap().is_heartbeat());
    }

    #[test]
    fn a_frame_nested_too_deep_is_refused() {
        let mut deep = vec![0x91; 100_000];
        deep.push(0xc0);
        assert!(decode(&deep).is_err());
        // A call with 20 levels of arrays in its args decodes.
        let mut args = Value::Nil;
        for _ in 0..20 {
            args = Value::Array(vec![args]);
        }
        let bytes = frame(Value::Array(vec![
            Value::from(1),
            Value::Boolean(false),
            Value::from("ping"),
            Value::Array(vec![args.clone()]),
        ]));
        assert_eq!(decode(&bytes).unwrap().args, vec![args]);
    }

    /// Return the number of values in `value`, itself included.
    fn values(value: &Value) -> usize {
        1 + match value {
            Value::Array(items) => items.iter().map(values).sum(),
            Value::Map(pairs) => pairs.iter().map(|(k, v)| values(k) + values(v)).sum(),
            _ => 0,
        }
    }

    /// A value with each marker of msgpack: each width of int, of float, of
    /// str, of bin, of ext, of array and of map. With `long`, it has the
    /// markers of 32 bits too.
    fn each_marker(long: bool) -> Value {
        let mut items = vec![
            Value::Nil,
            Value::Boolean(true),
            Value::from(7),
            Value::from(-7),
            Value::from(200u8),
            Value::from(60_000u16),
            Value::from(70_000u32),
            Value::from(u64::MAX),
            Value::from(-100i8),
            Value::from(-1_000i16),
            Value::from(-100_000i32),
            Value::from(-10_000_000_000i64),
            Value::F32(1.5),
            Value::F64(2.5),
            Value::from("x"),
            Value::from("y".repeat(40)),
            Value::from("z".repeat(300)),
            Value::Binary(vec![1; 3]),
            Value::Binary(vec![2; 300]),
            Value::Array((0..20).map(Value::from).collect()),
            Value::Map((0..3).map(|n| (Value::from(n), Value::Nil)).collect()),
            Value::Map((0..20).map(|n| (Value::from(n), Value::Nil)).collect()),
        ];
        for len in [1, 2, 4, 8, 16, 3, 300] {
            items.push(Value::Ext(5, vec![0; len]));
        }
        if long {
            items.extend([
                Value::from("s".repeat(70_000)),
                Value::Binary(vec![3; 70_000]),
                Value::Ext(5, vec![0; 70_000]),
                Value::Array(vec![Value::Nil; 70_000]),
                Value::Map(vec![(Value::Nil, Value::Nil); 70_000]),
            ]);
        }
        Value::Array(items)
    }

    #[test]
    fn the_scan_counts_the_values_as_rmpv_reads_them() {
        for long in [false, true] {
            let value = each_marker(long);
            let bytes = frame(value.clone());
            let n = values(&value);
            assert_eq!(check_values(&bytes, n), Ok(()), "long: {long}");
            assert!(check_values(&bytes, n - 1).is_err(), "long: {long}");
        }
        // The scan passes each cut frame, and rmpv refuses it.
        let bytes = frame(each_marker(false));
        for cut in 0..bytes.len() {
            assert_eq!(
                check_values(&bytes[..cut], MAX_VALUES),
                Ok(()),
                "cut at {cut}"
            );
            assert!(decode(&bytes[..cut]).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn a_frame_with_too_many_values_is_refused_before_the_decode() {
        let call = |args: Value| {
            frame(Value::Array(vec![
                Value::from(1),
                Value::Boolean(false),
                Value::from("ping"),
                args,
            ]))
        };
        // The bound counts the message, its 3 first parts, the args and
        // the values in the args.
        let nils = |n: usize| Value::Array(vec![Value::Nil; n]);
        assert!(decode(&call(nils(MAX_VALUES - 5))).is_ok());
        let error = decode(&call(nils(MAX_VALUES - 4))).unwrap_err();
        assert!(error.contains("100000 values"), "{error}");
        // An array that announces 4 Gi values and holds none: the scan
        // refuses it at its marker.
        let mut announced = vec![0x94, 0x01, 0xc2, 0xa4, b'p', b'i', b'n', b'g', 0xdd];
        announced.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode(&announced).unwrap_err().contains("values"));
        // Small maps in one array: each announces few values, and the scan
        // counts them all.
        let maps = Value::Array(vec![Value::Map(vec![(Value::Nil, Value::Nil)]); 40_000]);
        assert!(decode(&call(maps)).unwrap_err().contains("values"));
    }

    #[test]
    fn a_frame_that_is_not_a_call_is_refused() {
        for value in [
            Value::from(1),
            Value::Array(vec![Value::from(1), Value::Boolean(false)]),
            Value::Array(vec![
                Value::from(1),
                Value::Boolean(false),
                Value::from(3),
                Value::Array(vec![]),
            ]),
        ] {
            assert!(decode(&frame(value)).is_err());
        }
        assert!(decode(b"").is_err());
    }

    fn call_with(context: Value) -> Vec<u8> {
        frame(Value::Array(vec![
            Value::from(1),
            Value::Boolean(false),
            Value::from("loadBefore"),
            Value::Array(vec![]),
            context,
        ]))
    }

    #[test]
    fn a_call_with_a_fifth_element_has_a_trace_context() {
        let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let call = decode(&call_with(Value::Map(vec![
            (Value::from("other"), Value::from(7)),
            (Value::from("traceparent"), Value::from(traceparent)),
        ])))
        .unwrap();
        assert_eq!(call.method, "loadBefore");
        assert_eq!(call.traceparent(), Some(traceparent));
        // A map without a traceparent, or with one that is not a str, is a
        // trace context all the same.
        let call = decode(&call_with(Value::Map(vec![]))).unwrap();
        assert_eq!(call.context, Some(vec![]));
        assert_eq!(call.traceparent(), None);
        let call = decode(&call_with(Value::Map(vec![(
            Value::from("traceparent"),
            Value::from(7),
        )])))
        .unwrap();
        assert!(call.context.is_some());
        assert_eq!(call.traceparent(), None);
    }

    #[test]
    fn a_call_with_four_elements_has_no_trace_context() {
        let bytes = frame(Value::Array(vec![
            Value::from(1),
            Value::Boolean(false),
            Value::from("loadBefore"),
            Value::Array(vec![]),
        ]));
        let call = decode(&bytes).unwrap();
        assert_eq!(call.context, None);
        assert_eq!(call.traceparent(), None);
    }

    #[test]
    fn a_fifth_element_that_is_not_a_map_or_a_sixth_is_refused() {
        for context in [Value::Nil, Value::from("00-x"), Value::Array(vec![])] {
            let error = decode(&call_with(context.clone())).unwrap_err();
            assert!(error.contains("not a map"), "{context:?}: {error}");
        }
        let six = frame(Value::Array(vec![
            Value::from(1),
            Value::Boolean(false),
            Value::from("loadBefore"),
            Value::Array(vec![]),
            Value::Map(vec![]),
            Value::Nil,
        ]));
        assert!(decode(&six).is_err());
    }

    #[test]
    fn a_heartbeat_keeps_its_trace_context() {
        let bytes = frame(Value::Array(vec![
            Value::from(-1),
            Value::from(0),
            Value::from(".reply"),
            Value::Nil,
            Value::Map(vec![]),
        ]));
        let call = decode(&bytes).unwrap();
        assert!(call.is_heartbeat());
        assert_eq!(call.context, Some(vec![]));
    }

    /// Return the bytes of the hex text `hex`.
    fn unhex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn the_calls_of_the_server_have_the_bytes_of_a_stock_server() {
        // `info` and `invalidateTransaction` as `plain.jsonl` of the wire
        // spike recorded them.
        let info = notify(
            "info",
            vec![Value::Map(vec![
                (Value::from("length"), Value::from(1)),
                (Value::from("size"), Value::from(225)),
            ])],
        );
        assert_eq!(
            info,
            unhex("9400c3a4696e666f9182a66c656e67746801a473697a65cce1")
        );
        let tid = Value::Binary(unhex("040c458fcdb65344"));
        let oid = Value::Binary(unhex("0000000000000001"));
        let invalidation = notify("invalidateTransaction", vec![tid, Value::Array(vec![oid])]);
        assert_eq!(
            invalidation,
            unhex(
                "9400c3b5696e76616c69646174655472616e73616374696f6e92\
                 c408040c458fcdb6534491c4080000000000000001"
            )
        );
    }

    #[test]
    fn receive_blob_stop_has_the_bytes_of_a_stock_server() {
        // `receiveBlobStop [oid, serial]` as `plain.jsonl` of the wire spike
        // recorded it.
        let oid = Value::Binary(unhex("0000000000000004"));
        let serial = Value::Binary(unhex("040c458fd0d4a466"));
        assert_eq!(
            notify("receiveBlobStop", vec![oid, serial]),
            unhex(
                "9400c3af72656365697665426c6f6253746f7092\
                 c4080000000000000004c408040c458fd0d4a466"
            )
        );
    }

    #[test]
    fn a_reply_carries_the_id_and_an_error_the_flags_2() {
        let id = Value::from(7);
        let ok = rmpv::decode::read_value(&mut reply(id.clone(), Value::Nil).as_slice()).unwrap();
        assert_eq!(
            ok,
            Value::Array(vec![
                id.clone(),
                Value::from(0),
                Value::from(".reply"),
                Value::Nil
            ])
        );
        let bytes = error(id.clone(), "builtins.ValueError", Value::Array(vec![]));
        let failed = rmpv::decode::read_value(&mut bytes.as_slice()).unwrap();
        assert_eq!(
            failed,
            Value::Array(vec![
                id,
                Value::from(2),
                Value::from(".reply"),
                Value::Array(vec![
                    Value::from("builtins.ValueError"),
                    Value::Array(vec![])
                ]),
            ])
        );
    }
}
