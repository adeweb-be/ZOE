//! The bytes of a message and of a frame, for the tests that write or read
//! them themselves.

use std::io::{self, Read};
use std::time::Duration;

use super::{Conn, Value};

/// The heartbeat of ZEO 6.2: `[-1, 0, ".reply", nil]`.
pub const HEARTBEAT: [u8; 11] = [
    0x94, 0xff, 0x00, 0xa6, b'.', b'r', b'e', b'p', b'l', b'y', 0xc0,
];

/// Return the msgpack bytes of `message`.
pub fn encode(message: &Value) -> Vec<u8> {
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, message).unwrap();
    bytes
}

/// Return the frame of `bytes`: their length, then the bytes.
pub fn framed(bytes: &[u8]) -> Vec<u8> {
    let mut frame = u32::try_from(bytes.len()).unwrap().to_be_bytes().to_vec();
    frame.extend_from_slice(bytes);
    frame
}

/// Return the frame of the call `id` of `method` with `args`.
pub fn call_frame(id: impl Into<Value>, method: &str, args: Vec<Value>) -> Vec<u8> {
    framed(&encode(&Value::Array(vec![
        id.into(),
        Value::Boolean(false),
        Value::from(method),
        Value::Array(args),
    ])))
}

/// Return the message of a heartbeat of a stock client: a reply with the
/// id -1 and an empty array.
pub fn heartbeat() -> Vec<u8> {
    encode(&Value::Array(vec![
        Value::from(-1),
        Value::from(0),
        Value::from(".reply"),
        Value::Array(vec![]),
    ]))
}

/// Decode a message: its id, its flags, its method and its arguments.
pub fn decode(bytes: &[u8]) -> (Value, Value, String, Value) {
    let value = rmpv::decode::read_value(&mut &bytes[..]).unwrap();
    let Value::Array(mut parts) = value else {
        panic!("a message is not an array: {value:?}");
    };
    assert_eq!(parts.len(), 4, "a message has four parts: {parts:?}");
    let args = parts.pop().unwrap();
    let method = parts.pop().unwrap().as_str().unwrap().to_owned();
    let flags = parts.pop().unwrap();
    let id = parts.pop().unwrap();
    (id, flags, method, args)
}

/// Read one frame in pieces of `piece` bytes, with a pause of `pause`
/// after each piece, as a slow client reads. So the socket of the server
/// stays full while the server sends its last frames.
pub fn read_frame_slowly(conn: &Conn, piece: usize, pause: Duration) -> io::Result<Vec<u8>> {
    let mut stream = conn.stream();
    let mut len = [0u8; 4];
    stream.read_exact(&mut len)?;
    let mut bytes = vec![0u8; u32::from_be_bytes(len) as usize];
    for piece in bytes.chunks_mut(piece) {
        stream.read_exact(piece)?;
        std::thread::sleep(pause);
    }
    Ok(bytes)
}
