# zoe-wire

The bytes and the names of the ZEO 6 msgpack protocol that `zoe serve` (`zoe-server`) and its clients (`zoe-client`, `zoe-py`, `zoe-bench`) share, with `zoe-catalog` for the bytes of a catalog reply, and the reader of TLS certificates that the server and the client share. ADR 0055 records the decision.

## Layout

- `src/lib.rs`: the constants of the protocol (`PROTOCOL`, `ERROR`, `HEARTBEAT`, `REPLY`, `TRACEPARENT`, `MAX_TID`), and an oid or a tid on the wire: `p64` gives the bin of 8 big-endian bytes, as `ZODB.utils.p64`; `u64_of` reads a bin or a str of 8 bytes, as `ZODB.utils.u64`.
- `src/frame.rs`: the frame, a 4-byte big-endian length and the payload: `header`, `encode`, `length`, and `RESERVE`, the largest buffer that a read reserves before the bytes arrive.
- `src/msgpack.rs`: the head of a bin (written and read), the heads of an array and of a map (read), the length of a value without a decode, and the big-endian read of a length.
- `src/class.rs`: the class names of the exceptions that the replies of `zoe serve` name.
- `src/extension.rs`: the names of the ZOE extensions: `sequences`, `kv`, `lock_intent`, `trace_context`, `server_writes`, `catalog_query`, `text`, `derivations`, `outbox` and `marks`.
- `src/tls.rs`: `certificates`, the PEM loader; `Validity` and its `check`; `Pinned<P>`, the certificates of a CA file that a peer certificate matches byte for byte, each with what a reader of its DER gave. `src/tls/der.rs`: one TLV reader and one date arithmetic, with two readers: `validity` (the server) and `parts` (the client: the validity period, the common names of the subject, the subjectAltName extension).

## Invariants

- The crate is sans-IO. It reads and writes bytes in memory. It opens no socket, reads no stream, starts no thread and has no async function. It never depends on tokio, also not behind a feature. The read loops of the frames stay in `zoe-server` and `zoe-client`. One function reads files: `tls::certificates`, the PEM loader, for the certificate files of the configuration.
- Its dependencies are `rmpv` and `rustls`, which each of its users links already.
- Each side keeps its reading of a certificate: the server pins with `der::validity`, and the client with `der::parts`. So no certificate pins on a side where it did not pin before. The verifiers of rustls stay on each side.
- It depends on no crate of ZOE. `zoe-core` never depends on it. `MAX_TID` is a `u64`, so a caller writes `Tid(MAX_TID)`. `MAX_TID` is the `maxtid` of ZODB (`i64::MAX`), not `Tid::MAX` of the core.
- `zoe-server` takes it only under its feature `serve`. `cargo tree -p zoe-py -e normal` lists it, lists tokio through `zoe-client`, and does not list rmcp.
- Each byte that it writes is a byte of the wire protocol. A change to one is a change of the wire protocol: stop and ask.
- Each caller maps the errors of the crate to its own error, with its own text.
- A test that builds its frames with this crate does not see a change of it. The unit tests of `zoe-server` build their frames with `frame::encode` (`protocol::frame`, `protocol::testing`, `sim/net.rs`, `protocol/fuzz.rs`). Only these keep a codec of their own: the tests of `zoe-client`, the Rust tests of `zoe-server` over the binary (`tests/frames.rs`, `tests/common/wire.rs`), and the literal bytes of the frame test of `zoe-server/src/protocol/frame.rs`.
