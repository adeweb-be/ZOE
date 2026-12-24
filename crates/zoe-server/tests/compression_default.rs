//! Acceptance test of the compression that `zoe serve` uses by default
//! (N14, ADR 0020, section 6): zstd for the records that it makes smaller,
//! in a new store and in a store that holds raw records. The option
//! `--compression none` writes raw records.

mod common;

use std::path::Path;
use std::time::Duration;

use common::{Server, commit, fresh_dir, load, new_oids, open_store, s};
use zoe_core::{Codec, Oid, Tid};

/// A pickle that zstd makes smaller.
fn words(seed: u64) -> Vec<u8> {
    format!("record {seed} holds the same words again and again. ")
        .repeat(200)
        .into_bytes()
}

/// A pickle that zstd does not make smaller.
fn noise() -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..10_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// Run `zoe serve` with `args` on `store`. Check that it gives each record
/// of `old`, commit each pickle of `new`, and return their oids and serials.
fn serve(
    store: &Path,
    args: &[&str],
    old: &[(u64, u64, Vec<u8>)],
    new: &[Vec<u8>],
) -> Vec<(u64, u64, Vec<u8>)> {
    let args = [&["--path", s(store)], args].concat();
    let mut server = Server::start(&args, &[]);
    let mut conn = server.client("1");
    for (oid, serial, data) in old {
        assert_eq!(load(&mut conn, *oid).unwrap(), (data.clone(), *serial));
    }
    let oids = new_oids(&mut conn, new.len() as u64);
    let records: Vec<_> = oids
        .iter()
        .zip(new)
        .map(|(oid, data)| (*oid, 0, data.clone()))
        .collect();
    let tid = commit(&mut conn, 1, &records).unwrap();
    for (oid, _, data) in &records {
        assert_eq!(load(&mut conn, *oid).unwrap(), (data.clone(), tid));
    }
    drop(conn);
    server.terminate(Duration::from_secs(60));
    records
        .into_iter()
        .map(|(oid, _, data)| (oid, tid, data))
        .collect()
}

/// Return the codec of each record of `records` in the closed store.
fn codecs(store: &Path, records: &[(u64, u64, Vec<u8>)]) -> Vec<Codec> {
    let store = open_store(store);
    records
        .iter()
        .map(|(oid, tid, _)| store.record_info(Oid(*oid), Tid(*tid)).unwrap().codec)
        .collect()
}

#[test]
fn a_server_compresses_by_default_and_reads_the_raw_records_of_before() {
    let dir = fresh_dir("compression-default");
    let store = dir.join("store");
    let raw = serve(&store, &["--compression", "none"], &[], &[words(1)]);
    assert_eq!(codecs(&store, &raw), [Codec::None]);

    let new = serve(&store, &[], &raw, &[words(2), noise()]);
    assert_eq!(codecs(&store, &raw), [Codec::None]);
    assert_eq!(codecs(&store, &new), [Codec::Zstd, Codec::None]);
}
