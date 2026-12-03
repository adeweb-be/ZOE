//! Spike probe, not for merge: read every frame of the stores named by
//! `SPIKE_ENCRYPTION_SCAN_STORES` (paths joined by `:`) and check that no two
//! sealed frames share a nonce. A frame that the log and a table both hold
//! is the same frame: same nonce, same bytes. Two different frames with
//! one nonce fail the probe.

use std::collections::HashMap;

use redb::{ReadOnlyDatabase, ReadableDatabase, ReadableTable, TableDefinition};

fn frames<K: redb::Key + 'static>(
    db: &ReadOnlyDatabase,
    name: &str,
    out: &mut Vec<(String, Vec<u8>)>,
) {
    let def: TableDefinition<K, &[u8]> = TableDefinition::new(name);
    let txn = db.begin_read().unwrap();
    let Ok(table) = txn.open_table(def) else {
        return;
    };
    for row in table.iter().unwrap() {
        let (_, value) = row.unwrap();
        out.push((name.to_owned(), value.value().to_vec()));
    }
}

#[test]
fn no_two_sealed_frames_share_a_nonce() {
    let Some(paths) = std::env::var_os("SPIKE_ENCRYPTION_SCAN_STORES") else {
        return;
    };
    let mut seen: HashMap<[u8; 12], Vec<u8>> = HashMap::new();
    let mut by_space: HashMap<String, (u64, u64)> = HashMap::new();
    for path in std::env::split_paths(&paths) {
        let db = ReadOnlyDatabase::open(path.join("zoe.redb")).unwrap();
        let mut all = Vec::new();
        frames::<&[u8; 16]>(&db, "records", &mut all);
        frames::<&[u8; 16]>(&db, "blobs", &mut all);
        frames::<&[u8; 8]>(&db, "txns", &mut all);
        frames::<&str>(&db, "sequences", &mut all);
        frames::<&[u8]>(&db, "kv_ephemeral", &mut all);
        frames::<&[u8]>(&db, "kv_durable", &mut all);
        frames::<&[u8]>(&db, "text_deltas", &mut all);
        for (space, frame) in all {
            let entry = by_space.entry(space).or_default();
            entry.0 += 1;
            if frame[1] != 1 {
                continue;
            }
            entry.1 += 1;
            let nonce: [u8; 12] = frame[32..44].try_into().unwrap();
            if let Some(other) = seen.insert(nonce, frame.clone()) {
                assert_eq!(other, frame, "two frames share a nonce");
            }
        }
    }
    let mut spaces: Vec<_> = by_space.into_iter().collect();
    spaces.sort();
    for (space, (rows, sealed)) in spaces {
        println!("{space}: {rows} frames, {sealed} sealed");
    }
    println!("distinct nonces: {}", seen.len());
}

/// The cost of the seal of a frame, in release:
/// `cargo test --release -p zoe-core --test encryption_spike -- --ignored --nocapture`,
/// once without and once with `SPIKE_ENCRYPTION_KEY_FILE`.
#[test]
#[ignore = "a measure, run by hand"]
fn measure_the_seal_of_a_frame() {
    let dir = std::env::temp_dir().join(format!("zoe-spike-measure-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    // The open installs the data key when a key is given.
    let store = zoe_core::Store::open(&dir).unwrap();
    println!("sealed: {}", zoe_core::crypt::encrypted());
    for size in [100, 1_000, 10_000, 100_000, 1_000_000] {
        let rounds = (200_000_000 / (size + 200)).clamp(200, 1_000_000) as u32;
        // A warm-up round, then the measure.
        zoe_core::crypt::spike_measure_frames(size, rounds / 10 + 1);
        let (encode, decode) = zoe_core::crypt::spike_measure_frames(size, rounds);
        println!(
            "size {size:>8}: encode {encode:>10.0} ns  decode {decode:>10.0} ns  \
             ({:.2} / {:.2} GB/s)",
            size as f64 / encode,
            size as f64 / decode
        );
    }
    println!(
        "key set-up per frame: {:.0} ns",
        zoe_core::crypt::spike_measure_key_setup(200_000)
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
