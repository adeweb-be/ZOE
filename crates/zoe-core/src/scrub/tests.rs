use super::*;

fn pace(rate: u64) -> Pace {
    Pace::new(NonZeroU64::new(rate).unwrap())
}

#[test]
fn the_pace_gives_the_time_that_the_bytes_take_less_the_time_spent() {
    let pace = pace(1_000);
    assert_eq!(pace.delay(0, Duration::ZERO), Duration::ZERO);
    assert_eq!(pace.delay(500, Duration::ZERO), Duration::from_millis(500));
    assert_eq!(
        pace.delay(2_000, Duration::from_millis(500)),
        Duration::from_millis(1_500)
    );
    // A walk that is late waits for nothing.
    assert_eq!(pace.delay(1_000, Duration::from_secs(3)), Duration::ZERO);
}

#[test]
fn the_pace_does_not_overflow() {
    assert_eq!(
        pace(1).delay(u64::MAX, Duration::ZERO),
        Duration::from_nanos(u64::MAX)
    );
    assert_eq!(
        pace(u64::MAX).delay(u64::MAX, Duration::ZERO),
        Duration::from_secs(1)
    );
}

#[test]
fn a_fault_names_its_key_space_and_its_key() {
    let fault = Fault {
        space: Space::Records,
        row: Row::Record {
            oid: Oid(0x2a),
            tid: Tid(0x0400),
        },
        problem: "the frame fails its checksum".to_owned(),
    };
    assert_eq!(
        fault.to_string(),
        "records oid 0x000000000000002a, tid 0x0000000000000400: the frame fails its checksum"
    );
    let kv = Row::Kv {
        namespace: Some("sessions".to_owned()),
        key_hash: 0x0123,
    };
    assert_eq!(
        kv.to_string(),
        "namespace \"sessions\", key xxh3-64 0x0000000000000123"
    );
    let text = Row::Text {
        catalog: Oid(7),
        index: "SearchableText".to_owned(),
        rid: Some(-3),
        tid: Tid(9),
    };
    assert_eq!(
        text.to_string(),
        "text delta of rid -3 in index \"SearchableText\" of catalog 0x0000000000000007, \
         tid 0x0000000000000009"
    );
}

#[test]
fn each_key_space_has_one_name() {
    let spaces = [
        Space::Records,
        Space::Blobs,
        Space::BlobFiles,
        Space::Txns,
        Space::TxnIndex,
        Space::Sequences,
        Space::KvEphemeral,
        Space::KvDurable,
        Space::TextDeltas,
        Space::TextIndex,
        Space::Log,
    ];
    let names: std::collections::BTreeSet<&str> = spaces.iter().map(|s| s.name()).collect();
    assert_eq!(names.len(), spaces.len());
    assert_eq!(Space::TxnIndex.to_string(), "txn_oids");
}
