//! The tests of the table of the clients of a storage, which the admin
//! calls `/admin/clients` and `/admin/locks` read: `register`, the label,
//! the states of a transaction, its locks, and a vote and a finish that
//! take no mutex of the table.

use std::sync::mpsc;
use std::time::Duration;

use super::*;
use crate::protocol::status::{self, Mode};

/// The longest wait of a test for a thread.
const WAIT: Duration = Duration::from_secs(30);

/// Return the connections of the table of `storage`.
fn table(storage: &NamedStorage) -> Vec<status::Client> {
    storage.stats.clients.read(|| ())
}

/// Return the state of the open transaction of the only connection of
/// `storage`, or `None`.
fn state(storage: &NamedStorage) -> Option<&'static str> {
    let clients = table(storage);
    assert_eq!(clients.len(), 1);
    clients[0].transaction().map(status::Shown::state)
}

/// Return the locks of the voted transaction of the only connection of
/// `storage`, as `/admin/locks` joins the lock table of the core with the
/// table of the clients, or `None` without a voted transaction.
fn locks(storage: &NamedStorage) -> Option<Vec<(Oid, Mode)>> {
    let held = storage.store.lock_table();
    let clients = table(storage);
    assert_eq!(clients.len(), 1);
    clients[0].transaction().and_then(status::Shown::voted)?;
    let (locks, count) = status::voted_locks(&held, &clients, usize::MAX);
    assert_eq!(locks.len(), count);
    Some(locks.iter().map(|lock| (lock.oid, lock.mode)).collect())
}

/// Return a registered connection of `storage` with the peer `peer`.
fn registered_on(storage: &Arc<NamedStorage>, peer: &str) -> Client {
    let mut s = Client::of(Session::new(Arc::clone(storage), sending(), never_stops()).peer(peer));
    done(call(
        &mut s,
        "register",
        vec![Value::from("1"), Value::Boolean(false)],
    ));
    s
}

#[test]
fn register_lists_the_connection_and_its_end_takes_it_out() {
    let storage = storage("clients-register", Queues::DEFAULT);
    let mut s =
        Client::of(Session::new(Arc::clone(&storage), sending(), never_stops()).peer("peer:1"));
    assert!(table(&storage).is_empty());
    done(call(
        &mut s,
        "register",
        vec![Value::from("1"), Value::Boolean(true)],
    ));
    let clients = table(&storage);
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].connection, 1);
    assert_eq!(clients[0].client, "peer:1");
    assert_eq!(clients[0].address.as_deref(), Some("peer:1"));
    assert!(clients[0].read_only);
    assert!(clients[0].transaction().is_none());

    // A label replaces the address, and an empty label gives it back.
    done(call(
        &mut s,
        "set_client_label",
        vec![Value::from("worker")],
    ));
    assert_eq!(table(&storage)[0].client, "worker");
    done(call(&mut s, "set_client_label", vec![Value::from(" ")]));
    assert_eq!(table(&storage)[0].client, "peer:1");

    // A second register is refused, and the table keeps one slot.
    let again = call(
        &mut s,
        "register",
        vec![Value::from("1"), Value::Boolean(true)],
    );
    assert!(matches!(again, Outcome::Failed(_)));
    assert_eq!(table(&storage).len(), 1);

    // The next connection gets the next number.
    let other = registered_on(&storage, "peer:2");
    assert_eq!(table(&storage)[1].connection, 2);
    drop(s);
    let clients = table(&storage);
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].client, "peer:2");
    drop(other);
    assert!(table(&storage).is_empty());
}

#[test]
fn a_transaction_shows_open_then_voted_with_its_locks_then_ends_at_the_finish() {
    let storage = storage("clients-states", Queues::DEFAULT);
    let mut s = registered_on(&storage, "peer");
    let current = commit(&mut s, 1, 5, 0, MAPPING).unwrap();
    assert_eq!(state(&storage), None);

    begin(&mut s, 2, None);
    assert_eq!(state(&storage), Some("open"));
    assert_eq!(locks(&storage), None);
    store(&mut s, 2, 9, 0, MAPPING);
    store(&mut s, 2, 7, 0, MAPPING);
    let read = vec![p64(5), p64(current), Value::from(2)];
    done(call(&mut s, "checkCurrentSerialInTransaction", read));
    done(call(&mut s, "vote", vec![Value::from(2)]));
    assert_eq!(state(&storage), Some("voted"));
    assert_eq!(
        locks(&storage),
        Some(vec![
            (Oid(5), Mode::Shared),
            (Oid(7), Mode::Exclusive),
            (Oid(9), Mode::Exclusive),
        ])
    );
    let since = table(&storage)[0].transaction().unwrap().since();
    assert!(since <= std::time::SystemTime::now());

    finish(&mut s, Value::from(2));
    assert_eq!(state(&storage), None);
    assert_eq!(locks(&storage), None);
}

#[test]
fn a_failed_vote_and_an_abort_end_the_transaction() {
    let storage = storage("clients-ends", Queues::DEFAULT);
    let mut s = registered_on(&storage, "peer");
    let first = commit(&mut s, 1, 3, 0, MAPPING).unwrap();
    assert!(first > 0);

    // A store over a stale serial of a new object fails the vote, which
    // ends the transaction.
    begin(&mut s, 2, None);
    store(&mut s, 2, 3, 0, MAPPING);
    let fault = failed(call(&mut s, "vote", vec![Value::from(2)]));
    assert_eq!(fault.class, CONFLICT_ERROR);
    assert_eq!(state(&storage), None);

    // An abort after the vote ends it too.
    begin(&mut s, 3, None);
    store(&mut s, 3, 4, 0, MAPPING);
    done(call(&mut s, "vote", vec![Value::from(3)]));
    assert_eq!(locks(&storage), Some(vec![(Oid(4), Mode::Exclusive)]));
    done(call(&mut s, "tpc_abort", vec![Value::from(3)]));
    assert_eq!(state(&storage), None);

    // The end of the connection ends an open transaction and takes the
    // slot out.
    begin(&mut s, 4, None);
    assert_eq!(state(&storage), Some("open"));
    drop(s);
    assert!(table(&storage).is_empty());
}

#[test]
fn the_adopted_intent_locks_show_as_exclusive_locks() {
    let storage = storage("clients-intents", Queues::DEFAULT);
    let mut s = declaring_on(&storage, &["lock_intent"]);
    done(call(
        &mut s,
        "lock_intent",
        vec![Value::Array(vec![p64(8)])],
    ));
    begin(&mut s, 1, None);
    store(&mut s, 1, 6, 0, MAPPING);
    done(call(&mut s, "vote", vec![Value::from(1)]));
    assert_eq!(
        locks(&storage),
        Some(vec![(Oid(6), Mode::Exclusive), (Oid(8), Mode::Exclusive)])
    );
    done(call(&mut s, "tpc_abort", vec![Value::from(1)]));
}

#[test]
fn a_vote_and_a_finish_take_no_mutex_of_the_table() {
    let storage = storage("clients-no-mutex", Queues::DEFAULT);
    let mut s = registered_on(&storage, "peer");

    // The thread that begins a transaction drives it to its end, as the
    // thread of the transaction of a connection does. While the test holds
    // the mutex of the table and of each slot, the vote and the finish run
    // and end. The end of the connection takes the mutex of the table, so
    // the client ends after the hold.
    let (staged, is_staged) = mpsc::channel();
    let (go, gone) = mpsc::channel::<()>();
    let (ended, done_in_time) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        begin(&mut s, 1, None);
        store(&mut s, 1, 2, 0, MAPPING);
        let _ = staged.send(());
        gone.recv().unwrap();
        let voted = call(&mut s, "vote", vec![Value::from(1)]);
        let finished = call(&mut s, "tpc_finish", vec![Value::from(1)]);
        let _ = ended.send((voted, finished));
        s
    });
    is_staged.recv_timeout(WAIT).unwrap();
    assert_eq!(state(&storage), Some("open"));
    let mut outcomes = None;
    storage.stats.clients.hold_all(|| {
        go.send(()).unwrap();
        outcomes = done_in_time.recv_timeout(WAIT).ok();
    });
    let s = thread.join().unwrap();
    let (voted, finished) = outcomes.expect("the vote and the finish end while the table is held");
    assert!(matches!(voted, Outcome::Done(_)), "{voted:?}");
    assert!(matches!(finished, Outcome::Published), "{finished:?}");
    assert_eq!(state(&storage), None);
    drop(s);
    assert!(table(&storage).is_empty());
}
