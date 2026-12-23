//! The invalidations of a storage.
//!
//! After each commit, every other client of the storage gets
//! `invalidateTransaction(tid, oids)`. The client that committed gets
//! `info`, then the reply of its `tpc_finish`, and no invalidation. Each
//! client gets these messages in commit order. So the tids that a client
//! sees, in the replies of its own commits and in the invalidations,
//! always increase. The cache of a stock client requires this.
//!
//! `finish_after` gives each commit the tid of the commit before it. A
//! commit waits in the hub until the hub publishes the commit before it.
//! The session that publishes a commit also publishes the commits that wait
//! for it. So no thread waits for the commit of another thread. A finish that
//! fails gives no tid, and no commit waits for it.
//!
//! The hub queue of a connection holds messages. An invalidation is one
//! message. The `info` and the reply of a commit, for the client that
//! committed, are one message too: they go in together. So a hub queue of
//! one message lets a client commit.
//!
//! The hub never waits for room in the queue of a connection: a message
//! that does not fit closes the connection, and the client connects again
//! and asks `getInvalidations`. So a slow or dead client never stops a commit or
//! the other clients. The hub holds its mutex while it puts frames in the
//! queues, never while a frame goes out to the network.
//!
//! A `loadBefore` reply shows only the commits that the hub published. The
//! call makes its reply first. Then the reply takes its place in the order
//! of its connection and goes into the session queue under the mutex of
//! the hub, when the hub published no commit since the read. So the reply
//! comes after the invalidation of each commit that it shows, and before
//! the invalidation of each later commit.
//!
//! `register`, `lastTransaction` and `getInvalidations` read the last
//! published tid under the mutex, and their replies take their places
//! later, outside it. So each of these replies comes after the
//! invalidation of each commit up to its tid. The invalidation of a later
//! commit can come before it. A stock client applies only the
//! invalidations after the tid of these replies, so it accepts that.
//!
//! Every commit of a store passes through the hub of that store exactly
//! once, and each store has one hub. A commit that bypasses the hub never
//! publishes its tid, and each later commit waits for it forever.
//!
//! **A leader with a standby** (ADR 0075, section 3) publishes a commit only
//! after the standby confirmed it. The hub then has a limit (`hold`): a
//! commit after the limit waits, and the commits after it wait for it. No
//! thread waits. `allow` raises the limit and publishes what waited. A
//! commit that waits holds the send queues of its client, so its connection
//! stays open until the publication.
//!
//! **A standby with clients** (ADR 0075, section 7) has a limit too: the last
//! tid that its leader published. Each other server has no limit.
//!
//! `send_to_all` puts a frame that is not a commit, the `info` after a
//! pack, in the queue of every connection, under the same mutex. So it
//! takes its place among the frames of the commits. It is one message.
//!
//! The catalog mirrors of the store follow the hub (`follow`): after each
//! publication, outside the mutex, the hub hands them the tid of each
//! commit that it published. The hand-off only records the tid, so the hub
//! never waits for the mirrors.
//!
//! The streams of the feed follow the hub too (`watch`): a watch holds the
//! last published tid. The hub moves it after each publication, outside
//! the mutex, and only forward. The watch holds no queue, so the hub never
//! waits for a stream. Its tid is never past the last published tid.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use tokio::sync::watch;
use zoe_catalog::Mirrors;
use zoe_core::{Oid, Tid};

use super::message;
use super::sending::{Frame, Parts, Pushed, Room, Sending};

/// The id of a connection in the hub.
pub(crate) type ClientId = u64;

/// What the other clients of the storage get for one commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Others {
    /// This frame: the `invalidateTransaction` of the commit. Its list of
    /// oids is empty for a commit that wrote no oid, as from ZEO.
    Send(Vec<u8>),
    /// A close of their connections, because the oids of the commit are
    /// not known. Each client verifies its cache when it connects again.
    Close,
}

/// One commit that the hub publishes.
pub(crate) struct Commit {
    /// The tid of the commit just before this one, in commit order.
    pub(crate) previous: Tid,
    /// The tid of the commit.
    pub(crate) tid: Tid,
    /// The connection that committed, when it is in the hub.
    pub(crate) origin: Option<ClientId>,
    /// The send queues of the connection that committed.
    pub(crate) sending: Sending,
    /// The frames for the connection that committed: `info`, then the
    /// reply of `tpc_finish`. They are one message of its hub queue.
    pub(crate) own: Vec<Vec<u8>>,
    /// What the other clients get.
    pub(crate) others: Others,
}

/// A commit that is not published yet. Dropping it publishes it, also
/// when the thread panics before. So no later commit waits for it
/// forever.
pub(crate) struct Publication<'a> {
    hub: &'a Invalidations,
    commit: Option<Commit>,
}

impl Publication<'_> {
    /// Return the commit, to change its frames before the publication.
    pub(crate) fn commit(&mut self) -> &mut Commit {
        self.commit
            .as_mut()
            .expect("a publication holds its commit")
    }
}

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        if let Some(commit) = self.commit.take() {
            self.hub.publish(commit);
        }
    }
}

/// The publication of the commits of one storage to its connections, in
/// commit order. All the connections of the storage share it.
pub(crate) struct Invalidations {
    state: Mutex<State>,
    /// The catalog mirrors of the store, once they start.
    follower: OnceLock<Arc<Mirrors>>,
    /// The last published tid, for the streams of the feed.
    last: watch::Sender<Tid>,
}

/// The state of the hub. Under its mutex, only a `loadBefore` reply takes
/// another lock: the lock of the send queues of its connection, which no holder
/// keeps while it waits for the hub.
struct State {
    /// The tid of the last published commit.
    published: Tid,
    /// The last tid that the hub can publish. `Tid::MAX` without a limit.
    limit: Tid,
    /// The commits that wait for the commit before them or for the limit,
    /// by the tid of the commit before them.
    waiting: HashMap<Tid, Commit>,
    /// The send queues of each connection that registered.
    clients: BTreeMap<ClientId, Sending>,
    /// The id of the next connection.
    next: ClientId,
}

impl Invalidations {
    /// Start with `last` published: the last tid of the store when the
    /// server opens it.
    pub(crate) fn new(last: Tid) -> Self {
        Self {
            state: Mutex::new(State {
                published: last,
                limit: Tid::MAX,
                waiting: HashMap::new(),
                clients: BTreeMap::new(),
                next: 0,
            }),
            follower: OnceLock::new(),
            last: watch::Sender::new(last),
        }
    }

    /// Return a watch of the last published tid. Its tid only moves
    /// forward, after each publication.
    pub(crate) fn watch(&self) -> watch::Receiver<Tid> {
        self.last.subscribe()
    }

    /// Hand the tid of each later publication to `mirrors`. The first
    /// follower stays.
    pub(crate) fn follow(&self, mirrors: Arc<Mirrors>) {
        let _ = self.follower.set(mirrors);
    }

    /// The catalog mirrors that follow the hub, once they start.
    pub(crate) fn follower(&self) -> Option<&Arc<Mirrors>> {
        self.follower.get()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Return the tid of the last published commit.
    pub(crate) fn published(&self) -> Tid {
        self.lock().published
    }

    /// Add a connection with its send queues. Return its id and the tid of the
    /// last published commit. The connection gets the frames of each later
    /// commit, and of no earlier one.
    pub(crate) fn subscribe(&self, sending: Sending) -> (ClientId, Tid) {
        let mut state = self.lock();
        let id = state.next;
        state.next += 1;
        state.clients.insert(id, sending);
        (id, state.published)
    }

    /// Return the most messages that wait in the hub queue of one
    /// connection.
    pub(crate) fn deepest_queue(&self) -> usize {
        let state = self.lock();
        state
            .clients
            .values()
            .map(Sending::hub_len)
            .max()
            .unwrap_or(0)
    }

    /// Remove the connection `id`.
    pub(crate) fn unsubscribe(&self, id: ClientId) {
        self.lock().clients.remove(&id);
    }

    /// Put the frame of the parts `frame` at the next place with `room`
    /// when the hub published no commit after `seen`, or leave the place
    /// empty when `frame` is `None`. Return false when the connection is closed. When the hub
    /// published a commit after `seen`, give the room back.
    ///
    /// A reader reads the last published tid, then the store, then makes
    /// its reply and puts it here. When it goes in, it goes out before the
    /// invalidation of each later commit. When it does not, a commit came
    /// in between, and the reader reads again.
    ///
    /// `before` runs only when the frame goes in, just before the put. So
    /// the reader counts its call once, before the client can have the
    /// reply.
    pub(crate) fn put_since(
        &self,
        seen: Tid,
        room: Room,
        frame: Option<Parts>,
        before: impl FnOnce(),
    ) -> Result<bool, Room> {
        let state = self.lock();
        if state.published == seen {
            before();
            Ok(room.put_parts(frame))
        } else {
            Err(room)
        }
    }

    /// Run `read` with the last published tid, then put the frame that it
    /// gives at the next place with `room`, both under the mutex of the
    /// hub. So the hub publishes no commit between the read and the place.
    /// Return what `read` gives, and false when the connection is closed.
    /// The hub waits for the read, so a reader calls this only after
    /// `put_since` failed a few times.
    pub(crate) fn read_put<T>(
        &self,
        room: Room,
        read: impl FnOnce(Tid) -> (T, Option<Parts>),
    ) -> (T, bool) {
        let state = self.lock();
        let (value, frame) = read(state.published);
        (value, room.put_parts(frame))
    }

    /// Return the publication of `commit`. Dropping the publication
    /// publishes the commit.
    pub(crate) fn prepare(&self, commit: Commit) -> Publication<'_> {
        Publication {
            hub: self,
            commit: Some(commit),
        }
    }

    /// Publish `commit` after the commit before it, and then each commit
    /// that waits for it. A commit after the limit waits for `allow`.
    pub(crate) fn publish(&self, commit: Commit) {
        self.advance(|state| {
            debug_assert!(commit.previous >= state.published, "a commit came twice");
            state.waiting.insert(commit.previous, commit);
        });
    }

    /// Publish no commit after `limit` from now on. A lower limit than the
    /// last published tid counts as that tid. Return the limit.
    pub(crate) fn hold(&self, limit: Tid) -> Tid {
        let mut state = self.lock();
        state.limit = limit.max(state.published);
        state.limit
    }

    /// Raise the limit to `limit`, and publish the commits that waited for
    /// it. A lower limit than before changes nothing.
    pub(crate) fn allow(&self, limit: Tid) {
        self.advance(|state| state.limit = state.limit.max(limit));
    }

    /// Publish each commit up to `last` with no invalidation, when the hub
    /// did not publish it yet: the commits that the open of a store found,
    /// or that a standby showed without its clients. They have no client. A
    /// client that is still here does not get them, so its connection closes.
    /// It verifies its cache when it connects again.
    pub(crate) fn start_at(&self, last: Tid) {
        self.advance(|state| {
            if last <= state.published {
                return;
            }
            state.published = last;
            state.waiting.clear();
            for client in std::mem::take(&mut state.clients).into_values() {
                client.close();
            }
        });
    }

    /// Publish the commit `tid`, which a standby applied after `previous`,
    /// and whose client is on another server. It wrote `oids`.
    pub(crate) fn publish_applied(&self, previous: Tid, tid: Tid, oids: Vec<Oid>) {
        self.publish(Commit {
            previous,
            tid,
            origin: None,
            sending: Sending::new(1, 1).0,
            own: Vec::new(),
            others: Others::Send(message::invalidation(tid, oids)),
        });
    }

    /// Change the state with `change`, then publish each commit that can go
    /// out.
    fn advance(&self, change: impl FnOnce(&mut State)) {
        let mut tids = Vec::new();
        let (follower, overflows, published) = {
            let mut state = self.lock();
            // Under the mutex: a follower that comes later reads the last
            // published tid after this publication.
            let follower = self.follower.get();
            let before = state.published;
            change(&mut state);
            if follower.is_some() && state.published > before {
                tids.push(state.published);
            }
            let mut overflows = 0;
            while let Some(commit) = state.next_commit() {
                overflows += state.deliver(commit);
                if follower.is_some() {
                    tids.push(state.published);
                }
            }
            (follower, overflows, state.published)
        };
        // Hand the tids to the mirrors and the feed, and write the log line
        // after the release of the mutex.
        if let Some(mirrors) = follower {
            for tid in tids {
                mirrors.committed(tid.0);
            }
        }
        // Two publications can reach this point in either order, so the
        // watch keeps the higher tid.
        self.last.send_if_modified(|last| {
            let later = published > *last;
            if later {
                *last = published;
            }
            later
        });
        log_overflows(overflows);
    }

    /// Put `frame` in the hub queue of each connection, and do not wait. The
    /// frame goes out after the frames of each published commit, and before
    /// the frames of each later commit. A full queue closes its connection,
    /// as for a commit.
    pub(crate) fn send_to_all(&self, frame: Vec<u8>) {
        let overflows = {
            let mut state = self.lock();
            let mut gone = Vec::new();
            let overflows = state.push_all(&Arc::new(frame), None, &mut gone);
            for id in gone {
                state.clients.remove(&id);
            }
            overflows
        };
        log_overflows(overflows);
    }
}

/// Write a log line for the connections that a full queue closed.
fn log_overflows(overflows: usize) {
    if overflows > 0 {
        tracing::warn!(
            connections = overflows,
            "closing connections: the client queue of each is full"
        );
    }
}

impl State {
    /// Take the commit after the last published one, when it is here and at
    /// or before the limit.
    fn next_commit(&mut self) -> Option<Commit> {
        let next = self.waiting.get(&self.published)?;
        if next.tid > self.limit {
            return None;
        }
        self.waiting.remove(&self.published)
    }

    /// Put the frames of `commit` in the send queues, and mark the commit
    /// published. Return the number of connections that a full hub queue
    /// closed.
    fn deliver(&mut self, commit: Commit) -> usize {
        let Commit {
            tid,
            origin,
            sending,
            own,
            others,
            ..
        } = commit;
        let mut gone = Vec::new();
        let mut overflows = 0;
        let invalidation = match others {
            Others::Send(bytes) => Some(Arc::new(bytes)),
            Others::Close => {
                for (&id, client) in &self.clients {
                    if Some(id) != origin {
                        client.close();
                        gone.push(id);
                    }
                }
                None
            }
        };
        if let Some(frame) = invalidation {
            overflows += self.push_all(&frame, origin, &mut gone);
        }
        if !own.is_empty() {
            let pushed = sending.push_message(own.into_iter().map(Arc::new).collect());
            if pushed == Pushed::Overflow {
                overflows += 1;
            }
            if pushed != Pushed::Queued {
                gone.extend(origin);
            }
        }
        for id in gone {
            self.clients.remove(&id);
        }
        self.published = tid;
        overflows
    }

    /// Put `frame` in the hub queue of each connection but `origin`. Add
    /// each connection that the push closed, or found closed, to `gone`.
    /// Return the number of queues that were full.
    fn push_all(&self, frame: &Frame, origin: Option<ClientId>, gone: &mut Vec<ClientId>) -> usize {
        let mut overflows = 0;
        for (&id, client) in &self.clients {
            if Some(id) == origin {
                continue;
            }
            match client.push(Arc::clone(frame)) {
                Pushed::Queued => {}
                Pushed::Overflow => {
                    overflows += 1;
                    gone.push(id);
                }
                Pushed::Gone => gone.push(id),
            }
        }
        overflows
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::super::sending::{Closing, Inbox};
    use super::*;

    /// A connection of the tests: its id in the hub, its send queues, the
    /// frames that wait in it and its close.
    struct Client {
        id: ClientId,
        sending: Sending,
        frames: Inbox,
        closing: Closing,
    }

    impl Client {
        /// Add a connection whose hub queue holds `size` frames to `hub`.
        fn new(hub: &Invalidations, size: usize) -> Self {
            let (sending, frames, closing) = Sending::new(10, size);
            let (id, _) = hub.subscribe(sending.clone());
            Self {
                id,
                sending,
                frames,
                closing,
            }
        }

        /// Take the frames that wait, as text.
        fn take(&mut self) -> Vec<String> {
            let mut taken = Vec::new();
            while let Some(frame) = self.frames.try_recv() {
                taken.push(String::from_utf8(frame.to_vec()).unwrap());
            }
            taken
        }

        /// The commit `tid` of this connection, after `previous`, with
        /// the reply `reply <tid>` and the invalidation `inv <tid>`.
        fn commit(&self, previous: u64, tid: u64) -> Commit {
            Commit {
                previous: Tid(previous),
                tid: Tid(tid),
                origin: Some(self.id),
                sending: self.sending.clone(),
                own: vec![format!("info {tid}").into(), format!("reply {tid}").into()],
                others: Others::Send(format!("inv {tid}").into()),
            }
        }
    }

    fn text(frames: &[&str]) -> Vec<String> {
        frames.iter().map(|frame| (*frame).to_owned()).collect()
    }

    #[test]
    fn commits_go_out_in_commit_order_whatever_the_order_of_their_finish() {
        let hub = Invalidations::new(Tid(1));
        let (mut a, mut b, mut c) = (
            Client::new(&hub, 10),
            Client::new(&hub, 10),
            Client::new(&hub, 10),
        );
        // The commit 3 comes first: it waits for the commit 2.
        hub.publish(a.commit(2, 3));
        assert!(a.take().is_empty() && b.take().is_empty() && c.take().is_empty());
        assert_eq!(hub.published(), Tid(1));

        hub.publish(b.commit(1, 2));
        assert_eq!(hub.published(), Tid(3));
        // The client that commits gets its own frames and no invalidation.
        assert_eq!(a.take(), text(&["inv 2", "info 3", "reply 3"]));
        assert_eq!(b.take(), text(&["info 2", "reply 2", "inv 3"]));
        assert_eq!(c.take(), text(&["inv 2", "inv 3"]));
    }

    #[test]
    fn a_connection_gets_only_the_commits_after_its_subscription() {
        let hub = Invalidations::new(Tid(5));
        let mut writer = Client::new(&hub, 10);
        hub.publish(writer.commit(5, 6));
        let (sending, mut frames, _closing) = Sending::new(10, 10);
        assert_eq!(hub.subscribe(sending).1, Tid(6));
        hub.publish(writer.commit(6, 7));
        assert_eq!(
            String::from_utf8(frames.try_recv().unwrap().to_vec()).unwrap(),
            "inv 7"
        );
        assert!(frames.try_recv().is_none());

        // A connection that leaves gets nothing more.
        let mut gone = Client::new(&hub, 10);
        hub.unsubscribe(gone.id);
        hub.publish(writer.commit(7, 8));
        assert!(gone.take().is_empty());
        assert_eq!(writer.take().len(), 6);
    }

    #[test]
    fn the_watch_moves_to_each_published_tid_and_never_past_it() {
        let hub = Invalidations::new(Tid(1));
        let writer = Client::new(&hub, 10);
        let mut watch = hub.watch();
        assert_eq!(*watch.borrow_and_update(), Tid(1));
        // The commit 3 waits for the commit 2: the watch does not move.
        hub.publish(writer.commit(2, 3));
        assert!(!watch.has_changed().unwrap());
        hub.publish(writer.commit(1, 2));
        assert!(watch.has_changed().unwrap());
        assert_eq!(*watch.borrow_and_update(), Tid(3));
        assert_eq!(hub.published(), Tid(3));
    }

    #[test]
    fn a_commit_after_the_limit_waits_for_a_higher_limit() {
        let hub = Invalidations::new(Tid(1));
        let (mut writer, mut other) = (Client::new(&hub, 10), Client::new(&hub, 10));
        let mut watch = hub.watch();
        // A limit before the last published tid counts as that tid.
        assert_eq!(hub.hold(Tid::ZERO), Tid(1));
        hub.publish(writer.commit(1, 2));
        hub.publish(other.commit(2, 3));
        hub.publish(writer.commit(3, 4));
        assert!(writer.take().is_empty() && other.take().is_empty());
        assert_eq!(hub.published(), Tid(1));
        assert!(!watch.has_changed().unwrap());

        hub.allow(Tid(3));
        assert_eq!(hub.published(), Tid(3));
        assert_eq!(*watch.borrow_and_update(), Tid(3));
        assert_eq!(writer.take(), text(&["info 2", "reply 2", "inv 3"]));
        assert_eq!(other.take(), text(&["inv 2", "info 3", "reply 3"]));

        // A lower limit changes nothing.
        hub.allow(Tid(2));
        assert_eq!(hub.published(), Tid(3));
        // A commit up to the limit goes out at once.
        hub.allow(Tid(5));
        assert_eq!(hub.published(), Tid(4));
        hub.publish(writer.commit(4, 5));
        assert_eq!(hub.published(), Tid(5));
        assert_eq!(*watch.borrow_and_update(), Tid(5));
    }

    #[test]
    fn a_hub_goes_on_without_a_limit_and_takes_one_again() {
        let hub = Invalidations::new(Tid(1));
        let writer = Client::new(&hub, 10);
        hub.hold(Tid(1));
        hub.publish(writer.commit(1, 2));
        hub.allow(Tid::MAX);
        hub.publish(writer.commit(2, 3));
        assert_eq!(hub.published(), Tid(3));

        // The commit 4 is in the store, and did not reach the hub yet.
        assert_eq!(hub.hold(Tid(4)), Tid(4));
        hub.publish(writer.commit(3, 4));
        hub.publish(writer.commit(4, 5));
        assert_eq!(hub.published(), Tid(4));
    }

    #[test]
    fn the_start_publishes_the_commits_that_the_open_found() {
        let hub = Invalidations::new(Tid(2));
        hub.hold(Tid::ZERO);
        hub.start_at(Tid(4));
        assert_eq!(*hub.watch().borrow(), Tid(4));
        let mut client = Client::new(&hub, 10);
        assert_eq!(hub.published(), Tid(4));
        hub.publish(client.commit(4, 5));
        assert!(client.take().is_empty());
        hub.allow(Tid(5));
        assert_eq!(client.take(), text(&["info 5", "reply 5"]));

        // Nothing is new, so the client stays.
        hub.start_at(Tid(5));
        hub.publish(client.commit(5, 6));
        hub.start_at(Tid(7));
        assert_eq!(hub.published(), Tid(7));
        assert!(client.closing.is_closed());
    }

    #[test]
    fn the_deepest_queue_is_the_longest_hub_queue_of_one_connection() {
        let hub = Invalidations::new(Tid(0));
        assert_eq!(hub.deepest_queue(), 0);
        let mut a = Client::new(&hub, 10);
        let _b = Client::new(&hub, 10);
        hub.publish(a.commit(0, 1));
        hub.send_to_all(b"info".to_vec());
        // The committer holds two messages: `info` with its reply, and the
        // frame for all. The other connection holds the invalidation and
        // the frame for all.
        assert_eq!(hub.deepest_queue(), 2);
        assert_eq!(a.take().len(), 3);
        assert_eq!(hub.deepest_queue(), 2);
        hub.send_to_all(b"more".to_vec());
        assert_eq!(hub.deepest_queue(), 3);
    }

    #[test]
    fn a_full_hub_queue_closes_its_connection_and_stops_no_one() {
        let hub = Invalidations::new(Tid(0));
        let mut writer = Client::new(&hub, 100);
        let mut slow = Client::new(&hub, 2);
        let mut other = Client::new(&hub, 100);
        for tid in 1..=3 {
            hub.publish(writer.commit(tid - 1, tid));
        }
        // Two frames fit. The third closes the connection.
        assert!(slow.closing.is_closed());
        assert!(!other.closing.is_closed() && !writer.closing.is_closed());
        assert_eq!(slow.take(), text(&["inv 1", "inv 2"]));
        assert_eq!(other.take(), text(&["inv 1", "inv 2", "inv 3"]));

        // The closed connection left the hub.
        hub.publish(writer.commit(3, 4));
        assert!(slow.take().is_empty());
        assert_eq!(other.take(), text(&["inv 4"]));
        assert_eq!(writer.take().len(), 8);
    }

    #[test]
    fn the_own_frames_of_a_commit_are_one_message() {
        let hub = Invalidations::new(Tid(0));
        let mut writer = Client::new(&hub, 1);
        let mut other = Client::new(&hub, 1);
        for tid in 1..=3 {
            hub.publish(writer.commit(tid - 1, tid));
            let (info, reply) = (format!("info {tid}"), format!("reply {tid}"));
            assert_eq!(writer.take(), [info, reply]);
            assert_eq!(other.take(), [format!("inv {tid}")]);
        }
        assert!(!writer.closing.is_closed() && !other.closing.is_closed());
    }

    #[test]
    fn the_own_frames_of_a_full_hub_queue_close_it() {
        let hub = Invalidations::new(Tid(0));
        let mut writer = Client::new(&hub, 1);
        let mut other = Client::new(&hub, 10);
        hub.publish(other.commit(0, 1));
        // The invalidation fills the queue of the writer. Its own frames do
        // not fit, and neither goes in.
        hub.publish(writer.commit(1, 2));
        assert!(writer.closing.is_closed());
        assert_eq!(writer.take(), text(&["inv 1"]));
        assert_eq!(other.take(), text(&["info 1", "reply 1", "inv 2"]));
        // The hub publishes the commit all the same, and the closed connection
        // left the hub.
        assert_eq!(hub.published(), Tid(2));
        hub.publish(other.commit(2, 3));
        assert!(writer.take().is_empty());
        assert_eq!(other.take(), text(&["info 3", "reply 3"]));
    }

    #[test]
    fn a_reader_puts_its_reply_only_when_no_commit_came_after_its_read() {
        let hub = Invalidations::new(Tid(0));
        let mut writer = Client::new(&hub, 10);
        let mut reader = Client::new(&hub, 10);
        let seen = hub.published();
        // `before` runs once for each frame that goes in.
        let puts = std::cell::Cell::new(0);
        let before = || puts.set(puts.get() + 1);
        // A reply in two parts goes out as one frame.
        let load = Some(vec![b"lo".to_vec(), b"ad".to_vec()]);
        let put = hub.put_since(seen, reader.sending.blocking_room(), load.clone(), before);
        assert!(put.unwrap());
        assert_eq!(puts.get(), 1);
        // A commit after the reply goes out after it.
        hub.publish(writer.commit(0, 1));
        assert_eq!(reader.take(), text(&["load", "inv 1"]));
        // A commit between the read and the reply: the reader reads again.
        hub.publish(writer.commit(1, 2));
        let room = hub
            .put_since(Tid(1), reader.sending.blocking_room(), load, before)
            .unwrap_err();
        assert_eq!(puts.get(), 1);
        assert_eq!(reader.take(), text(&["inv 2"]));
        assert!(hub.put_since(Tid(2), room, None, before).unwrap());
        assert_eq!(puts.get(), 2);
        assert!(reader.take().is_empty());
        assert_eq!(writer.take().len(), 4);
    }

    #[test]
    fn a_read_under_the_mutex_puts_its_reply_before_a_later_commit() {
        let hub = Invalidations::new(Tid(4));
        let mut writer = Client::new(&hub, 10);
        let mut reader = Client::new(&hub, 10);
        let (seen, put) = hub.read_put(reader.sending.blocking_room(), |published| {
            (published, Some(vec![b"load".to_vec()]))
        });
        assert_eq!(seen, Tid(4));
        assert!(put);
        hub.publish(writer.commit(4, 5));
        assert_eq!(reader.take(), text(&["load", "inv 5"]));
        assert_eq!(writer.take(), text(&["info 5", "reply 5"]));
    }

    #[test]
    fn a_frame_for_all_takes_its_place_among_the_commits() {
        let hub = Invalidations::new(Tid(0));
        let (mut writer, mut other) = (Client::new(&hub, 10), Client::new(&hub, 10));
        let mut full = Client::new(&hub, 1);
        hub.publish(writer.commit(0, 1));
        // The commit 3 waits for the commit 2. The frame goes out before
        // both.
        hub.publish(writer.commit(2, 3));
        hub.send_to_all(b"all".to_vec());
        hub.publish(other.commit(1, 2));
        assert_eq!(
            writer.take(),
            text(&["info 1", "reply 1", "all", "inv 2", "info 3", "reply 3"])
        );
        assert_eq!(
            other.take(),
            text(&["inv 1", "all", "info 2", "reply 2", "inv 3"])
        );
        // A full queue closes its connection, and the connection leaves
        // the hub.
        assert!(full.closing.is_closed());
        assert_eq!(full.take(), text(&["inv 1"]));
        hub.send_to_all(b"again".to_vec());
        assert!(full.take().is_empty());
        assert_eq!(other.take(), text(&["again"]));
    }

    #[test]
    fn a_commit_with_unknown_oids_closes_the_others() {
        let hub = Invalidations::new(Tid(0));
        let (mut writer, other) = (Client::new(&hub, 10), Client::new(&hub, 10));
        let mut commit = writer.commit(0, 1);
        commit.others = Others::Close;
        hub.publish(commit);
        assert!(other.closing.is_closed());
        assert!(!writer.closing.is_closed());
        assert_eq!(writer.take(), text(&["info 1", "reply 1"]));
        hub.publish(writer.commit(1, 2));
        assert_eq!(writer.take(), text(&["info 2", "reply 2"]));
    }

    #[test]
    fn a_publication_publishes_its_commit_also_on_a_panic() {
        let hub = Invalidations::new(Tid(0));
        let mut writer = Client::new(&hub, 10);
        let mut publication = hub.prepare(writer.commit(0, 1));
        publication.commit().own.pop();
        drop(publication);
        assert_eq!(writer.take(), text(&["info 1"]));

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _publication = hub.prepare(writer.commit(1, 2));
            panic!("a read failed");
        }));
        assert!(panicked.is_err());
        assert_eq!(hub.published(), Tid(2));
        hub.publish(writer.commit(2, 3));
        assert_eq!(hub.published(), Tid(3));
    }

    #[test]
    fn concurrent_publications_keep_the_commit_order() {
        const COMMITS: u64 = 400;
        const THREADS: u64 = 8;
        let hub = Invalidations::new(Tid(0));
        let mut observer = Client::new(&hub, COMMITS as usize);
        let writers: Vec<Client> = (0..THREADS).map(|_| Client::new(&hub, 1_000)).collect();
        std::thread::scope(|scope| {
            for (n, writer) in writers.iter().enumerate() {
                let hub = &hub;
                scope.spawn(move || {
                    // Each thread publishes its commits from the last one
                    // down, so most of them wait for another thread.
                    for tid in (1..=COMMITS).rev().filter(|tid| tid % THREADS == n as u64) {
                        hub.publish(writer.commit(tid - 1, tid));
                    }
                });
            }
        });
        let expected: Vec<String> = (1..=COMMITS).map(|tid| format!("inv {tid}")).collect();
        assert_eq!(observer.take(), expected);
        assert_eq!(hub.published(), Tid(COMMITS));
        // Each writer sees the tids in order: its own replies among the
        // invalidations of the others.
        for mut writer in writers {
            let tids: Vec<u64> = writer
                .take()
                .iter()
                .filter(|frame| !frame.starts_with("info"))
                .map(|frame| frame.split(' ').nth(1).unwrap().parse().unwrap())
                .collect();
            assert_eq!(tids, (1..=COMMITS).collect::<Vec<_>>());
        }
    }
}
