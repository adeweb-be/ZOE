//! What a server with a peer does with its stores when it starts (ADR 0075,
//! section 6). Pure functions: the caller reads its closed stores
//! (`Store::standing`), asks the peer, and does the step before it opens its
//! ZEO port.
//!
//! A server leads all its storages or none. The first row that holds counts:
//!
//! | The stores of the server | The peer | The step |
//! | --- | --- | --- |
//! | one has the row `standby` | any | `Follow`: the server never leads without a promotion |
//! | all are empty | any | `Copy`: of two empty servers, none leads without a promotion |
//! | none has a term, and one holds a transaction | does not answer | `Lead`: it never had a peer, so nobody replaced it |
//! | any | does not answer | `Wait` |
//! | one has a lower term than the same store of the peer | | `Return` |
//! | one is empty | has this store | `Wait` |
//! | one has the term of the same store of the peer | has no row `standby` in this store | `Wait`: both servers could lead |
//! | else | | `Lead` |
//!
//! The first leader of a pair starts the term 1. So each store of a pair has
//! a term, and a store without one never had a peer. That is why the third
//! row can lead without an answer: a person who adds `--peer` to a server
//! can start it before the second server exists.
//!
//! `Lead` needs more than a peer without a higher term. Two copies of one
//! store have the same terms, and so can two servers that a person promoted
//! without a contact between them. The peer that the table names is a
//! standby, an empty server, or an old leader of a lower term. So of two
//! servers that ask each other, at most one leads.
//!
//! The table needs a state of the peer that is still true. So the caller
//! waits while the peer changes its role, and asks a second time before it
//! leads (`role`).
//!
//! **The election.** `Wait` is the one step that the stores cannot decide. On
//! a host, a person decides it with `zoe admin promote`, or the peer does
//! when it answers. On Kubernetes, the Lease decides it in the place of the
//! person. There, the server also takes the Lease before it does `Lead`, and
//! a standby takes it before a promotion.
//!
//! **A promotion of several storages** writes one store after the other, so
//! a crash can leave the new term in some of them only. The server then has a
//! store with the row `standby`, and it follows: it opened no ZEO port, so
//! no client wrote in the new term. The next promotion starts a term above
//! each term of both servers in every store (`promotion_term`). A store then
//! has a term without a commit, which changes no answer of `terms`.

use zoe_core::{Standby, Standing, Tid};

use super::terms::last_term;

/// What the start needs to know of a store, of this server or of its peer.
/// The default is a store that a server just made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    /// The last term, 0 before the first promotion.
    pub(crate) term: u64,
    /// The store holds a transaction.
    pub(crate) holds: bool,
    /// The row `standby`. A store without it led last, or never had a peer.
    pub(crate) standby: Option<Standby>,
}

impl Held {
    /// Tell if nothing says that the store ever had a commit or a leader.
    fn is_empty(self) -> bool {
        self == Self::default()
    }
}

impl From<&Standing> for Held {
    fn from(store: &Standing) -> Self {
        Self {
            term: last_term(&store.terms),
            holds: store.last != Tid::ZERO,
            standby: store.standby,
        }
    }
}

/// One storage of the server, and the storage of the same name of the peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Storage {
    pub(crate) own: Held,
    /// `None` when the peer does not answer.
    pub(crate) peer: Option<Held>,
}

/// What the server does with all its storages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    /// Lead in this term, the highest one of the stores, or 1 for the first
    /// leader. A store with a lower term gets this one first
    /// (`Store::promote`).
    Lead { term: u64 },
    /// Follow the peer when it leads. The stores are standbys.
    Follow,
    /// The peer replaced this server. Follow it when it leads, after the
    /// step that `terms::next_step` gives for each store.
    Return,
    /// Take a copy of the stores of the peer when it leads.
    Copy,
    /// Wait for the peer or for a promotion. The text tells why.
    Wait(&'static str),
}

/// Return what the server does with `storages`, all its storages.
pub(crate) fn start(storages: &[Storage]) -> Start {
    if storages.iter().any(|storage| storage.own.standby.is_some()) {
        return Start::Follow;
    }
    if storages.iter().all(|storage| storage.own.is_empty()) {
        return Start::Copy;
    }
    let term = storages.iter().map(|storage| storage.own.term).max();
    let lead = Start::Lead {
        term: term.unwrap_or(0).max(1),
    };
    if term == Some(0) && storages.iter().all(|storage| storage.peer.is_none()) {
        return lead;
    }
    let mut both = Vec::with_capacity(storages.len());
    for storage in storages {
        let Some(peer) = storage.peer else {
            return Start::Wait("the peer does not answer");
        };
        both.push((storage.own, peer));
    }
    if both.iter().any(|(own, peer)| peer.term > own.term) {
        return Start::Return;
    }
    if both
        .iter()
        .any(|(own, peer)| own.is_empty() && !peer.is_empty())
    {
        return Start::Wait("a store is empty, and the peer holds it");
    }
    if both
        .iter()
        .any(|(own, peer)| peer.term == own.term && peer.standby.is_none() && !peer.is_empty())
    {
        return Start::Wait("both servers led in the same term, or never had a peer");
    }
    lead
}

/// Return the term that a promotion starts in each store of `storages`: the
/// one after each term that the two servers know.
pub(crate) fn promotion_term(storages: &[Storage]) -> u64 {
    let terms = storages.iter().map(|storage| {
        let peer = storage.peer.map_or(0, |peer| peer.term);
        storage.own.term.max(peer)
    });
    terms.max().unwrap_or(0) + 1
}

#[cfg(test)]
mod tests {
    use zoe_core::testing::{commit, fresh_dir, new_oid};
    use zoe_core::{Options, Store, Term};

    use super::super::message::{Hello, VERSION, Welcome};
    use super::super::terms::{Step, answer, next_step};
    use super::*;

    const EMPTY: Held = Held {
        term: 0,
        holds: false,
        standby: None,
    };

    /// A store that led in `term`, or that never had a peer for 0.
    fn led(term: u64) -> Held {
        Held {
            term,
            holds: true,
            standby: None,
        }
    }

    /// A whole standby in `term`.
    fn follower(term: u64) -> Held {
        Held {
            standby: Some(Standby::Complete),
            ..led(term)
        }
    }

    /// A standby whose first copy is not complete.
    fn part(term: u64) -> Held {
        Held {
            standby: Some(Standby::Copying),
            ..led(term)
        }
    }

    /// The step of a server from each of its stores and the same store of
    /// its peer.
    fn step(storages: &[(Held, Held)]) -> Start {
        let storage = |&(own, peer)| Storage {
            own,
            peer: Some(peer),
        };
        start(&storages.iter().map(storage).collect::<Vec<_>>())
    }

    /// The step of a server with the store `own` and a silent peer.
    fn alone(own: Held) -> Start {
        start(&[Storage { own, peer: None }])
    }

    fn waits(step: Start, reason: &str) {
        match step {
            Start::Wait(text) => assert!(text.contains(reason), "{text:?} is not {reason:?}"),
            step => panic!("{step:?} in the place of a wait: {reason}"),
        }
    }

    #[test]
    fn the_table_of_the_start_of_a_server() {
        // The row `standby`, with any peer.
        for own in [follower(1), part(1), part(0)] {
            for peer in [EMPTY, led(0), led(1), led(2), follower(1), follower(2)] {
                assert_eq!(step(&[(own, peer)]), Start::Follow);
            }
            assert_eq!(alone(own), Start::Follow);
        }
        // No such row, and a peer without a higher term.
        assert_eq!(step(&[(led(0), EMPTY)]), Start::Lead { term: 1 });
        for peer in [EMPTY, part(1), follower(1), follower(0), led(0)] {
            assert_eq!(step(&[(led(1), peer)]), Start::Lead { term: 1 });
        }
        // No such row, and a peer with a higher term: a leader now, or a
        // standby.
        for peer in [led(2), follower(2), part(2)] {
            assert_eq!(step(&[(led(1), peer)]), Start::Return);
            assert_eq!(step(&[(led(0), peer)]), Start::Return);
        }
        // An empty server.
        for peer in [EMPTY, led(0), led(1), follower(1), part(0)] {
            assert_eq!(step(&[(EMPTY, peer)]), Start::Copy);
        }
        // No answer.
        assert_eq!(alone(EMPTY), Start::Copy);
        assert_eq!(alone(led(0)), Start::Lead { term: 1 });
        waits(alone(led(1)), "does not answer");
        // The first leader stopped before its first commit.
        waits(alone(Held { term: 1, ..EMPTY }), "does not answer");
    }

    #[test]
    fn the_first_leader_leads_again_before_its_first_commit() {
        let promoted = Held { term: 1, ..EMPTY };
        assert_eq!(step(&[(promoted, EMPTY)]), Start::Lead { term: 1 });
        assert_eq!(step(&[(EMPTY, promoted)]), Start::Copy);
    }

    #[test]
    fn two_servers_with_the_same_term_and_no_standby_wait() {
        // Two copies of one directory, or two promotions without a contact.
        // A peer that leads now looks the same.
        for term in [0, 1, 2] {
            waits(step(&[(led(term), led(term))]), "in the same term");
        }
    }

    #[test]
    fn stores_of_one_server_that_do_not_agree() {
        // A promotion that a crash stopped: one store has the new term.
        assert_eq!(
            step(&[(led(2), led(1)), (follower(1), led(1))]),
            Start::Follow
        );
        // Its peer led in the term before. It does not lead again.
        assert_eq!(
            step(&[(led(1), led(2)), (led(1), follower(1))]),
            Start::Return
        );
        // No store is a standby: the server led in all of them.
        assert_eq!(
            step(&[(led(2), follower(1)), (led(1), follower(1))]),
            Start::Lead { term: 2 }
        );
        // A new storage on both servers.
        assert_eq!(
            step(&[(led(2), follower(2)), (EMPTY, EMPTY)]),
            Start::Lead { term: 2 }
        );
        // The disk of one storage of the leader is lost.
        waits(
            step(&[(led(0), follower(0)), (EMPTY, follower(0))]),
            "the peer holds it",
        );
        assert_eq!(
            step(&[(led(2), follower(2)), (EMPTY, follower(2))]),
            Start::Return
        );
        // One storage without an answer.
        let silent = Storage {
            own: led(1),
            peer: None,
        };
        let answered = Storage {
            own: led(1),
            peer: Some(follower(1)),
        };
        waits(start(&[answered, silent]), "does not answer");
        // No store has a term, and the peer does not serve one of them.
        let never = |peer| Storage { own: led(0), peer };
        waits(start(&[never(Some(EMPTY)), never(None)]), "does not answer");
        assert_eq!(start(&[never(None), never(None)]), Start::Lead { term: 1 });
    }

    /// Each value of a store with a term up to 2.
    fn each_store() -> Vec<Held> {
        let mut stores = Vec::new();
        for term in 0..=2 {
            for holds in [false, true] {
                for standby in [None, Some(Standby::Copying), Some(Standby::Complete)] {
                    stores.push(Held {
                        term,
                        holds,
                        standby,
                    });
                }
            }
        }
        stores
    }

    #[test]
    fn of_two_servers_that_ask_each_other_at_most_one_leads() {
        let stores = each_store();
        let leads = |storages: &[(Held, Held)]| matches!(step(storages), Start::Lead { .. });
        let mut leaders = 0;
        for &a in &stores {
            for &b in &stores {
                for &c in &stores {
                    for &d in &stores {
                        let one = leads(&[(a, b), (c, d)]);
                        let other = leads(&[(b, a), (d, c)]);
                        assert!(!(one && other), "{a:?} {b:?}, {c:?} {d:?}");
                        leaders += usize::from(one);
                        if one {
                            assert!(a.standby.is_none() && c.standby.is_none());
                            assert!(a.term >= b.term && c.term >= d.term);
                        }
                    }
                }
            }
        }
        assert!(leaders > 0);
    }

    #[test]
    fn a_promotion_that_a_crash_stopped_ends_in_the_next_one() {
        let dir = fresh_dir("promotion-stopped");
        let names = ["main", "temp"];
        let options = Options {
            open_standby: true,
            ..Options::default()
        };
        // An old leader in the term 1, and its standby.
        let first = Term {
            term: 1,
            before: Tid::ZERO,
        };
        for name in names {
            let store = Store::open_with(dir.path().join(name), options.clone()).unwrap();
            commit(&store, new_oid(&store), Tid::ZERO, b"a record");
            store
                .set_standby(Standby::Complete, store.identity(), &[first])
                .unwrap();
        }
        let standings =
            || names.map(|name| Store::standing(dir.path().join(name), &options).unwrap());
        let storages = || {
            standings().map(|standing| Storage {
                own: Held::from(&standing),
                peer: Some(led(1)),
            })
        };
        let promote = |name: &str, term: u64| {
            let store = Store::open_with(dir.path().join(name), options.clone()).unwrap();
            store.promote(term).unwrap();
        };
        let old = standings();
        assert_eq!(promotion_term(&storages()), 2);

        // The crash comes after the first store.
        promote("main", 2);
        assert_eq!(start(&storages()), Start::Follow);
        let next = promotion_term(&storages());
        assert_eq!(next, 3);
        for name in names {
            promote(name, next);
        }
        assert_eq!(start(&storages()), Start::Lead { term: 3 });

        // The old leader finds the same end in both stores.
        for (old, new) in old.into_iter().zip(standings()) {
            let own = Standing {
                standby: None,
                ..old
            };
            let hello = Hello {
                version: VERSION,
                format: String::new(),
                storage: String::new(),
                identity: Some(own.identity),
                term: 1,
                last: own.last,
                standby: true,
                asks: false,
            };
            let follows = answer(&new.terms, &hello, |tid| Ok::<_, ()>(tid == new.last)).unwrap();
            let welcome = Welcome {
                version: hello.version,
                identity: Some(new.identity),
                terms: new.terms,
                last: new.last,
                watermark: new.watermark,
                encrypted: false,
                standby: None,
                solo: None,
                follows,
            };
            assert_eq!(next_step(&own, &welcome), Step::Cut(own.last));
        }
    }
}
