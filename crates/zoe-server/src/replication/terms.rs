//! The terms of two servers, and the return of an old leader (ADR 0075,
//! section 5). Pure functions: the callers read the stores and do the step.
//!
//! **The leader answers** (`answer`). It knows the term and the last tid of
//! the reader, and whether its own store holds a transaction. E is the last
//! tid before the first term of the leader that the reader does not have.
//!
//! | The reader | The answer |
//! | --- | --- |
//! | is a backup | `follow` when the leader can go on from its last tid, else `copy` |
//! | has a higher term | a refusal: this server was replaced |
//! | ends at or before E, or has the term of the leader | `follow`, or `copy` |
//! | ends after E | `cut` with E, or `copy` |
//!
//! The leader cannot go on from a tid that it does not hold, or that is
//! before its pack watermark: then it gives `copy`. A reader that does not
//! give its identity has no term either: the leader answers it as a backup.
//!
//! **The reader decides** (`next_step`), because it alone knows what it can
//! lose, and it alone has both lists of terms. The first row that holds
//! counts:
//!
//! | The store of the reader | The step |
//! | --- | --- |
//! | holds no transaction | a copy |
//! | has another identity than the leader | stop |
//! | has a higher term than the leader | stop |
//! | is a standby that is not whole | follow, or a new copy |
//! | has a term that the leader does not have, or has with another tid before it | stop: two servers led in one term |
//! | led in the last term of the leader | stop: two servers led in one term |
//! | ends at or before E, the leader goes on from there, and its last pack is after the one of the leader | a new copy |
//! | ends at or before E, and the leader goes on from there | follow. A store that led first becomes a standby |
//! | has the row `solo` | stop: clients saw its commits |
//! | led, its tables end at or before E, and it packed no more than the leader | cut after E, then follow |
//! | led, and ends after E | a new copy |
//! | ends at or before E, and at or before the pack watermark of the leader | a new copy |
//! | else | stop: the leader lost commits that the store holds |
//!
//! A store that packed after the last pack of the leader takes a new copy in
//! the place of a follow or of a cut, whatever its row `standby` says: an
//! undo or a mark of the leader can name a revision that this pack removed.
//! The leader can lead with a lower pack watermark than a store that comes
//! back: the pack of the old leader did not end, or the one of the new
//! leader did not start. A standby packs only after its leader did, so its
//! watermark is never above the one of that leader.
//!
//! So a store loses commits in two cases only: the store led, and has no row
//! `solo` that tells of a client that saw them, or the store is a part of a
//! copy.

use zoe_core::{Standby, Standing, Term, Tid};

use super::message::{Follows, Hello, Refusal, Welcome};

/// What a server does with a store to follow a leader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Follow from the last tid of the store, a standby.
    Follow,
    /// Close the store and call `Store::cut` with this tid and the terms of
    /// the leader. Then follow. The tid is the last one of the store when
    /// the leader holds each of its commits: the call only makes the store a
    /// standby.
    Cut(Tid),
    /// Put an empty standby in the place of the store. Then follow.
    Copy,
    /// Change nothing, and do not follow. The text tells a person why.
    Stop(String),
}

/// Return the number of the last term of `terms`, and 0 before the first
/// promotion.
pub(crate) fn last_term(terms: &[Term]) -> u64 {
    terms.last().map_or(0, |term| term.term)
}

/// Return what a leader with the terms `terms` gives to the reader that sent
/// `hello`, which has the identity of its store. `goes_on` tells if the
/// store of the leader can go on from a tid (`Store::stream_goes_on`).
pub(crate) fn answer<E>(
    terms: &[Term],
    hello: &Hello,
    goes_on: impl Fn(Tid) -> Result<bool, E>,
) -> Result<Follows, E> {
    let standby = hello.standby && hello.identity.is_some();
    if standby && hello.term > last_term(terms) {
        let text = "the store of the reader has a higher term: this server does not lead any more";
        return Ok(Follows::Refused(Refusal::new("term", text)));
    }
    let end = terms
        .iter()
        .find(|term| standby && term.term > hello.term)
        .map_or(Tid::MAX, |term| term.before);
    let (from, follows) = if hello.last > end {
        (end, Follows::Cut(end))
    } else {
        (hello.last, Follows::Follow)
    };
    Ok(if from != Tid::ZERO && goes_on(from)? {
        follows
    } else {
        Follows::Copy
    })
}

/// Return the step of the store `own` after the answer `welcome` of a
/// leader.
pub(crate) fn next_step(own: &Standing, welcome: &Welcome) -> Step {
    let stop = |reason: &str| Step::Stop(reason.to_owned());
    if let Follows::Refused(refusal) = &welcome.follows {
        return stop(&refusal.text);
    }
    if own.last == Tid::ZERO {
        return Step::Copy;
    }
    if welcome.identity != Some(own.identity) {
        return stop("the store of the leader is another store");
    }
    if last_term(&own.terms) > last_term(&welcome.terms) {
        return stop("the leader has a lower term than this store");
    }
    let goes_on = welcome.follows != Follows::Copy;
    let new = welcome.terms.strip_prefix(&own.terms[..]);
    // The last tid that the leader can share with this store.
    let end = new.map(|new| new.first().map_or(Tid::MAX, |term| term.before));
    // A later commit of the leader can bring back or mark a revision that the
    // pack of this store removed.
    let packed_more = own.watermark > welcome.watermark;
    if own.standby == Some(Standby::Copying) {
        return match end {
            Some(end) if goes_on && own.last <= end && !packed_more => Step::Follow,
            _ => Step::Copy,
        };
    }
    let led = own.standby.is_none();
    let (Some(new), Some(end)) = (new, end) else {
        return stop(
            "this store and its leader do not have the same terms: two servers led in one term",
        );
    };
    if led && new.is_empty() {
        return stop("this store led in the term of the leader: two servers led in one term");
    }
    if goes_on && own.last <= end {
        // The leader holds each commit of the store, so a copy loses none.
        return match (packed_more, led) {
            (true, _) => Step::Copy,
            (false, false) => Step::Follow,
            (false, true) => Step::Cut(own.last),
        };
    }
    if own.solo.is_some() {
        return stop(
            "this store acknowledged commits alone, and the leader does not show that it holds \
             them: keep or move the directory, then start with an empty one",
        );
    }
    if led && goes_on && own.folded <= end && !packed_more {
        return Step::Cut(end);
    }
    let packed = own.last <= end && own.last <= welcome.watermark;
    if packed || led && own.last > end {
        return Step::Copy;
    }
    stop("the leader does not hold the last transaction of this store: it lost commits")
}

#[cfg(test)]
mod tests {
    use zoe_core::Identity;

    use super::super::message::VERSION;
    use super::*;

    fn ours() -> Identity {
        Identity::from_bytes([1; 16])
    }

    fn another() -> Identity {
        Identity::from_bytes([2; 16])
    }

    fn terms(terms: &[(u64, u64)]) -> Vec<Term> {
        let term = |&(term, before)| Term {
            term,
            before: Tid(before),
        };
        terms.iter().map(term).collect()
    }

    /// A leader that was promoted after the tid 50. It ends at 90, and
    /// packed at 20.
    struct Leader {
        terms: Vec<Term>,
        /// The transactions that it holds.
        holds: Vec<u64>,
        watermark: u64,
    }

    impl Leader {
        fn new() -> Self {
            Self {
                terms: terms(&[(1, 5), (2, 50)]),
                holds: vec![20, 30, 40, 50, 80, 90],
                watermark: 20,
            }
        }

        fn answer(&self, term: u64, last: u64, standby: bool) -> Follows {
            let hello = Hello {
                version: VERSION,
                format: "a format".to_owned(),
                storage: "main".to_owned(),
                identity: Some(ours()),
                term,
                last: Tid(last),
                standby,
                asks: false,
            };
            let goes_on =
                |tid: Tid| Ok::<_, ()>(self.watermark <= tid.0 && self.holds.contains(&tid.0));
            answer(&self.terms, &hello, goes_on).unwrap()
        }

        /// The step of `own` after the answer of this leader.
        fn step(&self, own: &Standing) -> Step {
            let follows = self.answer(last_term(&own.terms), own.last.0, true);
            next_step(own, &self.welcome(follows))
        }

        fn welcome(&self, follows: Follows) -> Welcome {
            Welcome {
                version: VERSION,
                identity: Some(ours()),
                terms: self.terms.clone(),
                last: Tid(*self.holds.last().unwrap()),
                watermark: Tid(self.watermark),
                encrypted: false,
                standby: None,
                solo: None,
                follows,
            }
        }
    }

    /// The leader of the term 1 that comes back. Its log holds the commits
    /// from 30 to `last`.
    fn old(last: u64) -> Standing {
        Standing {
            identity: ours(),
            terms: terms(&[(1, 5)]),
            standby: None,
            solo: None,
            last: Tid(last),
            folded: Tid(30),
            watermark: Tid(20),
        }
    }

    /// A standby of the leader in its term. It holds the commits up to
    /// `last`.
    fn standby(last: u64) -> Standing {
        Standing {
            terms: Leader::new().terms,
            standby: Some(Standby::Complete),
            folded: Tid(last),
            ..old(last)
        }
    }

    fn stops(step: Step, reason: &str) {
        match step {
            Step::Stop(text) => assert!(text.contains(reason), "{text:?} is not {reason:?}"),
            step => panic!("{step:?} in the place of a stop: {reason}"),
        }
    }

    fn solo(own: Standing) -> Standing {
        Standing {
            solo: Some(Tid(40)),
            ..own
        }
    }

    #[test]
    fn the_table_of_the_return_of_an_old_leader() {
        let leader = Leader::new();
        // L is at or before E: the old leader becomes a standby at L.
        assert_eq!(leader.answer(1, 40, true), Follows::Follow);
        for last in [40, 50] {
            assert_eq!(leader.step(&old(last)), Step::Cut(Tid(last)));
            assert_eq!(leader.step(&solo(old(last))), Step::Cut(Tid(last)));
        }
        // L is after E, and the tables end at or before E.
        assert_eq!(leader.answer(1, 60, true), Follows::Cut(Tid(50)));
        assert_eq!(leader.step(&old(60)), Step::Cut(Tid(50)));
        let at_the_end = Standing {
            folded: Tid(50),
            ..old(60)
        };
        assert_eq!(leader.step(&at_the_end), Step::Cut(Tid(50)));
        // The tables end after E.
        let folded = Standing {
            folded: Tid(60),
            ..old(60)
        };
        assert_eq!(leader.step(&folded), Step::Copy);
        // The row `solo`.
        stops(leader.step(&solo(old(60))), "acknowledged commits alone");
        stops(leader.step(&solo(folded)), "acknowledged commits alone");
    }

    #[test]
    fn a_standby_goes_on_or_takes_a_new_copy_after_a_pack() {
        let leader = Leader::new();
        assert_eq!(leader.step(&standby(80)), Step::Follow);
        // A standby that was away during the promotion.
        let behind = Standing {
            terms: terms(&[(1, 5)]),
            ..standby(40)
        };
        assert_eq!(leader.step(&behind), Step::Follow);
        // The leader packed after the last tid of the standby.
        let packed = Leader {
            watermark: 80,
            ..Leader::new()
        };
        assert_eq!(packed.answer(2, 50, true), Follows::Copy);
        assert_eq!(packed.step(&standby(50)), Step::Copy);
        assert_eq!(packed.step(&behind), Step::Copy);
        // The commits of an old leader up to E are those of the leader.
        assert_eq!(packed.step(&old(40)), Step::Copy);
    }

    #[test]
    fn a_cut_before_the_pack_watermark_of_the_leader_is_a_new_copy() {
        let leader = Leader {
            watermark: 80,
            ..Leader::new()
        };
        assert_eq!(leader.answer(1, 60, true), Follows::Copy);
        assert_eq!(leader.step(&old(60)), Step::Copy);
        stops(leader.step(&solo(old(60))), "acknowledged commits alone");
        // The leader does not show that it holds the commits up to 40.
        stops(leader.step(&solo(old(40))), "acknowledged commits alone");
    }

    #[test]
    fn an_old_leader_that_packed_more_takes_a_new_copy() {
        let packed = |last| Standing {
            watermark: Tid(30),
            ..old(last)
        };
        let leader = Leader::new();
        assert_eq!(leader.step(&packed(40)), Step::Copy);
        assert_eq!(leader.step(&packed(60)), Step::Copy);
        // The leader holds each commit of the store, so none is lost.
        assert_eq!(leader.step(&solo(packed(40))), Step::Copy);
        stops(leader.step(&solo(packed(60))), "acknowledged commits alone");
    }

    /// The old leader of a switchover has the row `standby` before it
    /// follows. A crash inside a new copy leaves the row of a store that is
    /// not whole on the old data.
    #[test]
    fn a_store_that_packed_more_never_follows_whatever_its_row_says() {
        let leader = Leader::new();
        for state in [None, Some(Standby::Complete), Some(Standby::Copying)] {
            for own_terms in [terms(&[(1, 5)]), Leader::new().terms] {
                let led = state.is_none() && own_terms.len() == 2;
                let own = |watermark| Standing {
                    terms: own_terms.clone(),
                    standby: state,
                    watermark: Tid(watermark),
                    ..old(40)
                };
                let follows = match state {
                    None => Step::Cut(Tid(40)),
                    Some(_) => Step::Follow,
                };
                for (watermark, step) in [(10, follows.clone()), (20, follows), (30, Step::Copy)] {
                    let own = own(watermark);
                    if led {
                        stops(leader.step(&own), "led in one term");
                    } else {
                        assert_eq!(leader.step(&own), step, "{own:?}");
                    }
                }
            }
        }
        // A store that the leader lost commits of still stops.
        let ahead = Standing {
            watermark: Tid(30),
            ..standby(95)
        };
        stops(leader.step(&ahead), "it lost commits");
    }

    #[test]
    fn a_store_never_follows_a_leader_of_a_lower_term() {
        let leader = Leader::new();
        let newer = Standing {
            terms: terms(&[(1, 5), (2, 50), (3, 80)]),
            ..old(90)
        };
        let Follows::Refused(refusal) = leader.answer(3, 90, true) else {
            panic!("the leader of a lower term gives a stream");
        };
        assert_eq!(refusal.code, "term");
        stops(leader.step(&newer), "higher term");
        // The reader does not trust the answer.
        for follows in [Follows::Follow, Follows::Copy, Follows::Cut(Tid(50))] {
            stops(next_step(&newer, &leader.welcome(follows)), "lower term");
        }
    }

    #[test]
    fn two_servers_that_led_in_one_term_stop() {
        // The leader took the number 2 again after another tid, or without
        // the term 2 of the reader.
        let same_number = Leader::new();
        let higher = Leader {
            terms: terms(&[(1, 5), (3, 50)]),
            ..Leader::new()
        };
        for leader in [same_number, higher] {
            for state in [None, Some(Standby::Complete)] {
                for last in [40, 60] {
                    let own = Standing {
                        terms: terms(&[(1, 5), (2, 40)]),
                        standby: state,
                        ..old(last)
                    };
                    stops(leader.step(&own), "led in one term");
                }
            }
        }
        // Both have the same terms, and no one has the row `standby`.
        for last in [50, 60, 90] {
            let own = Standing {
                terms: Leader::new().terms,
                ..old(last)
            };
            stops(Leader::new().step(&own), "led in one term");
        }
    }

    #[test]
    fn a_leader_that_lost_commits_gives_no_copy_to_a_store_that_holds_them() {
        let leader = Leader::new();
        // The standby confirmed the commit 95 in the term of the leader.
        assert_eq!(leader.answer(2, 95, true), Follows::Copy);
        stops(leader.step(&standby(95)), "it lost commits");
        // It confirmed the commit 60 in the term before.
        let confirmed = Standing {
            terms: terms(&[(1, 5)]),
            ..standby(60)
        };
        stops(leader.step(&confirmed), "it lost commits");
        // The tid 45 is before E, and the leader does not hold it.
        assert_eq!(leader.answer(1, 45, true), Follows::Copy);
        stops(leader.step(&old(45)), "it lost commits");
    }

    #[test]
    fn another_store_stops_and_an_empty_one_takes_a_copy() {
        let leader = Leader::new();
        let other = Standing {
            identity: another(),
            ..old(60)
        };
        for follows in [Follows::Follow, Follows::Copy, Follows::Cut(Tid(50))] {
            stops(next_step(&other, &leader.welcome(follows)), "another store");
        }
        let empty = Standing {
            identity: another(),
            terms: Vec::new(),
            last: Tid::ZERO,
            folded: Tid::ZERO,
            watermark: Tid::ZERO,
            ..old(0)
        };
        assert_eq!(leader.answer(0, 0, true), Follows::Copy);
        assert_eq!(leader.step(&empty), Step::Copy);
    }

    #[test]
    fn a_standby_that_is_not_whole_loses_nothing() {
        let part = |last| Standing {
            standby: Some(Standby::Copying),
            ..standby(last)
        };
        let leader = Leader::new();
        assert_eq!(leader.step(&part(80)), Step::Follow);
        assert_eq!(leader.step(&part(95)), Step::Copy);
        let of_another_leader = Standing {
            terms: terms(&[(1, 5), (2, 40)]),
            ..part(80)
        };
        assert_eq!(leader.step(&of_another_leader), Step::Copy);
    }

    #[test]
    fn a_backup_goes_on_from_each_transaction_that_the_leader_holds() {
        let leader = Leader::new();
        assert_eq!(leader.answer(0, 80, false), Follows::Follow);
        assert_eq!(leader.answer(0, 60, false), Follows::Copy);
        assert_eq!(leader.answer(0, 0, false), Follows::Copy);
    }

    #[test]
    fn a_refusal_of_the_leader_stops() {
        let refusal = Follows::Refused(Refusal::new("tls", "the stream needs TLS"));
        let welcome = Leader::new().welcome(refusal);
        stops(next_step(&old(40), &welcome), "the stream needs TLS");
    }
}
