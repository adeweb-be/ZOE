//! The rules of ADR 0075, sections 4 and 6, for a pair of servers.

use super::api_server::Mode;
use super::*;
use crate::election::Failure;

/// The orders of a leader that starts the new term `term`. It starts alone,
/// so no other order follows.
fn leads_alone(term: u64) -> [Order; 1] {
    [Order::Lead { term }]
}

#[tokio::test]
async fn the_first_server_that_writes_a_missing_lease_leads() {
    let mut world = World::new("first");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    let mut b = world.start("zoe-1", StandbyRow::Absent, 0);
    world.run(0.25, &mut [&mut a, &mut b]).await;
    assert_eq!(a.orders, leads_alone(1));
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    world.run(2.0, &mut [&mut a, &mut b]).await;
    assert!(b.orders.is_empty());
    assert_eq!(b.follows.as_deref(), Some("zoe-0"));
}

#[tokio::test]
async fn of_two_servers_that_write_a_missing_lease_at_once_one_leads() {
    let mut world = World::new("two-first");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    let mut b = world.start("zoe-1", StandbyRow::Absent, 0);
    let (first, second) = (a.next_write(world.now).await, b.next_write(world.now).await);
    let (first, second) = tokio::join!(a.send(first), b.send(second));
    let won = [first.is_ok(), second.is_ok()];
    assert!(won == [true, false] || won == [false, true], "{won:?}");
    let lost = if won[0] { &second } else { &first };
    assert_eq!(*lost, Err(Failure::Conflict));
    a.rules.answered(world.now, first);
    b.rules.answered(world.now, second);
    world.run(3.0, &mut [&mut a, &mut b]).await;
    assert_eq!([a.leads(), b.leads()], won);
    let (leader, other) = if won[0] { (a, b) } else { (b, a) };
    assert_eq!(other.follows, Some(leader.name));
}

#[tokio::test]
async fn a_server_with_the_row_standby_does_not_write_a_missing_lease() {
    for row in [StandbyRow::Whole, StandbyRow::Partial] {
        let mut world = World::new("missing-standby");
        let mut b = world.start("zoe-1", row, 1);
        world.run(20.0, &mut [&mut b]).await;
        assert!(b.orders.is_empty());
        assert_eq!((world.api.lease(), world.api.writes()), (None, 0));
    }
}

#[tokio::test]
async fn a_server_does_not_write_a_missing_lease_below_the_term_of_its_peer() {
    let mut world = World::new("missing-outranked");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 1);
    a.facts.peer_term = 2;
    world.run(20.0, &mut [&mut a]).await;
    assert_eq!((world.api.lease(), world.api.writes()), (None, 0));
    // A server that led before keeps its term. The Lease names no standby,
    // so it goes on alone at once.
    a.facts.peer_term = 1;
    world.run(0.25, &mut [&mut a]).await;
    let alone = [Order::Lead { term: 1 }, Order::WriteSolo, Order::GoAlone];
    assert_eq!(a.orders, alone);
}

#[tokio::test]
async fn an_empty_server_leads_only_when_its_peer_is_empty_too() {
    let mut world = World::new("missing-blank");
    let mut b = world.start("zoe-1", StandbyRow::Absent, 0);
    b.blank(true);
    world.run(20.0, &mut [&mut b]).await;
    assert_eq!((world.api.lease(), world.api.writes()), (None, 0));
    b.blank(false);
    world.run(0.25, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(1));

    // The Lease names it as the leader, and its volume is new.
    let mut b = world.start("zoe-1", StandbyRow::Absent, 0);
    b.blank(true);
    let writes = world.api.writes();
    world.run(20.0, &mut [&mut b]).await;
    assert!(b.orders.is_empty());
    assert_eq!(world.api.writes(), writes);
}

#[tokio::test]
async fn a_server_asks_its_peer_before_each_take_of_the_lease() {
    let world = World::new("asks");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    // The rules read the Lease, then want to write it.
    let first = a.rules.decide(world.now, &a.facts);
    assert_eq!((first.order, &first.request), (None, &Some(Request::Read)));
    let answer = a.send(Request::Read).await;
    a.rules.answered(world.now, answer);
    let takes = a.rules.decide(world.now, &a.facts);
    assert_eq!((takes.order, takes.request), (Some(Order::Take), None));
    assert_eq!(world.api.writes(), 0);
    a.obey(Order::Take);
    let write = a.rules.decide(world.now, &a.facts);
    assert_eq!(write.order, None);
    assert!(matches!(write.request, Some(Request::Create(_))));
}

#[tokio::test]
async fn a_leader_that_cannot_open_its_stores_lets_its_standby_take_the_lease() {
    let mut world = World::new("rests");
    let (_a, mut b) = world.pair().await;
    let mut a = world.start("zoe-0", StandbyRow::Absent, 1);
    let renewal = a.next_write(world.now).await;
    let renewed = a.send(renewal).await;
    assert!(renewed.is_ok());
    a.rules.answered(world.now, renewed);
    // Its stores do not open.
    a.rules.rests(world.now);
    a.facts.role = Role::NotLeading {
        row: StandbyRow::Absent,
        hears_leader: false,
        blank: false,
        takes: false,
    };
    b.hears(false);
    world.run(9.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty(), "{:?}", a.orders);
    assert_eq!(b.orders, leads_alone(2));
    assert_eq!(a.follows.as_deref(), Some("zoe-1"));
}

#[tokio::test]
async fn a_standby_in_sync_takes_an_expired_lease() {
    let mut world = World::new("take");
    let (_a, mut b) = world.pair().await;
    // The process of the leader ended.
    b.hears(false);
    world.run(3.5, &mut [&mut b]).await;
    assert!(b.orders.is_empty(), "the Lease is not expired yet");
    world.run(2.0, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(2));
    assert_eq!(world.record(), ("zoe-1", 2, ""));
    let lease = world.api.lease().unwrap();
    assert_eq!(lease["spec"]["leaseTransitions"], 1);
}

#[tokio::test]
async fn a_standby_that_is_not_in_sync_never_takes_the_lease() {
    let mut world = World::new("not-in-sync");
    let (mut a, mut b) = world.pair().await;
    a.confirmed_by(None);
    b.hears(false);
    world.run(7.0, &mut [&mut a, &mut b]).await;
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    // The leader dies alone.
    world.run(30.0, &mut [&mut b]).await;
    assert!(b.orders.is_empty());
    assert_eq!(world.record(), ("zoe-0", 1, ""));
}

#[tokio::test]
async fn a_person_who_names_the_standby_in_the_lease_promotes_it() {
    let mut world = World::new("named-by-hand");
    let (mut a, mut b) = world.pair().await;
    a.confirmed_by(None);
    b.hears(false);
    world.run(7.0, &mut [&mut a, &mut b]).await;
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    // The leader is lost alone, with its volume.
    world.run(30.0, &mut [&mut b]).await;
    world.api.edit(|lease| {
        lease["metadata"]["annotations"]["zoe.dev/in-sync"] = "zoe-1".into();
    });
    world.run(10.0, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(2));
    assert_eq!(world.record(), ("zoe-1", 2, ""));
}

#[tokio::test]
async fn a_standby_that_hears_its_leader_does_not_take_an_expired_lease() {
    let mut world = World::new("hears");
    let (mut a, mut b) = world.pair().await;
    // Only the leader does not reach the API server.
    a.cut(true);
    world.run(30.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty() && b.orders.is_empty());
    // Then the leader dies. The Lease expired long ago.
    b.hears(false);
    world.run(0.25, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(2));
}

#[tokio::test]
async fn a_standby_without_a_whole_copy_does_not_take_the_lease() {
    let mut world = World::new("partial");
    let (_a, _b) = world.pair().await;
    // The Lease names `zoe-1`, but its volume is new, or it copies again.
    for (row, term) in [(StandbyRow::Absent, 0), (StandbyRow::Partial, 1)] {
        let mut b = world.start("zoe-1", row, term);
        world.run(15.0, &mut [&mut b]).await;
        assert!(b.orders.is_empty(), "{row:?}: {:?}", b.orders);
        assert_eq!(b.follows.as_deref(), Some("zoe-0"));
    }
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
}

#[tokio::test]
async fn the_wall_clock_of_the_leader_does_not_matter() {
    for (name, ahead) in [("clock-ahead", true), ("clock-behind", false)] {
        let mut world = World::new(name);
        let (mut a, mut b) = world.pair().await;
        let hour = Duration::from_secs(3_600);
        {
            let mut wall = a.wall.0.lock().unwrap();
            *wall = if ahead { *wall + hour } else { *wall - hour };
        }
        // The standby hears nothing, and sees the renewals.
        b.hears(false);
        world.run(20.0, &mut [&mut a, &mut b]).await;
        assert!(b.orders.is_empty());
        // The last renewal is at most 2 seconds old.
        world.run(1.5, &mut [&mut b]).await;
        assert!(b.orders.is_empty());
        world.run(5.0, &mut [&mut b]).await;
        assert_eq!(b.orders, leads_alone(2));
    }
}

#[tokio::test]
async fn a_leader_with_its_standby_goes_on_without_the_api_server() {
    let mut world = World::new("api-away");
    let (mut a, mut b) = world.pair().await;
    for mode in [
        Mode::Away,
        Mode::Fails(500),
        Mode::Fails(503),
        Mode::Fails(429),
    ] {
        world.api.set_mode(mode);
        world.run(15.0, &mut [&mut a, &mut b]).await;
    }
    world.api.set_mode(Mode::Up);
    world.run(3.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty() && b.orders.is_empty());
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
    // The leader renews again.
    world.run(20.0, &mut [&mut a, &mut b]).await;
    b.hears(false);
    world.run(20.0, &mut [&mut a, &mut b]).await;
    assert!(b.orders.is_empty());
}

#[tokio::test]
async fn a_leader_records_that_it_is_solo_before_it_goes_alone() {
    let mut world = World::new("solo");
    let (mut a, mut b) = world.pair().await;
    a.confirmed_by(None);
    b.hears(false);
    world.run(4.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty(), "the timeout did not pass");
    // The API server refuses the writes only.
    world
        .api
        .edit(|lease| lease["metadata"]["labels"]["test"] = "edited".into());
    a.cut(true);
    world.run(1.5, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty(), "the Lease still names the standby");
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
    a.cut(false);
    // The first write meets the edit, and the next one comes a second
    // later.
    world.run(2.5, &mut [&mut a, &mut b]).await;
    assert_eq!(a.take_orders(), [Order::WriteSolo, Order::GoAlone]);
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    // The write kept what a person added.
    let lease = world.api.lease().unwrap();
    assert_eq!(lease["metadata"]["labels"]["test"], "edited");
    assert!(b.orders.is_empty());
}

#[tokio::test]
async fn a_leader_waits_for_its_standby_before_the_lease_names_it() {
    let mut world = World::new("in-sync");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), leads_alone(1));
    // Without the API server, the leader waits for the confirmations. Its
    // standby is in sync, so the row goes.
    a.cut(true);
    a.confirmed_by(Some("zoe-1"));
    world.run(5.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::WaitForStandby, Order::RemoveSolo]);
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    // The Lease still says that nobody is in sync. So a leader that loses
    // its standby here goes on alone at once.
    a.confirmed_by(None);
    world.run(0.25, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::WriteSolo, Order::GoAlone]);
    a.cut(false);
    a.confirmed_by(Some("zoe-1"));
    world.run(2.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::WaitForStandby, Order::RemoveSolo]);
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
}

#[tokio::test]
async fn a_leader_keeps_its_row_until_its_standby_holds_the_commits_of_the_time_alone() {
    let mut world = World::new("row-stays");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    a.take_orders();
    // The standby follows about as fast as the leader publishes.
    a.confirmed_by(Some("zoe-1"));
    a.waits(world.now);
    let decision = a.rules.decide(world.now, &a.facts);
    assert_eq!(decision.order, Some(Order::WaitForStandby));
    assert_eq!(decision.request, None);
    a.obey(Order::WaitForStandby);
    // It lacks the last commits of the time alone.
    a.confirmed_by(None);
    a.near(true);
    world.run(4.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::WaitForStandby]);
    assert_eq!((a.solo(), world.record()), (Solo::Row, ("zoe-0", 1, "")));
    a.confirmed_by(Some("zoe-1"));
    world.run(0.25, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::RemoveSolo]);
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
}

#[tokio::test]
async fn a_leader_with_a_silent_standby_closes_its_clients_only_without_the_lease() {
    let mut world = World::new("silent");
    let (mut a, mut b) = world.pair().await;
    // The connection stays, the standby answers nothing, and no commit waits.
    a.silent_since(Some(world.now));
    b.hears(false);
    world.run(30.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty() && b.orders.is_empty());
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));

    // The last write of the Lease is at most 2 seconds old.
    a.cut(true);
    world.run(2.5, &mut [&mut a]).await;
    assert!(a.orders.is_empty());
    world.run(3.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::Close]);
    // The leader has the Lease again, and nobody took its place.
    a.cut(false);
    world.run(2.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::Open]);
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));

    a.cut(true);
    world.run(10.0, &mut [&mut a, &mut b]).await;
    assert_eq!(a.take_orders(), [Order::Close]);
    assert_eq!(b.orders, leads_alone(2));
}

#[tokio::test]
async fn a_solo_leader_goes_on_without_the_api_server() {
    let mut world = World::new("solo-away");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    a.take_orders();
    for mode in [Mode::Away, Mode::Fails(500)] {
        world.api.set_mode(mode);
        world.run(30.0, &mut [&mut a]).await;
        assert!(a.orders.is_empty());
        assert_eq!(a.solo(), Solo::Alone);
    }
}

#[tokio::test]
async fn a_leader_with_neither_its_standby_nor_the_lease_closes_its_clients() {
    let mut world = World::new("neither");
    let (mut a, _b) = world.pair().await;
    world.api.set_mode(Mode::Away);
    a.confirmed_by(None);
    world.run(4.5, &mut [&mut a]).await;
    assert!(a.orders.is_empty());
    world.run(30.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::Close]);
    // The API server is back, and nobody took the Lease.
    world.api.set_mode(Mode::Up);
    world.run(2.0, &mut [&mut a]).await;
    let alone = [Order::WriteSolo, Order::GoAlone, Order::Open];
    assert_eq!(a.take_orders(), alone);
    assert_eq!(world.record(), ("zoe-0", 1, ""));
}

#[tokio::test]
async fn a_closed_leader_opens_again_when_its_standby_confirms() {
    let mut world = World::new("neither-standby");
    let (mut a, _b) = world.pair().await;
    world.api.set_mode(Mode::Away);
    a.confirmed_by(None);
    world.run(10.0, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::Close]);
    a.confirmed_by(Some("zoe-1"));
    world.run(1.0, &mut [&mut a]).await;
    // The Lease names the standby since before, and no store has the row.
    assert_eq!(a.take_orders(), [Order::Open]);
}

#[tokio::test]
async fn a_paused_leader_that_wakes_after_a_promotion_steps_down() {
    let mut world = World::new("paused");
    let (mut a, mut b) = world.pair().await;
    // Only `zoe-1` runs.
    b.hears(false);
    world.run(60.0, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(2));
    // The connections of the leader ended during its pause.
    a.confirmed_by(None);
    world.run(3.0, &mut [&mut a, &mut b]).await;
    assert_eq!(a.orders, [Order::StepDown]);
    assert_eq!(a.follows.as_deref(), Some("zoe-1"));
    assert_eq!(world.record(), ("zoe-1", 2, ""));
}

#[tokio::test]
async fn a_leader_with_a_wrong_clock_that_wakes_after_a_promotion_steps_down() {
    for (name, ahead) in [("woken-ahead", true), ("woken-behind", false)] {
        let mut world = World::new(name);
        let (mut a, mut b) = world.pair().await;
        b.hears(false);
        world.run(10.0, &mut [&mut b]).await;
        assert_eq!(b.orders, leads_alone(2));
        let day = Duration::from_secs(86_400);
        {
            let mut wall = a.wall.0.lock().unwrap();
            *wall = if ahead { *wall + day } else { *wall - day };
        }
        // It still believes that its standby confirms.
        world.run(3.0, &mut [&mut a, &mut b]).await;
        assert_eq!(a.orders, [Order::StepDown]);
        assert_eq!(world.record(), ("zoe-1", 2, ""));
    }
}

#[tokio::test]
async fn a_leader_on_its_way_back_waits_for_a_standby_that_is_near() {
    let mut world = World::new("near");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    a.confirmed_by(Some("zoe-1"));
    a.next_write(world.now).await;
    let back = [Order::WaitForStandby, Order::RemoveSolo];
    assert_eq!(a.take_orders()[1..], back);
    // The next commits have no confirmation yet.
    a.rules
        .answered(world.now, Err(Failure::NotDone("no connection".to_owned())));
    a.confirmed_by(None);
    a.near(true);
    world.run(4.0, &mut [&mut a]).await;
    assert!(a.orders.is_empty(), "{:?}", a.orders);
    world.run(1.5, &mut [&mut a]).await;
    assert_eq!(a.take_orders(), [Order::WriteSolo, Order::GoAlone]);
}

#[tokio::test]
async fn an_isolated_leader_closes_and_steps_down_when_it_is_back() {
    let mut world = World::new("isolated");
    let (mut a, mut b) = world.pair().await;
    a.cut(true);
    a.confirmed_by(None);
    b.hears(false);
    world.run(20.0, &mut [&mut a, &mut b]).await;
    // It never went alone, so its stores have no row `solo`.
    assert_eq!(a.take_orders(), [Order::Close]);
    assert_eq!(b.orders, leads_alone(2));
    a.cut(false);
    world.run(2.0, &mut [&mut a, &mut b]).await;
    assert_eq!(a.orders, [Order::StepDown]);
}

#[tokio::test]
async fn of_a_renewal_and_a_take_at_once_one_wins() {
    let mut world = World::new("race");
    let (mut a, mut b) = world.pair().await;
    // The leader was paused for longer than the Lease.
    a.confirmed_by(None);
    b.hears(false);
    let later = world.now + Duration::from_secs(10);
    let (renew, take) = (a.next_write(later).await, b.next_write(later).await);
    let (renew, take) = tokio::join!(a.send(renew), b.send(take));
    assert_ne!(renew.is_ok(), take.is_ok());
    assert!([&renew, &take].contains(&&Err(Failure::Conflict)));
    let taken = take.is_ok();
    a.rules.answered(later, renew);
    b.rules.answered(later, take);
    world.now = later;
    world.run(2.0, &mut [&mut a, &mut b]).await;
    assert_eq!([a.leads(), b.leads()], [!taken, taken]);
}

#[tokio::test]
async fn a_write_that_lands_late_never_names_a_standby_of_a_leader_that_is_alone() {
    // The write lands after the next write of the leader, or before it.
    for before in [false, true] {
        let mut world = World::new("late");
        let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
        world.run(3.0, &mut [&mut a]).await;
        a.take_orders();
        // The leader names its standby, and gets no answer.
        world.api.set_mode(Mode::Silent);
        a.confirmed_by(Some("zoe-1"));
        world.run(0.25, &mut [&mut a]).await;
        // The standby is gone, and so is the API server.
        a.confirmed_by(None);
        world.api.set_mode(Mode::Away);
        world.run(3.0, &mut [&mut a]).await;
        assert_eq!(a.take_orders(), [Order::WaitForStandby, Order::RemoveSolo]);
        if before {
            assert_eq!(world.api.land(), [200]);
            assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
        }
        world.api.set_mode(Mode::Up);
        world.run(10.0, &mut [&mut a]).await;
        assert_eq!(a.solo(), Solo::Alone);
        assert_eq!(world.record(), ("zoe-0", 1, ""));
        if !before {
            assert_eq!(world.api.land(), [409]);
        }
        world.run(1.0, &mut [&mut a]).await;
        assert_eq!(world.record(), ("zoe-0", 1, ""));
    }
}

#[tokio::test]
async fn a_standby_whose_take_got_no_answer_leads_when_the_lease_names_it() {
    let mut world = World::new("take-late");
    let (_a, mut b) = world.pair().await;
    b.hears(false);
    world.run(3.0, &mut [&mut b]).await;
    // The Lease is not expired yet. The next requests get no answer.
    world.api.set_mode(Mode::Silent);
    world.run(6.0, &mut [&mut b]).await;
    assert!(b.orders.is_empty());
    let statuses = world.api.land();
    assert_eq!(world.record(), ("zoe-1", 2, ""), "{statuses:?}");
    world.api.set_mode(Mode::Up);
    world.run(3.0, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(2));
}

#[tokio::test]
async fn a_leader_that_starts_again_renews_the_lease_before_it_leads() {
    let mut world = World::new("restart");
    let _pair = world.pair().await;
    let mut a = world.start("zoe-0", StandbyRow::Absent, 1);
    a.cut(true);
    world.run(3.0, &mut [&mut a]).await;
    assert!(a.orders.is_empty(), "no write, no leader");
    a.cut(false);
    let writes = world.api.writes();
    world.run(1.0, &mut [&mut a]).await;
    assert_eq!(a.orders, [Order::Lead { term: 1 }]);
    assert_eq!(world.api.writes(), writes + 1);
    // The Lease still names the standby, so the leader waits for it.
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
}

#[tokio::test]
async fn a_leader_that_was_alone_starts_again_alone() {
    let mut world = World::new("restart-solo");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    let mut a = world.start("zoe-0", StandbyRow::Absent, 1);
    a.solo_row = Solo::Row;
    world.run(1.0, &mut [&mut a]).await;
    assert_eq!(a.orders, [Order::Lead { term: 1 }, Order::GoAlone]);
}

#[tokio::test]
async fn a_promotion_that_a_crash_cut_goes_on() {
    let mut world = World::new("cut-promotion");
    let (_a, mut b) = world.pair().await;
    b.hears(false);
    world.run(10.0, &mut [&mut b]).await;
    assert_eq!(world.record(), ("zoe-1", 2, ""));
    // The process ended before its stores held the term.
    let mut b = world.start("zoe-1", StandbyRow::Whole, 1);
    world.run(1.0, &mut [&mut b]).await;
    assert_eq!(b.orders, leads_alone(2));
}

#[tokio::test]
async fn a_leader_with_a_new_volume_does_not_lead() {
    let mut world = World::new("new-volume");
    let (_a, mut b) = world.pair().await;
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    // Its standby lost the leader, and takes the Lease.
    b.hears(false);
    world.run(10.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty());
    assert_eq!(b.orders, leads_alone(2));
    assert_eq!(a.follows.as_deref(), Some("zoe-1"));
}

#[tokio::test]
async fn a_leader_with_an_older_volume_does_not_lead() {
    let mut world = World::new("older-volume");
    let (_a, mut b) = world.pair().await;
    b.hears(false);
    world.run(10.0, &mut [&mut b]).await;
    // `zoe-1` leads in term 2, and starts on stores of before.
    for (row, term) in [
        (StandbyRow::Absent, 0),
        (StandbyRow::Absent, 1),
        (StandbyRow::Partial, 1),
        (StandbyRow::Whole, 0),
    ] {
        let mut b = world.start("zoe-1", row, term);
        world.run(10.0, &mut [&mut b]).await;
        assert!(b.orders.is_empty(), "{row:?} {term}: {:?}", b.orders);
    }
}

#[tokio::test]
async fn a_leader_that_meets_a_higher_term_steps_down() {
    let mut world = World::new("higher-term");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    a.take_orders();
    a.facts.peer_term = 2;
    world.run(5.0, &mut [&mut a]).await;
    assert_eq!(a.orders, [Order::StepDown]);
}

#[tokio::test]
async fn a_server_never_follows_a_leader_of_a_lower_term() {
    let mut world = World::new("lower-term");
    let mut a = world.start("zoe-0", StandbyRow::Absent, 0);
    world.run(1.0, &mut [&mut a]).await;
    for (row, term) in [
        (StandbyRow::Absent, 1),
        (StandbyRow::Absent, 2),
        (StandbyRow::Whole, 2),
    ] {
        let mut b = world.start("zoe-1", row, term);
        world.run(10.0, &mut [&mut b]).await;
        assert_eq!((b.orders.len(), b.follows), (0, None), "{row:?} {term}");
    }
}

#[tokio::test]
async fn a_leader_writes_a_deleted_lease_again_when_nobody_can_lead() {
    let mut world = World::new("deleted");
    // Its standby confirms, so nobody was promoted.
    let (mut a, mut b) = world.pair().await;
    world.api.delete();
    world.run(5.0, &mut [&mut a, &mut b]).await;
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
    assert!(a.orders.is_empty() && b.orders.is_empty());
    // It is alone, so its peer is no standby in sync.
    a.confirmed_by(None);
    world.run(7.0, &mut [&mut a, &mut b]).await;
    assert_eq!(a.take_orders(), [Order::WriteSolo, Order::GoAlone]);
    world.api.delete();
    world.run(5.0, &mut [&mut a, &mut b]).await;
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    assert!(a.orders.is_empty() && b.orders.is_empty());
}

#[tokio::test]
async fn a_leader_does_not_write_a_deleted_lease_when_its_standby_can_lead() {
    let mut world = World::new("deleted-lost");
    let (mut a, _b) = world.pair().await;
    // The standby can have been promoted before a person deleted the Lease.
    a.confirmed_by(None);
    world.api.delete();
    let writes = world.api.writes();
    world.run(30.0, &mut [&mut a]).await;
    assert_eq!(a.orders, [Order::Close]);
    assert_eq!(world.api.lease(), None);
    // The first renewal named the deleted Lease.
    assert_eq!(world.api.writes(), writes + 1);
}

#[tokio::test]
async fn a_lease_without_a_term_stops_the_election() {
    let mut world = World::new("no-term");
    let (mut a, mut b) = world.pair().await;
    world.api.edit(|lease| {
        let annotations = lease["metadata"]["annotations"].as_object_mut().unwrap();
        annotations.remove("zoe.dev/term");
    });
    world.run(10.0, &mut [&mut a, &mut b]).await;
    assert!(a.orders.is_empty() && b.orders.is_empty());
    let mut c = world.start("zoe-0", StandbyRow::Absent, 1);
    world.run(10.0, &mut [&mut c]).await;
    assert!(c.orders.is_empty());
}
