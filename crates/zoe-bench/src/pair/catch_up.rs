//! `catch-up`: the time until a standby is in sync again.
//!
//! The leader holds a state: objects, and rows of a namespace. A round has
//! three cases. In each one, the standby stops, the leader goes alone, and
//! the standby starts again:
//!
//! - `reconnect`: the standby missed one transaction. The leader sends that
//!   transaction, then its whole state again.
//! - `catch-up`: the standby missed `--transactions` transactions.
//! - `copy`: the standby lost its store. The leader sends everything.
//!
//! The time runs from the spawn of the standby until the leader has it in
//! sync. The leader looks at its standby every 100 ms, so a time is not
//! more exact than that.

use std::time::Duration;

use serde::Serialize;

use super::servers::{Pair, Places, build};
use super::writers::{Load, Span, Writers};
use super::{fail, median};
use crate::load::Report;
use crate::machine::Run;

/// The clients that commit while the standby is away.
const CLIENTS: usize = 16;

/// The settings of a run of `catch-up`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CatchUpSettings {
    /// The rows of the namespace of the leader.
    pub rows: usize,
    /// The transactions that the standby misses in the case `catch-up`.
    pub transactions: usize,
    /// The size of the value in each record and of each row, in bytes.
    pub record_size: usize,
    /// The rounds.
    pub rounds: usize,
    /// `--replication-timeout` of both servers, in seconds.
    pub replication_timeout: u64,
    /// The longest wait for the standby, in seconds.
    pub ready_timeout: f64,
}

/// One case of a run.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Case {
    /// `reconnect`, `catch-up` or `copy`.
    pub case: &'static str,
    /// The transactions that the standby missed. `None` for `copy`: it
    /// missed all of them.
    pub transactions: Option<u64>,
    /// The median time until the standby was in sync.
    pub live_median_seconds: f64,
    /// The time until the standby was in sync, for each round.
    pub live_seconds: Vec<f64>,
    /// The part of the same times until the store of the standby was open.
    pub opened_seconds: Vec<f64>,
}

impl Case {
    fn new(case: &'static str) -> Case {
        Case {
            case,
            transactions: None,
            live_median_seconds: 0.0,
            live_seconds: Vec::new(),
            opened_seconds: Vec::new(),
        }
    }
}

/// The result of a run of `catch-up`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CatchUp {
    /// True when both stores are on one filesystem, so on one disk. False
    /// does not prove two disks.
    pub same_filesystem: bool,
    /// The cases.
    pub cases: Vec<Case>,
}

/// Run `zoe-bench catch-up`. It writes only into `places`, and leaves them
/// empty when it succeeds. A run that fails leaves the stores and the logs
/// of its servers.
pub async fn catch_up(
    places: &Places,
    settings: CatchUpSettings,
) -> Result<Report<CatchUpSettings, CatchUp>, String> {
    let run = Run::now();
    places.prepare()?;
    let same_filesystem = places.same_filesystem().map_err(fail)?;
    let load = Load::small(CLIENTS, 1, settings.record_size);
    let leader = places.dir.join("leader");
    let oids = build(&leader, load.objects(), settings.rows, settings.record_size)?;
    let mut pair = Pair::start(
        &places.binary,
        &leader,
        &places.standby(),
        settings.replication_timeout,
        Duration::from_secs_f64(settings.ready_timeout),
    )
    .await?;
    let mut cases = ["reconnect", "catch-up", "copy"].map(Case::new);
    for _ in 0..settings.rounds {
        for case in &mut cases {
            pair.leave(&oids).await?;
            let mut missed = 1;
            if case.case == "catch-up" {
                let mut writers = Writers::connect(pair.addr(), &load, &oids).await?;
                let each = settings.transactions.div_ceil(CLIENTS);
                missed += writers.write(Span::Count(each)).await?.commits;
                writers.close().await;
            }
            let empty = case.case == "copy";
            case.transactions = (!empty).then_some(missed);
            let back = pair.come_back(empty).await?;
            case.live_seconds.push(back.live.as_secs_f64());
            case.opened_seconds.push(back.opened.as_secs_f64());
        }
    }
    pair.stop();
    places.clear().map_err(fail)?;
    for case in &mut cases {
        case.live_median_seconds = median(case.live_seconds.clone());
        eprintln!(
            "{}: in sync after {:.2} s",
            case.case, case.live_median_seconds
        );
    }
    let result = CatchUp {
        same_filesystem,
        cases: cases.into(),
    };
    Ok(Report::new("catch-up", run, settings, result))
}
