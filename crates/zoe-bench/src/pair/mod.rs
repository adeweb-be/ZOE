//! `pair` and `catch-up`: what a standby costs (B4, ADR 0075).
//!
//! `pair` runs one write load on three setups, on this machine:
//!
//! - `single`: a server without a peer;
//! - `solo`: a leader whose standby is away, so it acknowledges alone;
//! - `pair`: a leader whose standby confirms each commit.
//!
//! The servers of all setups run from the start to the end, and only one
//! setup gets the load at a time. A round measures each setup once. The
//! order of a round is the reverse of the order of the round before, so a
//! drift of the machine hits each setup alike. The ratios compare the
//! setups inside a round.
//!
//! A round counts only when its setups stayed what they are: the standby of
//! `pair` was in sync and confirmed each commit, and no standby confirmed a
//! commit of `solo`.
//!
//! `catch_up` measures how long a standby takes to be in sync again.

pub mod catch_up;
pub mod servers;
pub mod writers;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::Serialize;
use zoe_core::Oid;

use crate::catalog::server::{sample, scrape};
use crate::load::{Report, percentile};
use crate::machine::Run;
use servers::{Node, Pair, Places};
use writers::{Load, Span, Writers, Written};

/// The time between two looks at the standby during a measure. It is
/// shorter than the least `--replication-timeout`, so a leader that loses
/// its standby does not go alone between two looks.
const WATCH: Duration = Duration::from_millis(250);

fn fail(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// The settings of a run of `pair`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PairSettings {
    /// The numbers of clients, one row each.
    pub clients: Vec<usize>,
    /// The records of each transaction.
    pub txn_size: usize,
    /// The size of the value in each record, in bytes.
    pub record_size: usize,
    /// The size of the blob of the row `blob`, in bytes. 0 leaves the row
    /// out.
    pub blob_size: usize,
    /// The clients of the row `blob`.
    pub blob_clients: usize,
    /// The rounds of each row.
    pub rounds: usize,
    /// The time at the start of each measure that does not count, in
    /// seconds.
    pub warmup_seconds: f64,
    /// The time of each measure after the warm-up, in seconds.
    pub seconds: f64,
    /// `--replication-timeout` of the servers with a peer, in seconds.
    pub replication_timeout: u64,
    /// The longest wait for a server to reach a state, in seconds.
    pub ready_timeout: f64,
}

impl PairSettings {
    /// Return the load of each row and its name.
    fn loads(&self) -> Vec<(&'static str, Load)> {
        let small = |&clients| {
            let load = Load::small(clients, self.txn_size, self.record_size);
            ("small", load)
        };
        let mut loads: Vec<_> = self.clients.iter().map(small).collect();
        if self.blob_size > 0 {
            let mut load = Load::small(self.blob_clients, 1, self.record_size);
            load.blob_size = Some(self.blob_size);
            loads.push(("blob", load));
        }
        loads
    }
}

/// What the load runs on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Setup {
    /// A server without a peer.
    Single,
    /// A leader whose standby is away.
    Solo,
    /// A leader whose standby confirms each commit.
    Pair,
}

/// Return the order of the setups in the round `round`.
pub fn order(round: usize) -> [Setup; 3] {
    let mut order = [Setup::Single, Setup::Solo, Setup::Pair];
    if round % 2 == 1 {
        order.reverse();
    }
    order
}

/// The commits of one setup.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Numbers {
    /// The commits of all clients for each second.
    pub commits_per_second: f64,
    /// The median time of a commit, from its begin to the reply of its
    /// finish.
    pub p50_seconds: f64,
    /// The 95th percentile of the same times.
    pub p95_seconds: f64,
    /// The 99th percentile of the same times.
    pub p99_seconds: f64,
}

impl Numbers {
    /// Describe `written`. Return `None` without a commit that counts.
    fn of(written: &Written) -> Option<Numbers> {
        let mut times = written.times.clone();
        times.sort_unstable();
        Some(Numbers {
            commits_per_second: times.len() as f64 / written.elapsed.as_secs_f64(),
            p50_seconds: percentile(&times, 0.50)?,
            p95_seconds: percentile(&times, 0.95)?,
            p99_seconds: percentile(&times, 0.99)?,
        })
    }

    /// Combine the same number of each of `all` with `combine`.
    fn each(all: &[Numbers], combine: impl Fn(Vec<f64>) -> f64) -> Numbers {
        let of = |number: fn(&Numbers) -> f64| combine(all.iter().map(number).collect());
        Numbers {
            commits_per_second: of(|n| n.commits_per_second),
            p50_seconds: of(|n| n.p50_seconds),
            p95_seconds: of(|n| n.p95_seconds),
            p99_seconds: of(|n| n.p99_seconds),
        }
    }
}

/// Return the median of `values`, which holds one value at least.
fn median(mut values: Vec<f64>) -> f64 {
    values.sort_unstable_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len() % 2 == 1 {
        values[middle]
    } else {
        f64::midpoint(values[middle - 1], values[middle])
    }
}

/// The counters of a server that explain the numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Counters {
    syncs: f64,
    synced: f64,
    finishes: f64,
    finish_seconds: f64,
    confirmed: f64,
    confirm_seconds: f64,
    backlog_wait_seconds: f64,
}

impl Counters {
    /// Read the counters from the text of `/metrics`.
    fn read(text: &str) -> Counters {
        let read = |name| sample(text, name, &[]).unwrap_or(0.0);
        Counters {
            syncs: read("zoe_fsync_batch_size_count"),
            synced: read("zoe_fsync_batch_size_sum"),
            finishes: read("zoe_finish_latency_seconds_count"),
            finish_seconds: read("zoe_finish_latency_seconds_sum"),
            confirmed: read("zoe_replication_confirm_seconds_count"),
            confirm_seconds: read("zoe_replication_confirm_seconds_sum"),
            backlog_wait_seconds: read("zoe_backlog_wait_seconds_sum"),
        }
    }

    /// Return what was added since `before`.
    fn since(self, before: Counters) -> Counters {
        Counters {
            syncs: self.syncs - before.syncs,
            synced: self.synced - before.synced,
            finishes: self.finishes - before.finishes,
            finish_seconds: self.finish_seconds - before.finish_seconds,
            confirmed: self.confirmed - before.confirmed,
            confirm_seconds: self.confirm_seconds - before.confirm_seconds,
            backlog_wait_seconds: self.backlog_wait_seconds - before.backlog_wait_seconds,
        }
    }
}

/// Return `sum / count`, or `None` when `count` is 0.
fn mean(sum: f64, count: f64) -> Option<f64> {
    (count > 0.0).then(|| sum / count)
}

/// What the servers counted during a measure, its warm-up included.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Servers {
    /// The commits of one sync of the server that takes the clients: the
    /// mean of `zoe_fsync_batch_size`.
    pub commits_per_sync: Option<f64>,
    /// The mean of `zoe_finish_latency_seconds`: the part of a commit up to
    /// the end of its sync. It does not hold the wait for the standby.
    pub finish_mean_seconds: Option<f64>,
    /// The mean of `zoe_replication_confirm_seconds`: the network and the
    /// sync of the standby. `None` without a confirmation.
    pub confirm_mean_seconds: Option<f64>,
    /// The time that the commit batches waited for the fold, all together:
    /// the sum of `zoe_backlog_wait_seconds`.
    pub backlog_wait_seconds: f64,
    /// The commits of one sync of the standby. `None` without a standby.
    pub standby_commits_per_sync: Option<f64>,
}

/// The state of the standby during a measure, as the leader gave it.
#[derive(Clone, Debug, Default)]
struct Watched {
    /// The samples of `zoe_replication_in_sync`, `None` for a missing one.
    in_sync: Vec<Option<f64>>,
    /// The commits that the standby confirmed.
    confirmed: f64,
    /// The commits of the clients.
    commits: u64,
    /// The longest of these commits.
    longest: Duration,
}

impl Watched {
    /// Return why a measure of `setup` does not count, if so.
    ///
    /// A leader goes alone when its standby is away for `timeout`, or when a
    /// commit waits that long. The samples show the first case, and the
    /// longest commit the second one.
    fn problem(&self, setup: Setup, timeout: Duration) -> Option<&'static str> {
        let always = |value| self.in_sync.iter().all(|&sample| sample == Some(value));
        match setup {
            Setup::Single => None,
            Setup::Solo if !always(0.0) || self.confirmed > 0.0 => Some("the leader was not alone"),
            Setup::Solo => None,
            Setup::Pair if !always(1.0) => Some("the standby was not in sync all the time"),
            Setup::Pair if self.longest >= timeout => {
                Some("a commit waited for the standby as long as the replication timeout")
            }
            Setup::Pair if self.confirmed < self.commits as f64 => {
                Some("the standby did not confirm each commit")
            }
            Setup::Pair => None,
        }
    }
}

/// One setup in one round.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Measure {
    /// The setup.
    pub setup: Setup,
    /// The commits that count.
    pub commits: usize,
    /// The numbers of these commits.
    #[serde(flatten)]
    pub numbers: Numbers,
    /// The longest commit, the warm-up included.
    pub longest_seconds: f64,
    /// What the servers counted.
    pub servers: Servers,
    /// Why the measure does not count, or `None` when it counts.
    pub problem: Option<&'static str>,
}

/// One round: each setup once.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Round {
    /// True when each of its measures counts.
    pub counts: bool,
    /// The measures, in the order of the run.
    pub measures: Vec<Measure>,
}

impl Round {
    fn new(measures: Vec<Measure>) -> Round {
        Round {
            counts: measures.iter().all(|measure| measure.problem.is_none()),
            measures,
        }
    }

    /// Return the numbers of `setup`.
    fn numbers(&self, setup: Setup) -> Numbers {
        let measure = self.measures.iter().find(|m| m.setup == setup);
        measure.expect("a round has each setup").numbers
    }
}

/// The ratios of a setup to `single`, over the rounds that count. Above 1,
/// a time is longer than on `single`, and a rate is higher.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Ratios {
    /// The median of the rounds.
    pub median: Numbers,
    /// The lowest ratio of a round, for each number.
    pub low: Numbers,
    /// The highest ratio of a round, for each number.
    pub high: Numbers,
}

/// The numbers of one row, over its rounds that count.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Summary {
    /// The rounds that count.
    pub rounds: usize,
    /// The median of each number of `single`.
    pub single: Numbers,
    /// The median of each number of `solo`.
    pub solo: Numbers,
    /// The median of each number of `pair`.
    pub pair: Numbers,
    /// `solo` against `single`: what the options of a pair cost without a
    /// standby. A ratio far from 1 tells about the noise of the machine too.
    pub solo_to_single: Ratios,
    /// `pair` against `single`: the cost of a confirmed commit.
    pub pair_to_single: Ratios,
}

impl Summary {
    /// Summarize the rounds that count, or return `None` without one.
    fn of(rounds: &[Round]) -> Option<Summary> {
        let counted: Vec<&Round> = rounds.iter().filter(|round| round.counts).collect();
        if counted.is_empty() {
            return None;
        }
        let of = |setup| -> Vec<Numbers> { counted.iter().map(|r| r.numbers(setup)).collect() };
        let single = of(Setup::Single);
        let ratios = |numbers: &[Numbers]| {
            let ratios: Vec<Numbers> = numbers
                .iter()
                .zip(&single)
                .map(|(&number, &single)| Numbers::each(&[number, single], |v| v[0] / v[1]))
                .collect();
            Ratios {
                median: Numbers::each(&ratios, median),
                low: Numbers::each(&ratios, |v| v.into_iter().fold(f64::INFINITY, f64::min)),
                high: Numbers::each(&ratios, |v| v.into_iter().fold(0.0, f64::max)),
            }
        };
        let (solo, pair) = (of(Setup::Solo), of(Setup::Pair));
        Some(Summary {
            rounds: counted.len(),
            single: Numbers::each(&single, median),
            solo: Numbers::each(&solo, median),
            pair: Numbers::each(&pair, median),
            solo_to_single: ratios(&solo),
            pair_to_single: ratios(&pair),
        })
    }
}

/// One load and its rounds.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Row {
    /// `small` or `blob`.
    pub load: &'static str,
    /// The clients.
    pub clients: usize,
    /// The numbers of the rounds that count.
    pub summary: Summary,
    /// Each round, also those that do not count.
    pub rounds: Vec<Round>,
}

/// The result of a run of `pair`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PairResult {
    /// True when both stores of a pair are on one filesystem, so on one
    /// disk. False does not prove two disks.
    pub same_filesystem: bool,
    /// The rows.
    pub rows: Vec<Row>,
}

/// The servers of the three setups.
struct Setups {
    single: Node,
    solo: Pair,
    pair: Pair,
}

impl Setups {
    /// Build a store in `places`, copy it for each setup and start the
    /// servers. Return the oids of the objects of each store.
    async fn start(places: &Places, settings: &PairSettings) -> Result<(Setups, Vec<Oid>), String> {
        let loads = settings.loads();
        let objects = loads.iter().map(|(_, load)| load.objects()).max();
        let base = places.dir.join("single");
        let oids = servers::build(&base, objects.unwrap_or(1), 0, settings.record_size)?;
        let copy = |name: &str| {
            let dir = places.dir.join(name);
            crate::pack::copy_dir(&base, &dir)
                .map(|()| dir)
                .map_err(fail)
        };
        let (solo, pair) = (copy("solo")?, copy("pair")?);
        let start = async |leader: &Path, standby: &Path| {
            let wait = Duration::from_secs_f64(settings.ready_timeout);
            let timeout = settings.replication_timeout;
            Pair::start(&places.binary, leader, standby, timeout, wait).await
        };
        let mut solo = start(&solo, &places.dir.join("solo-standby")).await?;
        solo.leave(&oids).await?;
        let setups = Setups {
            single: Node::single(&places.binary, &base)?,
            solo,
            pair: start(&pair, &places.standby()).await?,
        };
        Ok((setups, oids))
    }

    /// Wait until each server wrote its log into its tables. So no fold of
    /// one measure runs during the next one.
    async fn settle(&self, timeout: Duration) -> Result<(), String> {
        self.single.settle(timeout).await?;
        self.solo.settle().await?;
        self.pair.settle().await
    }

    fn stop(self) {
        self.single.stop();
        self.solo.stop();
        self.pair.stop();
    }

    /// Run `load` on `setup` once.
    async fn measure(
        &self,
        setup: Setup,
        load: &Load,
        oids: &[Oid],
        settings: &PairSettings,
    ) -> Result<Measure, String> {
        self.settle(Duration::from_secs_f64(settings.ready_timeout))
            .await?;
        let (addr, admin, standby) = match setup {
            Setup::Single => (
                self.single.addr.expect("a server takes clients"),
                self.single.admin,
                None,
            ),
            Setup::Solo => (self.solo.addr(), self.solo.leader.admin, None),
            Setup::Pair => {
                // A round that does not count can leave the leader alone.
                self.pair.in_sync().await?;
                let standby = self.pair.standby.as_ref().map(|node| node.admin);
                (self.pair.addr(), self.pair.leader.admin, standby)
            }
        };
        let mut writers = Writers::connect(addr, load, oids).await?;
        let before = scrape(admin).await.map_err(fail)?;
        let standby_before = match standby {
            Some(admin) => scrape(admin).await.map_err(fail)?,
            None => String::new(),
        };
        // Each setup gets the same looks, so they cost each one the same.
        let watch = Watch::start(admin);
        let written = writers
            .write(Span::Time {
                warmup: Duration::from_secs_f64(settings.warmup_seconds),
                time: Duration::from_secs_f64(settings.seconds),
            })
            .await;
        let mut in_sync = watch.end().await;
        let written = written?;
        let after = scrape(admin).await.map_err(fail)?;
        let standby_after = match standby {
            Some(admin) => scrape(admin).await.map_err(fail)?,
            None => String::new(),
        };
        writers.close().await;
        in_sync.push(in_sync_of(&before));
        in_sync.push(in_sync_of(&after));
        let counted = Counters::read(&after).since(Counters::read(&before));
        let standby = Counters::read(&standby_after).since(Counters::read(&standby_before));
        let watched = Watched {
            in_sync,
            confirmed: counted.confirmed,
            commits: written.commits,
            longest: written.longest,
        };
        Ok(Measure {
            setup,
            commits: written.times.len(),
            numbers: Numbers::of(&written)
                .ok_or("no commit started after the warm-up: give more --seconds")?,
            longest_seconds: written.longest.as_secs_f64(),
            servers: Servers {
                commits_per_sync: mean(counted.synced, counted.syncs),
                finish_mean_seconds: mean(counted.finish_seconds, counted.finishes),
                confirm_mean_seconds: mean(counted.confirm_seconds, counted.confirmed),
                backlog_wait_seconds: counted.backlog_wait_seconds,
                standby_commits_per_sync: mean(standby.synced, standby.syncs),
            },
            problem: watched.problem(setup, Duration::from_secs(settings.replication_timeout)),
        })
    }
}

/// Return the sample `zoe_replication_in_sync` of `text`.
fn in_sync_of(text: &str) -> Option<f64> {
    sample(text, "zoe_replication_in_sync", &[])
}

/// A task that looks at the standby during a measure.
struct Watch {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<Vec<Option<f64>>>,
}

impl Watch {
    fn start(admin: SocketAddr) -> Watch {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let task = tokio::spawn(async move {
            let mut samples = Vec::new();
            while !stopped.load(Ordering::Relaxed) {
                let text = scrape(admin).await.unwrap_or_default();
                samples.push(in_sync_of(&text));
                tokio::time::sleep(WATCH).await;
            }
            samples
        });
        Watch { stop, task }
    }

    async fn end(self) -> Vec<Option<f64>> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.expect("the watch panicked")
    }
}

/// Run `zoe-bench pair`. It writes only into `places`, and leaves them empty
/// when it succeeds. A run that fails leaves the stores and the logs of its
/// servers.
pub async fn pair(
    places: &Places,
    settings: PairSettings,
) -> Result<Report<PairSettings, PairResult>, String> {
    let run = Run::now();
    places.prepare()?;
    let same_filesystem = places.same_filesystem().map_err(fail)?;
    let (setups, oids) = Setups::start(places, &settings).await?;
    let mut rows = Vec::new();
    for (name, load) in settings.loads() {
        let clients = load.clients;
        let mut rounds = Vec::with_capacity(settings.rounds);
        for number in 0..settings.rounds {
            let mut measures = Vec::with_capacity(3);
            for setup in order(number) {
                measures.push(setups.measure(setup, &load, &oids, &settings).await?);
            }
            for measure in &measures {
                if let Some(problem) = measure.problem {
                    let number = number + 1;
                    eprintln!(
                        "{name}, {clients} clients: round {number} does not count: {problem}"
                    );
                }
            }
            rounds.push(Round::new(measures));
        }
        let summary = Summary::of(&rounds)
            .ok_or_else(|| format!("{name}, {clients} clients: no round counts"))?;
        eprintln!("{}", line(name, clients, &summary));
        rows.push(Row {
            load: name,
            clients,
            summary,
            rounds,
        });
    }
    setups.stop();
    places.clear().map_err(fail)?;
    let result = PairResult {
        same_filesystem,
        rows,
    };
    Ok(Report::new("pair", run, settings, result))
}

/// Return the line of a row for a person.
fn line(load: &str, clients: usize, summary: &Summary) -> String {
    let show = |name: &str, n: &Numbers| {
        format!(
            "{name} {:.0}/s p50 {:.2} ms p99 {:.2} ms",
            n.commits_per_second,
            n.p50_seconds * 1e3,
            n.p99_seconds * 1e3
        )
    };
    let ratio = &summary.pair_to_single.median;
    format!(
        "{load}, {clients} clients: {}; {}; {}; pair to single: commits/s {:.2}, p50 {:.2}, p99 {:.2}",
        show("single", &summary.single),
        show("solo", &summary.solo),
        show("pair", &summary.pair),
        ratio.commits_per_second,
        ratio.p50_seconds,
        ratio.p99_seconds,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Return the measure of `setup` whose commits all take `ms`.
    fn measure(setup: Setup, ms: f64, problem: Option<&'static str>) -> Measure {
        Measure {
            setup,
            commits: 100,
            numbers: Numbers {
                commits_per_second: 1e3 / ms,
                p50_seconds: ms / 1e3,
                p95_seconds: 2.0 * ms / 1e3,
                p99_seconds: 3.0 * ms / 1e3,
            },
            longest_seconds: 4.0 * ms / 1e3,
            servers: Servers {
                commits_per_sync: Some(1.0),
                finish_mean_seconds: Some(ms / 1e3),
                confirm_mean_seconds: None,
                backlog_wait_seconds: 0.0,
                standby_commits_per_sync: None,
            },
            problem,
        }
    }

    /// Return a round with the times of `single`, `solo` and `pair`.
    fn round(times: [f64; 3], problem: Option<&'static str>) -> Round {
        let [single, solo, pair] = times;
        Round::new(vec![
            measure(Setup::Single, single, None),
            measure(Setup::Solo, solo, None),
            measure(Setup::Pair, pair, problem),
        ])
    }

    fn settings() -> PairSettings {
        PairSettings {
            clients: vec![1, 4],
            txn_size: 2,
            record_size: 1_000,
            blob_size: 100_000,
            blob_clients: 3,
            rounds: 2,
            warmup_seconds: 1.0,
            seconds: 5.0,
            replication_timeout: 5,
            ready_timeout: 600.0,
        }
    }

    #[test]
    fn two_rounds_give_each_setup_the_same_place_in_the_order() {
        for setup in [Setup::Single, Setup::Solo, Setup::Pair] {
            let place = |round| order(round).iter().position(|&s| s == setup).unwrap();
            for round in [0, 2, 4] {
                assert_eq!(place(round) + place(round + 1), 2, "{setup:?}");
            }
        }
    }

    #[test]
    fn the_rows_are_the_numbers_of_clients_and_the_blobs() {
        let loads = settings().loads();
        let names: Vec<_> = loads.iter().map(|(n, load)| (*n, load.clients)).collect();
        assert_eq!(names, [("small", 1), ("small", 4), ("blob", 3)]);
        assert_eq!((loads[0].1.records, loads[0].1.blob_size), (2, None));
        assert_eq!(
            (loads[2].1.records, loads[2].1.blob_size),
            (1, Some(100_000))
        );
        let without = PairSettings {
            blob_size: 0,
            ..settings()
        };
        assert_eq!(without.loads().len(), 2);
    }

    #[test]
    fn the_median_is_the_middle_or_the_mean_of_the_two_middle_ones() {
        assert_eq!(median(vec![3.0]), 3.0);
        assert_eq!(median(vec![9.0, 1.0, 2.0]), 2.0);
        assert_eq!(median(vec![9.0, 1.0, 2.0, 4.0]), 3.0);
    }

    #[test]
    fn the_numbers_are_the_rate_and_the_percentiles_of_the_commits() {
        let written = Written {
            times: (1..=100).rev().map(|ms| ms * 1_000_000).collect(),
            commits: 120,
            longest: Duration::from_secs(1),
            elapsed: Duration::from_secs(10),
        };
        let numbers = Numbers::of(&written).unwrap();
        let expected = Numbers {
            commits_per_second: 10.0,
            p50_seconds: 0.050,
            p95_seconds: 0.095,
            p99_seconds: 0.099,
        };
        assert_eq!(numbers, expected);
        assert_eq!(Numbers::of(&Written::default()), None);
    }

    #[test]
    fn a_ratio_compares_the_setups_of_one_round() {
        // The machine is four times slower in the second round.
        let rounds = [round([1.0, 1.0, 2.0], None), round([4.0, 4.0, 12.0], None)];
        let summary = Summary::of(&rounds).unwrap();
        assert_eq!(summary.rounds, 2);
        assert_eq!(summary.single.p50_seconds, 0.0025);
        let ratios = summary.pair_to_single;
        assert_eq!(ratios.low.p50_seconds, 2.0);
        assert_eq!(ratios.high.p50_seconds, 3.0);
        assert_eq!(ratios.median.p50_seconds, 2.5);
        assert_eq!(ratios.high.commits_per_second, 0.5);
        assert_eq!(summary.solo_to_single.median.p99_seconds, 1.0);
    }

    #[test]
    fn a_round_with_a_problem_does_not_count() {
        let bad = round([1.0, 1.0, 100.0], Some("a problem"));
        assert!(!bad.counts);
        let rounds = [bad.clone(), round([1.0, 1.0, 2.0], None)];
        let summary = Summary::of(&rounds).unwrap();
        assert_eq!(summary.rounds, 1);
        assert_eq!(summary.pair_to_single.high.p50_seconds, 2.0);
        assert_eq!(Summary::of(&[bad]), None);
    }

    #[test]
    fn a_measure_counts_only_while_the_standby_stays_what_the_setup_says() {
        let timeout = Duration::from_secs(5);
        let live = Watched {
            in_sync: vec![Some(1.0); 3],
            confirmed: 10.0,
            commits: 10,
            longest: Duration::from_millis(4_999),
        };
        assert_eq!(live.problem(Setup::Pair, timeout), None);
        let away = Watched {
            in_sync: vec![Some(0.0); 3],
            confirmed: 0.0,
            ..live.clone()
        };
        assert_eq!(away.problem(Setup::Solo, timeout), None);
        // A server without a peer gives no sample.
        let single = Watched {
            in_sync: vec![None; 3],
            ..away.clone()
        };
        assert_eq!(single.problem(Setup::Single, timeout), None);

        assert!(live.problem(Setup::Solo, timeout).is_some());
        assert!(away.problem(Setup::Pair, timeout).is_some());
        assert!(single.problem(Setup::Pair, timeout).is_some());
        let left = Watched {
            in_sync: vec![Some(1.0), Some(0.0), Some(1.0)],
            ..live.clone()
        };
        assert!(left.problem(Setup::Pair, timeout).is_some());
        assert!(left.problem(Setup::Solo, timeout).is_some());
        let waited = Watched {
            longest: timeout,
            ..live.clone()
        };
        assert!(waited.problem(Setup::Pair, timeout).is_some());
        let missed = Watched {
            confirmed: 9.0,
            ..live
        };
        assert!(missed.problem(Setup::Pair, timeout).is_some());
    }

    #[test]
    fn the_counters_are_what_the_servers_added() {
        let text = |syncs, synced, seconds| {
            format!(
                "zoe_fsync_batch_size_bucket{{storage=\"1\",le=\"1\"}} 7\n\
                 zoe_fsync_batch_size_sum{{storage=\"1\"}} {synced}\n\
                 zoe_fsync_batch_size_count{{storage=\"1\"}} {syncs}\n\
                 zoe_replication_confirm_seconds_sum{{storage=\"1\"}} {seconds}\n\
                 zoe_replication_confirm_seconds_count{{storage=\"1\"}} {synced}\n"
            )
        };
        let before = Counters::read(&text(10, 20, 1.0));
        let added = Counters::read(&text(14, 32, 4.0)).since(before);
        assert_eq!(mean(added.synced, added.syncs), Some(3.0));
        assert_eq!(mean(added.confirm_seconds, added.confirmed), Some(0.25));
        assert_eq!(mean(added.finish_seconds, added.finishes), None);
    }

    #[test]
    fn the_report_gives_each_round_and_the_ratios_and_no_directory() {
        let rounds = vec![
            round([1.0, 1.0, 2.0], None),
            round([1.0, 1.0, 9.0], Some("a problem")),
        ];
        let row = Row {
            load: "small",
            clients: 4,
            summary: Summary::of(&rounds).unwrap(),
            rounds,
        };
        let line = line(row.load, row.clients, &row.summary);
        assert!(
            line.starts_with("small, 4 clients: single 1000/s"),
            "{line}"
        );
        assert!(
            line.ends_with("commits/s 0.50, p50 2.00, p99 2.00"),
            "{line}"
        );
        let result = PairResult {
            same_filesystem: true,
            rows: vec![row],
        };
        let report = Report::new("pair", Run::now(), settings(), result);
        let report = serde_json::to_value(&report).unwrap();
        assert_eq!(report["command"], "pair");
        assert_eq!(report["settings"]["clients"], serde_json::json!([1, 4]));
        assert!(report["settings"].get("dir").is_none());
        let row = &report["rows"][0];
        assert_eq!(row["summary"]["rounds"], 1);
        assert_eq!(
            row["summary"]["pair_to_single"]["median"]["p50_seconds"],
            2.0
        );
        assert_eq!(row["rounds"][0]["counts"], true);
        assert_eq!(row["rounds"][1]["counts"], false);
        let measure = &row["rounds"][1]["measures"][2];
        assert_eq!(measure["setup"], "pair");
        assert_eq!(measure["p50_seconds"], 0.009);
        assert_eq!(measure["problem"], "a problem");
    }
}
