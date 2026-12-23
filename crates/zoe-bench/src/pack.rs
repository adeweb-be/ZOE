//! `pack`: the reads and the commits of a store while a pack runs (F26,
//! ADR 0066, section 8).
//!
//! The run builds a store on the disk, in the process, with `zoe-core`:
//! live objects that a level of index objects links to the root, each with
//! old revisions, and garbage objects that no object refers to. It copies
//! the store once for each mode. In each copy, readers load random live
//! objects and writers commit new revisions of their own live objects:
//! first for a baseline time without a pack, then while a pack at the last
//! tid runs. The mode `full` is the pack of `zoe pack`: batches of 1,000
//! rows and no pause. The mode `steps` is the pack of `zoe serve`, of ZEO
//! and of `zoe.Storage`: steps of `--pack-step` rows with a pause of
//! `--pack-pause` after each. The report gives the p50, the p99, the
//! p99.9 and the most of the reads and of the commits of each phase, and
//! the time of each pack.
//!
//! A read is one `load_before` of the current record. A commit is one
//! transaction of one record, from its begin to the return of its finish:
//! it waits for a batch or a step of the pack that holds the commit
//! sequencer. Each writer owns its objects, so no commit conflicts.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use zoe_core::{Oid, Options, Store, Tid, ZoeError};

use crate::load::percentile;
use crate::machine::{Machine, Run};
use crate::schedule::Rng;

/// The live objects of one index object.
const PER_INDEX: usize = 100;

/// The records of one transaction of the build.
const PER_TXN: usize = 1_000;

/// The bytes of filler text in each record.
const FILLER: usize = 400;

/// The settings of a run of `pack`.
#[derive(Clone, Debug)]
pub struct PackSettings {
    /// A new or empty directory for the stores of the run. The run removes
    /// what it writes there.
    pub dir: PathBuf,
    /// The live objects.
    pub live: usize,
    /// The revisions of each live object before the pack, the current one
    /// included.
    pub revisions: usize,
    /// The objects that no object refers to.
    pub garbage: usize,
    /// The threads that read.
    pub readers: usize,
    /// The threads that commit.
    pub writers: usize,
    /// The time of the baseline of each mode, without a pack, in seconds.
    pub baseline_seconds: f64,
    /// The rows of a step of the mode `steps`.
    pub step: usize,
    /// The pause after each step of the mode `steps`, in milliseconds.
    pub pause_ms: u64,
    /// The seed of the readers.
    pub seed: u64,
}

/// An error of a run of `pack`.
#[derive(Debug, thiserror::Error)]
pub enum PackError {
    /// A call of the store failed.
    #[error(transparent)]
    Store(#[from] ZoeError),
    /// A file of the run failed.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The directory of the run holds files.
    #[error("the directory of the run is not empty")]
    NotEmpty,
}

/// The report of a run of `pack`.
#[derive(Debug, Serialize)]
pub struct PackReport {
    /// `pack`.
    pub benchmark: &'static str,
    /// The machine of the run.
    pub machine: Machine,
    /// The start and the commit of the run.
    pub run: Run,
    /// The settings of the run.
    pub settings: SettingsReport,
    /// The modes, `full` then `steps`.
    pub modes: Vec<ModeReport>,
}

/// The settings of a run, as the report gives them.
#[derive(Debug, Serialize)]
pub struct SettingsReport {
    /// The live objects.
    pub live: usize,
    /// The revisions of each live object before the pack.
    pub revisions: usize,
    /// The objects that no object refers to.
    pub garbage: usize,
    /// The threads that read.
    pub readers: usize,
    /// The threads that commit.
    pub writers: usize,
    /// The time of the baseline of each mode, in seconds.
    pub baseline_seconds: f64,
    /// The seed of the readers.
    pub seed: u64,
}

/// One mode of a run.
#[derive(Debug, Serialize)]
pub struct ModeReport {
    /// `full` or `steps`.
    pub mode: &'static str,
    /// The most rows of one batch or step.
    pub step_rows: usize,
    /// The pause after each step, in milliseconds.
    pub pause_ms: u64,
    /// The time of the pack, in seconds.
    pub pack_seconds: f64,
    /// The records that the pack removed.
    pub removed_records: u64,
    /// The reads and the commits without a pack.
    pub baseline: Phase,
    /// The reads and the commits while the pack runs.
    pub during: Phase,
}

/// The reads and the commits of one phase.
#[derive(Debug, Serialize)]
pub struct Phase {
    /// The time of the phase, in seconds.
    pub seconds: f64,
    /// The loads.
    pub reads: Latency,
    /// The commits.
    pub commits: Latency,
}

/// The latencies of one kind of call, in seconds.
#[derive(Debug, Serialize)]
pub struct Latency {
    /// The calls.
    pub count: usize,
    /// The median, or `None` without a call.
    pub p50_seconds: Option<f64>,
    /// The 99th percentile, or `None` without a call.
    pub p99_seconds: Option<f64>,
    /// The 99.9th percentile, or `None` without a call. A full pack slows
    /// few commits by a whole batch, so its waits can fall above the p99
    /// and show here.
    pub p999_seconds: Option<f64>,
    /// The longest call, or `None` without a call.
    pub max_seconds: Option<f64>,
}

impl Latency {
    /// Describe `samples`, in nanoseconds.
    fn of(mut samples: Vec<u64>) -> Latency {
        samples.sort_unstable();
        Latency {
            count: samples.len(),
            p50_seconds: percentile(&samples, 0.50),
            p99_seconds: percentile(&samples, 0.99),
            p999_seconds: percentile(&samples, 0.999),
            max_seconds: samples.last().map(|&max| max as f64 / 1e9),
        }
    }
}

/// Build the store, run each mode on a copy of it, and report.
pub fn pack(settings: &PackSettings) -> Result<PackReport, PackError> {
    let run = Run::now();
    fs::create_dir_all(&settings.dir)?;
    if fs::read_dir(&settings.dir)?.next().is_some() {
        return Err(PackError::NotEmpty);
    }
    let result = modes(settings);
    let removed = fs::remove_dir_all(&settings.dir).and_then(|()| fs::create_dir(&settings.dir));
    let modes = result?;
    removed?;
    Ok(PackReport {
        benchmark: "pack",
        machine: Machine::describe(),
        run,
        settings: SettingsReport {
            live: settings.live,
            revisions: settings.revisions,
            garbage: settings.garbage,
            readers: settings.readers,
            writers: settings.writers,
            baseline_seconds: settings.baseline_seconds,
            seed: settings.seed,
        },
        modes,
    })
}

/// Build the store, then run the modes `full` and `steps`.
fn modes(settings: &PackSettings) -> Result<Vec<ModeReport>, PackError> {
    let base = settings.dir.join("base");
    let live = build(&base, settings)?;
    let mut reports = Vec::new();
    for (mode, step, pause_ms) in [
        ("full", 1_000, 0),
        ("steps", settings.step, settings.pause_ms),
    ] {
        let dir = settings.dir.join(mode);
        copy_dir(&base, &dir)?;
        let options = Options {
            pack_step: step,
            pack_pause: Duration::from_millis(pause_ms),
            ..Options::default()
        };
        let store = Store::open_with(&dir, options)?;
        let baseline = measure(&store, &live, settings, || {
            std::thread::sleep(Duration::from_secs_f64(settings.baseline_seconds));
            Ok(())
        })?;
        let mut pack_seconds = 0.0;
        let mut removed_records = 0;
        let during = measure(&store, &live, settings, || {
            let at = store.last_transaction();
            let start = Instant::now();
            let report = if mode == "full" {
                store.pack_full(at)?
            } else {
                store.pack(at)?
            };
            pack_seconds = start.elapsed().as_secs_f64();
            removed_records = report.records;
            Ok(())
        })?;
        drop(store);
        fs::remove_dir_all(&dir)?;
        reports.push(ModeReport {
            mode,
            step_rows: step,
            pause_ms,
            pack_seconds,
            removed_records,
            baseline,
            during,
        });
    }
    Ok(reports)
}

/// Run the readers and the writers on `store` while `phase` runs. Return
/// their latencies.
fn measure(
    store: &Store,
    live: &[Oid],
    settings: &PackSettings,
    phase: impl FnOnce() -> Result<(), PackError>,
) -> Result<Phase, PackError> {
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    let (ended, reads, commits) = std::thread::scope(|scope| {
        let readers: Vec<_> = (0..settings.readers)
            .map(|index| {
                let stop = &stop;
                scope.spawn(move || read(store, live, settings.seed, index as u64, stop))
            })
            .collect();
        let writers: Vec<_> = (0..settings.writers)
            .map(|index| {
                let stop = &stop;
                let own: Vec<Oid> = live
                    .iter()
                    .copied()
                    .skip(index)
                    .step_by(settings.writers)
                    .collect();
                scope.spawn(move || write(store, &own, stop))
            })
            .collect();
        let ended = phase();
        stop.store(true, Ordering::Relaxed);
        let mut reads = Vec::new();
        for reader in readers {
            reads.extend(reader.join().expect("a reader panicked")?);
        }
        let mut commits = Vec::new();
        for writer in writers {
            commits.extend(writer.join().expect("a writer panicked")?);
        }
        Ok::<_, PackError>((ended, reads, commits))
    })?;
    ended?;
    Ok(Phase {
        seconds: start.elapsed().as_secs_f64(),
        reads: Latency::of(reads),
        commits: Latency::of(commits),
    })
}

/// Load random live objects until `stop`. Return the time of each load,
/// in nanoseconds.
fn read(
    store: &Store,
    live: &[Oid],
    seed: u64,
    index: u64,
    stop: &AtomicBool,
) -> Result<Vec<u64>, PackError> {
    let mut rng = Rng::new(seed, index);
    let mut times = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let oid = live[(rng.next_u64() % live.len() as u64) as usize];
        let start = Instant::now();
        let record = store.load_before(oid, Tid::MAX)?;
        times.push(nanos(start));
        if record.is_none() {
            return Err(ZoeError::NotFound { oid }.into());
        }
    }
    Ok(times)
}

/// Commit a new revision of each object of `own` in turn, one object in
/// each transaction, until `stop`. Return the time of each commit, in
/// nanoseconds.
fn write(store: &Store, own: &[Oid], stop: &AtomicBool) -> Result<Vec<u64>, PackError> {
    let mut serials: Vec<Tid> = own
        .iter()
        .map(|&oid| match store.load_before(oid, Tid::MAX) {
            Ok(Some(record)) => Ok(record.serial),
            Ok(None) => Err(ZoeError::NotFound { oid }),
            Err(error) => Err(error),
        })
        .collect::<Result<_, _>>()?;
    let mut times = Vec::new();
    let mut next = 0;
    while !stop.load(Ordering::Relaxed) && !own.is_empty() {
        let oid = own[next];
        let start = Instant::now();
        let mut txn = store.tpc_begin(b"bench", b"pack", b"")?;
        txn.store(oid, serials[next], &record("written", &[]))?;
        txn.vote()?;
        serials[next] = txn.finish()?;
        times.push(nanos(start));
        next = (next + 1) % own.len();
    }
    Ok(times)
}

/// Build the store of the run in `dir`. Return the live oids.
fn build(dir: &Path, settings: &PackSettings) -> Result<Vec<Oid>, PackError> {
    let store = Store::open(dir)?;
    let mut live = Vec::with_capacity(settings.live);
    for _ in 0..settings.live {
        live.push(store.new_oid()?);
    }
    let mut indexes = Vec::new();
    for chunk in live.chunks(PER_INDEX) {
        indexes.push((store.new_oid()?, chunk.to_vec()));
    }
    // The root, the indexes and the first revision of each live object.
    let mut stores = vec![(
        Oid(0),
        Tid::ZERO,
        record(
            "root",
            &indexes.iter().map(|(oid, _)| *oid).collect::<Vec<_>>(),
        ),
    )];
    for (oid, children) in &indexes {
        stores.push((*oid, Tid::ZERO, record("index", children)));
    }
    for &oid in &live {
        stores.push((oid, Tid::ZERO, record("revision 0", &[])));
    }
    let mut serials = commit(&store, stores)?;
    let mut current: Vec<Tid> = live.iter().map(|oid| serials[oid]).collect();
    // The later revisions.
    for revision in 1..settings.revisions {
        let title = format!("revision {revision}");
        let stores = live
            .iter()
            .zip(&current)
            .map(|(&oid, &serial)| (oid, serial, record(&title, &[])))
            .collect();
        serials = commit(&store, stores)?;
        current = live.iter().map(|oid| serials[oid]).collect();
    }
    // The garbage.
    let mut stores = Vec::with_capacity(settings.garbage);
    for _ in 0..settings.garbage {
        stores.push((store.new_oid()?, Tid::ZERO, record("garbage", &[])));
    }
    commit(&store, stores)?;
    Ok(live)
}

/// Commit `stores`, `PER_TXN` records in each transaction. Return the tid
/// of each oid.
pub(crate) fn commit(
    store: &Store,
    stores: Vec<(Oid, Tid, Vec<u8>)>,
) -> Result<std::collections::HashMap<Oid, Tid>, PackError> {
    let mut serials = std::collections::HashMap::new();
    let mut stores = stores.into_iter().peekable();
    while stores.peek().is_some() {
        let mut txn = store.tpc_begin(b"bench", b"build", b"")?;
        let mut oids = Vec::new();
        for (oid, serial, data) in stores.by_ref().take(PER_TXN) {
            txn.store(oid, serial, &data)?;
            oids.push(oid);
        }
        txn.vote()?;
        let tid = txn.finish()?;
        serials.extend(oids.into_iter().map(|oid| (oid, tid)));
    }
    Ok(serials)
}

/// Copy the directory `from` and what it holds to the new directory `to`.
pub(crate) fn copy_dir(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

/// Return a protocol-3 record of a `PersistentMapping` whose state holds
/// `title`, filler text and a reference to each oid of `refs`.
fn record(title: &str, refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "persistent.mapping", "PersistentMapping");
    p.extend_from_slice(b".\x80\x03}(");
    text(&mut p, "title");
    text(&mut p, title);
    text(&mut p, "body");
    text(&mut p, &"x".repeat(FILLER));
    for (i, oid) in refs.iter().enumerate() {
        text(&mut p, &format!("ref{i}"));
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        global(&mut p, "persistent.mapping", "PersistentMapping");
        p.extend_from_slice(b"\x86Q");
    }
    p.extend_from_slice(b"u.");
    p
}

fn global(p: &mut Vec<u8>, module: &str, name: &str) {
    p.push(b'c');
    p.extend_from_slice(module.as_bytes());
    p.push(b'\n');
    p.extend_from_slice(name.as_bytes());
    p.push(b'\n');
}

fn text(p: &mut Vec<u8>, s: &str) {
    p.push(b'X');
    let len = u32::try_from(s.len()).expect("a short text");
    p.extend_from_slice(&len.to_le_bytes());
    p.extend_from_slice(s.as_bytes());
}

fn nanos(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_small_run_reports_both_modes_and_leaves_the_directory_empty() {
        let dir = std::env::temp_dir().join(format!("zoe-bench-pack-{}", std::process::id()));
        let settings = PackSettings {
            dir: dir.clone(),
            live: 250,
            revisions: 2,
            garbage: 1_500,
            readers: 2,
            writers: 2,
            baseline_seconds: 0.05,
            step: 100,
            pause_ms: 1,
            seed: 0,
        };
        let report = pack(&settings).unwrap();
        let modes: Vec<_> = report.modes.iter().map(|mode| mode.mode).collect();
        assert_eq!(modes, ["full", "steps"]);
        for mode in &report.modes {
            // The old revisions and the garbage go, and the revisions that
            // the baseline replaced.
            assert!(mode.removed_records >= 250 + 1_500, "{mode:?}");
            assert!(mode.during.reads.count > 0, "{mode:?}");
        }
        assert_eq!(report.modes[1].step_rows, 100);
        assert!(fs::read_dir(&dir).unwrap().next().is_none());
        fs::remove_dir(&dir).unwrap();
    }
}
