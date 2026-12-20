//! Acceptance test: the follower of the vectors under crashes (G8, ADR
//! 0071, section 6).
//!
//! Each seed drives a store on the `MemVfs` of the core and the rounds of
//! the follower of its vectors, with the stub provider. The store crashes
//! during commits, during the puts of the follower and between them. A
//! crash is a power loss: the run opens the store again from an image that
//! keeps the synced writes and a prefix of the others, and starts a new
//! follower, as a new process does.
//!
//! After each restart, and at the end: each live text at the last tid gets
//! the vectors of its cut, and no read as of a tid gives a vector of a text
//! that is not live at that tid.
//!
//! `ZOE_SIM_SEEDS` sets the number of seeds (200 by default).
//! `ZOE_SIM_SEED` runs one seed. A failing seed prints `ZOE_SIM_SEED=<seed>`
//! and reproduces.

use zoe_server::sim::VectorRun;

fn seeds() -> Vec<u64> {
    if let Ok(seed) = std::env::var("ZOE_SIM_SEED") {
        return vec![seed.parse().unwrap()];
    }
    let n: u64 = std::env::var("ZOE_SIM_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    (0..n).collect()
}

#[test]
fn each_live_text_gets_its_vectors_after_each_crash() {
    let (mut in_puts, mut in_commits, mut puts) = (0, 0, 0);
    for seed in seeds() {
        let report = VectorRun::new(seed).run();
        assert!(
            report.violations.is_empty(),
            "ZOE_SIM_SEED={seed}: {:?}",
            report.violations
        );
        assert!(
            report.checked_tids > 0,
            "ZOE_SIM_SEED={seed} checked nothing"
        );
        in_puts += report.crashes_in_puts;
        in_commits += report.crashes_in_commits;
        puts += report.puts;
    }
    assert!(puts > 0);
    if seeds().len() >= 50 {
        assert!(in_puts > 0, "no crash came during the puts");
        assert!(in_commits > 0, "no crash came during a commit");
    }
}
