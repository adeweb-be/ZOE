//! The seeds of the simulated tests.

/// Return the seeds that a simulated test runs: the seed of
/// `ZOE_SIM_SEED` alone, or as many seeds as `ZOE_SIM_SEEDS` says, or
/// `default` seeds.
pub fn seeds(default: u64) -> Vec<u64> {
    if let Ok(seed) = std::env::var("ZOE_SIM_SEED") {
        return vec![seed.parse().unwrap()];
    }
    let n: u64 = std::env::var("ZOE_SIM_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default);
    (0..n).collect()
}
