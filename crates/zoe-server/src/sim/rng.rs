//! The random numbers of a run. The same seed gives the same numbers.

use std::sync::Arc;
use std::time::Duration;

use super::choices::{Choice, Choices};

/// SplitMix64: a generator with a state of 64 bits.
#[derive(Clone, Debug)]
pub(crate) struct Rng {
    state: u64,
    /// The choices of the run, when the run keeps them.
    choices: Option<Arc<Choices>>,
}

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self {
            state: seed ^ 0x5DEE_CE66_D1CE_4E5B,
            choices: None,
        }
    }

    /// Note each later number in `choices`, also those of the generators
    /// that `fork` gives.
    pub(crate) fn keep(&mut self, choices: &Arc<Choices>) {
        self.choices = Some(Arc::clone(choices));
    }

    /// Return the choices of the run, when the run keeps them.
    pub(crate) fn choices(&self) -> Option<&Arc<Choices>> {
        self.choices.as_ref()
    }

    fn note(&self, number: u64, bound: Option<u64>) {
        if let Some(choices) = &self.choices {
            choices.note(Choice::Draws { number, bound });
        }
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        let number = self.step();
        self.note(number, None);
        number
    }

    fn step(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Return a number below `n`, or 0 when `n` is 0.
    pub(crate) fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        let number = self.step() % n;
        self.note(number, Some(n));
        number
    }

    /// Return true with the probability `p`.
    pub(crate) fn chance(&mut self, p: f64) -> bool {
        let unit = (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64;
        unit < p
    }

    /// Return a duration from `low` to `high`, both included.
    pub(crate) fn between(&mut self, low: Duration, high: Duration) -> Duration {
        let (low, high) = (low.as_nanos() as u64, high.as_nanos() as u64);
        Duration::from_nanos(low + self.below(high.saturating_sub(low) + 1))
    }

    /// Return a new generator for an actor. Its numbers do not depend on
    /// the numbers that the others draw later.
    pub(crate) fn fork(&mut self) -> Rng {
        Rng {
            state: self.next_u64(),
            choices: self.choices.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_gives_the_same_numbers() {
        let mut first = Rng::new(7);
        let mut second = Rng::new(7);
        let numbers: Vec<u64> = (0..8).map(|_| first.next_u64()).collect();
        assert_eq!(
            numbers,
            (0..8).map(|_| second.next_u64()).collect::<Vec<_>>()
        );
        assert_ne!(Rng::new(8).next_u64(), numbers[0]);
        let low = Duration::from_millis(1);
        let high = Duration::from_millis(3);
        for _ in 0..100 {
            let between = first.between(low, high);
            assert!(low <= between && between <= high);
            assert!(first.below(5) < 5);
        }
        assert_eq!(first.below(0), 0);
    }

    #[test]
    fn a_generator_that_notes_its_numbers_gives_the_same_ones() {
        let choices = Arc::default();
        let (mut plain, mut kept) = (Rng::new(7), Rng::new(7));
        kept.keep(&choices);
        let numbers = |rng: &mut Rng| [rng.next_u64(), rng.below(5), rng.fork().below(9)];
        assert_eq!(numbers(&mut plain), numbers(&mut kept));
        assert_eq!(kept.below(0), 0);
        let noted = choices.take();
        let bounds = noted.iter().map(|choice| match choice {
            Choice::Draws { bound, .. } => *bound,
            other => panic!("not a number: {other}"),
        });
        // A fork takes one number of its generator.
        let expected = [None, Some(5), None, Some(9)];
        assert_eq!(bounds.collect::<Vec<_>>(), expected);
    }
}
