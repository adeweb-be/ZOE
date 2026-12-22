//! A point that stops the thread of a finish.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use zoe_core::Observer;

/// A point where the thread of a finish stops while the gate is armed,
/// until the test opens it. As the observer of a store, the gate stops the
/// leader of a batch after its sync, and counts the locks that the finishes
/// hand off. The commit of the leader then stays in flight.
#[derive(Default)]
pub struct Gate {
    pub armed: AtomicBool,
    /// True when a thread came to the armed gate.
    pub held: AtomicBool,
    pub open: AtomicBool,
    pub handed_off: AtomicUsize,
}

impl Gate {
    /// Stop here while the gate is armed and not open.
    pub fn pass(&self) {
        if self.armed.load(Ordering::SeqCst) {
            self.held.store(true, Ordering::SeqCst);
            while !self.open.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

impl Observer for Gate {
    fn batch_synced(&self, _: usize) {
        self.pass();
    }

    fn locks_handed_off(&self, locks: usize) {
        self.handed_off.fetch_add(locks, Ordering::SeqCst);
    }
}
