//! A spawned child holds the `flock` of a lock that the test process
//! released, until the child passes its `exec`.
//!
//! The lock of a dumps directory and the lock of a store are `flock` on a
//! descriptor. A child gets a copy of each descriptor of the test process,
//! so the lock stays held after the test closes its own descriptor, until
//! the child closes the copy at its `exec`. A take of the lock in that
//! window gets `Locked`.
//!
//! A test of a crate that spawns a child so runs in a test binary of its
//! own. This test shows the rule that makes that safe: when no take of a
//! lock runs while a child is before its `exec`, no take meets a copy.

use std::fs::{self, File, TryLockError};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::Duration;

mod support;
use support::fresh_dir;

/// The takes of the lock in the test, at least.
const ROUNDS: usize = 1_000;

/// The spawns during the takes, at least.
const SPAWNS: usize = 100;

/// The mutex of the spawns and of the takes.
static SPAWN: Mutex<()> = Mutex::new(());

/// Take and release the lock of `dir` at least `ROUNDS` times, while
/// another thread spawns children, until it spawned at least `SPAWNS`. Each
/// spawn holds the mutex until its child ended, and each take holds the
/// mutex. Return the takes that got `Locked`.
fn locked_takes(dir: &Path) -> usize {
    let stop = AtomicBool::new(false);
    let spawns = AtomicUsize::new(0);
    thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                {
                    let _spawn = SPAWN.lock().unwrap_or_else(PoisonError::into_inner);
                    Command::new("true").status().unwrap();
                }
                spawns.fetch_add(1, Ordering::Relaxed);
                // The mutex is not fair: the pause lets the takes in.
                thread::sleep(Duration::from_micros(50));
            }
        });
        let mut locked = 0;
        let mut takes = 0;
        while takes < ROUNDS || spawns.load(Ordering::Relaxed) < SPAWNS {
            takes += 1;
            let file = File::open(dir).unwrap();
            let taken = {
                let _spawn = SPAWN.lock().unwrap_or_else(PoisonError::into_inner);
                file.try_lock()
            };
            match taken {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => locked += 1,
                Err(TryLockError::Error(error)) => panic!("{error}"),
            }
            // The release closes the descriptor. A child that started
            // after the take holds a copy until its `exec`.
            drop(file);
        }
        stop.store(true, Ordering::Relaxed);
        locked
    })
}

#[test]
fn no_take_of_a_lock_meets_the_copy_of_a_child() {
    let dir = fresh_dir("spawn-locks");
    let locked = dir.join("locked");
    fs::create_dir_all(&locked).unwrap();
    assert_eq!(locked_takes(&locked), 0);
}
