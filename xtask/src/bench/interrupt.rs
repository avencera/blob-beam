//! SIGINT/SIGTERM handling: the first signal stops the running child and makes the run bail
//! at its next check, so the cleanup guards still delete what the run created; a second
//! signal exits at once

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use eyre::{Result, WrapErr, bail};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;

static INTERRUPTED: AtomicBool = AtomicBool::new(false);
/// The pid of the child being waited for, 0 for none
static CHILD: AtomicI32 = AtomicI32::new(0);

/// Starts the signal thread
pub fn install() -> Result<()> {
    let mut signals = Signals::new([SIGINT, SIGTERM]).wrap_err("installing signal handlers")?;
    std::thread::Builder::new()
        .name("signals".into())
        .spawn(move || {
            for signal in signals.forever() {
                if INTERRUPTED.swap(true, Ordering::SeqCst) {
                    eprintln!("bench: second signal, exiting without cleanup");
                    std::process::exit(128 + signal);
                }
                eprintln!(
                    "bench: signal {signal}, stopping and cleaning up (again to skip cleanup)"
                );
                let pid = CHILD.load(Ordering::SeqCst);
                if pid > 0 {
                    // SAFETY: kill has no memory effects; a stale pid at worst signals nothing
                    unsafe { libc::kill(pid, libc::SIGTERM) };
                }
            }
        })
        .wrap_err("starting the signal thread")?;
    Ok(())
}

/// Fails once a signal arrived, so `?` unwinds to the cleanup guards
pub fn check() -> Result<()> {
    if INTERRUPTED.load(Ordering::SeqCst) {
        bail!("interrupted");
    }
    Ok(())
}

/// Marks `pid` as the child a signal should stop, until the returned guard drops
pub fn track(pid: u32) -> TrackedChild {
    let pid = i32::try_from(pid).unwrap_or(0);
    CHILD.store(pid, Ordering::SeqCst);
    if INTERRUPTED.load(Ordering::SeqCst) && pid > 0 {
        // the signal landed between spawn and track
        // SAFETY: kill has no memory effects
        unsafe { libc::kill(pid, libc::SIGTERM) };
    }
    TrackedChild
}

pub struct TrackedChild;

impl Drop for TrackedChild {
    fn drop(&mut self) {
        CHILD.store(0, Ordering::SeqCst);
    }
}
