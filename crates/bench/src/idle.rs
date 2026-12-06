//! How a benchmark client waits when it has nothing to do.
//!
//! The Aeron benchmark rig (`LoadTestRig`) spins with an `IdleStrategy` while
//! it polls for reports, instead of sleeping the pacing interval: the read
//! stays off the send cadence and a run does not pay one `nanosleep` syscall
//! per pacing slot. `BENCH_IDLE=yield` trades some of that back for CPU.

/// The wait used when a poll pass read nothing.
#[derive(Clone, Copy)]
pub(crate) enum Idle {
    /// `std::hint::spin_loop`; the benchmark clients are pinned, so this is a
    /// dedicated core's spin.
    Spin,
    /// `std::thread::yield_now`.
    Yield,
}

impl Idle {
    pub(crate) fn from_env() -> Self {
        match std::env::var("BENCH_IDLE").as_deref() {
            Ok("yield") => Self::Yield,
            _ => Self::Spin,
        }
    }

    pub(crate) fn idle(self) {
        match self {
            Self::Spin => std::hint::spin_loop(),
            Self::Yield => std::thread::yield_now(),
        }
    }
}
