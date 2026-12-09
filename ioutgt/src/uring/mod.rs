//! Per-thread io_uring reactor and operation futures.
//!
//! One ring per queue thread, created with `SINGLE_ISSUER | DEFER_TASKRUN`.
//! Operations are futures whose state lives in a per-thread slab; the slab
//! key is the io_uring `user_data`. The reactor integrates with a Tokio
//! current-thread runtime via the `on_thread_park` hook: `io_uring_enter`
//! is the park primitive, so submission is batched and the steady-state
//! syscall count approaches zero under load.
//!
//! # Threading model
//!
//! Everything in this module is deliberately thread-local and `!Send`:
//! a [`QueueRuntime`] owns one reactor and one Tokio current-thread runtime
//! on the thread that created it. The only cross-thread entry point is the
//! [`mailbox`] doorbell.
//!
//! # Cancellation contract
//!
//! Owned-buffer ops ([`ops::read_at`], [`ops::recv`], ...) are safe to drop
//! at any time: the buffer lives in the reactor slab until the kernel's
//! terminal CQE arrives. Raw-pointer ops ([`ops::recv_raw`], ...) require
//! the caller to keep the memory valid until the op completes or the
//! reactor is drained — see the per-function safety docs.
//!
//! See `docs/architecture.md` ("Reactor") for the full design.

pub mod bufring;
mod cqe;
mod fixed;
pub mod mailbox;
mod op;
pub mod ops;
mod probe;
mod reactor;
mod runtime;
pub mod sendbatch;

pub use bufring::{BufRing, RecvChunk};
pub use cqe::CqeResult;
pub use fixed::FixedBuffer;
#[cfg(feature = "harness")]
pub(crate) use fixed::fixed_buffers_free;
pub(crate) use fixed::register_fixed_buffer;
pub use ops::BackendFd;
pub use probe::{Features, probe};
pub use reactor::{Reactor, ReactorStats, RingConfig};
pub use runtime::QueueRuntime;

/// Lifetime ring counters of the current thread's reactor.
///
/// Errors if the thread has no live [`QueueRuntime`].
#[cfg(feature = "harness")]
pub(crate) fn reactor_stats() -> std::io::Result<ReactorStats> {
    Ok(reactor::Reactor::current()?.stats())
}

/// Zero the current thread's ring counters (the stats-clear path).
///
/// Errors if the thread has no live [`QueueRuntime`].
#[cfg(feature = "harness")]
pub(crate) fn reset_reactor_stats() -> std::io::Result<()> {
    reactor::Reactor::current()?.reset_stats();
    Ok(())
}

/// Register a park-probe on the current thread's reactor: a callback run by
/// the park hook before each sleep, letting a transport drain a foreign
/// completion source (e.g. an RDMA CQ) with no fd round-trip while the thread
/// is busy. Return `true` if the probe produced work (park then skips the
/// sleep); returning `false` promises the probe armed its own wakeup first.
/// Returns a handle id for [`remove_park_probe`]; the probe MUST be removed
/// before the resources it polls are torn down. Errors if the thread has no
/// live reactor.
/// With a `spin` predicate, the park hook busy-spins for as long as the
/// predicate returns `true` (poll mode: one core traded for latency, scoped
/// to when IO is actually in flight) instead of sleeping; on `false` the
/// probe must have armed its own wake source.
pub fn add_park_probe(
    probe: Box<dyn Fn() -> bool>,
    spin: Option<Box<dyn Fn() -> bool>>,
) -> std::io::Result<u64> {
    Ok(reactor::Reactor::current()?.add_park_probe(probe, spin))
}

/// Remove a probe registered by [`add_park_probe`] (no-op without a reactor).
pub fn remove_park_probe(id: u64) {
    if let Ok(r) = reactor::Reactor::current() {
        r.remove_park_probe(id);
    }
}

/// Whether the current thread's reactor supports the fixed-buffer table —
/// lets a `None` from [`Reactor::register_buffer`] be reported as "no kernel
/// support" vs "table full". `false` if there is no live reactor.
pub fn fixed_buffers_supported() -> bool {
    reactor::Reactor::current()
        .map(|r| r.fixed_buffers_supported())
        .unwrap_or(false)
}

/// Fixed-file table index for `fd` on the current thread's reactor, lazily
/// registering it on first use — `Some(idx)` means disk ops may address `fd`
/// via [`BackendFd::Fixed`], `None` means use [`BackendFd::Raw`]. `None` when
/// there is no live reactor. See [`Reactor::fixed_file_index`].
///
/// As with [`register_fixed_buffer`], the returned index is valid only on the
/// reactor that minted it (the calling thread's); reactor handles are `!Send`,
/// so an index can never reach another thread's ring.
pub(crate) fn fixed_file_index(fd: std::os::fd::RawFd) -> Option<u16> {
    reactor::Reactor::current()
        .ok()
        .and_then(|r| r.fixed_file_index(fd))
}

/// Whether the current thread's reactor supports the fixed-file table — lets a
/// `None` from [`Reactor::fixed_file_index`] be reported as "no kernel support" vs
/// "table full". `false` if there is no live reactor.
pub fn fixed_files_supported() -> bool {
    reactor::Reactor::current()
        .map(|r| r.fixed_files_supported())
        .unwrap_or(false)
}

#[cfg(all(test, feature = "harness"))]
mod tests {
    use std::time::Duration;

    use super::{QueueRuntime, ReactorStats, RingConfig, ops, reactor_stats};

    #[test]
    fn reactor_stats_errors_off_runtime() {
        assert!(reactor_stats().is_err());
    }

    #[test]
    fn reactor_stats_reset_zeroes_counters() {
        let rt = QueueRuntime::new(RingConfig::default()).expect("runtime");
        rt.block_on(async {
            ops::sleep(Duration::from_millis(1))
                .expect("sleep op")
                .await
                .expect("sleep completes");
            assert!(reactor_stats().expect("live").sqes > 0);
            super::reset_reactor_stats().expect("live");
            let after = reactor_stats().expect("live");
            assert_eq!(after, ReactorStats::default(), "{after:?}");
            // Counting resumes from zero.
            ops::sleep(Duration::from_millis(1))
                .expect("sleep op")
                .await
                .expect("sleep completes");
            assert_eq!(reactor_stats().expect("live").sqes, 1);
        });
    }
}
