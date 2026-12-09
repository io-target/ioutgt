//! Protocol-neutral queue engine: the per-queue command-slot array with
//! one persistent async task per tag ([`slotq`]), the shared buffer pool
//! ([`pool`]), connection permits ([`permit`]), aligned buffers
//! ([`buf`]), the [`Backend`] trait that storage backends implement, and
//! the generic per-connection context [`queue::QueueCore`].
//!
//! Nothing here executes a protocol: NVMe command handling and the
//! NVMe target model (subsystems, controller registry) live in
//! `ioutgt-nvme`, which layers on top of this module. A future NBD
//! frontend would instantiate the same engine with its own command type
//! (`QueueCore<NbdReq>`).
//!
//! Everything is single-threaded per queue (`Rc`/`Cell`, no atomics).

pub mod backend;
pub mod buf;
pub mod permit;
pub mod pool;
pub mod queue;
pub mod slotq;

pub use backend::{Backend, BackendError, LbaRange, Topology};

/// Largest queue we accept.
///
/// Slots no longer pin a per-slot data buffer (they lease on demand from
/// a shared per-queue [`pool::BufPool`]), so per-queue memory is bounded
/// by the pool size, not by `entries × max transfer`. The limit is
/// enforced at queue setup, not just advertised: a hostile peer may
/// ignore what we advertise.
pub const MAX_QUEUE_ENTRIES: u16 = 256;
