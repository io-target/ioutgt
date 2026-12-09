//! Protocol-neutral queue engine: the per-queue command-slot array with
//! one persistent async task per tag ([`slotq`]), the shared buffer pool
//! ([`pool`]), connection permits ([`permit`]), aligned buffers
//! ([`buf`]), the [`Backend`] trait that storage backends implement, and
//! the generic per-connection context [`queue::QueueCore`].
//!
//! Alongside the engine sits the structural target model shared with
//! the harness and control plane: subsystem/namespace tables
//! ([`subsystem`]) and the controller registry ([`registry`]). Nothing
//! here executes a protocol: NVMe command handling lives in
//! `ioutgt-nvme`, which layers on top of this crate. A future NBD
//! frontend would instantiate the same engine with its own command type
//! (`QueueCore<NbdReq>`).
//!
//! Everything is single-threaded per queue (`Rc`/`Cell`, no atomics).

pub mod backend;
pub mod buf;
pub mod event;
pub mod permit;
pub mod pool;
pub mod queue;
pub mod registry;
pub mod slotq;
pub mod subsystem;

pub use backend::{Backend, BackendError, LbaRange, Topology};
pub use event::CtrlEvent;

/// Largest queue we accept.
///
/// Slots no longer pin a per-slot data buffer (they lease on demand from
/// a shared per-queue [`pool::BufPool`]), so per-queue memory is bounded
/// by the pool size, not by `entries × max transfer`. The limit is
/// enforced at queue setup, not just advertised: a hostile peer may
/// ignore what we advertise.
pub const MAX_QUEUE_ENTRIES: u16 = 256;
