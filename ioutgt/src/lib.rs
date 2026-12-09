//! Protocol-neutral storage-target engine on io_uring.
//!
//! The pieces a storage frontend (NVMe/TCP, NVMe/RDMA, a future NBD)
//! composes, one module each:
//!
//! - [`engine`]: the queue engine — command-slot array with one task per
//!   tag, shared buffer pool, connection permits, the [`engine::Backend`]
//!   trait, the generic per-connection context. No IO, no dependencies.
//! - [`uring`]: the per-thread io_uring reactor and op futures under a
//!   Tokio current-thread runtime, plus the cross-thread mailbox.
//! - [`cpus`]: locality-aware even CPU grouping for IO-thread pinning.
//! - [`stream`]: the ZC-aware gather-send harness and ring reader shared by
//!   stream transports.
//! - [`queue`]: the transport-shared queue lifetime — arena install, one
//!   task per command slot, drain-or-leak teardown.
//! - [`backend`]: the storage backends (null, memory, file / block device).
//! - `control` (feature `control`): the Unix-socket JSON control API and
//!   backend selection.
//! - `harness` (feature `harness`): the queue-thread pool, connection
//!   routing, stats and CPU pinning, generic over a transport.

pub mod backend;
#[cfg(feature = "control")]
pub mod control;
pub mod cpus;
pub mod engine;
#[cfg(feature = "harness")]
pub mod harness;
pub mod queue;
pub mod stream;
pub mod uring;
