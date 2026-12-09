//! The protocol-neutral RDMA layer (feature `rdma`, RoCE / InfiniBand via
//! ibverbs): RDMA-CM connection management over librdmacm ([`cm`]) and the
//! CM listener, generic over the protocol's admission rule ([`listener`]),
//! reactor-driven completion-queue reaping ([`cq`]), the work-request id
//! encoding and posting helpers ([`wr`]), and per-queue work-request
//! statistics ([`stats`]). It builds on sideway (verbs) and rdma-mummy-sys
//! (the raw FFI sideway does not wrap), both linking the system rdma-core.
//!
//! A protocol frontend owns its private-data formats, its SGL handling and
//! its queue; this layer moves private data as opaque bytes. `verbs`
//! (tests and the `test-helpers` feature only) is RC-loopback scaffolding
//! for the soft-RoCE gates.

use std::io;

/// Wrap an error (typically sideway's) as an [`io::Error`].
///
/// Renders via `Debug`, not `Display`: most sideway errors are `thiserror`
/// structs whose `Display` is a fixed string with the real errno hidden in a
/// `#[error(transparent)]` source — `Debug` keeps the kind/errno chain, which
/// is what makes an RDMA bring-up failure (EINVAL/ENOMEM/EPERM) diagnosable.
pub fn oerr<E: std::error::Error>(e: E) -> io::Error {
    io::Error::other(format!("{e:?}"))
}

pub mod cm;
pub mod cq;
pub mod listener;
pub mod stats;
#[cfg(any(test, feature = "test-helpers"))]
pub mod verbs;
pub mod wr;
