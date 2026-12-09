//! NVMe/RDMA transport for the ioutgt target (RoCE / InfiniBand via ibverbs):
//! discovery + connect + read/write over RC queue pairs, with the host's keyed
//! SGL driving target-issued RDMA READ (write data) / RDMA WRITE (read data),
//! running on the shared [`ioutgt::harness`] queue-thread pool. The
//! protocol-neutral verbs/CM layer (CM channel, identifiers and listener,
//! reactor-driven CQ reaping, work-request helpers and stats) is
//! [`ioutgt::rdma`]; this module owns the NVMe-specific pieces — the CM
//! private data (`cmproto`) and the admission rule over it (`admit`), the
//! keyed SGL (`sgl`), the command flow (`flow`), the per-queue verbs resources
//! and reap loop (`target`) — and plugs them into the harness (`transport`).

pub mod admit;
pub mod cmproto;
// The verbs-free command flow behind the reap loop (`target::RdmaQueue`).
mod flow;
pub mod sgl;
pub mod target;
pub mod transport;
// The NVMe-flavored RDMA-CM loopback gate for `ioutgt::rdma::cm`.
#[cfg(test)]
mod cm_tests;

use std::io;
use std::net::SocketAddr;

use crate::TargetConfig;

/// Start an NVMe/RDMA target's control thread; returns the bound address.
/// Runs until the process exits.
///
/// RDMA has no receive ring, so `recv_buf_bytes` is forced to 0 (a nonzero
/// value would also flip file backends to O_DIRECT).
pub fn spawn_target(mut config: TargetConfig) -> io::Result<SocketAddr> {
    config.proto.recv_buf_bytes = 0;
    ioutgt::harness::spawn::<transport::RdmaTransport>(config)
}
