//! The NVMe target on the `ioutgt` library: the sans-IO protocol codec,
//! the target model, command execution, the NVMe/TCP and NVMe/RDMA
//! transports, and the modules the `ioutgt-nvme` binary is built from.
//!
//! The codec modules — [`spec`], [`pdu`], [`identify`], [`fabrics`],
//! [`status`], [`digest`] — are NVMe wire structures as `repr(C)`
//! zerocopy types, an incremental PDU decoder/encoder operating purely
//! on byte slices, and CRC32C digest helpers. **They perform no IO and
//! own no sockets**: the target data path, the control-thread handshake,
//! the integration-test client, and the decoder fuzz test all share this
//! one codec. All wire integers are little-endian per the NVMe base
//! specification.
//!
//! The execution modules — [`dispatch`], [`fabrics_exec`], [`admin`],
//! [`io`], [`controller`], [`liveness`] — are the transport-independent
//! NVMe target: admin/IO command handling, the CC/CSTS register machine
//! and controller liveness (keep-alive, TBKAS, IO queues following their
//! controller), layered on the engine and structural model (subsystem
//! tables, controller registry) in `ioutgt-core`. They mirror the role of
//! `core.c`/`nvmet.h` in the Linux kernel nvmet target.

pub mod admin;
pub mod controller;
pub mod digest;
pub mod dispatch;
pub mod fabrics;
pub mod fabrics_exec;
pub mod identify;
pub mod io;
pub mod liveness;
pub mod pdu;
#[cfg(feature = "rdma")]
pub mod rdma;
pub mod spec;
pub mod sqhd;
pub mod status;
pub mod tcp;
#[cfg(test)]
mod testutil;

/// Maximum data transfer size (MDTS): 2^5 x 4 KiB pages = 128 KiB,
/// matching the `mdts = 5` we advertise. Read/write transfers are
/// validated against this.
pub const MDTS_BYTES: u32 = ioutgt_core::pool::MAX_TRANSFER_BYTES;

/// Cap on admin-command response data staged in a slot (identify/log
/// pages). The admin pool is sized `depth × ADMIN_DATA_MAX` so admin
/// leases never block.
pub const ADMIN_DATA_MAX: usize = 8 * 1024;

/// In-capsule data the RDMA transport advertises via IOCCSZ (one page,
/// matching nvmet-rdma's default `inline_data_size`): the host then embeds
/// write payloads up to this size in the command capsule itself, sparing the
/// target a per-write RDMA READ round trip. Must match the RDMA transport's
/// RECV capsule sizing.
pub const RDMA_INLINE_DATA_SIZE: u32 = 4096;

/// In-capsule data we advertise via IOCCSZ (16 KiB, nvmet's default).
pub const INLINE_DATA_SIZE: u32 = 16 * 1024;

/// AEC bit: namespace-attribute-changed notices.
pub const AEN_CFG_NS_ATTR: u32 = 1 << 8;
