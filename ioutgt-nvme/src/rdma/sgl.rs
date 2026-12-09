//! NVMe-oF SGL descriptor parsing: the in-capsule (inline) and keyed
//! (host-resident, RDMA READ/WRITE) data-block descriptor shapes carried in
//! a command SQE's `dptr`, plus the host→controller data-direction and
//! staged-length helpers derived from them. Pure decode — no verbs, no I/O.

use crate::spec::{Sqe, io_opcode};
use zerocopy::IntoBytes;

/// SGL descriptor type byte (dptr offset 15). High nibble `0x4` =
/// `NVME_KEY_SGL_FMT_DATA_DESC` (keyed: host-resident, RDMA READ/WRITE); anything
/// else here is an in-capsule data+offset descriptor (inline).
pub(in crate::rdma) const SGL_TYPE_OFFSET: usize = 24 + 15;
pub(in crate::rdma) const KEYED_SGL_TYPE_HI: u8 = 0x4;
/// SGL Data Block descriptor with offset addressing (type nibble 0x0, subtype
/// 0x1): the payload is in the capsule at `addr` bytes past ICDOFF (we set
/// ICDOFF = 0). This is what nvme-rdma hosts send for writes that fit the
/// advertised in-capsule size.
pub(in crate::rdma) const INLINE_SGL_TYPE: u8 = 0x01;

/// The in-capsule data descriptor: `addr` is the offset into the in-capsule
/// region, `len` the payload length (SGL Data Block: addr 8B, len 4B).
pub(in crate::rdma) fn parse_inline_sgl(sqe: &Sqe) -> (u64, usize) {
    let b = sqe.as_bytes();
    let off = u64::from_le_bytes(b[24..32].try_into().expect("8 bytes"));
    let len = u32::from_le_bytes(b[32..36].try_into().expect("4 bytes"));
    (off, len as usize)
}
/// SGL descriptor sub-type (type byte low nibble) `0xf` = `NVME_SGL_FMT_INVALIDATE`:
/// the host fast-registered an MR for this transfer and wants the target to invalidate
/// its rkey remotely in the response (`nvme_rdma_map_sg_fr`). Honoring it via
/// `IBV_WR_SEND_WITH_INV` spares the host a per-IO local-invalidate WR + completion.
pub(in crate::rdma) const SGL_SUBTYPE_MASK: u8 = 0x0f;
pub(in crate::rdma) const SGL_FMT_INVALIDATE: u8 = 0x0f;

/// The host rkey to remotely invalidate in the response SEND, if the command's keyed
/// SGL requested it. Mirrors nvmet's `rsp->invalidate_rkey`.
pub(in crate::rdma) fn invalidate_rkey_for(cmd: &Sqe) -> Option<u32> {
    let type_byte = cmd.as_bytes()[SGL_TYPE_OFFSET];
    if type_byte >> 4 == KEYED_SGL_TYPE_HI && type_byte & SGL_SUBTYPE_MASK == SGL_FMT_INVALIDATE {
        Some(parse_keyed_sgl(cmd).rkey)
    } else {
        None
    }
}

/// A host RDMA target region from a command SQE's keyed SGL data block
/// descriptor (NVMe-oF RDMA). Lives in the SQE `dptr` at offset 24:
/// `addr`(le64) `length`(24-bit le) `key`(le32 rkey) `type`.
pub(in crate::rdma) struct KeyedSgl {
    pub(in crate::rdma) addr: u64,
    pub(in crate::rdma) len: u32,
    pub(in crate::rdma) rkey: u32,
}

/// Whether `opcode` on this queue carries host→controller data the target must
/// pull (RDMA READ) into a pool lease before dispatch. Admin commands in the
/// connect/discovery path carry no host data. `io_queue` is true when the
/// connection's dispatch role is `Role::Io`.
pub(in crate::rdma) fn host_data_in(io_queue: bool, opcode: u8) -> bool {
    io_queue && matches!(opcode, io_opcode::WRITE | io_opcode::DSM)
}

pub(in crate::rdma) fn parse_keyed_sgl(sqe: &Sqe) -> KeyedSgl {
    let b = sqe.as_bytes();
    let d = &b[24..40];
    let addr = u64::from_le_bytes(d[0..8].try_into().expect("8 bytes"));
    // length is a 24-bit little-endian field at descriptor offset 8.
    let len = u32::from(d[8]) | u32::from(d[9]) << 8 | u32::from(d[10]) << 16;
    let rkey = u32::from_le_bytes(d[11..15].try_into().expect("4 bytes"));
    KeyedSgl { addr, len, rkey }
}

/// The staged transfer length of a validated host-data-in SQE: its keyed-SGL
/// length clamped to MDTS. Recomputed when a pool-deferred command retries.
pub(in crate::rdma) fn staged_len(sqe: &Sqe) -> usize {
    (parse_keyed_sgl(sqe).len as usize).min(ioutgt_core::MDTS_BYTES as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use zerocopy::FromZeros;

    fn sqe_with_dptr(dptr: [u8; 16]) -> Sqe {
        let mut sqe = Sqe::new_zeroed();
        sqe.as_mut_bytes()[24..40].copy_from_slice(&dptr);
        sqe
    }

    #[test]
    fn sgl_type_offset_is_dptr_byte_15() {
        assert_eq!(SGL_TYPE_OFFSET, std::mem::offset_of!(Sqe, dptr) + 15);
    }

    #[test]
    fn parse_inline_sgl_reads_offset_and_32bit_len() {
        let mut d = [0u8; 16];
        d[0..8].copy_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
        d[8..12].copy_from_slice(&0xAABB_CCDDu32.to_le_bytes());
        d[15] = INLINE_SGL_TYPE;
        let (off, len) = parse_inline_sgl(&sqe_with_dptr(d));
        assert_eq!(off, 0x1122_3344_5566_7788);
        assert_eq!(len, 0xAABB_CCDD);
    }

    #[test]
    fn parse_keyed_sgl_splits_24bit_len_from_rkey() {
        let mut d = [0u8; 16];
        d[0..8].copy_from_slice(&0x0102_0304_0506_0708u64.to_le_bytes());
        d[8..11].copy_from_slice(&[0xEF, 0xCD, 0xAB]);
        d[11..15].copy_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
        d[15] = 0x40;
        let k = parse_keyed_sgl(&sqe_with_dptr(d));
        assert_eq!(k.addr, 0x0102_0304_0506_0708);
        assert_eq!(k.len, 0x00AB_CDEF);
        assert_eq!(k.rkey, 0xDEAD_BEEF);
    }

    #[test]
    fn invalidate_rkey_only_for_keyed_invalidate_subtype() {
        let mk = |ty: u8| {
            let mut d = [0u8; 16];
            d[11..15].copy_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
            d[15] = ty;
            sqe_with_dptr(d)
        };
        assert_eq!(invalidate_rkey_for(&mk(0x4F)), Some(0xDEAD_BEEF));
        assert_eq!(invalidate_rkey_for(&mk(0x40)), None);
        assert_eq!(invalidate_rkey_for(&mk(0x0F)), None);
        assert_eq!(invalidate_rkey_for(&mk(0x01)), None);
    }

    #[test]
    fn staged_len_clamps_to_mdts() {
        let mdts = ioutgt_core::MDTS_BYTES as usize;
        let mk = |len: u32| {
            let mut d = [0u8; 16];
            d[8..11].copy_from_slice(&len.to_le_bytes()[..3]);
            d[15] = 0x40;
            sqe_with_dptr(d)
        };
        assert_eq!(staged_len(&mk(0)), 0);
        assert_eq!(staged_len(&mk(4096)), 4096);
        assert_eq!(staged_len(&mk(ioutgt_core::MDTS_BYTES + 1)), mdts);
        assert_eq!(staged_len(&mk(0xFF_FFFF)), mdts);
    }

    #[test]
    fn host_data_in_only_io_write_and_dsm() {
        assert!(host_data_in(true, io_opcode::WRITE));
        assert!(host_data_in(true, io_opcode::DSM));
        assert!(!host_data_in(true, io_opcode::READ));
        assert!(!host_data_in(true, io_opcode::FLUSH));
        assert!(!host_data_in(false, io_opcode::WRITE));
        assert!(!host_data_in(false, io_opcode::DSM));
    }
}
