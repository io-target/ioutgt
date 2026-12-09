//! The storage backend abstraction.
//!
//! Backends know nothing about NVMe: they expose block-addressed
//! read/write/flush/discard/write-zeroes on a fixed-geometry device.
//! The engine is generic over one `Backend` implementation; the binary
//! instantiates it with the `backend` module's `AnyBackend` enum, keeping
//! dispatch monomorphized (no per-IO boxing) while allowing heterogeneous
//! namespaces.

use crate::engine::pool::Seg;

/// A contiguous LBA range (discard / write-zeroes).
#[derive(Debug, Clone, Copy)]
#[allow(missing_docs)]
pub struct LbaRange {
    pub slba: u64,
    /// Number of logical blocks (1-based count).
    pub nlb: u32,
}

/// Backend failure, mapped to NVMe status by the dispatcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendError {
    /// Access beyond end of device.
    OutOfRange,
    /// Out of space (thin backing store).
    NoSpace,
    /// Operation not supported by this backend.
    Unsupported,
    /// IO error (errno).
    Io(i32),
}

/// A store's IO topology beneath the logical block, in bytes (0 = unknown
/// / not applicable). Identify Namespace forwards it to the host as the
/// atomic and optimal-performance hints (NAWUN/NAWUPF, NPWG/NPWA,
/// NPDG/NPDA, NOWS) the way `nvmet_bdev_set_limits` does, so a 512e drive's
/// 4 KiB physical block reaches the host's `physical_block_size`/`io_min`
/// instead of the host assuming physical == logical. Only block devices
/// report one; files and memory leave it default, as nvmet's file backend
/// leaves the fields zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Topology {
    /// Physical block size (`BLKPBSZGET`).
    pub physical_block: u32,
    /// Minimum IO the device serves without read-modify-write (`BLKIOMIN`).
    pub io_min: u32,
    /// Optimal IO size (`BLKIOOPT`).
    pub io_opt: u32,
    /// Discard granularity (`queue/discard_granularity`).
    pub discard_granularity: u32,
}

/// Block storage provider for one namespace.
///
/// All methods take `&self`: backends are shared by every queue thread's
/// namespace map (each thread holds its own handle; implementations must
/// be `Send + Sync` and internally either lock-free or thread-local).
/// `async fn` here is not dyn-compatible by design — see module docs.
pub trait Backend: Send + Sync + 'static {
    /// log2 of the logical block size (9 = 512B, 12 = 4K).
    fn block_shift(&self) -> u8;

    /// Device capacity in logical blocks.
    fn nr_blocks(&self) -> u64;

    /// IO topology beneath the logical block, if the store has one.
    fn topology(&self) -> Topology {
        Topology::default()
    }

    /// Read `buf.len()` bytes starting at logical block `slba`.
    fn read(&self, slba: u64, buf: &mut [u8]) -> impl Future<Output = Result<(), BackendError>>;

    /// Write `buf.len()` bytes starting at logical block `slba`.
    fn write(&self, slba: u64, buf: &[u8]) -> impl Future<Output = Result<(), BackendError>>;

    /// Read `total` bytes starting at logical block `slba` into `segs`,
    /// filling segments in order. Default: one [`Self::read`] per segment;
    /// backends that support vectored IO override with a single op.
    ///
    /// `buf_index` is the io_uring fixed-buffer index covering `segs` when
    /// they are a registered pool lease (`None` otherwise); a vectored
    /// backend may issue `READV_FIXED` against it. The default ignores it.
    /// The index is meaningful only on the lease's owning queue thread — the
    /// thread whose reactor registered it and on which this op runs — which
    /// the task-per-tag model guarantees.
    ///
    /// # Safety
    /// Every [`Seg`] must point at memory that stays valid and exclusively
    /// borrowed until the returned future completes — and, if the future is
    /// dropped before completion, until the queue's teardown quiesce has
    /// proved no op still references it (raw io_uring ops keep only the SQE
    /// alive, not the memory).
    ///
    /// Calling it outside an `unsafe` block does not compile:
    ///
    /// ```compile_fail
    /// use ioutgt::engine::{pool::Seg, Backend};
    /// async fn f<B: Backend>(b: &B, segs: &[Seg]) {
    ///     let _ = b.read_segs(0, segs, 0, None).await;
    /// }
    /// ```
    unsafe fn read_segs(
        &self,
        slba: u64,
        segs: &[Seg],
        total: usize,
        buf_index: Option<u16>,
    ) -> impl Future<Output = Result<(), BackendError>> {
        let _ = buf_index;
        async move {
            let mut remaining = total;
            let mut cur = slba;
            for seg in segs {
                if remaining == 0 {
                    break;
                }
                let take = remaining.min(seg.len);
                // SAFETY: the caller of `read_segs` guarantees (fn contract)
                // `seg` is valid and exclusively borrowed for `seg.len`
                // bytes until this future completes or teardown quiesces.
                let s = unsafe { std::slice::from_raw_parts_mut(seg.ptr, take) };
                self.read(cur, s).await?;
                cur += (take as u64) >> self.block_shift();
                remaining -= take;
            }
            Ok(())
        }
    }

    /// Write `total` bytes drawn from `segs` (in order) starting at logical
    /// block `slba`. Default: one [`Self::write`] per segment; backends that
    /// support vectored IO override with a single op. `buf_index` is as in
    /// [`Self::read_segs`]; the default ignores it.
    ///
    /// # Safety
    /// As [`Self::read_segs`] (the buffers are read only).
    unsafe fn write_segs(
        &self,
        slba: u64,
        segs: &[Seg],
        total: usize,
        buf_index: Option<u16>,
    ) -> impl Future<Output = Result<(), BackendError>> {
        let _ = buf_index;
        async move {
            let mut remaining = total;
            let mut cur = slba;
            for seg in segs {
                if remaining == 0 {
                    break;
                }
                let take = remaining.min(seg.len);
                // SAFETY: the caller of `write_segs` guarantees (fn contract)
                // `seg` is valid for `seg.len` bytes until this future
                // completes or teardown quiesces.
                let s = unsafe { std::slice::from_raw_parts(seg.ptr, take) };
                self.write(cur, s).await?;
                cur += (take as u64) >> self.block_shift();
                remaining -= take;
            }
            Ok(())
        }
    }

    /// Persist completed writes.
    fn flush(&self) -> impl Future<Output = Result<(), BackendError>>;

    /// Deallocate ranges (DSM AD). Default: accepted no-op, per spec
    /// (deallocate is a hint).
    fn discard(&self, ranges: &[LbaRange]) -> impl Future<Output = Result<(), BackendError>> {
        let _ = ranges;
        async { Ok(()) }
    }

    /// Write zeroes without data transfer.
    fn write_zeroes(&self, range: LbaRange) -> impl Future<Output = Result<(), BackendError>>;

    /// Bounds-check an LBA range against the device.
    fn check_range(&self, slba: u64, nlb: u64) -> Result<(), BackendError> {
        if slba
            .checked_add(nlb)
            .is_none_or(|end| end > self.nr_blocks())
        {
            return Err(BackendError::OutOfRange);
        }
        Ok(())
    }
}
