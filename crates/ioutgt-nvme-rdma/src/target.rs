//! Focused-v1 NVMe/RDMA target queue: drive the transport-neutral NVMe model
//! ([`ioutgt_nvme::dispatch`]) over RDMA capsules on one CM-established RC QP.
//!
//! Per command: RECV the command capsule → parse the [`Sqe`] → run it through
//! the slot pipeline and `dispatch::execute` → if it produced read data, RDMA
//! WRITE `slot.data().segs()` to the host's keyed SGL → SEND the response
//! capsule (the [`Cqe`]) → release the slot and re-arm the RECV. The fabrics
//! Connect takes the same path as every other command; only its capsule (and,
//! on the admin queue, its keyed-SGL connect data) is received before the
//! queue starts. Mirrors the `ioutgt-nvme-tcp` `run_queue`, swapping its PDU
//! staging for verbs.
//!
//! The queue's lifetime (pool arena install, one task per command slot,
//! drain-or-leak teardown) is `ioutgt-queue`'s; this module adds the verbs
//! resources ([`RdmaQueue`]) and the reap loop that owns them.
//!
//! Each connection is single-threaded (its queue thread owns the QP/CQ/MR
//! pool); the harness routes connections to queue threads by qid
//! ([`crate::transport`]). Completions are reaped reactor-driven via
//! [`crate::cq`].

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use ioutgt_backend::AnyBackend;
use ioutgt_core::permit::ConnPermit;
use ioutgt_core::pool::MAX_SEGS;
use ioutgt_core::queue::QueueCore;
use ioutgt_core::registry::Registry;
use ioutgt_core::slotq::{SendList, Violation};
use ioutgt_core::subsystem::PortConfig;
use ioutgt_nvme::dispatch::{self, ConnCtx, Outcome, Role};
use ioutgt_nvme::fabrics::ConnectData;
use ioutgt_nvme::spec::Sqe;
use ioutgt_nvme::status;
use ioutgt_queue::{Queue, QueueConfig, TEARDOWN_BUDGET, Teardown};
use rdma_mummy_sys::{ibv_modify_qp, ibv_qp_attr, ibv_qp_attr_mask, ibv_qp_state, ibv_sge};
use sideway::ibverbs::AccessFlags;
use sideway::ibverbs::completion::{
    CompletionChannel, GenericCompletionQueue, WorkCompletionStatus,
};
use sideway::ibverbs::device_context::DeviceContext;
use sideway::ibverbs::memory_region::MemoryRegion;
use sideway::ibverbs::protection_domain::ProtectionDomain;
use sideway::ibverbs::queue_pair::{
    GenericQueuePair, PostSendGuard, QueuePair, QueuePairState, SendOperationFlags,
    SetScatterGatherEntry, WorkRequestFlags,
};
use tokio::sync::Notify;
use zerocopy::{FromBytes, IntoBytes};

use rdma_mummy_sys::{ibv_post_recv, ibv_recv_wr};

use crate::cm::Identifier;
use crate::cmproto::{CM_FMT_1_0, CmRep};
use crate::oerr;
use crate::sgl::{
    INLINE_SGL_TYPE, KEYED_SGL_TYPE_HI, KeyedSgl, SGL_TYPE_OFFSET, host_data_in,
    invalidate_rkey_for, parse_inline_sgl, parse_keyed_sgl, staged_len,
};
use crate::stats::RdmaWrStats;
use crate::wr::{SgeOp, WrId, WrKind, fill_sges, post_sge_runs, qp_ex_of, wr_send_with_inv};

/// Bytes of an NVMe SQE.
const SQE_LEN: usize = 64;
/// Max in-capsule data we accept — one page, matching what IOCCSZ advertises
/// (`ioutgt_nvme::RDMA_INLINE_DATA_SIZE`, nvmet-rdma's default): write
/// payloads up to this arrive inside the command capsule (no RDMA READ). The
/// fabrics Connect data (1024 B) rides the same allowance.
const ICD_LEN: usize = ioutgt_nvme::RDMA_INLINE_DATA_SIZE as usize;
/// RECV capsule buffer: SQE + max in-capsule data.
const CAPSULE_LEN: usize = SQE_LEN + ICD_LEN;
/// Bytes of an NVMe CQE (the response capsule).
const CQE_LEN: usize = 16;

/// Reap-loop backstop interval: how long the queue may sit on the comp-channel
/// event before it defensively re-arms + re-drains the CQ (recovering a rarely
/// stranded completion). Since the reactor park-probe took over the arming
/// policy (arm + race-drain at the sleep point), this is a pure safety net
/// against event-delivery bugs below us (rxe has priors; userspace has no
/// IB_CQ_REPORT_MISSED_EVENTS to detect a miss) — 1 s keeps it well under the
/// keep-alive timeout so a stranded completion can never starve the controller
/// into a host-side reset, and it also paces the KATO watchdog (every 2nd
/// tick ≈ 2 s).
const BACKSTOP: std::time::Duration = std::time::Duration::from_secs(1);

/// Poll-mode spin-down hysteresis: after the queue drains idle, keep spinning
/// this long before falling back to the event-driven sleep. Covers the
/// inter-command gaps of low-depth workloads (qd1 at ~20k IOPS has ~30 us
/// gaps — sleeping in them would re-pay the event wake on every command and
/// forfeit most of the poll latency win), while a genuinely idle queue stops
/// burning its core within this window.
const SPIN_GRACE: std::time::Duration = std::time::Duration::from_micros(200);

/// A finished command's response, handed from a slot task (or the reap loop's
/// validation-failure path) to the reap loop, which owns the QP and posts it.
struct RdmaResp {
    tag: u16,
    cmd: Sqe,
    outcome: Outcome,
}

/// A write command's host-data pull deferred from `handle_recv` so all the
/// RDMA READs of one CQ-poll's RECV batch flush on a single doorbell. The
/// slot's pool lease (the READ's local landing segments) is already set up;
/// this carries the remote side (`rkey`/`addr`) and length.
#[derive(Clone, Copy)]
struct PendingRead {
    tag: u16,
    len: u32,
    rkey: u32,
    addr: u64,
}

/// State shared between the reap loop and its reactor park-probe: completions
/// the probe drained while the loop was between wakes, and the waker that
/// tells the loop they exist. Single-threaded (`Rc` + `RefCell`).
#[derive(Default)]
struct ProbeShared {
    /// `(wr_id, status)` pairs the probe pulled off the CQ (raw
    /// `ibv_wc_status`, 0 = success); consumed by `drain_into` ahead of the
    /// live CQ on the next `process_cqes`.
    staged: RefCell<Vec<(u64, u32)>>,
    /// Reap-loop waker, registered by `staged_ready` when `staged` is empty.
    waker: RefCell<Option<std::task::Waker>>,
}

impl ProbeShared {
    /// Resolve once `staged` is non-empty (the probe parked completions).
    async fn staged_ready(self: &Rc<Self>) {
        std::future::poll_fn(|cx| {
            if self.staged.borrow().is_empty() {
                *self.waker.borrow_mut() = Some(cx.waker().clone());
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await
    }
}

/// One RC connection's verbs objects: the QP, its CQ and completion channel,
/// and the MRs over the pool arena and over the receive capsule, response
/// staging and connect-data buffers this struct owns.
///
/// Field order is the drop order and is load-bearing: the QP is destroyed first
/// (no in-flight DMA, and it frees the CQ for destroy), then each MR is
/// deregistered *before* the memory it pins is freed (an MR outliving its backing
/// buffer would `ibv_dereg_mr` an already-freed region). The pool arena is not
/// held here: it belongs to the queue's `QueueCore`, which the owning
/// [`RdmaQueue`] references from fields declared after its `verbs`, so the
/// arena stays alive until `_pool_mr` is gone, however the [`Queue`] is
/// released. [`Drop`] additionally drains the comp channel so destroying the
/// CQ cannot block.
struct Verbs {
    qp: GenericQueuePair,
    cq: Rc<GenericCompletionQueue>,
    channel: Arc<CompletionChannel>,
    /// MR over the data pool arena (local key for RDMA READ/WRITE sges);
    /// dropped before the owning [`RdmaQueue`]'s `core`, which keeps the
    /// arena memory alive.
    _pool_mr: Arc<MemoryRegion>,
    pool_lkey: u32,
    /// MR over the `nslots` receive capsule buffers; dropped before `recv_buf`.
    recv_mr: Arc<MemoryRegion>,
    recv_buf: Vec<u8>,
    /// MR over the per-slot response (CQE) staging; dropped before `resp_buf`.
    resp_mr: Arc<MemoryRegion>,
    resp_buf: Vec<u8>,
    /// MR over the connect-data RDMA-READ landing buffer; before `cdata_buf`.
    cdata_mr: Arc<MemoryRegion>,
    /// Destination for the admin-queue fabrics Connect data (host-resident via
    /// keyed SGL, RDMA READ here before bootstrap parses it).
    cdata_buf: Vec<u8>,
}

impl Drop for Verbs {
    fn drop(&mut self) {
        // `ibv_destroy_cq` (when `cq` drops next) blocks until every *delivered*
        // comp-channel event is acked. A completion arriving after the last
        // `cq::wait` re-arm leaves an unacked event; consume it here so the CQ
        // destroy cannot hang this (single) reactor thread.
        let _ = crate::cq::drain_events(&self.channel, &self.cq);
    }
}

/// One RC connection's verbs side and the reap loop's state: the `Verbs`
/// objects, plus `Rc`s to the slot engine and the send list, which belong to
/// the connection's [`Queue`].
///
/// `verbs` is declared first, so it drops first: the QP is destroyed and
/// every MR deregistered before this struct's reference to the queue core
/// (the owner of the pool arena the pool MR pins) is released. Keep every
/// queue-core reference below `verbs`.
pub struct RdmaQueue {
    /// The verbs objects; dropped first (see above).
    verbs: Verbs,
    /// The queue's slot engine (it owns the pool arena).
    core: Rc<QueueCore<Sqe>>,
    nslots: u32,
    /// Outstanding response WRs (WRITE + SEND) per tag; release the tag at 0.
    inflight: Vec<u8>,
    /// The queue's send list: finished responses, pushed by the per-tag slot
    /// tasks (and the reap loop's validation-failure path) and drained +
    /// posted by the reap loop.
    responses: Rc<SendList<RdmaResp>>,
    /// For a deferred write command: the SQE stashed at RECV, submitted to its
    /// slot only once its host write-data RDMA READ (`WrKind::Read`) completes.
    pending_read: Vec<Sqe>,
    /// Per-class RDMA WR counters (READ/WRITE/SEND/RECV posted/done/inflight),
    /// shared with `core.stats` so GET_STATS can snapshot them on this thread.
    wr: Rc<RdmaWrStats>,
    /// Write-command host-data READs deferred from `handle_recv`, flushed on one
    /// doorbell after each CQ-poll's RECV batch. Reused; sized to the queue depth.
    read_batch: Vec<PendingRead>,
    /// Park-probe rendezvous (see [`ProbeShared`]); the probe itself is
    /// registered by [`Self::reap`] and removed at its exits.
    probe: Rc<ProbeShared>,
    /// Commands parked because every slot tag is held. RDMA-only ordering
    /// window: the response SEND delivers the CQE to the host — freeing its SQ
    /// slot — before our own SEND completion is reaped and the tag released, so
    /// a conforming host can deliver the next command while all tags are busy.
    /// Park it and drain oldest-first as tags free (nvmet parks the same way on
    /// `rsp_wr_wait_list`); the old treat-as-fatal behavior tore down healthy
    /// queues under full-depth 64k bursts. Preallocated to the queue depth.
    parked: std::collections::VecDeque<(Sqe, Option<u32>)>,
    /// Write commands (tag claimed) whose pool lease could not be satisfied.
    /// The RDMA READ of the host data must land in the registered pool arena,
    /// so `lease_or_owned`'s private-heap fallback is unusable here; failing
    /// the command instead (the old behavior) returned DATA_XFER_ERROR with
    /// DNR — an instant EIO to the host under full-depth write bursts, since
    /// the pool is deliberately smaller than depth x MDTS. Defer instead
    /// (SPDK's pending_buf_queue shape) and retry front-only as completions
    /// release leases. Bounded by the slot count (each entry holds a tag).
    pool_wait: std::collections::VecDeque<(u16, Sqe, Option<u32>)>,
    /// Backstop ticks since start; rate-gates the keep-alive watchdog.
    watchdog_tick: u32,
}

// Capsule/CQE lengths are small compile-time constants and slot tags fit u16
// (sqsize <= MAX_QUEUE_ENTRIES); the casts here are provably lossless.
#[allow(clippy::cast_possible_truncation)]
impl RdmaQueue {
    /// Build the connection's verbs side on its PD/CQ/QP, over the slot engine
    /// and send list of `q`: register the pool arena and this struct's own
    /// buffers as MRs. The arena's io_uring fixed-buffer registration is
    /// `q`'s, not ours.
    fn new(
        q: &Queue<Sqe, RdmaResp>,
        pd: Arc<ProtectionDomain>,
        channel: Arc<CompletionChannel>,
        cq: Rc<GenericCompletionQueue>,
        qp: GenericQueuePair,
    ) -> io::Result<RdmaQueue> {
        let core = Rc::clone(q.core());
        let sqsize = core.sqsize;
        // Register the data pool arena as one MR: the local source of the RDMA
        // WRITEs of read data and the landing zone of the write-data READs.
        let (ptr, len) = core.slots.pool().arena();
        // SAFETY: the arena belongs to `core`, which the returned struct holds
        // in a field declared after `verbs` (and so after `_pool_mr`), so the
        // memory outlives the MR whichever of this struct and the `Queue` is
        // released first (or both leak). LocalWrite lets read handlers and
        // RDMA READs fill it.
        let pool_mr =
            unsafe { pd.reg_mr(ptr as usize, len, AccessFlags::LocalWrite) }.map_err(oerr)?;
        let pool_lkey = pool_mr.lkey();

        let nslots = u32::from(sqsize);
        let mut recv_buf = vec![0u8; sqsize as usize * CAPSULE_LEN];
        // SAFETY: recv_buf outlives recv_mr (both held in `Verbs`, the MR
        // first); the NIC writes received capsules into it.
        let recv_mr = unsafe {
            pd.reg_mr(
                recv_buf.as_mut_ptr() as usize,
                recv_buf.len(),
                AccessFlags::LocalWrite,
            )
        }
        .map_err(oerr)?;
        let mut resp_buf = vec![0u8; sqsize as usize * CQE_LEN];
        // SAFETY: resp_buf outlives resp_mr; a SEND source is locally read.
        let resp_mr = unsafe {
            pd.reg_mr(
                resp_buf.as_mut_ptr() as usize,
                resp_buf.len(),
                AccessFlags::none(),
            )
        }
        .map_err(oerr)?;
        let mut cdata_buf = vec![0u8; ICD_LEN];
        // SAFETY: cdata_buf outlives cdata_mr; the NIC writes the RDMA-READ data.
        let cdata_mr = unsafe {
            pd.reg_mr(
                cdata_buf.as_mut_ptr() as usize,
                cdata_buf.len(),
                AccessFlags::LocalWrite,
            )
        }
        .map_err(oerr)?;

        let wr = Rc::new(RdmaWrStats::default());
        // Report the RDMA WR counters under "wr" in GET_STATS; snapshotted on
        // this queue thread (via the mailbox), same as the core QueueStats.
        core.stats.set_transport(wr.clone());

        Ok(RdmaQueue {
            verbs: Verbs {
                qp,
                cq,
                channel,
                _pool_mr: pool_mr,
                pool_lkey,
                recv_mr,
                recv_buf,
                resp_mr,
                resp_buf,
                cdata_mr,
                cdata_buf,
            },
            core,
            nslots,
            inflight: vec![0u8; sqsize as usize],
            responses: Rc::clone(q.send()),
            pending_read: vec![Sqe::zeroed(); sqsize as usize],
            wr,
            read_batch: Vec::with_capacity(sqsize as usize),
            probe: Rc::new(ProbeShared::default()),
            parked: std::collections::VecDeque::with_capacity(sqsize as usize),
            pool_wait: std::collections::VecDeque::with_capacity(sqsize as usize),
            watchdog_tick: 0,
        })
    }

    fn recv_slice(&self, idx: u32) -> &[u8] {
        let off = idx as usize * CAPSULE_LEN;
        &self.verbs.recv_buf[off..off + CAPSULE_LEN]
    }

    /// (Re-)post the RECV for capsule buffer `idx`.
    fn post_recv(&mut self, idx: u32) -> io::Result<()> {
        let off = idx as usize * CAPSULE_LEN;
        let mut sge = ibv_sge {
            addr: self.verbs.recv_buf.as_ptr() as u64 + off as u64,
            length: CAPSULE_LEN as u32,
            lkey: self.verbs.recv_mr.lkey(),
        };
        let mut rwr = ibv_recv_wr {
            wr_id: WrId::new(WrKind::Recv, idx).encode(),
            next: std::ptr::null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
        };
        let mut bad: *mut ibv_recv_wr = std::ptr::null_mut();
        // Raw ibv_post_recv instead of sideway's PostRecvGuard: the guard heap-
        // allocates two Vecs per call, and this runs once per command on the
        // hot path (measured ~2.4% of a saturated io-thread — also a quiet
        // violation of the zero-steady-state-allocation invariant).
        // SAFETY: the QP is live; `rwr`/`sge` are valid across the call (the
        // provider copies them into the RQ before returning); the region is
        // registered (recv_mr) and stays valid — the NIC writes the next
        // capsule here.
        let rc = unsafe { ibv_post_recv(self.verbs.qp.qp().as_ptr(), &mut rwr, &mut bad) };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
        self.wr.recv.post();
        self.wr.recv_db.record(1);
        Ok(())
    }

    /// RDMA READ `len` bytes from the host's keyed-SGL region into `cdata_buf`
    /// (the fabrics Connect data, which on the admin queue is host-resident, not
    /// in-capsule). Completes with a `WrKind::Read` work completion.
    ///
    /// This shares the `WrId::new(WrKind::Read, _)` encoding with the write-data path's
    /// per-tag READs, with `0` in the low bits — but it is bootstrap-only and is
    /// awaited to completion in [`Self::await_bootstrap`] *before* the steady reap
    /// loop (and thus the `WrKind::Read => submit_pending` arm) exists, so the two
    /// never coexist and the shared low value is unambiguous.
    fn post_read_cdata(&mut self, src: &KeyedSgl, len: usize) -> io::Result<()> {
        let lkey = self.verbs.cdata_mr.lkey();
        let addr = self.verbs.cdata_buf.as_ptr() as u64;
        let mut g = self.verbs.qp.start_post_send();
        let h = g
            .construct_wr(
                WrId::new(WrKind::Read, 0).encode(),
                WorkRequestFlags::Signaled,
            )
            .setup_read(src.rkey, src.addr);
        // SAFETY: cdata_buf is registered (cdata_mr, LocalWrite) and lives in
        // `self.verbs`; len is clamped to its size by the caller.
        unsafe { h.setup_sge(lkey, addr, len as u32) };
        g.post().map_err(oerr)?;
        self.wr.sq_post(&self.wr.read);
        Ok(())
    }

    /// Post every write-command host-data READ collected in `read_batch` on ONE
    /// doorbell: for each command, one single-SGE RDMA READ **per contiguous
    /// pool run** of its lease (remote address advanced run by run), all
    /// constructed on a single guard and flushed with one `ibv_post_send`.
    /// Only the LAST run's READ is signaled, so the completion protocol is
    /// unchanged: one `WrKind::Read` per command → submit_pending (RC completes
    /// same-QP READs in order). Empties `read_batch` on success.
    ///
    /// Single-SGE on purpose, not just simplicity: rdma-core's rxe provider
    /// (≤ v61) computes a multi-SGE WR's total length as
    /// `num_sge × sge[0].length` (`wr_set_sge_list` never advances the list
    /// pointer), which inflates the wire RETH length of a fragmented lease's
    /// READ — the host responder then NAKs Remote Access and kills the QP
    /// (found by xfstests generic/113). Single-SGE WRs are immune on every
    /// provider, and the common unfragmented lease still posts exactly one WR.
    fn post_reads_batch(&mut self) -> io::Result<()> {
        if self.read_batch.is_empty() {
            return Ok(());
        }
        // Split-borrow so the send guard (&mut qp) coexists with the sge
        // construction reading from the slot pool.
        let RdmaQueue {
            verbs,
            core,
            wr: stats,
            read_batch,
            ..
        } = self;
        let pool_lkey = verbs.pool_lkey;
        let mut reads = 0u64;
        let mut g = verbs.qp.start_post_send();
        let mut sges = [ibv_sge {
            addr: 0,
            length: 0,
            lkey: 0,
        }; MAX_SEGS];
        for pr in read_batch.iter().copied() {
            let n = fill_sges(
                &core.slots.slot(pr.tag).data(),
                pr.len as usize,
                pool_lkey,
                &mut sges,
            );
            reads += post_sge_runs(
                &mut g,
                WrId::new(WrKind::Read, u32::from(pr.tag)).encode(),
                SgeOp::Read,
                pr.rkey,
                pr.addr,
                pool_lkey,
                &sges[..n],
            );
        }
        // One atomic ibv_post_send for the batch (extended guard's
        // ibv_wr_complete); a post error is fatal and tears the queue down, so
        // the not-yet-cleared read_batch residue is harmless.
        g.post().map_err(oerr)?;
        stats.read.post_n(reads);
        stats.doorbell();
        stats
            .read_db
            .record(usize::try_from(reads).unwrap_or(usize::MAX));
        read_batch.clear();
        Ok(())
    }

    /// Drain all currently-available completions as `(wr_id, status)` (raw
    /// `ibv_wc_status`, 0 = success) into the reused `out` buffer (cleared
    /// first), so the steady IO path allocates none.
    fn drain_into(&self, out: &mut Vec<(u64, u32)>) {
        out.clear();
        // Completions the park-probe already pulled off the CQ come first
        // (they are older than anything still queued).
        out.append(&mut self.probe.staged.borrow_mut());
        if let Ok(poller) = self.verbs.cq.start_poll() {
            for wc in poller {
                out.push((wc.wr_id(), wc.status()));
            }
        }
    }

    /// Decode and log a failed RDMA completion (non-flush): name the WR class
    /// and its tag, and surface any keyed-SGL target the tag stashed — the exact
    /// op the peer rejected (e.g. REM_ACCESS on a bad rkey/bounds), evidence that
    /// would otherwise vanish with the queue.
    fn log_completion_error(&self, id: u64, status: u32) {
        // Low bits regardless of class, for diagnostics on an (impossible)
        // undecodable id; `name()` gives "?" for an unknown class byte.
        let tag = (id & 0xffff_ffff) as usize;
        let kind = WrKind::from_id(id).map_or("?", WrKind::name);
        let sgl = self
            .pending_read
            .get(tag)
            .map(parse_keyed_sgl)
            .map(|s| (s.rkey, s.addr, s.len))
            .unwrap_or_default();
        tracing::warn!(
            qid = self.core.qid,
            qpn = self.verbs.qp.qp_number(),
            kind,
            tag,
            status,
            stashed_rkey = sgl.0,
            stashed_addr = format_args!("{:#x}", sgl.1),
            stashed_len = sgl.2,
            "rdma completion error; tearing queue down"
        );
    }

    /// Drain the CQ and dispatch each completion. Returns `Ok(true)` when a
    /// flushed completion is seen (peer gone → stop the reap loop), `Ok(false)`
    /// to keep going, `Err` on a fatal handler error. Reused by both the
    /// event-driven reap and the periodic backstop in [`Self::run`].
    fn process_cqes(
        &mut self,
        ctx: &Rc<ConnCtx<AnyBackend>>,
        comps: &mut Vec<(u64, u32)>,
    ) -> io::Result<bool> {
        self.drain_into(comps);
        if !comps.is_empty() {
            self.wr.poll_batches.set(self.wr.poll_batches.get() + 1);
            self.wr.poll.record(comps.len());
        }
        // `comps` is a local buffer (disjoint from `self`), so iterating it while
        // calling `&mut self` handlers is sound.
        for &(id, status) in comps.iter() {
            if status != WorkCompletionStatus::Success as u32 {
                // Not just a teardown flush? Decode the WR before stopping: a
                // non-flush error names the exact op the peer rejected (e.g.
                // REM_ACCESS = our READ/WRITE hit a bad rkey/bounds at the
                // host) — evidence that would otherwise vanish with the queue.
                if status != WorkCompletionStatus::WorkRequestFlushedError as u32 {
                    self.log_completion_error(id, status);
                }
                // Peer gone (flush) or QP now in error: stop the reap loop.
                return Ok(true);
            }
            let Some(WrId { kind, low }) = WrId::decode(id) else {
                // Every wr_id is one we posted; an undecodable class is a bug,
                // not a wire event, so skip it rather than mis-dispatching.
                continue;
            };
            match kind {
                WrKind::Recv => {
                    self.wr.recv.complete();
                    self.handle_recv(ctx, low)?;
                }
                // A write-data RDMA READ finished: the slot is filled, so submit
                // it to wake its slot task.
                WrKind::Read => {
                    self.wr.read.complete();
                    self.submit_pending(low as u16);
                }
                // Response WRs: the CQE SEND, and the read-data WRITE before it.
                WrKind::Send | WrKind::Write => {
                    self.service_response(kind, low);
                }
            }
        }
        self.drain_deferred(ctx)?;
        Ok(false)
    }

    /// After a CQ poll, run the deferred-work drains its completions may have
    /// unblocked: retry pool-deferred write stages (leases freed), un-park
    /// commands (tags freed), then flush this poll's collected host-data READs
    /// on one doorbell.
    fn drain_deferred(&mut self, ctx: &Rc<ConnCtx<AnyBackend>>) -> io::Result<()> {
        // Pool leases freed by this poll's response completions un-block
        // deferred write stages, oldest first (head-of-line, like SPDK's
        // pending queues — a big front request is not starved by smaller
        // later ones). Before the parked drain so freed pages go to commands
        // that already hold tags.
        while let Some(&(tag, sqe, inline_idx)) = self.pool_wait.front() {
            let staged = match inline_idx {
                Some(idx) => {
                    let (off, len) = parse_inline_sgl(&sqe);
                    // Bounds were validated before parking.
                    self.try_stage_inline(tag, sqe, idx, off as usize, len)?
                }
                None => self.try_stage_write(tag, sqe, staged_len(&sqe)),
            };
            if !staged {
                break;
            }
            self.pool_wait.pop_front();
        }
        // Tags freed by this poll's response completions un-park waiting
        // commands (oldest first) — before the read-batch flush so a parked
        // write command's host-data READ rides the same doorbell.
        while !self.parked.is_empty() {
            let Some(tag) = self.core.claim_tag() else {
                break;
            };
            let (sqe, inline_idx) = self.parked.pop_front().expect("parked is non-empty");
            self.route_cmd(ctx, tag, sqe, inline_idx)?;
        }
        // Flush the write-command host-data READs `handle_recv` collected from
        // this poll's RECV batch — all on one doorbell.
        self.post_reads_batch()?;
        Ok(())
    }

    /// Keep-alive / controller-liveness watchdog, run on the backstop cadence
    /// (checked every 2nd tick ≈ 2 s). The RDMA path has no socket death to
    /// unwind a vanished host, so without this a dead host leaks every QP it
    /// had (observed: an aborted connect left 17 QPs in RTS). Returns `true`
    /// when the queue must tear down:
    ///  - admin queue: the host has been silent past KATO×2 + grace — mirrors
    ///    nvmet's keep-alive timer and the TCP path's watchdog (`last_heard`
    ///    is bumped by every dispatched command; kato 0 = disabled, e.g. a
    ///    persistent discovery controller);
    ///  - IO queue: its controller is gone from the registry (the admin
    ///    queue's teardown removed it), so it follows the controller down.
    fn watchdog(&mut self, ctx: &Rc<ConnCtx<AnyBackend>>) -> bool {
        self.watchdog_tick = self.watchdog_tick.wrapping_add(1);
        if !self.watchdog_tick.is_multiple_of(2) {
            return false;
        }
        match &ctx.role {
            Role::Admin(admin) => {
                if let Some(silent) = admin.keepalive_expired() {
                    tracing::info!(
                        cntlid = admin.cntlid.get(),
                        silent_ms = silent,
                        "nvme-rdma: keep-alive expired; tearing down controller"
                    );
                    return true;
                }
            }
            Role::Io(io) => {
                let cntlid = io.cntlid.get();
                if cntlid != 0 && !ctx.registry.contains(cntlid) {
                    tracing::info!(
                        cntlid,
                        qid = self.core.qid,
                        "nvme-rdma: controller gone; tearing down io queue"
                    );
                    return true;
                }
            }
        }
        false
    }

    /// On a response WR (WRITE/SEND) completion, decrement the tag's in-flight
    /// count and release the slot once both its responses have completed.
    fn on_response_done(&mut self, tag: u32) {
        let n = &mut self.inflight[tag as usize];
        if *n == 0 {
            // A completion with nothing in flight: releasing now could hand
            // the slot to a new command while the NIC still reads it.
            let found = self.core.slots.slot(tag as u16).state();
            self.core.slots.poison(Violation {
                tag: tag as u16,
                op: "rdma response completion",
                found,
            });
            return;
        }
        *n -= 1;
        if *n == 0 {
            self.core.slots.release_tag(tag as u16);
        }
    }

    /// Service a response-WR completion — the CQE SEND, or the read-data RDMA
    /// WRITE that precedes it — counting it and dropping the tag's in-flight
    /// response count (releasing the slot at 0). Returns `true` if `kind` was a
    /// response WR; `false` (a no-op) for RECV/READ.
    fn service_response(&mut self, kind: WrKind, low: u32) -> bool {
        match kind {
            WrKind::Send => self.wr.send.complete(),
            WrKind::Write => self.wr.write.complete(),
            WrKind::Recv | WrKind::Read => return false,
        }
        self.on_response_done(low);
        true
    }

    /// Bootstrap-only: park on the completion channel until a completion of
    /// `kind` (`WrKind::Recv` for the Connect capsule, `WrKind::Read` for its
    /// keyed-SGL connect data) arrives, returning its low bits (the recv buffer
    /// index). The queue has not started yet, so no response WR is in flight;
    /// any other completion is skipped. The reap loop takes over once
    /// [`Self::bootstrap`] returns.
    async fn await_bootstrap(&mut self, kind: WrKind) -> io::Result<u32> {
        // One Connect per queue, so this one-time buffer is fine.
        let mut comps: Vec<(u64, u32)> = Vec::with_capacity(8);
        loop {
            crate::cq::wait(&self.verbs.channel, &self.verbs.cq).await?;
            self.drain_into(&mut comps);
            for &(id, status) in &comps {
                if status != WorkCompletionStatus::Success as u32 {
                    return Err(io::Error::other(format!(
                        "RDMA completion error at bootstrap (status {status})"
                    )));
                }
                let Some(WrId { kind: k, low }) = WrId::decode(id) else {
                    continue;
                };
                if k == kind {
                    match kind {
                        WrKind::Recv => &self.wr.recv,
                        _ => &self.wr.read,
                    }
                    .complete();
                    return Ok(low);
                }
            }
        }
    }

    /// Take a command capsule at buffer `idx`, re-arm its RECV, claim a slot, and
    /// route it. A host-to-controller-data command (IO write / DSM) leases a pool
    /// buffer and RDMA-READs the host's keyed-SGL data into it; the slot is
    /// submitted — waking its slot task to dispatch — only when that READ
    /// completes (`WrKind::Read` → [`Self::submit_pending`]). Everything else submits
    /// at once. Commands the transport cannot satisfy are failed without dispatch.
    fn handle_recv(&mut self, ctx: &Rc<ConnCtx<AnyBackend>>, idx: u32) -> io::Result<()> {
        let sqe = Sqe::read_from_bytes(&self.recv_slice(idx)[..SQE_LEN])
            .map_err(|_| io::Error::other("short command capsule"))?;
        // The capsule buffer is free once the SQE is parsed — re-arm it NOW,
        // one doorbell per capsule. Deferring reposts to the cycle tail (to
        // chain them on one doorbell, SPDK-style) was tried and REVERTED: a
        // reproducible 168k-vs-174k (-3.4%) on 4k randwrite qd128, mlx5 +
        // null_blk, four runs each. NOT an RNR problem (host-side
        // rnr_nak_retry_err delta was 0 under both builds — the ring never
        // went empty); the mechanism is unestablished, plausibly the later
        // repost delaying the host's next capsule down a zero-slack pipeline.
        // nvmet also re-posts per op (before each response, rdma.c); SPDK
        // batches but couples each requeue to its own request's response and
        // flushes recvs before sends — if batching is ever retried, start
        // from that shape plus explicit ring slack, and A/B with recv/db.
        //
        // Exception: a write whose payload is IN the capsule (non-keyed SGL)
        // must hold its buffer until the payload is copied into the pool
        // lease — `try_stage_inline` re-posts it then. Holding is safe for
        // the ring: the command has no response yet, so the host cannot send
        // a replacement capsule for its slot (nvmet holds its recv through
        // processing for the same reason).
        let inline_idx = (host_data_in(matches!(ctx.role, Role::Io(_)), sqe.opcode)
            && sqe.as_bytes()[SGL_TYPE_OFFSET] >> 4 != KEYED_SGL_TYPE_HI)
            .then_some(idx);
        if inline_idx.is_none() {
            self.post_recv(idx)?;
        }
        let Some(tag) = self.core.claim_tag() else {
            // All tags held: park, don't kill (see the `parked` field). A host
            // can only overrun the parking lot by exceeding the negotiated
            // queue depth outright — that stays fatal.
            if self.parked.len() >= self.nslots as usize {
                return Err(io::Error::other(
                    "command overflow: host exceeded negotiated queue depth",
                ));
            }
            self.parked.push_back((sqe, inline_idx));
            return Ok(());
        };
        self.route_cmd(ctx, tag, sqe, inline_idx)
    }

    /// Route a claimed command: submit it to its slot task, or (host-data-in)
    /// lease a pool buffer and post the host-data RDMA READ first. Split from
    /// [`Self::handle_recv`] so parked commands re-enter here when a tag frees.
    fn route_cmd(
        &mut self,
        ctx: &Rc<ConnCtx<AnyBackend>>,
        tag: u16,
        sqe: Sqe,
        inline_idx: Option<u32>,
    ) -> io::Result<()> {
        if !host_data_in(matches!(ctx.role, Role::Io(_)), sqe.opcode) {
            self.core.submit(tag, sqe);
            return Ok(());
        }

        if let Some(idx) = inline_idx {
            // In-capsule write data (IOCCSZ advertises one page): the payload
            // is in the capsule buffer at `idx`, which handle_recv left
            // un-reposted for us. Anything other than a data-block/offset
            // descriptor within the in-capsule bounds is rejected (mirrors
            // nvmet_rdma_map_sgl_inline); the reject paths re-post the recv
            // since the payload is not used.
            let (off, len) = parse_inline_sgl(&sqe);
            if sqe.as_bytes()[SGL_TYPE_OFFSET] != INLINE_SGL_TYPE {
                self.fail_recv(ctx, tag, &sqe, status::SGL_INVALID_TYPE | status::DNR);
                return self.post_recv(idx);
            }
            if len == 0 || off.saturating_add(len as u64) > ICD_LEN as u64 {
                self.fail_recv(ctx, tag, &sqe, status::DATA_SGL_LEN_INVALID | status::DNR);
                return self.post_recv(idx);
            }
            if !self.try_stage_inline(tag, sqe, idx, off as usize, len)? {
                self.pool_wait.push_back((tag, sqe, Some(idx)));
            }
            return Ok(());
        }

        let len = staged_len(&sqe);
        if len == 0 {
            self.fail_recv(ctx, tag, &sqe, status::DATA_SGL_LEN_INVALID | status::DNR);
            return Ok(());
        }
        if !self.try_stage_write(tag, sqe, len) {
            // Pool momentarily full: the lease must come from the registered
            // arena (it is the RDMA READ's local target), so defer — do NOT
            // fail. Retried by the reap loop as completions release leases
            // (see `pool_wait`).
            self.pool_wait.push_back((tag, sqe, None));
        }
        Ok(())
    }

    /// Stage an in-capsule write: lease the pool buffer, copy the payload out
    /// of the capsule, submit the slot (the data is already here — no RDMA
    /// READ), and re-post the capsule RECV its caller held back. `false` when
    /// the pool cannot satisfy the lease right now — the caller parks the
    /// command on `pool_wait` (capsule still held) and the reap loop retries.
    fn try_stage_inline(
        &mut self,
        tag: u16,
        sqe: Sqe,
        idx: u32,
        off: usize,
        len: usize,
    ) -> io::Result<bool> {
        if !self.core.slots.try_lease(tag, len) {
            return Ok(false);
        }
        let slot = self.core.slots.slot(tag);
        slot.set_data_len(len as u32);
        // Copy the payload from the capsule into the lease's segments. ~100 ns
        // for a 4k page — three orders cheaper than the RDMA READ round trip
        // it replaces.
        let src = &self.recv_slice(idx)[SQE_LEN + off..SQE_LEN + off + len];
        let mut copied = 0usize;
        for seg in slot.data().segs() {
            if copied == len {
                break;
            }
            let take = (len - copied).min(seg.len);
            // SAFETY: `seg` is a live pool-lease segment owned by this slot
            // (leased just above, released only after the response completes);
            // `src` is the registered capsule buffer, disjoint from the pool.
            unsafe {
                std::ptr::copy_nonoverlapping(src.as_ptr().add(copied), seg.ptr, take);
            }
            copied += take;
        }
        self.core.submit(tag, sqe);
        self.post_recv(idx)?;
        Ok(true)
    }

    /// Stage a validated write command: lease its pool buffer, stash the SQE,
    /// and queue the host-data RDMA READ. `false` (nothing staged) when the
    /// pool cannot satisfy the lease right now — the caller parks the command
    /// on `pool_wait` and the reap loop retries it as leases free.
    fn try_stage_write(&mut self, tag: u16, sqe: Sqe, len: usize) -> bool {
        if !self.core.slots.try_lease(tag, len) {
            return false;
        }
        // io::write/dsm check `data_len()` (the *received* length), so set it
        // to the SGL-advertised length the RDMA READ will fill.
        self.core.slots.slot(tag).set_data_len(len as u32);
        // Stash the SQE and defer the host-data RDMA READ into read_batch, so all
        // of this CQ poll's write-command reads flush on one doorbell; the slot
        // is submitted when the READ completes (`WrKind::Read` → submit_pending).
        let sgl = parse_keyed_sgl(&sqe);
        self.pending_read[tag as usize] = sqe;
        self.read_batch.push(PendingRead {
            tag,
            len: len as u32,
            rkey: sgl.rkey,
            addr: sgl.addr,
        });
        true
    }

    /// Submit a deferred write command once its host-data RDMA READ completed —
    /// the slot is now filled, so its slot task can dispatch.
    fn submit_pending(&self, tag: u16) {
        self.core.submit(tag, self.pending_read[tag as usize]);
    }

    /// Fail a still-`Receiving` command without dispatching it (the slot task
    /// never sees it): step the slot to `Responding` and queue an error CQE.
    fn fail_recv(&self, ctx: &Rc<ConnCtx<AnyBackend>>, tag: u16, sqe: &Sqe, status: u16) {
        if !self.core.slots.respond_receiving(tag) {
            return;
        }
        let cqe = ctx.cqe(0, sqe.cid.get(), status);
        self.responses.push(RdmaResp {
            tag,
            cmd: *sqe,
            outcome: Outcome::status(cqe),
        });
    }

    /// Post every finished response in `batch` on ONE doorbell: for each, the
    /// read-data RDMA WRITE (if any) then the CQE SEND, all constructed on a
    /// single send guard and flushed with one `ibv_post_send`. Extends B1's
    /// per-command WRITE+SEND chain across all responses drained in one reactor
    /// wake — N responses collapse from up to 2N doorbells to one. Each WR still
    /// completes separately and decrements its tag's `inflight` (set here to 1
    /// for a bare CQE, 2 when a read-data WRITE precedes it).
    fn post_responses_batch(&mut self, batch: &[RdmaResp]) -> io::Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        // Split `self` into disjoint field borrows: the send guard borrows
        // `&mut qp`, while CQE staging (`resp_buf`) and sge construction
        // (`core`/`pool_lkey`) touch other fields concurrently.
        let RdmaQueue {
            verbs,
            core,
            inflight,
            wr: stats,
            ..
        } = self;
        let Verbs {
            qp,
            resp_buf,
            resp_mr,
            pool_lkey,
            ..
        } = verbs;
        let resp_lkey = resp_mr.lkey();
        let pool_lkey = *pool_lkey;
        let mut writes = 0u64;
        let mut sends = 0u64;
        let qp_ex = qp_ex_of(qp)?;
        let mut g = qp.start_post_send();
        let mut sges = [ibv_sge {
            addr: 0,
            length: 0,
            lkey: 0,
        }; MAX_SEGS];
        for resp in batch {
            let tag = resp.tag;
            if inflight[tag as usize] != 0 {
                // A response is already in flight for this tag: posting a
                // second would let the first SEND completion release the slot
                // under the second. Refuse it and poison the queue.
                core.slots.poison(Violation {
                    tag,
                    op: "rdma response post",
                    found: core.slots.slot(tag).state(),
                });
                continue;
            }
            let mut pending = 1u8;
            if resp.outcome.data_len > 0 {
                let n = fill_sges(
                    &core.slots.slot(tag).data(),
                    resp.outcome.data_len as usize,
                    pool_lkey,
                    &mut sges,
                );
                let dst = parse_keyed_sgl(&resp.cmd);
                // One single-SGE WRITE per contiguous pool run (the rxe
                // multi-SGE-length workaround; see `post_sge_runs`).
                writes += post_sge_runs(
                    &mut g,
                    WrId::new(WrKind::Write, u32::from(tag)).encode(),
                    SgeOp::Write,
                    dst.rkey,
                    dst.addr,
                    pool_lkey,
                    &sges[..n],
                );
                pending = 2;
            }
            let off = tag as usize * CQE_LEN;
            resp_buf[off..off + CQE_LEN].copy_from_slice(resp.outcome.cqe.as_bytes());
            let cqe_addr = resp_buf.as_ptr() as u64 + off as u64;
            // Solicited: the host's nvme-rdma CQ is armed for solicited events
            // only, so the response CQE SEND must set IBV_SEND_SOLICITED or the
            // host never takes a completion interrupt — it sleeps with the CQE
            // unreaped and the IO hangs (mirrors nvmet-rdma, which marks its
            // responses solicited).
            let ws = g.construct_wr(
                WrId::new(WrKind::Send, u32::from(tag)).encode(),
                WorkRequestFlags::Signaled | WorkRequestFlags::Solicited,
            );
            match invalidate_rkey_for(&resp.cmd) {
                // SAFETY: guard live on this (extended) QP, wr id/flags set just
                // above; the staging region is registered and stays valid until
                // the SEND completes (tag not released until then).
                Some(rkey) => unsafe {
                    wr_send_with_inv(qp_ex, rkey, resp_lkey, cqe_addr, CQE_LEN as u32)
                },
                None => {
                    let hs = ws.setup_send();
                    // SAFETY: staging region registered + valid as above.
                    unsafe { hs.setup_sge(resp_lkey, cqe_addr, CQE_LEN as u32) };
                }
            }
            sends += 1;
            inflight[tag as usize] = pending;
        }
        // One atomic ibv_post_send for the whole batch (extended guard's
        // ibv_wr_complete): all WRs post or none do, so no partial batch can
        // generate stray completions. `inflight[tag]` was set in the loop above;
        // on a post error it stays non-zero with no completion to clear it, but
        // that is harmless — a post error is fatal and tears the queue down,
        // discarding the residue. The stats below run only on the Ok path.
        if writes + sends == 0 {
            // Every response was refused above; nothing to flush (the guard
            // aborts on drop).
            return Ok(());
        }
        g.post().map_err(oerr)?;
        stats.write.post_n(writes);
        stats.send.post_n(sends);
        stats.doorbell();
        stats
            .resp_db
            .record(usize::try_from(writes + sends).unwrap_or(usize::MAX));
        Ok(())
    }

    /// Receive the first capsule, the fabrics Connect, and its connect data,
    /// then re-arm the capsule's RECV. Verbs only: nothing is dispatched. The
    /// queue starts afterwards, and the Connect runs through the slot pipeline
    /// as its first command.
    ///
    /// The connect data lands two ways depending on the queue: the **admin**
    /// queue's host sends it via a keyed SGL (host-resident), so we RDMA READ it
    /// into `cdata_buf`; an **IO** queue's host sends it inline (in-capsule).
    /// [`parse_connect`] branches on the SGL descriptor type byte.
    async fn bootstrap(&mut self) -> io::Result<(Sqe, Box<ConnectData>)> {
        let idx = self.await_bootstrap(WrKind::Recv).await?;
        let (sqe, source) = parse_connect(self.recv_slice(idx))?;
        self.post_recv(idx)?;

        let connect_data = match source {
            ConnectSource::Inline(cd) => cd,
            ConnectSource::Keyed { rkey, addr, len } => {
                // Keyed SGL: RDMA READ the host-resident connect data, then parse it.
                let sgl = KeyedSgl { addr, len, rkey };
                self.post_read_cdata(&sgl, len as usize)?;
                self.await_bootstrap(WrKind::Read).await?;
                Box::new(
                    ConnectData::read_from_bytes(&self.verbs.cdata_buf[..size_of::<ConnectData>()])
                        .map_err(|_| io::Error::other("short connect data"))?,
                )
            }
        };
        Ok((sqe, connect_data))
    }

    /// The QP number to hand back to the host in the CM accept reply.
    pub fn qp_number(&self) -> u32 {
        self.verbs.qp.qp_number()
    }

    /// Move the QP to the error state. This only signals; nothing is freed.
    /// The NIC flushes every posted WR and stops touching this queue's
    /// buffers, and the host's next send is never acknowledged, so the host
    /// sees the queue fail, as it does when the QP is destroyed. Idempotent; a
    /// failure is only logged, since the QP is being torn down either way.
    fn halt(&mut self) {
        // SAFETY: an all-zero `ibv_qp_attr` is a valid value (plain C data);
        // only `qp_state` is read, per the mask below.
        let mut attr: ibv_qp_attr = unsafe { std::mem::zeroed() };
        attr.qp_state = ibv_qp_state::IBV_QPS_ERR;
        let mask = i32::try_from(ibv_qp_attr_mask::IBV_QP_STATE.0).unwrap_or(1);
        // SAFETY: the QP is live (owned by `self`); `ibv_modify_qp` reads
        // `attr` during the call only. Raw rather than sideway's `modify`,
        // whose error path can panic, since this also runs from a `Drop`
        // during unwinding.
        let rc = unsafe { ibv_modify_qp(self.verbs.qp.qp().as_ptr(), &mut attr, mask) };
        if rc != 0 {
            tracing::debug!(
                qid = self.core.qid,
                rc,
                "nvme-rdma: moving the QP to the error state failed"
            );
        }
    }

    /// Post all RECV WRs and arm the CQ. Must be called once, after the QP is at
    /// least INIT and *before* `accept` (so the host's first capsule, which it
    /// may send the instant the connection establishes, is never dropped — the
    /// kernel `nvmet-rdma` posts its RECVs before accepting too).
    pub fn prime(&mut self) -> io::Result<()> {
        for idx in 0..self.nslots {
            self.post_recv(idx)?;
        }
        crate::cq::arm(&self.verbs.cq)
    }

    /// Reactor park-probe: drain this queue's CQ at the reactor's sleep
    /// point — under load completions are reaped with no comp-channel
    /// event, no read(2) and no poll round-trip per batch (measured ~16%
    /// of a saturated io-thread). Going to sleep, the probe arms the CQ
    /// and race-drains once (arm-before-drain), so the sleep always has a
    /// wake source; while awake it never arms, so no events are generated.
    /// The probe only stages + wakes; processing stays in this loop.
    ///
    /// `poll` selects poll mode (see the caller): with it set, the probe spins
    /// while IO is in flight instead of sleeping. The returned guard removes
    /// the probe when dropped.
    fn install_park_probe(&self, poll: bool) -> io::Result<ParkProbe> {
        let shared = Rc::clone(&self.probe);
        let cq = Rc::clone(&self.verbs.cq);
        let last_active = Rc::new(std::cell::Cell::new(std::time::Instant::now()));
        let spin_core = Rc::clone(&self.core);
        let spin_last = Rc::clone(&last_active);
        let spin = poll.then(|| {
            Box::new(move || !spin_core.slots.idle() || spin_last.get().elapsed() < SPIN_GRACE)
                as Box<dyn Fn() -> bool>
        });
        let probe_core = Rc::clone(&self.core);
        ioutgt_uring::add_park_probe(
            Box::new(move || {
                let mut staged = shared.staged.borrow_mut();
                let drain = |staged: &mut Vec<(u64, u32)>| {
                    if let Ok(poller) = cq.start_poll() {
                        for wc in poller {
                            staged.push((wc.wr_id(), wc.status()));
                        }
                    }
                };
                drain(&mut staged);
                if poll && !staged.is_empty() {
                    last_active.set(std::time::Instant::now());
                }
                // Arm whenever this pass may end in a sleep: event mode
                // always; poll mode whenever the queue is idle — deliberately
                // IGNORING the spin grace here. The spin predicate is
                // re-evaluated after this probe with a later timestamp, so
                // gating the arm on the same grace check could disagree
                // across the 200 us boundary and let the pass sleep with the
                // CQ unarmed (a ~1 s backstop stall on the next capsule —
                // review finding). Arming strictly more often than the
                // predicate sleeps closes the race; the cost is at most one
                // spurious comp event per idle transition while grace-
                // spinning, which the fd poll simply drains.
                if staged.is_empty() && (!poll || probe_core.slots.idle()) {
                    // Nothing pending: arm so a completion during the coming
                    // sleep raises an event for the multishot poll, then
                    // re-check the race window.
                    if crate::cq::arm(&cq).is_err() {
                        return true; // never sleep on a broken CQ
                    }
                    drain(&mut staged);
                }
                if !staged.is_empty() {
                    if let Some(w) = shared.waker.borrow_mut().take() {
                        w.wake();
                    }
                    true
                } else {
                    false
                }
            }),
            spin,
        )
        .map(ParkProbe)
    }

    /// One backstop-timer tick: re-arm the CQ, drain any completion whose
    /// comp-channel event was lost, re-arm the timer, and — on a healthy poll —
    /// run the keep-alive watchdog. Returns the reap-loop step (`Ok(true)` =
    /// tear down). Split out of the `reap` select arm so the fallible steps can
    /// use `?` here: the arm itself stays `?`-free, so every exit leaves through
    /// the loop's `break` and its violation check, and forwards to this helper,
    /// letting the result flow through `step`. See the backstop arm for the
    /// missed-events rationale. On the `?` error paths the timer is left unreset,
    /// which is harmless — an error breaks the reap loop, which drops it.
    fn backstop_tick(
        &mut self,
        ctx: &Rc<ConnCtx<AnyBackend>>,
        comps: &mut Vec<(u64, u32)>,
        mut backstop: std::pin::Pin<&mut ioutgt_uring::ops::Sleep>,
    ) -> io::Result<bool> {
        crate::cq::arm(&self.verbs.cq)?;
        let stop = self.process_cqes(ctx, comps)?;
        // Reset the persistent timer only after firing (a busy select! cannot
        // starve it, since it is not rebuilt every wake).
        backstop.set(ioutgt_uring::ops::sleep(BACKSTOP)?);
        // Piggyback the keep-alive / controller-liveness watchdog on the backstop
        // cadence (see [`Self::watchdog`]); skip it on a peer-gone poll.
        if stop {
            Ok(true)
        } else {
            Ok(self.watchdog(ctx))
        }
    }

    /// The reap loop: process capsules, completions and finished responses
    /// until the QP errors (peer disconnect), `stop` fires (CM Disconnected),
    /// the watchdog trips, the queue is poisoned, or a fatal error. It frees
    /// nothing: the caller tears down whatever ended it. The park probe it
    /// installs is removed on every exit, a dropped future's included.
    ///
    /// `poll` selects poll mode (`--poll`, IO queues only; see
    /// [`Self::install_park_probe`]).
    async fn reap(
        &mut self,
        ctx: &Rc<ConnCtx<AnyBackend>>,
        stop: &Notify,
        poll: bool,
    ) -> io::Result<()> {
        let responses = Rc::clone(&self.responses);
        // Reused across iterations: the steady IO path allocates nothing.
        let mut comps: Vec<(u64, u32)> = Vec::with_capacity(64);
        // Drained-response batch, posted on one doorbell; reused, so no steady alloc.
        let mut resp_batch: Vec<RdmaResp> = Vec::with_capacity(self.nslots as usize);
        // Persistent multishot poll on the comp-channel fd: one SQE, a CQE per
        // readiness edge (IORING_POLL_ADD_MULTI). Registered once, so the reap arm
        // never re-arms a one-shot poll every wake — no drop/re-submit churn.
        let mut comp_poll = ioutgt_uring::ops::poll_add_multi(
            std::os::fd::AsRawFd::as_raw_fd(&self.verbs.channel),
            crate::cq::pollin(),
        )?;
        // Persistent backstop timer. A completion whose comp-channel notification
        // was lost (userspace ibverbs has no IB_CQ_REPORT_MISSED_EVENTS) sits in
        // the CQ with no fd event, so the multishot poll never fires for it; this
        // defensively re-arms + re-drains the CQ. Created ONCE and reset only when
        // it fires, so a busy select! cannot starve it — the previous per-iteration
        // `sleep` rebuilt its timer op every wake and never survived to elapse
        // under load, which is exactly how a stranded completion wedged the queue.
        let mut backstop = std::pin::pin!(ioutgt_uring::ops::sleep(BACKSTOP)?);
        // The probe polls the CQ from the reactor; the guard removes it when
        // this function returns or its future is dropped, before the caller can
        // tear down anything it touches.
        let _probe = self.install_park_probe(poll)?;
        // Reap until peer-gone (a flushed completion), a CM Disconnected (`stop`),
        // or a fatal error. Each select arm yields Ok(false) to keep going,
        // Ok(true) to stop, or Err for a fatal error.
        let result: io::Result<()> = loop {
            let step: io::Result<bool> = tokio::select! {
                ev = comp_poll.next() => match ev {
                    // Multishot ended (fd closed/cancelled): peer gone, tear down.
                    None => Ok(true),
                    Some(Err(e)) => Err(e),
                    // Acknowledge without re-arming: the park-probe arms the
                    // CQ exactly when the thread goes to sleep, so an event
                    // (and its read(2)) happens at most once per idle
                    // transition instead of once per completion batch.
                    Some(Ok(revents)) => match crate::cq::acknowledge(revents, &self.verbs.channel, &self.verbs.cq) {
                        Err(e) => Err(e),
                        Ok(()) => self.process_cqes(ctx, &mut comps),
                    },
                },
                // The park-probe staged completions while we were between
                // wakes: process them (drain_into consumes `staged` first).
                () = self.probe.staged_ready() => self.process_cqes(ctx, &mut comps),
                Some(resp) = responses.next() => {
                    // Collect this wake's response and any siblings, then post
                    // them all on one doorbell. The first push wakes this task
                    // before its sibling slot tasks (woken by the same
                    // completion batch) have run, so yield once to let them
                    // dispatch and push before collecting — without it ~95% of
                    // response doorbells carry a single SEND (stat batch row).
                    resp_batch.clear();
                    resp_batch.push(resp);
                    tokio::task::yield_now().await;
                    while let Some(rr) = responses.try_next() {
                        resp_batch.push(rr);
                    }
                    self.post_responses_batch(&resp_batch).map(|()| false)
                }
                // CM Disconnected for this connection (the QP isn't cm_id-bound,
                // so this is the only prompt teardown signal).
                () = stop.notified() => Ok(true),
                // Backstop re-drain (persistent timer, above). The multishot reap
                // arm only fires on a comp-channel event; userspace ibverbs has no
                // `IB_CQ_REPORT_MISSED_EVENTS`, so a completion that races the
                // re-arm can be left in the CQ with no event delivered, and the
                // reactor's `PARK_SAFETY` only re-checks io_uring (not the RDMA
                // CQ) — which wedges the queue under sustained load. This timer
                // fires every `BACKSTOP` regardless (it is reset only after firing,
                // so a busy select! cannot starve it) and re-arms + re-drains, so a
                // stranded completion is recovered within one interval (the
                // userspace analog of nvmet-rdma's missed-events re-poll).
                // NB: no `?` in this arm — errors flow through `step`, so every
                // exit passes the violation check below.
                res = backstop.as_mut() => match res {
                    Ok(()) => self.backstop_tick(ctx, &mut comps, backstop.as_mut()),
                    Err(e) => Err(e),
                }
            };
            match step {
                Ok(false) => {
                    // Logged once after the loop; `Ok` so the transport does
                    // not log it again as a queue error.
                    if self.core.slots.violation().is_some() {
                        break Ok(());
                    }
                }
                Ok(true) => break Ok(()),
                Err(e) => break Err(e),
            }
        };

        if let Some(v) = self.core.slots.violation() {
            tracing::error!(
                qid = self.core.qid,
                ?v,
                "slot lifecycle violation; closing connection"
            );
        }
        result
    }
}

/// A registered reactor park probe, removed when dropped.
struct ParkProbe(u64);

impl Drop for ParkProbe {
    fn drop(&mut self) {
        ioutgt_uring::remove_park_probe(self.0);
    }
}

/// Build the per-connection RDMA resources on the cm_id's *own* device context
/// (the QP must live on the exact `ibv_context` the connection landed on): a
/// non-blocking completion channel + a CQ bound to it (so completions are reaped
/// reactor-driven, [`crate::cq`]), a fresh PD, and an RC QP sized for `sqsize`
/// in-flight commands (one RECV + up to a WRITE and a SEND each).
#[allow(clippy::type_complexity)]
fn build_conn_resources(
    ctx: &Arc<DeviceContext>,
    sqsize: u16,
    qid: u16,
    pool_bytes: usize,
) -> io::Result<(
    Arc<ProtectionDomain>,
    Arc<CompletionChannel>,
    GenericCompletionQueue,
    GenericQueuePair,
)> {
    let channel = ctx.create_comp_channel().map_err(oerr)?;
    channel.set_nonblocking(true)?;
    // Data WRs are single-SGE, one per contiguous pool run (see
    // `post_reads_batch`), so the in-flight WR bound follows from the POOL,
    // not the queue depth: every run holds ≥1 pool grain, so live runs across
    // all leases ≤ pool grains — reads and response-writes each bounded by
    // that, plus one response SEND per slot. Clamped for absurd pool sizes.
    let (sq_wrs, depth) = wr_budget(sqsize, pool_bytes);
    // Flushed WRs report completions even when unsignaled, so the CQ must
    // cover the whole SQ + RQ or a teardown flush overruns it.
    // Spread queues across completion vectors (admin on 0, IO queues on 1, 2,
    // …) like nvmet-rdma (`comp_vector = idx % num_comp_vectors`). Sharing one
    // vector funnels every queue's CQ interrupts through a single MSI-X
    // EQ/CPU, so under sustained IO load the admin queue's keep-alive event is
    // starved behind the IO completions and the host times the controller out.
    // Devices with few vectors (rxe has one) reject a high index, so fall back
    // to vector 0.
    let make_cq = |vector: u32| {
        let mut cqb = ctx.create_cq_builder();
        cqb.setup_cqe(depth).setup_comp_channel(&channel, vector);
        cqb.build_ex()
    };
    let cq_ex = match make_cq(u32::from(qid)) {
        Ok(cq) => cq,
        Err(_) => make_cq(0).map_err(oerr)?,
    };
    let cq = GenericCompletionQueue::from(cq_ex);

    let pd = ctx.alloc_pd().map_err(oerr)?;
    let mut b = pd.create_qp_builder();
    b.setup_max_send_wr(sq_wrs)
        .setup_max_recv_wr(u32::from(sqsize) + 8)
        // One SGE per send WR: every data transfer is a single-SGE WR — one
        // RDMA READ/WRITE per contiguous pool run (see `post_sge_runs`) — and
        // the CQE SEND carries one sge. A larger cap (this was `MAX_SEGS` = 32
        // for the old multi-SGE WRs) inflates each mlx5 send WQE to ~9 WQEBBs,
        // so `sq_wrs` (2×pool_grains, ~4240 at 8 MiB) × that overruns the HCA's
        // `max_qp_wr` (8192) and `ibv_create_qp` returns EINVAL — killing the
        // admin queue and hanging the host connect. rxe ignores the WQEBB
        // budget, so only real HCAs hit it.
        .setup_max_send_sge(1)
        .setup_max_recv_sge(1)
        .setup_send_cq(cq.clone())
        .setup_recv_cq(cq.clone())
        .setup_send_ops_flags(
            SendOperationFlags::Send
                | SendOperationFlags::SendWithInvalidate
                | SendOperationFlags::Write
                | SendOperationFlags::Read,
        );
    let qp: GenericQueuePair = b.build_ex().map_err(oerr)?.into();
    Ok((pd, channel, cq, qp))
}

/// Admin (qid 0) queue-depth cap (entries). The fabrics admin queue is small;
/// clamp a host's request to this regardless of what it asks for.
const ADMIN_QUEUE_DEPTH: u32 = 32;

/// Queue depth for a connection: the host's 0-based `hsqsize` + 1, clamped to
/// [`ADMIN_QUEUE_DEPTH`] on the admin queue (qid 0) or the port's advertised
/// `io_queue_size` (at least 1) on IO queues.
pub(crate) fn clamp_sqsize(qid: u16, hsqsize: u16, io_queue_size: u16) -> u16 {
    let cap = if qid == 0 {
        ADMIN_QUEUE_DEPTH
    } else {
        u32::from(io_queue_size).max(1)
    };
    u16::try_from((u32::from(hsqsize) + 1).clamp(1, cap)).unwrap_or(1)
}

/// QP/CQ sizing: `(send-queue WRs, CQ depth)` for a queue of `sqsize` slots
/// with a pool of `pool_bytes`. The SQ bound follows the pool grain count
/// (see [`build_conn_resources`]); the CQ covers SQ + RQ plus slack.
pub(crate) fn wr_budget(sqsize: u16, pool_bytes: usize) -> (u32, u32) {
    let pool_grains = u32::try_from(pool_bytes / ioutgt_core::pool::PAGE).unwrap_or(u32::MAX);
    let sq_wrs = (2 * pool_grains.max(1))
        .saturating_add(u32::from(sqsize) + 16)
        .clamp(u32::from(sqsize) * 2 + 8, 16384);
    (sq_wrs, sq_wrs + u32::from(sqsize) + 24)
}

/// Where a Connect command's data lives.
pub(crate) enum ConnectSource {
    /// In-capsule (IO-queue connect): already parsed.
    Inline(Box<ConnectData>),
    /// Host-resident (admin-queue connect): RDMA READ `len` bytes (already
    /// clamped to `ICD_LEN`) from `addr` under `rkey`.
    Keyed {
        /// Host memory key.
        rkey: u32,
        /// Host virtual address.
        addr: u64,
        /// Bytes to read, clamped to `ICD_LEN`.
        len: u32,
    },
}

/// Connect-flow failures that are not I/O errors.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FlowError {
    /// The capsule is too short to hold the SQE (or inline connect data).
    ShortCapsule,
}

impl From<FlowError> for io::Error {
    fn from(e: FlowError) -> Self {
        match e {
            FlowError::ShortCapsule => io::Error::other("short connect capsule"),
        }
    }
}

/// Parse the first capsule of a connection: the Connect SQE plus either the
/// inline connect data or the keyed-SGL descriptor of the host-resident one.
pub(crate) fn parse_connect(capsule: &[u8]) -> Result<(Sqe, ConnectSource), FlowError> {
    let sqe = capsule
        .get(..SQE_LEN)
        .and_then(|b| Sqe::read_from_bytes(b).ok())
        .ok_or(FlowError::ShortCapsule)?;
    if capsule[SGL_TYPE_OFFSET] >> 4 == KEYED_SGL_TYPE_HI {
        let sgl = parse_keyed_sgl(&sqe);
        let len = (sgl.len as usize).min(ICD_LEN);
        // len <= ICD_LEN (4096), so the cast is lossless.
        #[allow(clippy::cast_possible_truncation)]
        let len = len as u32;
        Ok((
            sqe,
            ConnectSource::Keyed {
                rkey: sgl.rkey,
                addr: sgl.addr,
                len,
            },
        ))
    } else {
        let cd = capsule
            .get(SQE_LEN..SQE_LEN + size_of::<ConnectData>())
            .and_then(|b| ConnectData::read_from_bytes(b).ok())
            .ok_or(FlowError::ShortCapsule)?;
        Ok((sqe, ConnectSource::Inline(Box::new(cd))))
    }
}

/// An accepted connection handed off to be driven to completion. Every field is
/// `Send` — the cm_id is `Send`/`Sync` (librdmacm cm_id ops
/// are thread-safe), the rest are `Arc`s — so this can cross a mailbox to a queue
/// thread. This is the shape the harness `Transport::Conn` will take: the CM
/// listener produces it, and [`run_conn`] (the reactor-bound work) consumes it.
pub struct RdmaConn {
    /// The accepted CM identifier: its device context builds the QP, its
    /// CM-derived attrs drive INIT→RTS, and `rdma_accept` replies on it.
    pub id: Identifier,
    /// NVMe-oF queue id (0 = admin); routes the connection to a queue thread.
    pub qid: u16,
    /// Host SQ size, 0-based (the queue holds `hsqsize + 1`, clamped).
    pub hsqsize: u16,
    /// The served port model (subsystems/namespaces, advertised limits).
    pub port: Arc<PortConfig<AnyBackend>>,
    /// The controller registry (shared across this port's queues).
    pub registry: Arc<Registry>,
    /// Live-connection accounting permit, so the harness's active count and
    /// idle teardown track the connection: returned when the queue is torn
    /// down cleanly (or fails before it starts), leaked with the queue when it
    /// is not.
    pub permit: ConnPermit,
    /// Fired by the CM listener on this connection's `Disconnected` event; the
    /// reap loop (`RdmaQueue::reap`) selects on it and ends the queue (our
    /// manually-built QP isn't cm_id-associated, so `rdma_disconnect` doesn't
    /// flush it — this is how a graceful host disconnect tears the queue down).
    pub stop: Arc<Notify>,
}

/// Build the queue for an accepted [`RdmaConn`] and drive it to completion:
/// build the QP on the cm_id's own device context and drive it to RTS via the
/// CM-derived attributes, install the [`Queue`] and its verbs side, prime the
/// RECVs, `accept` with a [`CmRep`], receive the Connect, then start the slot
/// tasks and run the reap loop. This is the reactor-bound half of accepting: it
/// must run on the queue thread whose io_uring reaps this queue's completions.
/// `on_ctx` is invoked with the dispatch context before the Connect executes.
///
/// Until the queue starts, an error return releases everything: the verbs
/// resources, then the queue and its arena, then the permit. From then on
/// there is one exit, whatever ends the reap loop: `close_queue` closes the
/// context, removes an admin queue's controller, and drains the queue or leaks
/// it.
pub async fn run_conn(
    conn: RdmaConn,
    on_ctx: impl FnOnce(&Rc<ConnCtx<AnyBackend>>),
) -> io::Result<()> {
    let RdmaConn {
        id,
        qid,
        hsqsize,
        port,
        registry,
        permit,
        stop,
    } = conn;
    let dev = id
        .get_device_context()
        .ok_or_else(|| io::Error::other("connect request without device context"))?;

    // hsqsize is 0-based; clamp the queue depth to what we advertise (admin to the
    // fabrics AQ depth) so a buggy/hostile host can't over-size the QP/recv_buf.
    let sqsize = clamp_sqsize(qid, hsqsize, port.io_queue_size);
    let (pd, channel, cq, qp) = build_conn_resources(&dev, sqsize, qid, port.queue_buf_bytes)?;
    id.get_qp_attr(QueuePairState::Init)?.apply(&qp)?;
    id.get_qp_attr(QueuePairState::ReadyToReceive)?.apply(&qp)?;
    // librdmacm has already computed this QP's `max_rd_atomic` (the max
    // write-data RDMA READs we can have outstanding) into the RTS attr as
    // min(the request's initiator_depth, device `max_qp_init_rd_atom`). Capture
    // it so the CM accept reply advertises the *same* value as the QP holds —
    // see the `accept` call below.
    let mut rts_attr = id.get_qp_attr(QueuePairState::ReadyToSend)?;
    let initiator_depth = rts_attr.max_read_atomic();
    // Widen the IO queues' RC ACK timeout to 4.096us * 2^20 (~4.3s).
    // librdmacm derives a short timeout from the CM path; under sustained large
    // writes the host can retransmit before the target's batched RDMA READs
    // drain, tripping local_ack_timeout_err -> transport-retry exhaustion. But
    // NEVER widen the admin queue (qid 0): it carries the keep-alive, and a 4.3s
    // retransmit on a lost admin ACK would exceed the host KATO (which the harness
    // does not bump) and wedge QID 0 — the very stall we are avoiding. Admin keeps
    // the CM-default (short) timeout so keep-alive recovers fast. Diagnostic
    // mitigation, not a final design choice.
    if qid != 0 {
        rts_attr.setup_timeout(20);
        tracing::debug!(qid, ack_timeout = 20, "widened IO-queue RC ACK timeout");
    }
    rts_attr.apply(&qp)?;

    // Admin: a pool sized so its (synchronous) data leases never block. IO:
    // the port's shared pool, deliberately smaller than depth × MDTS; a write
    // that cannot lease waits on `pool_wait`.
    let pool_bytes = if qid == 0 {
        usize::from(sqsize).max(1) * ioutgt_nvme::ADMIN_DATA_MAX
    } else {
        port.queue_buf_bytes
    };
    // `install` also registers the pool arena as an io_uring fixed buffer (best
    // effort), so disk IO from pooled slots uses READV_FIXED/WRITEV_FIXED: the
    // kernel reuses the pre-pinned mapping instead of get_user_pages + IOMMU-
    // mapping the pages on every IO (measured at ~7% of the io-thread on 4k
    // randwrite). RDMA reserves no send arena: its responses are verbs WRs.
    let mut q: Queue<Sqe, RdmaResp> = Queue::install(QueueConfig {
        qid,
        sqsize,
        pool_bytes,
        sqhd_disabled: false,
        init: Sqe::zeroed(),
        send_arena_bytes: 0,
        teardown_budget: TEARDOWN_BUDGET,
    });
    // Declared after `q`, so an early return drops the verbs side (QP first,
    // then the MRs) before the unstarted queue releases its arena; `RdmaQueue`
    // also holds its own reference to the arena.
    let mut rdma = RdmaQueue::new(&q, pd, channel, Rc::new(cq), qp)?;
    let qp_num = rdma.qp_number();
    // Post RECVs + arm before accepting, so the host's first capsule is caught.
    rdma.prime()?;
    // crqsize is 0-based: report the (possibly clamped) queue size we built so
    // the host sizes its queue to match.
    let rep = CmRep {
        recfmt: CM_FMT_1_0,
        crqsize: sqsize - 1,
    }
    .to_bytes();
    // Mirror nvmet-rdma (drivers/nvme/target/rdma.c): the reply's
    // initiator_depth must equal the QP's `max_rd_atomic` so the host sets its
    // `max_dest_rd_atomic` to match and can service every concurrent write-data
    // RDMA READ we initiate. The old hardcoded `1` capped the host at one
    // outstanding read while the QP allowed the device max, so under write load
    // (qd > 1) the host NAK'd the 2nd+ read → transport retry exhaustion → QP
    // error → connection reset (reconnect storm). responder_resources is 0: an
    // nvme-rdma host never issues RDMA reads against the target.
    id.accept(qp_num, &rep, 0, initiator_depth)?;
    // qid ↔ QPN map: lets a kernel-side `rxe0: qp#N ...` error line be
    // attributed to (or ruled out as) one of our queues.
    tracing::info!(qid, qpn = qp_num, initiator_depth, "rdma queue accepted");

    let (connect, connect_data) = rdma.bootstrap().await?;

    // Poll mode (`--poll`): while commands are in flight (any tag claimed),
    // the spin predicate keeps the reactor from sleeping — the CQ is
    // busy-polled at park cadence and completions never wait for an event.
    // The moment the queue drains idle (all tags free — an idle connection),
    // the probe arms the CQ and the thread sleeps event-driven; the next
    // capsule's comp event resumes the spin. One core per IO thread only while
    // it is doing IO. The admin queue (qid 0) never spins: its parked Async
    // Event Request holds a slot for the controller lifetime (so `idle()` is
    // never true there), and keep-alive latency does not merit a core.
    let poll = port.poll && qid != 0;
    // qid 0 creates a controller when its Connect runs (new_admin); qid n
    // attaches to the controller the admin Connect created, by cntlid
    // (new_io).
    let peer = format!("rdma:qid{qid}");
    let ctx = if qid == 0 {
        ConnCtx::new_admin(Rc::clone(q.core()), port, registry, connect_data, peer)
    } else {
        ConnCtx::new_io(Rc::clone(q.core()), port, registry, connect_data, peer)
    };
    on_ctx(&ctx);

    // From here on the verbs resources and the permit are freed only by
    // `Queue::shutdown`; see `ConnResources`.
    let mut resources = ConnResources(Some((rdma, permit)));
    start_queue(&mut q, &ctx);
    // The Connect runs through the slot pipeline as this queue's first
    // command, and the reap loop posts its response like any other.
    let tag = q.core().claim_tag().expect("fresh queue has free tags");
    q.core().submit(tag, connect);

    let result = resources.rdma().reap(&ctx, &stop, poll).await;
    // The reap loop was the QP's only user. Stop it now, so the NIC stops
    // using the queue's buffers and the host sees the queue end, whether the
    // drain below frees them or leaks them.
    resources.rdma().halt();
    if let Teardown::Leaked { executing, .. } =
        close_queue(q, &ctx, move || resources.into_inner()).await
    {
        // A wedged backend op still references the pool arena: the queue, its
        // tasks, the verbs resources and the permit are leaked rather than
        // freed under it.
        tracing::warn!(
            qid,
            executing,
            "nvme-rdma: teardown incomplete; leaking queue and tasks"
        );
    }
    result
}

/// Spawn the queue's slot tasks: each executes its slot's commands against
/// `ctx` and hands the response to the reap loop, which posts it. Dispatch
/// off the reap loop means a parked Async Event Request (held until an async
/// event) idles only its own task.
fn start_queue(q: &mut Queue<Sqe, RdmaResp>, ctx: &Rc<ConnCtx<AnyBackend>>) {
    let ctx = Rc::clone(ctx);
    q.start(async move |tag, cmd: Sqe| RdmaResp {
        tag,
        cmd,
        outcome: dispatch::execute(&ctx, tag, &cmd).await,
    });
}

/// The one exit of a connection whose queue has started, whatever ended its
/// reap loop, an error included (a failed response post or a fatal capsule
/// must not leave a ghost controller behind): stop intake, take the
/// controller down with its admin queue, then drain the queue or leak it.
///
/// The controller leaves the registry before the drain, so the IO queues'
/// watchdogs see it gone and follow promptly; an abruptly vanished host sends
/// no per-queue DREQs. Generic over the resources so the path can be tested
/// without verbs; `run_conn` passes `(RdmaQueue, ConnPermit)`.
///
/// The resources come as a closure called only as `Queue::shutdown`'s
/// argument: until then they stay in `run_conn`'s `ConnResources` guard, so
/// a panic in the steps before the drain leaks them rather than frees them.
async fn close_queue<R>(
    q: Queue<Sqe, RdmaResp>,
    ctx: &ConnCtx<AnyBackend>,
    resources: impl FnOnce() -> R,
) -> Teardown {
    tracing::debug!(qid = ctx.queue.qid, "nvme-rdma: queue teardown");
    // Stop intake: resolve parked AERs (their slots count as executing), so
    // the drain terminates promptly.
    ctx.close();
    if let Role::Admin(admin) = &ctx.role {
        let cntlid = admin.cntlid.get();
        if cntlid != 0 && ctx.registry.remove(cntlid).is_some() {
            tracing::info!(cntlid, "nvme-rdma: controller removed");
        }
    }
    // Nothing to unwedge: RDMA has no send task, and the reap loop, which
    // posted the responses, has returned.
    q.shutdown(|| {}, resources()).await
}

/// The connection's verbs resources and permit, from `Queue::start` until
/// `run_conn` hands them to `Queue::shutdown`, the one place that may free
/// them.
///
/// Once the queue has started, a slot task may have a backend op in flight
/// into the pool arena, and the NIC may still DMA into it (and into the
/// capsule and response buffers) through the QP and its MRs. A started
/// [`Queue`] dropped without `shutdown` (the `run_conn` future dropped
/// mid-flight, or a panic) leaks the arena and its tasks. Dropping this guard
/// leaks the QP, CQ, MRs and their buffers with them, and the permit, never
/// returned, keeps the queue-thread pool (and so the tasks' `LocalSet`) alive.
/// It does move the QP to the error state first ([`RdmaQueue::halt`]), which
/// only signals: the NIC stops using the leaked buffers, and the host sees the
/// queue end as it does on a normal teardown. It sends no CM disconnect, as
/// the normal teardown does not either. `run_conn` halts the QP before
/// `into_inner`, so resources leaked later, inside `Queue::shutdown`, are
/// halted too.
struct ConnResources(Option<(RdmaQueue, ConnPermit)>);

impl ConnResources {
    /// The verbs side, for the reap loop.
    fn rdma(&mut self) -> &mut RdmaQueue {
        &mut self.0.as_mut().expect("held until into_inner").0
    }

    /// Hand the resources over (to `Queue::shutdown`).
    fn into_inner(mut self) -> (RdmaQueue, ConnPermit) {
        self.0.take().expect("held until into_inner")
    }
}

impl Drop for ConnResources {
    fn drop(&mut self) {
        if let Some(mut resources) = self.0.take() {
            resources.0.halt();
            std::mem::forget(resources);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use ioutgt_core::subsystem::TransportType;
    use ioutgt_nvme::fabrics::{
        ConnectCommand, DISCOVERY_NQN, PropertyCommand, cc as fabrics_cc, fctype, prop,
    };
    use ioutgt_nvme::spec::{Cqe, admin_opcode};
    use ioutgt_uring::{QueueRuntime, RingConfig};
    use zerocopy::FromZeros;

    use super::*;
    use crate::cm::{CmChannel, EventType};
    use crate::cmproto::CmReq;

    fn capsule(len: usize, sgl_type: u8, rkey: u32, sgl_len: u32, addr: u64) -> Vec<u8> {
        let mut c = vec![0u8; len];
        c[24..32].copy_from_slice(&addr.to_le_bytes());
        c[32..35].copy_from_slice(&sgl_len.to_le_bytes()[..3]);
        c[35..39].copy_from_slice(&rkey.to_le_bytes());
        c[SGL_TYPE_OFFSET] = sgl_type;
        c
    }

    #[test]
    fn clamp_sqsize_admin_capped_at_32() {
        assert_eq!(clamp_sqsize(0, 0, 128), 1);
        assert_eq!(clamp_sqsize(0, 31, 128), 32);
        assert_eq!(clamp_sqsize(0, 255, 128), 32);
    }

    #[test]
    fn clamp_sqsize_io_capped_at_port_limit() {
        assert_eq!(clamp_sqsize(1, 15, 128), 16);
        assert_eq!(clamp_sqsize(1, 127, 128), 128);
        assert_eq!(clamp_sqsize(1, 1023, 128), 128);
    }

    #[test]
    fn clamp_sqsize_hsqsize_max_no_overflow() {
        // hsqsize + 1 = 65536 is computed in u32; the clamp keeps it <= cap.
        assert_eq!(clamp_sqsize(1, u16::MAX, u16::MAX), u16::MAX);
        assert_eq!(clamp_sqsize(1, u16::MAX, 128), 128);
        assert_eq!(clamp_sqsize(0, u16::MAX, 128), 32);
    }

    #[test]
    fn clamp_sqsize_zero_limit_yields_one() {
        assert_eq!(clamp_sqsize(1, 63, 0), 1);
        assert_eq!(clamp_sqsize(1, 0, 0), 1);
    }

    #[test]
    fn wr_budget_floor_and_ceiling() {
        // Floor: tiny pool -> sqsize*2 + 8.
        assert_eq!(wr_budget(32, 0).0, 72);
        assert_eq!(wr_budget(128, 0).0, 264);
        // Pool-driven: 2*grains + sqsize + 16 within bounds.
        assert_eq!(wr_budget(32, 1000 * 4096).0, 2000 + 32 + 16);
        // Ceiling.
        assert_eq!(wr_budget(32, 1 << 40).0, 16384);
        // NB: pool_bytes >= 8 TiB overflows `2 * pool_grains` (pre-existing; not
        // pinned here, see B2a report).
    }

    #[test]
    fn wr_budget_cq_covers_sq_and_rq() {
        for (sq, pool) in [(1u16, 0usize), (32, 0), (128, 8 << 20), (1024, 1 << 40)] {
            let (sq_wrs, cq) = wr_budget(sq, pool);
            assert_eq!(cq, sq_wrs + u32::from(sq) + 24);
            assert!(cq >= sq_wrs + u32::from(sq));
        }
    }

    #[test]
    fn parse_connect_inline_io() {
        let mut c = capsule(CAPSULE_LEN, INLINE_SGL_TYPE, 0, 0, 0);
        c[0] = 0x7F;
        c[SQE_LEN + 16] = 0x12; // cntlid low byte
        c[SQE_LEN + 17] = 0x34;
        let (sqe, src) = parse_connect(&c).unwrap();
        assert_eq!(sqe.opcode, 0x7F);
        match src {
            ConnectSource::Inline(cd) => assert_eq!(cd.cntlid.get(), 0x3412),
            ConnectSource::Keyed { .. } => panic!("expected inline"),
        }
    }

    #[test]
    fn parse_connect_keyed_clamps_len() {
        let c = capsule(CAPSULE_LEN, 0x40, 0xDEAD_BEEF, 0xAB_CDEF, 0x1000);
        match parse_connect(&c).unwrap().1 {
            ConnectSource::Keyed { rkey, addr, len } => {
                assert_eq!(rkey, 0xDEAD_BEEF);
                assert_eq!(addr, 0x1000);
                assert_eq!(len as usize, ICD_LEN);
            }
            ConnectSource::Inline(_) => panic!("expected keyed"),
        }
        let c = capsule(CAPSULE_LEN, 0x40, 1, 1024, 0);
        match parse_connect(&c).unwrap().1 {
            ConnectSource::Keyed { len, .. } => assert_eq!(len, 1024),
            ConnectSource::Inline(_) => panic!("expected keyed"),
        }
    }

    #[test]
    fn parse_connect_short_errors() {
        assert_eq!(
            parse_connect(&[0u8; SQE_LEN - 1]).err(),
            Some(FlowError::ShortCapsule)
        );
        // SQE present but inline connect data truncated.
        let c = capsule(SQE_LEN + 100, INLINE_SGL_TYPE, 0, 0, 0);
        assert_eq!(parse_connect(&c).err(), Some(FlowError::ShortCapsule));
    }

    /// A port with no NVM subsystems: only the discovery controller.
    fn discovery_port() -> Arc<PortConfig<AnyBackend>> {
        Arc::new(PortConfig {
            traddr: String::new(),
            trsvcid: String::new(),
            trtype: TransportType::Rdma,
            max_qid: 1,
            io_queue_size: 4,
            queue_buf_bytes: 16 * ioutgt_core::pool::PAGE,
            recv_buf_bytes: 0,
            poll: false,
            subsystems: BTreeMap::new(),
        })
    }

    /// An admin Connect to the discovery controller, with its connect data.
    fn discovery_connect(cid: u16) -> (Sqe, Box<ConnectData>) {
        let mut cmd: ConnectCommand = FromZeros::new_zeroed();
        cmd.opcode = admin_opcode::FABRICS;
        cmd.fctype = fctype::CONNECT;
        cmd.cid.set(cid);
        cmd.sqsize.set(3);
        let mut data = ConnectData::zeroed();
        data.cntlid.set(0xFFFF);
        data.subsysnqn[..DISCOVERY_NQN.len()].copy_from_slice(DISCOVERY_NQN.as_bytes());
        let host = b"nqn.2014-08.org.nvmexpress:uuid:test-host";
        data.hostnqn[..host.len()].copy_from_slice(host);
        let sqe = Sqe::read_from_bytes(cmd.as_bytes()).expect("64-byte command");
        (sqe, Box::new(data))
    }

    /// Run `step` every millisecond on the ring until it returns `Some`,
    /// failing after 5 s instead of hanging the suite.
    async fn poll_until<T>(what: &str, mut step: impl FnMut() -> Option<T>) -> T {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(v) = step() {
                return v;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            ioutgt_uring::ops::sleep(Duration::from_millis(1))
                .expect("sleep op")
                .await
                .expect("sleep");
        }
    }

    /// Run one command through the slot pipeline the way the reap loop does:
    /// claim, submit, take the slot task's response off the send list, and
    /// release the tag (as the SEND completion would).
    async fn run_cmd(q: &Queue<Sqe, RdmaResp>, sqe: Sqe) -> RdmaResp {
        let tag = q.core().claim_tag().expect("free tag");
        q.core().submit(tag, sqe);
        let resp = poll_until("a response", || q.send().try_next()).await;
        assert_eq!(resp.tag, tag);
        q.core().release_tag(tag);
        resp
    }

    /// The ghost-controller fix, below the verbs: a Connect run through the
    /// slot pipeline (as `run_conn` runs it) creates a controller; when the
    /// reap loop then ends in an error before anything else happens (a failed
    /// response post, a fatal capsule), `run_conn`'s single exit,
    /// `close_queue`, still removes the controller, resolves the parked AER
    /// so the drain is clean, and returns the permit. `run_conn` reaches
    /// `close_queue` on every reap result by construction (no early return
    /// after `start`); the rxe gate covers the verbs side.
    #[test]
    fn reap_error_after_connect_leaves_no_controller() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            let registry = Registry::new(1, 0xffef);
            let active = Arc::new(AtomicUsize::new(1));
            let mut q: Queue<Sqe, RdmaResp> = Queue::install(QueueConfig {
                qid: 0,
                sqsize: 4,
                pool_bytes: 4 * ioutgt_nvme::ADMIN_DATA_MAX,
                sqhd_disabled: false,
                init: Sqe::zeroed(),
                send_arena_bytes: 0,
                teardown_budget: Duration::from_secs(2),
            });
            let (connect, data) = discovery_connect(1);
            let ctx = ConnCtx::new_admin(
                Rc::clone(q.core()),
                discovery_port(),
                Arc::clone(&registry),
                data,
                "rdma:qid0".into(),
            );
            start_queue(&mut q, &ctx);

            // The Connect runs on its slot task and queues its response for
            // the reap loop: the controller now exists.
            let resp = run_cmd(&q, connect).await;
            assert_eq!(resp.outcome.cqe.status.get() >> 1, 0, "Connect succeeded");
            assert_eq!(registry.len(), 1, "Connect created the controller");

            // Enable it (Property Set CC.EN), then an AER parks on its slot,
            // counting as executing.
            let mut cc: PropertyCommand = FromZeros::new_zeroed();
            cc.opcode = admin_opcode::FABRICS;
            cc.fctype = fctype::PROPERTY_SET;
            cc.cid.set(2);
            cc.offset.set(prop::CC);
            cc.value.set(u64::from(
                fabrics_cc::EN | (6 << fabrics_cc::IOSQES_SHIFT) | (4 << fabrics_cc::IOCQES_SHIFT),
            ));
            let resp = run_cmd(&q, Sqe::read_from_bytes(cc.as_bytes()).expect("64 B")).await;
            assert_eq!(resp.outcome.cqe.status.get() >> 1, 0, "CC.EN set");
            let mut aer = Sqe::zeroed();
            aer.opcode = admin_opcode::ASYNC_EVENT;
            aer.cid.set(3);
            let aer_tag = q.core().claim_tag().expect("free tag");
            q.core().submit(aer_tag, aer);
            poll_until("the AER to park", || {
                (q.core().executing() == 1).then_some(())
            })
            .await;

            // The reap loop failed right after Connect: the exit path.
            let permit = ConnPermit::new(Arc::clone(&active));
            let teardown = close_queue(q, &ctx, || permit).await;
            assert_eq!(
                teardown,
                Teardown::Clean,
                "the AER resolved; the drain is clean"
            );
            assert!(registry.is_empty(), "no ghost controller is left");
            assert_eq!(
                active.load(Ordering::Relaxed),
                0,
                "a clean teardown returns the permit"
            );
        });
    }

    /// Bytes per host send slot: an SQE plus inline Connect data.
    const HOST_SLOT: usize = SQE_LEN + size_of::<ConnectData>();
    /// Host send slots (one per capsule in flight) and response RECVs.
    const HOST_SLOTS: usize = 8;
    /// wr_id of the host's first response RECV (`+ i` for the i-th).
    const HOST_RECV_ID: u64 = 100;
    /// [`CQE_LEN`] as an SGE length.
    const CQE_LEN_U32: u32 = 16;
    const _: () = assert!(CQE_LEN_U32 as usize == CQE_LEN);

    /// The host half of the rxe end-to-end test: one RC connection driven by
    /// hand (CM connect, then raw capsules). Every completion it reaps is
    /// kept, so waiting for one never loses another. Fields drop in order:
    /// the QP first, each MR before its buffer.
    struct RxeHost {
        qp: GenericQueuePair,
        cq: GenericCompletionQueue,
        send_mr: Arc<MemoryRegion>,
        send_buf: Vec<u8>,
        _recv_mr: Arc<MemoryRegion>,
        recv_buf: Vec<u8>,
        _pd: Arc<ProtectionDomain>,
        _id: Identifier,
        _ch: CmChannel,
        seen: Vec<(u64, u32)>,
    }

    impl RxeHost {
        /// Connect to `dst` as queue `qid` with the given 0-based `hsqsize`,
        /// with a response RECV posted on each of the host's slots.
        async fn connect(dst: std::net::SocketAddr, qid: u16, hsqsize: u16) -> io::Result<Self> {
            let ch = CmChannel::new()?;
            let id = ch.create_id()?;
            // Bind the source to the rxe IP so resolution picks that device;
            // a fresh rxe GID can lag, so retry the synchronous failure.
            let src = std::net::SocketAddr::new(dst.ip(), 0);
            let mut tries = 0;
            while let Err(e) = id.resolve_addr(Some(src), dst, Duration::from_secs(5)) {
                tries += 1;
                if tries > 20 {
                    return Err(e);
                }
                ioutgt_uring::ops::sleep(Duration::from_millis(250))?.await?;
            }
            let mut built: Option<(Arc<ProtectionDomain>, GenericCompletionQueue, _)> = None;
            loop {
                let event = ch.next_event().await?;
                match event.event_type() {
                    EventType::AddressResolved => {
                        id.resolve_route(Duration::from_secs(5))?;
                        event.ack()?;
                    }
                    EventType::RouteResolved => {
                        let dev = id
                            .get_device_context()
                            .ok_or_else(|| io::Error::other("no device context"))?;
                        let mut cqb = dev.create_cq_builder();
                        cqb.setup_cqe(64);
                        let cq = GenericCompletionQueue::from(cqb.build_ex().map_err(oerr)?);
                        let pd = dev.alloc_pd().map_err(oerr)?;
                        let mut b = pd.create_qp_builder();
                        b.setup_max_send_wr(16)
                            .setup_max_recv_wr(16)
                            .setup_max_send_sge(1)
                            .setup_max_recv_sge(1)
                            .setup_send_cq(cq.clone())
                            .setup_recv_cq(cq.clone())
                            .setup_send_ops_flags(SendOperationFlags::Send);
                        let qp: GenericQueuePair = b.build_ex().map_err(oerr)?.into();
                        id.get_qp_attr(QueuePairState::Init)?.apply(&qp)?;
                        let req = CmReq {
                            recfmt: CM_FMT_1_0,
                            qid,
                            hrqsize: hsqsize + 1,
                            hsqsize,
                            cntlid: 0xFFFF,
                        };
                        id.connect(qp.qp_number(), &req.to_bytes(), 1, 1)?;
                        built = Some((pd, cq, qp));
                        event.ack()?;
                    }
                    EventType::ConnectResponse => {
                        let (pd, cq, mut qp) = built.take().expect("QP built before the reply");
                        id.get_qp_attr(QueuePairState::ReadyToReceive)?.apply(&qp)?;
                        id.get_qp_attr(QueuePairState::ReadyToSend)?.apply(&qp)?;
                        id.establish()?;
                        event.ack()?;
                        let mut send_buf = vec![0u8; HOST_SLOTS * HOST_SLOT];
                        let mut recv_buf = vec![0u8; HOST_SLOTS * CQE_LEN];
                        // SAFETY: both buffers live in the returned struct,
                        // declared after their MRs, and are never resized.
                        let send_mr = unsafe {
                            pd.reg_mr(
                                send_buf.as_mut_ptr() as usize,
                                send_buf.len(),
                                AccessFlags::none(),
                            )
                        }
                        .map_err(oerr)?;
                        // SAFETY: as above.
                        let recv_mr = unsafe {
                            pd.reg_mr(
                                recv_buf.as_mut_ptr() as usize,
                                recv_buf.len(),
                                AccessFlags::LocalWrite,
                            )
                        }
                        .map_err(oerr)?;
                        for i in 0..HOST_SLOTS {
                            let mut g = qp.start_post_recv();
                            let h = g.construct_wr(HOST_RECV_ID + i as u64);
                            let addr = recv_buf.as_ptr() as u64 + (i * CQE_LEN) as u64;
                            // SAFETY: the region is registered (recv_mr) and
                            // outlives the QP.
                            unsafe { h.setup_sge(recv_mr.lkey(), addr, CQE_LEN_U32) };
                            g.post().map_err(oerr)?;
                        }
                        return Ok(RxeHost {
                            qp,
                            cq,
                            send_mr,
                            send_buf,
                            _recv_mr: recv_mr,
                            recv_buf,
                            _pd: pd,
                            _id: id,
                            _ch: ch,
                            seen: Vec::new(),
                        });
                    }
                    other => {
                        event.ack()?;
                        return Err(io::Error::other(format!("host CM event {other:?}")));
                    }
                }
            }
        }

        /// Copy `capsule` into send slot `slot` and post it as a SEND with
        /// wr_id `slot`.
        fn send(&mut self, slot: usize, capsule: &[u8]) -> io::Result<()> {
            let off = slot * HOST_SLOT;
            self.send_buf[off..off + capsule.len()].copy_from_slice(capsule);
            let addr = self.send_buf.as_ptr() as u64 + off as u64;
            let len = u32::try_from(capsule.len()).expect("a capsule fits a slot");
            let mut g = self.qp.start_post_send();
            let h = g
                .construct_wr(slot as u64, WorkRequestFlags::Signaled)
                .setup_send();
            // SAFETY: the slot is registered (send_mr), outlives the QP, and
            // is not rewritten until this SEND completes (one slot per SEND).
            unsafe { h.setup_sge(self.send_mr.lkey(), addr, len) };
            g.post().map_err(oerr)
        }

        /// Wait (bounded) until completion `wr_id` has been reaped.
        async fn wait(&mut self, wr_id: u64) -> io::Result<()> {
            for _ in 0..5000 {
                if let Ok(poller) = self.cq.start_poll() {
                    for wc in poller {
                        self.seen.push((wc.wr_id(), wc.status()));
                    }
                }
                if let Some(&(_, status)) = self.seen.iter().find(|(id, _)| *id == wr_id) {
                    if status != WorkCompletionStatus::Success as u32 {
                        return Err(io::Error::other(format!("wr {wr_id}: status {status}")));
                    }
                    return Ok(());
                }
                ioutgt_uring::ops::sleep(Duration::from_millis(1))?.await?;
            }
            Err(io::Error::other(format!("wr {wr_id} never completed")))
        }

        /// Send `capsule` from `slot` and return the response it gets, which
        /// lands in the host's `nth` RECV.
        async fn command(&mut self, slot: usize, capsule: &[u8], nth: usize) -> io::Result<Cqe> {
            self.send(slot, capsule)?;
            self.wait(slot as u64).await?;
            self.wait(HOST_RECV_ID + nth as u64).await?;
            let off = nth * CQE_LEN;
            Ok(Cqe::read_from_bytes(&self.recv_buf[off..off + CQE_LEN]).expect("16 B"))
        }
    }

    /// End to end over soft-RoCE, the brief's ghost-controller case: an admin
    /// connection whose reap loop fails right after Connect leaves no
    /// controller behind (`LIST_CONTROLLER` reads this registry) and returns
    /// its permit. The real `run_conn` serves a hand-driven host: Connect,
    /// enable, an AER that holds the queue's only tag, then two Keep Alives
    /// the host has no room for. The first parks for a tag; the second
    /// overflows the parking lot, a fatal error that ends the reap loop.
    /// Skips without an RDMA device or `IOUTGT_RXE_IP` (the VM gate,
    /// `testing/run_rdma_loopback.sh`, sets both).
    #[test]
    fn rxe_admin_reap_error_after_connect_leaves_no_controller() -> io::Result<()> {
        if crate::rdma_devices().is_empty() {
            eprintln!("skip rxe_admin_reap_error: no RDMA device");
            return Ok(());
        }
        let Ok(ip) = std::env::var("IOUTGT_RXE_IP") else {
            eprintln!("skip rxe_admin_reap_error: IOUTGT_RXE_IP unset");
            return Ok(());
        };
        let rt = QueueRuntime::new(RingConfig::default())?;
        rt.block_on(async move {
            let addr: std::net::SocketAddr = format!("{ip}:18516").parse().expect("addr");
            let mut listener = crate::listener::RdmaListener::bind(addr).await?;
            let registry = Registry::new(1, 0xffef);
            let active = Arc::new(AtomicUsize::new(1));
            let target = tokio::task::spawn_local({
                let registry = Arc::clone(&registry);
                let active = Arc::clone(&active);
                async move {
                    let raw = listener.accept().await?;
                    let conn = RdmaConn {
                        id: raw.id,
                        qid: raw.qid,
                        hsqsize: raw.hsqsize,
                        port: discovery_port(),
                        registry,
                        permit: ConnPermit::new(active),
                        stop: raw.stop,
                    };
                    let result = run_conn(conn, |_| {}).await;
                    // The listener holds the accepted cm_id: keep it until
                    // the queue is done.
                    drop(listener);
                    io::Result::Ok(result)
                }
            });

            // Admin queue of depth 1 (hsqsize 0): one tag, one parking spot.
            let mut host = RxeHost::connect(addr, 0, 0).await?;

            let (connect, data) = discovery_connect(1);
            let mut capsule = connect.as_bytes().to_vec();
            capsule[SGL_TYPE_OFFSET] = INLINE_SGL_TYPE;
            capsule.extend_from_slice(data.as_bytes());
            let cqe = host.command(0, &capsule, 0).await?;
            assert_eq!(cqe.status.get() >> 1, 0, "Connect succeeded");
            assert_eq!(registry.len(), 1, "Connect created the controller");

            let mut cc: PropertyCommand = FromZeros::new_zeroed();
            cc.opcode = admin_opcode::FABRICS;
            cc.fctype = fctype::PROPERTY_SET;
            cc.cid.set(2);
            cc.offset.set(prop::CC);
            cc.value.set(u64::from(
                fabrics_cc::EN | (6 << fabrics_cc::IOSQES_SHIFT) | (4 << fabrics_cc::IOCQES_SHIFT),
            ));
            let cqe = host.command(1, cc.as_bytes(), 1).await?;
            assert_eq!(cqe.status.get() >> 1, 0, "CC.EN set");

            // No waiting from here: once the target fails, it halts its QP,
            // and a SEND still queued would only time out.
            let mut aer = Sqe::zeroed();
            aer.opcode = admin_opcode::ASYNC_EVENT;
            aer.cid.set(3);
            host.send(2, aer.as_bytes())?;
            for (slot, cid) in [(3, 4), (4, 5)] {
                let mut ka = Sqe::zeroed();
                ka.opcode = admin_opcode::KEEP_ALIVE;
                ka.cid.set(cid);
                host.send(slot, ka.as_bytes())?;
            }

            let result = tokio::select! {
                r = target => r.expect("target task")?,
                _ = ioutgt_uring::ops::sleep(Duration::from_secs(20))? => {
                    panic!("run_conn did not end after the overflow");
                }
            };
            let err = result.expect_err("the reap loop ends in an error");
            assert!(
                err.to_string().contains("command overflow"),
                "unexpected error: {err}"
            );
            assert!(registry.is_empty(), "no ghost controller is left");
            assert_eq!(
                active.load(Ordering::Relaxed),
                0,
                "a clean teardown returns the permit"
            );
            drop(host);
            Ok(())
        })
    }
}
