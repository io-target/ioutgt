//! Focused-v1 NVMe/RDMA target queue: drive the transport-neutral NVMe model
//! ([`crate::dispatch`]) over RDMA capsules on one CM-established RC QP.
//!
//! Per command: RECV the command capsule → parse the [`Sqe`] → run it through
//! the slot pipeline and `dispatch::execute` → if it produced read data, RDMA
//! WRITE `slot.data().segs()` to the host's keyed SGL → SEND the response
//! capsule (the [`Cqe`]) → release the slot and re-arm the RECV. The fabrics
//! Connect takes the same path as every other command; only its capsule (and,
//! on the admin queue, its keyed-SGL connect data) is received before the
//! queue starts. Mirrors the `tcp `run_queue`, swapping its PDU
//! staging for verbs.
//!
//! The queue's lifetime (pool arena install, one task per command slot,
//! drain-or-leak teardown) is `ioutgt::queue`'s; this module adds the verbs
//! resources ([`RdmaQueue`]) and the reap loop that owns them. The
//! per-command decisions (capsule intake, parking, response planning, tag
//! release) are the verbs-free `CommandFlow`'s (`flow.rs`); the reap loop
//! posts what it returns.
//!
//! Each connection is single-threaded (its queue thread owns the QP/CQ/MR
//! pool); the harness routes connections to queue threads by the `Route`
//! the transport derives from the qid ([`crate::rdma::transport`],
//! [`crate::target::route_of`]). Completions are reaped reactor-driven via
//! [`ioutgt::rdma::cq`].

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use crate::dispatch::{self, ConnCtx};
use crate::fabrics::ConnectData;
use crate::liveness::Verdict;
use crate::registry::Registry;
use crate::spec::Sqe;
use crate::sqhd::SqHead;
use crate::subsystem::PortConfig;
use ioutgt::backend::AnyBackend;
use ioutgt::engine::permit::ConnPermit;
use ioutgt::engine::pool::MAX_SEGS;
use ioutgt::engine::queue::QueueCore;
use ioutgt::queue::{Queue, QueueConfig, TEARDOWN_BUDGET, Teardown};
use ioutgt::rdma::cm::Identifier;
use ioutgt::rdma::oerr;
use ioutgt::rdma::stats::RdmaWrStats;
use ioutgt::rdma::wr::{SgeOp, WrId, WrKind, fill_sges, post_sge_runs, qp_ex_of, wr_send_with_inv};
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

use crate::rdma::cmproto::{CM_FMT_1_0, CmRep};
use crate::rdma::flow::{
    self, CAPSULE_LEN, Capsule, CommandFlow, FlowError, Flush, ICD_LEN, PendingRead, RdmaResp,
    SQE_LEN,
};
use crate::rdma::sgl::{KEYED_SGL_TYPE_HI, KeyedSgl, SGL_TYPE_OFFSET, parse_keyed_sgl};

/// Bytes of an NVMe CQE (the response capsule).
const CQE_LEN: usize = 16;

/// Reap-loop backstop interval: how long the queue may sit on the comp-channel
/// event before it defensively re-arms + re-drains the CQ (recovering a rarely
/// stranded completion). Since the reactor park-probe took over the arming
/// policy (arm + race-drain at the sleep point), this is a pure safety net
/// against event-delivery bugs below us (rxe has priors; userspace has no
/// IB_CQ_REPORT_MISSED_EVENTS to detect a miss) — 1 s keeps it well under the
/// keep-alive timeout so a stranded completion can never starve the controller
/// into a host-side reset, and it also paces the controller-liveness tick
/// (run on the first backstop after each `liveness_interval`, and on any
/// backstop that finds an IO queue's controller gone).
const BACKSTOP: std::time::Duration = std::time::Duration::from_secs(1);

/// Poll-mode spin-down hysteresis: after the queue drains idle, keep spinning
/// this long before falling back to the event-driven sleep. Covers the
/// inter-command gaps of low-depth workloads (qd1 at ~20k IOPS has ~30 us
/// gaps — sleeping in them would re-pay the event wake on every command and
/// forfeit most of the poll latency win), while a genuinely idle queue stops
/// burning its core within this window.
const SPIN_GRACE: std::time::Duration = std::time::Duration::from_micros(200);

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
        let _ = ioutgt::rdma::cq::drain_events(&self.channel, &self.cq);
    }
}

// Capsule lengths are small compile-time constants; a READ's length is at most
// MDTS: the casts here are provably lossless.
#[allow(clippy::cast_possible_truncation)]
impl Verbs {
    /// (Re-)post the RECV for capsule buffer `idx`, counted in `stats`.
    fn post_recv(&self, idx: u32, stats: &RdmaWrStats) -> io::Result<()> {
        let buf = flow::capsule(&self.recv_buf, idx).ok_or(FlowError::BadIndex(idx))?;
        let mut sge = ibv_sge {
            addr: buf.as_ptr() as u64,
            length: CAPSULE_LEN as u32,
            lkey: self.recv_mr.lkey(),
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
        // one whole capsule buffer of `recv_buf`, registered (recv_mr) and
        // valid for as long as the QP — the NIC writes the next capsule here.
        let rc = unsafe { ibv_post_recv(self.qp.qp().as_ptr(), &mut rwr, &mut bad) };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
        stats.recv.post();
        stats.recv_db.record(1);
        Ok(())
    }

    /// Post one CQ poll's write-command host-data READs (`reads`, from
    /// [`CommandFlow::flush`]) on ONE doorbell: for each command, one
    /// single-SGE RDMA READ **per contiguous pool run** of its lease (remote
    /// address advanced run by run), all constructed on a single guard and
    /// flushed with one `ibv_post_send`. Only the LAST run's READ is
    /// signaled, so there is one `WrKind::Read` completion per command
    /// ([`CommandFlow::on_read_done`]; RC completes same-QP READs in order).
    ///
    /// Single-SGE on purpose, not just simplicity: rdma-core's rxe provider
    /// (≤ v61) computes a multi-SGE WR's total length as
    /// `num_sge × sge[0].length` (`wr_set_sge_list` never advances the list
    /// pointer), which inflates the wire RETH length of a fragmented lease's
    /// READ — the host responder then NAKs Remote Access and kills the QP
    /// (found by xfstests generic/113). Single-SGE WRs are immune on every
    /// provider, and the common unfragmented lease still posts exactly one WR.
    fn post_reads(
        &mut self,
        core: &QueueCore<Sqe>,
        stats: &RdmaWrStats,
        reads: std::vec::Drain<'_, PendingRead>,
    ) -> io::Result<()> {
        if reads.as_slice().is_empty() {
            return Ok(());
        }
        let pool_lkey = self.pool_lkey;
        let mut wrs = 0u64;
        let mut g = self.qp.start_post_send();
        let mut sges = [ibv_sge {
            addr: 0,
            length: 0,
            lkey: 0,
        }; MAX_SEGS];
        for pr in reads {
            let n = fill_sges(
                &core.slots.slot(pr.tag).data(),
                pr.src.len as usize,
                pool_lkey,
                &mut sges,
            );
            wrs += post_sge_runs(
                &mut g,
                WrId::new(WrKind::Read, u32::from(pr.tag)).encode(),
                SgeOp::Read,
                pr.src.rkey,
                pr.src.addr,
                pool_lkey,
                &sges[..n],
            );
        }
        // One atomic ibv_post_send for the batch (extended guard's
        // ibv_wr_complete); a post error is fatal and tears the queue down.
        g.post().map_err(oerr)?;
        stats.read.post_n(wrs);
        stats.doorbell();
        stats
            .read_db
            .record(usize::try_from(wrs).unwrap_or(usize::MAX));
        Ok(())
    }
}

/// One RC connection's verbs side and the reap loop's state: the `Verbs`
/// objects, the `CommandFlow` that decides what to post, and an `Rc` to the
/// slot engine. The slot engine and the send list belong to the connection's
/// [`Queue`].
///
/// `verbs` is declared first, so it drops first: the QP is destroyed and
/// every MR deregistered before this struct's references to the queue core
/// (the owner of the pool arena the pool MR pins), its own and the flow's,
/// are released. Keep every queue-core reference below `verbs`.
pub struct RdmaQueue {
    /// The verbs objects; dropped first (see above).
    verbs: Verbs,
    /// The per-command state and decisions: capsule intake, write-data READ
    /// staging, parking, response planning and tag release. It holds the
    /// send list the slot tasks push finished responses to.
    flow: CommandFlow,
    /// The queue's slot engine (it owns the pool arena).
    core: Rc<QueueCore<Sqe>>,
    /// Per-class RDMA WR counters (READ/WRITE/SEND/RECV posted/done/inflight),
    /// shared with `core.stats` so GET_STATS can snapshot them on this thread.
    wr: Rc<RdmaWrStats>,
    /// Park-probe rendezvous (see [`ProbeShared`]); the probe itself is
    /// registered by [`Self::reap`] and removed at its exits.
    probe: Rc<ProbeShared>,
    /// When the controller-liveness tick last ran; the backstop runs it
    /// again once `liveness_interval` has passed.
    last_liveness: std::time::Instant,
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
        sqhd: Rc<SqHead>,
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
            // `run_conn` gives qid 0 the admin role and every other qid the
            // IO role.
            flow: CommandFlow::new(Rc::clone(&core), sqhd, Rc::clone(q.send()), core.qid != 0),
            core,
            wr,
            probe: Rc::new(ProbeShared::default()),
            last_liveness: std::time::Instant::now(),
        })
    }

    /// RDMA READ `len` bytes from the host's keyed-SGL region into `cdata_buf`
    /// (the fabrics Connect data, which on the admin queue is host-resident, not
    /// in-capsule). Completes with a `WrKind::Read` work completion.
    ///
    /// This shares the `WrId::new(WrKind::Read, _)` encoding with the write-data path's
    /// per-tag READs, with `0` in the low bits — but it is bootstrap-only and is
    /// awaited to completion in [`Self::await_bootstrap`] *before* the steady reap
    /// loop (and thus the `WrKind::Read => on_read_done` arm) exists, so the two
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
            .flow
            .pending_read(tag)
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

    /// Drain the CQ and hand each completion to the flow, then post what the
    /// poll released. Returns `Ok(true)` when a flushed completion is seen
    /// (peer gone → stop the reap loop) or the flow reported a slot-lifecycle
    /// violation, `Ok(false)` to keep going, `Err` on a fatal error (see
    /// [`flow_fatal`]). Reused by both the event-driven reap and the periodic
    /// backstop in [`Self::reap`].
    fn process_cqes(&mut self, comps: &mut Vec<(u64, u32)>) -> io::Result<bool> {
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
            let handled = match kind {
                WrKind::Recv => {
                    self.wr.recv.complete();
                    match self.flow.on_recv(&self.verbs.recv_buf, low) {
                        // Re-arm the capsule buffer NOW, one doorbell per
                        // capsule. Deferring reposts to the cycle tail (to
                        // chain them on one doorbell, SPDK-style) was tried
                        // and REVERTED: a reproducible 168k-vs-174k (-3.4%) on
                        // 4k randwrite qd128, mlx5 + null_blk, four runs each.
                        // NOT an RNR problem (host-side rnr_nak_retry_err delta
                        // was 0 under both builds — the ring never went
                        // empty); the mechanism is unestablished, plausibly
                        // the later repost delaying the host's next capsule
                        // down a zero-slack pipeline. nvmet also re-posts per
                        // op (before each response, rdma.c); SPDK batches but
                        // couples each requeue to its own request's response
                        // and flushes recvs before sends — if batching is
                        // ever retried, start from that shape plus explicit
                        // ring slack, and A/B with recv/db.
                        Ok(Capsule::Repost) => {
                            self.verbs.post_recv(low, &self.wr)?;
                            Ok(())
                        }
                        // An in-capsule write still needs its payload; a
                        // later flush hands the buffer back.
                        Ok(Capsule::Hold) => Ok(()),
                        Err(e) => Err(e),
                    }
                }
                // A write-data RDMA READ finished: the flow submits the slot,
                // waking its slot task.
                WrKind::Read => {
                    self.wr.read.complete();
                    self.flow.on_read_done(low)
                }
                // Response WRs: the CQE SEND, and the read-data WRITE before it.
                WrKind::Send | WrKind::Write => {
                    if kind == WrKind::Send {
                        self.wr.send.complete();
                    } else {
                        self.wr.write.complete();
                    }
                    self.flow.on_response_done(low)
                }
            };
            if let Err(e) = handled {
                return flow_fatal(e);
            }
        }
        // The deferred work this poll's completions unblocked: held capsules
        // to re-post (one doorbell each, as above), then every write-data READ
        // staged since the last flush, on one doorbell.
        let Flush { reposts, reads } = match self.flow.flush(&self.verbs.recv_buf) {
            Ok(flush) => flush,
            Err(e) => return flow_fatal(e),
        };
        for idx in reposts {
            self.verbs.post_recv(idx, &self.wr)?;
        }
        self.verbs.post_reads(&self.core, &self.wr, reads)?;
        Ok(false)
    }

    /// The controller-liveness tick (`crate::liveness`), run from the
    /// backstop once `liveness_interval` has passed since the last one: at
    /// most once per `BACKSTOP`, so with a short KATO every backstop. Between
    /// ticks an IO queue still checks on every backstop whether its
    /// controller is gone (one relaxed load), so it follows within a
    /// backstop rather than an interval (up to 5 s). The RDMA path has no
    /// socket death to unwind a vanished host, so without the tick a dead
    /// host leaks every QP it had (observed: an aborted connect left 17 QPs
    /// in RTS). Hands the queue's activity since the last tick to the
    /// controller (traffic-based keep-alive), and returns `true` when the
    /// queue must tear down:
    ///  - admin queue: keep-alive expired (the controller is marked gone);
    ///  - IO queue: its controller is gone (its admin queue closed or
    ///    expired), so it follows it down.
    fn liveness(&mut self, ctx: &Rc<ConnCtx<AnyBackend>>) -> bool {
        if self.last_liveness.elapsed() < ctx.liveness_interval() && !ctx.controller_gone() {
            return false;
        }
        self.last_liveness = std::time::Instant::now();
        let verdict = ctx.liveness_tick(self.core.slots.take_activity());
        if verdict == Verdict::Alive {
            return false;
        }
        tracing::info!(
            qid = self.core.qid,
            cntlid = self.core.stats.owner.get(),
            ?verdict,
            "nvme-rdma: closing queue"
        );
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
            ioutgt::rdma::cq::wait(&self.verbs.channel, &self.verbs.cq).await?;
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

    /// Post every finished response in `batch` on ONE doorbell: for each, the
    /// work requests [`CommandFlow::plan_response`] plans — the read-data RDMA
    /// WRITE (if any) then the CQE SEND — all constructed on a single send
    /// guard and flushed with one `ibv_post_send`. N responses drained in one
    /// reactor wake collapse from up to 2N doorbells to one. Each WR still
    /// completes separately and is reported to
    /// [`CommandFlow::on_response_done`], which releases the tag after the
    /// last. Returns the reap-loop step, like [`Self::process_cqes`].
    fn post_responses_batch(&mut self, batch: &[RdmaResp]) -> io::Result<bool> {
        if batch.is_empty() {
            return Ok(false);
        }
        // Split `self` into disjoint field borrows: the send guard borrows
        // `&mut qp`, while planning (`flow`), CQE staging (`resp_buf`) and sge
        // construction (`core`/`pool_lkey`) touch other fields concurrently.
        let RdmaQueue {
            verbs,
            flow,
            core,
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
            // Refused: the queue is poisoned (or the tag is not ours). Post
            // nothing of this batch: returning drops the guard, which aborts
            // the WRs built so far, and the reap loop ends.
            let plan = match flow.plan_response(resp) {
                Ok(plan) => plan,
                Err(e) => return flow_fatal(e),
            };
            let tag = plan.tag;
            if let Some(dst) = plan.write {
                let n = fill_sges(
                    &core.slots.slot(tag).data(),
                    dst.len as usize,
                    pool_lkey,
                    &mut sges,
                );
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
            }
            let off = usize::from(tag) * CQE_LEN;
            resp_buf[off..off + CQE_LEN].copy_from_slice(plan.cqe.as_bytes());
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
            match plan.invalidate {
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
        }
        // One atomic ibv_post_send for the whole batch (extended guard's
        // ibv_wr_complete): all WRs post or none do, so no partial batch can
        // generate stray completions. `plan_response` counted each planned
        // response's WRs in flight; on a refusal above or a post error they
        // stay counted with no completion to clear them, but that is
        // harmless — both are fatal and tear the queue down, discarding the
        // residue. The stats below run only on the Ok path.
        g.post().map_err(oerr)?;
        stats.write.post_n(writes);
        stats.send.post_n(sends);
        stats.doorbell();
        stats
            .resp_db
            .record(usize::try_from(writes + sends).unwrap_or(usize::MAX));
        Ok(false)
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
        let capsule = flow::capsule(&self.verbs.recv_buf, idx).ok_or(FlowError::BadIndex(idx))?;
        let (sqe, source) = parse_connect(capsule)?;
        self.verbs.post_recv(idx, &self.wr)?;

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
    /// sees the queue fail, as it does when the QP is destroyed. Idempotent.
    /// A failure is logged as a warning, not returned: the QP is being torn
    /// down either way, but on the leak path the halt is the only thing
    /// that ends the queue for the host, so a failed one must be visible.
    fn halt(&mut self) {
        /// `ibv_modify_qp`'s attribute mask (a C `int`) for a state-only
        /// change. Converted at compile time, so it cannot silently become
        /// a different mask.
        const STATE_MASK: i32 = {
            let bits = ibv_qp_attr_mask::IBV_QP_STATE.0;
            assert!(bits <= i32::MAX as u32, "IBV_QP_STATE fits a C int");
            bits as i32
        };
        // SAFETY: an all-zero `ibv_qp_attr` is a valid value (plain C data);
        // only `qp_state` is read, per the mask below.
        let mut attr: ibv_qp_attr = unsafe { std::mem::zeroed() };
        attr.qp_state = ibv_qp_state::IBV_QPS_ERR;
        // SAFETY: the QP is live (owned by `self`); `ibv_modify_qp` reads
        // `attr` during the call only. Raw rather than sideway's `modify`,
        // whose error path can panic, since this also runs from a `Drop`
        // during unwinding.
        let rc = unsafe { ibv_modify_qp(self.verbs.qp.qp().as_ptr(), &mut attr, STATE_MASK) };
        if rc != 0 {
            tracing::warn!(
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
        for idx in 0..u32::from(self.core.sqsize) {
            self.verbs.post_recv(idx, &self.wr)?;
        }
        ioutgt::rdma::cq::arm(&self.verbs.cq)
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
        ioutgt::uring::add_park_probe(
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
                    if ioutgt::rdma::cq::arm(&cq).is_err() {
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
    /// run the controller-liveness tick when it is due. Returns the reap-loop
    /// step (`Ok(true)` = tear down). Split out of the `reap` select arm so
    /// the fallible steps can use `?` here: the arm itself stays `?`-free, so
    /// every exit leaves through the loop's `break` and the violation log
    /// after it, and forwards to this helper, letting the result flow through
    /// `step`. See the backstop arm for the
    /// missed-events rationale. On the `?` error paths the timer is left unreset,
    /// which is harmless — an error breaks the reap loop, which drops it.
    fn backstop_tick(
        &mut self,
        ctx: &Rc<ConnCtx<AnyBackend>>,
        comps: &mut Vec<(u64, u32)>,
        mut backstop: std::pin::Pin<&mut ioutgt::uring::ops::Sleep>,
    ) -> io::Result<bool> {
        ioutgt::rdma::cq::arm(&self.verbs.cq)?;
        let stop = self.process_cqes(comps)?;
        // Reset the persistent timer only after firing (a busy select! cannot
        // starve it, since it is not rebuilt every wake).
        backstop.set(ioutgt::uring::ops::sleep(BACKSTOP)?);
        // Piggyback the controller-liveness tick on the backstop cadence (see
        // [`Self::liveness`]); skip it on a peer-gone poll.
        if stop {
            Ok(true)
        } else {
            Ok(self.liveness(ctx))
        }
    }

    /// The reap loop: process capsules, completions and finished responses
    /// until the QP errors (peer disconnect), `stop` fires (CM Disconnected),
    /// the liveness tick closes the queue, the queue is poisoned, or a fatal
    /// error. It frees nothing: the caller tears down whatever ended it. The
    /// park probe it installs is removed on every exit, a dropped future's
    /// included.
    ///
    /// `poll` selects poll mode (`--poll`, IO queues only; see
    /// [`Self::install_park_probe`]).
    async fn reap(
        &mut self,
        ctx: &Rc<ConnCtx<AnyBackend>>,
        stop: &Notify,
        poll: bool,
    ) -> io::Result<()> {
        let responses = Rc::clone(self.flow.responses());
        // Reused across iterations: the steady IO path allocates nothing.
        let mut comps: Vec<(u64, u32)> = Vec::with_capacity(64);
        // Drained-response batch, posted on one doorbell; reused, so no steady alloc.
        let mut resp_batch: Vec<RdmaResp> = Vec::with_capacity(usize::from(self.core.sqsize));
        // Persistent multishot poll on the comp-channel fd: one SQE, a CQE per
        // readiness edge (IORING_POLL_ADD_MULTI). Registered once, so the reap arm
        // never re-arms a one-shot poll every wake — no drop/re-submit churn.
        let mut comp_poll = ioutgt::uring::ops::poll_add_multi(
            std::os::fd::AsRawFd::as_raw_fd(&self.verbs.channel),
            ioutgt::rdma::cq::pollin(),
        )?;
        // Persistent backstop timer. A completion whose comp-channel notification
        // was lost (userspace ibverbs has no IB_CQ_REPORT_MISSED_EVENTS) sits in
        // the CQ with no fd event, so the multishot poll never fires for it; this
        // defensively re-arms + re-drains the CQ. Created ONCE and reset only when
        // it fires, so a busy select! cannot starve it — the previous per-iteration
        // `sleep` rebuilt its timer op every wake and never survived to elapse
        // under load, which is exactly how a stranded completion wedged the queue.
        let mut backstop = std::pin::pin!(ioutgt::uring::ops::sleep(BACKSTOP)?);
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
                    Some(Ok(revents)) => match ioutgt::rdma::cq::acknowledge(revents, &self.verbs.channel, &self.verbs.cq) {
                        Err(e) => Err(e),
                        Ok(()) => self.process_cqes(&mut comps),
                    },
                },
                // The park-probe staged completions while we were between
                // wakes: process them (drain_into consumes `staged` first).
                () = self.probe.staged_ready() => self.process_cqes(&mut comps),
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
                    self.post_responses_batch(&resp_batch)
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
                // exit passes the violation log after the loop.
                res = backstop.as_mut() => match res {
                    Ok(()) => self.backstop_tick(ctx, &mut comps, backstop.as_mut()),
                    Err(e) => Err(e),
                }
            };
            // A poisoned queue reaches here as `Ok(true)`: the flow refuses
            // every event once poisoned, and `flush` checks once per CQ poll
            // (the backstop polls at least once a second), see `flow_fatal`.
            match step {
                Ok(false) => {}
                Ok(true) => break Ok(()),
                Err(e) => break Err(e),
            }
        };
        // A violation is logged once, here. Its exit is `Ok`, so the transport
        // does not log it again as a queue error.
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

/// The reap-loop step for a fatal [`FlowError`]. A slot-lifecycle violation,
/// which the flow has already recorded by poisoning the queue, stops the loop:
/// the loop logs it once on the way out and ends `Ok`, so the transport does
/// not log it again. An input error (no slot to blame, nothing poisoned) ends
/// the queue with that error, for the transport to log. Exhaustive on
/// purpose: a new variant must pick its exit.
fn flow_fatal(e: FlowError) -> io::Result<bool> {
    match e {
        FlowError::Poisoned(_) | FlowError::SpuriousCompletion(_) | FlowError::NoPendingRead(_) => {
            Ok(true)
        }
        FlowError::ShortCapsule
        | FlowError::BadIndex(_)
        | FlowError::BadTag(_)
        | FlowError::DepthExceeded => Err(e.into()),
    }
}

/// A registered reactor park probe, removed when dropped.
struct ParkProbe(u64);

impl Drop for ParkProbe {
    fn drop(&mut self) {
        ioutgt::uring::remove_park_probe(self.0);
    }
}

/// Build the per-connection RDMA resources on the cm_id's *own* device context
/// (the QP must live on the exact `ibv_context` the connection landed on): a
/// non-blocking completion channel + a CQ bound to it (so completions are reaped
/// reactor-driven, [`ioutgt::rdma::cq`]), a fresh PD, and an RC QP sized for `sqsize`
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
    // `Verbs::post_reads`), so the in-flight WR bound follows from the POOL,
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
pub(in crate::rdma) fn clamp_sqsize(qid: u16, hsqsize: u16, io_queue_size: u16) -> u16 {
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
pub(in crate::rdma) fn wr_budget(sqsize: u16, pool_bytes: usize) -> (u32, u32) {
    let pool_grains = u32::try_from(pool_bytes / ioutgt::engine::pool::PAGE).unwrap_or(u32::MAX);
    let sq_wrs = (2 * pool_grains.max(1))
        .saturating_add(u32::from(sqsize) + 16)
        .clamp(u32::from(sqsize) * 2 + 8, 16384);
    (sq_wrs, sq_wrs + u32::from(sqsize) + 24)
}

/// Where a Connect command's data lives.
pub(in crate::rdma) enum ConnectSource {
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

/// Parse the first capsule of a connection: the Connect SQE plus either the
/// inline connect data or the keyed-SGL descriptor of the host-resident one.
pub(in crate::rdma) fn parse_connect(capsule: &[u8]) -> Result<(Sqe, ConnectSource), FlowError> {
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
/// context, drains the queue or leaks it, and then removes an admin queue's
/// controller.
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
        usize::from(sqsize).max(1) * crate::ADMIN_DATA_MAX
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
        init: Sqe::zeroed(),
        send_arena_bytes: 0,
        teardown_budget: TEARDOWN_BUDGET,
    });
    // One SQ-head counter per connection, shared by the command flow and the
    // dispatch context. RDMA hosts never disable SQ flow control here.
    let sqhd = SqHead::new(sqsize, false);
    // Declared after `q`, so an early return drops the verbs side (QP first,
    // then the MRs) before the unstarted queue releases its arena; `RdmaQueue`
    // also holds its own reference to the arena.
    let mut rdma = RdmaQueue::new(&q, pd, channel, Rc::new(cq), qp, Rc::clone(&sqhd))?;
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
        ConnCtx::new_admin(
            Rc::clone(q.core()),
            sqhd,
            port,
            registry,
            connect_data,
            peer,
        )
    } else {
        ConnCtx::new_io(
            Rc::clone(q.core()),
            sqhd,
            port,
            registry,
            connect_data,
            peer,
        )
    };
    on_ctx(&ctx);
    // Should this future be dropped before `close_queue` retires the
    // controller (a panic, or a cancellation), the queue leaks (see
    // `ConnResources`), and this abandons the controller: marks it gone, so
    // its IO queues close, and removes it from the registry if that cannot
    // block or panic.
    let _abandon = ctx.abandon_on_drop();

    // From here on the verbs resources and the permit are freed only by
    // `Queue::shutdown`; see `ConnResources`.
    let mut resources = ConnResources::new(rdma, permit);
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
    let teardown = close_queue(q, &ctx, || resources.hand_over()).await;
    resources.settle(teardown);
    if let Teardown::Leaked { executing, .. } = teardown {
        // A wedged backend op still references the pool arena: the queue, its
        // tasks, the verbs resources and the permit are leaked rather than
        // freed under it. `resources` counts the leak when it drops.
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
/// must not leave a ghost controller behind): stop intake, drain the queue
/// or leak it, then take the controller down with its admin queue.
///
/// `ctx.close()` marks an admin queue's controller gone before the drain, so
/// its IO queues follow on their next liveness tick; an abruptly vanished
/// host sends no per-queue DREQs. The controller leaves the registry only
/// after the drain (nvmet's order); a Connect that the drain lets run is
/// refused (the queue is closing), so it creates none. Generic over the
/// resources so the path can be tested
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
    // the drain terminates promptly, and mark an admin queue's controller
    // gone.
    ctx.close();
    // Nothing to unwedge: RDMA has no send task, and the reap loop, which
    // posted the responses, has returned.
    let teardown = q.shutdown(|_| {}, resources()).await;
    ctx.retire();
    teardown
}

/// The connection's verbs resources and permit, from `Queue::start` until
/// `run_conn` hands them to `Queue::shutdown`, the one place that may free
/// them; and, from then on, whether it did.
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
/// `hand_over`, so resources leaked later, inside `Queue::shutdown`, are
/// halted too.
///
/// Every leak of the resources is counted once, when this guard drops
/// ([`ioutgt::engine::permit::leaked_connections`]): still held, or handed
/// over to a `shutdown` that did not report [`Teardown::Clean`] (it
/// returned `Leaked`, or its future was dropped).
///
/// The controller is not leaked with them: `run_conn` also holds the
/// context's `abandon_on_drop` guard, through the drain, which marks the
/// controller gone and takes it out of the registry.
struct ConnResources {
    /// The verbs side and the permit, until `hand_over`.
    held: Option<(RdmaQueue, ConnPermit)>,
    /// `Queue::shutdown` drained cleanly and freed them.
    freed: bool,
}

impl ConnResources {
    fn new(rdma: RdmaQueue, permit: ConnPermit) -> Self {
        ConnResources {
            held: Some((rdma, permit)),
            freed: false,
        }
    }

    /// The verbs side, for the reap loop.
    fn rdma(&mut self) -> &mut RdmaQueue {
        &mut self.held.as_mut().expect("held until hand_over").0
    }

    /// Hand the resources to `Queue::shutdown`. Until `settle` sees a clean
    /// teardown, they count as leaked.
    fn hand_over(&mut self) -> (RdmaQueue, ConnPermit) {
        self.held.take().expect("handed over once")
    }

    /// Record how the `Queue::shutdown` given the resources ended.
    fn settle(&mut self, teardown: Teardown) {
        self.freed = teardown == Teardown::Clean;
    }
}

impl Drop for ConnResources {
    fn drop(&mut self) {
        match self.held.take() {
            Some((mut rdma, permit)) => {
                rdma.halt();
                std::mem::forget(rdma);
                permit.leak();
            }
            // `Queue::shutdown` forgot them: it returned `Leaked`, or its
            // future was dropped before it finished.
            None if !self.freed => ioutgt::engine::permit::record_leaked_connection(),
            None => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use crate::fabrics::{
        ConnectCommand, DISCOVERY_NQN, PropertyCommand, cc as fabrics_cc, fctype, prop,
    };
    use crate::spec::{Cqe, admin_opcode};
    use crate::subsystem::TransportType;
    use ioutgt::engine::slotq::{SlotState, Violation};
    use ioutgt::rdma::cm::{CmChannel, EventType};
    use ioutgt::rdma::listener::RdmaListener;
    use ioutgt::uring::{QueueRuntime, RingConfig};
    use zerocopy::FromZeros;

    use super::*;
    use crate::rdma::admit::NvmeAdmit;
    use crate::rdma::cmproto::CmReq;
    use crate::rdma::sgl::INLINE_SGL_TYPE;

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

    /// Slot-lifecycle violations (the flow poisoned the queue) stop the reap
    /// loop with `Ok`, logged once by the loop; input errors end it with
    /// their error. `DepthExceeded` keeps the text the rxe test matches.
    #[test]
    fn flow_fatal_stops_ok_on_violations_and_errs_otherwise() {
        let v = Violation {
            tag: 1,
            op: "test",
            found: SlotState::Free,
        };
        for e in [
            FlowError::Poisoned(v),
            FlowError::SpuriousCompletion(1),
            FlowError::NoPendingRead(1),
        ] {
            assert!(matches!(flow_fatal(e), Ok(true)), "{e:?}");
        }
        for e in [
            FlowError::ShortCapsule,
            FlowError::BadIndex(9),
            FlowError::BadTag(9),
            FlowError::DepthExceeded,
        ] {
            let err = flow_fatal(e).expect_err("an error exit");
            assert_eq!(err.to_string(), io::Error::from(e).to_string(), "{e:?}");
        }
        let err = flow_fatal(FlowError::DepthExceeded).expect_err("an error exit");
        assert!(err.to_string().contains("command overflow"), "{err}");
    }

    /// A port with no NVM subsystems: only the discovery controller.
    fn discovery_port() -> Arc<PortConfig<AnyBackend>> {
        Arc::new(PortConfig {
            traddr: String::new(),
            trsvcid: String::new(),
            trtype: TransportType::Rdma,
            max_qid: 1,
            io_queue_size: 4,
            queue_buf_bytes: 16 * ioutgt::engine::pool::PAGE,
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
            ioutgt::uring::ops::sleep(Duration::from_millis(1))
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
    /// slot pipeline (as `run_conn` runs it) creates a controller, and
    /// `run_conn`'s single exit, `close_queue`, removes it, resolves the
    /// parked AER so the drain is clean, and returns the permit. `run_conn`
    /// reaches `close_queue` on every reap result, an error included, by
    /// construction (no early return after `start`); the reap error itself
    /// is covered over soft-RoCE by
    /// `rxe_admin_reap_error_after_connect_leaves_no_controller`.
    #[test]
    fn close_queue_removes_controller_and_resolves_aer() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            let registry = Registry::new(1, 0xffef);
            let active = Arc::new(AtomicUsize::new(1));
            let mut q: Queue<Sqe, RdmaResp> = Queue::install(QueueConfig {
                qid: 0,
                sqsize: 4,
                pool_bytes: 4 * crate::ADMIN_DATA_MAX,
                init: Sqe::zeroed(),
                send_arena_bytes: 0,
                teardown_budget: Duration::from_secs(2),
            });
            let (connect, data) = discovery_connect(1);
            let ctx = ConnCtx::new_admin(
                Rc::clone(q.core()),
                SqHead::new(4, false),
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

    /// A Connect the reap loop received just before it ended may still be
    /// waiting for its slot task when the queue closes; it must not leave a
    /// controller behind. If the drain never waits, `Queue::shutdown` aborts
    /// that task unpolled. If the drain does wait (here a sender that takes
    /// a few ms to finish stands in for any reason it may wait), the slot
    /// task runs the Connect during the drain, and the Connect is refused:
    /// the queue is closing, and nothing would retire a controller created
    /// now.
    #[test]
    fn connect_pending_at_close_leaves_no_controller() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            for drain_waits in [false, true] {
                let registry = Registry::new(1, 0xffef);
                let active = Arc::new(AtomicUsize::new(1));
                let mut q: Queue<Sqe, RdmaResp> = Queue::install(QueueConfig {
                    qid: 0,
                    sqsize: 4,
                    pool_bytes: 4 * crate::ADMIN_DATA_MAX,
                    init: Sqe::zeroed(),
                    send_arena_bytes: 0,
                    teardown_budget: Duration::from_secs(2),
                });
                let (connect, data) = discovery_connect(1);
                let ctx = ConnCtx::new_admin(
                    Rc::clone(q.core()),
                    SqHead::new(4, false),
                    discovery_port(),
                    Arc::clone(&registry),
                    data,
                    "rdma:qid0".into(),
                );
                start_queue(&mut q, &ctx);
                if drain_waits {
                    q.spawn_sender(async {
                        ioutgt::uring::ops::sleep(Duration::from_millis(20))
                            .expect("sleep op")
                            .await
                            .expect("sleep");
                    });
                }

                // The reap loop received the Connect and ended before the
                // slot task ran it.
                let tag = q.core().claim_tag().expect("free tag");
                q.core().submit(tag, connect);
                let permit = ConnPermit::new(Arc::clone(&active));
                let teardown = close_queue(q, &ctx, || permit).await;

                assert_eq!(teardown, Teardown::Clean, "drain_waits={drain_waits}");
                assert_eq!(
                    ctx.queue.stats.other_cmds.get() != 0,
                    drain_waits,
                    "the Connect ran during the drain exactly when the drain waited"
                );
                let admin = ctx.admin().expect("admin queue");
                assert_eq!(
                    admin.cntlid.get(),
                    0,
                    "the closing queue refused the Connect (drain_waits={drain_waits})"
                );
                assert!(
                    registry.is_empty(),
                    "no ghost controller is left (drain_waits={drain_waits})"
                );
                assert_eq!(active.load(Ordering::Relaxed), 0, "permit returned");
            }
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
                ioutgt::uring::ops::sleep(Duration::from_millis(250))?.await?;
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
                ioutgt::uring::ops::sleep(Duration::from_millis(1))?.await?;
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
    /// `ioutgt-nvme/testing/run_rdma_loopback.sh`, sets both).
    #[test]
    fn rxe_admin_reap_error_after_connect_leaves_no_controller() -> io::Result<()> {
        if ioutgt::rdma::verbs::rdma_devices().is_empty() {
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
            let mut listener = RdmaListener::<NvmeAdmit>::bind(addr).await?;
            let registry = Registry::new(1, 0xffef);
            let active = Arc::new(AtomicUsize::new(1));
            let target = tokio::task::spawn_local({
                let registry = Arc::clone(&registry);
                let active = Arc::clone(&active);
                async move {
                    let raw = listener.accept().await?;
                    let conn = RdmaConn {
                        id: raw.id,
                        qid: raw.req.qid,
                        hsqsize: raw.req.hsqsize,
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
                _ = ioutgt::uring::ops::sleep(Duration::from_secs(20))? => {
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
