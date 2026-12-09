//! The NVMe/RDMA command flow: the per-command decisions of one RDMA queue,
//! apart from the verbs that carry them out.
//!
//! [`CommandFlow`] owns the per-command state and answers each event with
//! plain data. On intake it takes each received capsule and says whether its
//! RECV buffer can be re-posted now ([`Capsule`]); it stages the host-data
//! READs of write commands, parks commands that find no free tag or no pool
//! lease, and hands back what each CQ poll released ([`Flush`]). On the
//! response side it says which work requests a finished response needs
//! ([`ResponseWrs`]) and when a response completion releases the slot. The
//! verbs shell (`crate::rdma::target::RdmaQueue`) is its only caller: it posts what
//! the flow returns and reports the completions back. The flow touches no
//! verbs object, so it is unit-tested against a real slot engine, send list
//! and capsule buffer.
//!
//! A poisoned queue (a refused slot transition, see
//! [`ioutgt::engine::slotq::Violation`]) is final: every method then refuses
//! with [`FlowError::Poisoned`] and makes no further slot transition, so the
//! shell's current CQ batch stops at the next event.

use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::rc::Rc;
use std::vec;

use crate::dispatch::Outcome;
use crate::spec::{Cqe, Sqe};
use crate::sqhd::SqHead;
use crate::status;
use ioutgt::engine::queue::QueueCore;
use ioutgt::engine::slotq::{SendList, Violation};
use zerocopy::{FromBytes, IntoBytes};

use crate::rdma::sgl::{
    INLINE_SGL_TYPE, KEYED_SGL_TYPE_HI, SGL_TYPE_OFFSET, host_data_in, invalidate_rkey_for,
    parse_inline_sgl, parse_keyed_sgl, staged_len,
};

/// Bytes of an NVMe SQE.
pub(in crate::rdma) const SQE_LEN: usize = 64;
/// Max in-capsule data we accept — one page, matching what IOCCSZ advertises
/// (`crate::RDMA_INLINE_DATA_SIZE`, nvmet-rdma's default): write
/// payloads up to this arrive inside the command capsule (no RDMA READ). The
/// fabrics Connect data (1024 B) rides the same allowance.
pub(in crate::rdma) const ICD_LEN: usize = crate::RDMA_INLINE_DATA_SIZE as usize;
/// RECV capsule buffer: SQE + max in-capsule data.
pub(in crate::rdma) const CAPSULE_LEN: usize = SQE_LEN + ICD_LEN;

/// Capsule buffer `idx` of `capsules`, the queue's RECV buffer region of
/// [`CAPSULE_LEN`]-byte buffers; `None` when the region has no such buffer.
pub(in crate::rdma) fn capsule(capsules: &[u8], idx: u32) -> Option<&[u8]> {
    let start = usize::try_from(idx).ok()?.checked_mul(CAPSULE_LEN)?;
    capsules.get(start..start.checked_add(CAPSULE_LEN)?)
}

/// The capsule byte range of `sqe`'s in-capsule write payload; `None` when
/// the descriptor is empty or runs past the in-capsule data (mirrors
/// `nvmet_rdma_map_sgl_inline`'s bounds check).
fn inline_payload(sqe: &Sqe) -> Option<Range<usize>> {
    let (off, len) = parse_inline_sgl(sqe);
    let off = usize::try_from(off).ok()?;
    let end = off.checked_add(len)?;
    (len != 0 && end <= ICD_LEN).then_some(SQE_LEN + off..SQE_LEN + end)
}

/// A finished command's response, handed from a slot task (or the flow's own
/// validation failures) to the reap loop, which plans it with
/// [`CommandFlow::plan_response`] and posts it.
pub(in crate::rdma) struct RdmaResp {
    /// The command's slot tag.
    pub(in crate::rdma) tag: u16,
    /// The command, for the keyed SGL its response data and invalidation use.
    pub(in crate::rdma) cmd: Sqe,
    /// The CQE and the read-data length dispatch produced.
    pub(in crate::rdma) outcome: Outcome,
}

/// What the shell does with a command capsule's RECV buffer once
/// [`CommandFlow::on_recv`] returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::rdma) enum Capsule {
    /// The flow is done with the buffer: re-post its RECV now, before the
    /// next completion. One RECV doorbell per capsule; batching them was
    /// measured slower (see the note at the shell's repost).
    Repost,
    /// The flow still needs the buffer: it holds an in-capsule write payload
    /// whose command waits for a tag or a pool lease. A later
    /// [`CommandFlow::flush`] hands it back for reposting once the payload
    /// is copied out.
    Hold,
}

/// A host memory region named by a command's keyed SGL: the remote side of an
/// RDMA READ or WRITE.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::rdma) struct HostRegion {
    /// Host memory key.
    pub rkey: u32,
    /// Host virtual address.
    pub addr: u64,
    /// Bytes to transfer.
    pub len: u32,
}

/// A write command's host-data pull: RDMA READ `src` into the pool lease of
/// `tag`'s slot. The flow stages it; the shell posts a CQ poll's READs on
/// one doorbell ([`Flush::reads`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::rdma) struct PendingRead {
    /// The command's slot tag: the READ's wr_id, and the lease it fills.
    pub tag: u16,
    /// The host data, from the command's keyed SGL (length clamped to MDTS).
    pub src: HostRegion,
}

/// The work requests one response needs, in posting order: the RDMA WRITE of
/// its read data to the host (if any), then the SEND of its CQE. Plain data;
/// the shell builds the WRs from it.
#[derive(Clone, Copy, Debug)]
pub(in crate::rdma) struct ResponseWrs {
    /// The command's slot tag: the WRs' wr_id, and the CQE staging slot.
    pub tag: u16,
    /// Where to RDMA WRITE `len` bytes of the slot's data, before the SEND.
    pub write: Option<HostRegion>,
    /// The host rkey the SEND must invalidate (`SEND_WITH_INV`), if asked.
    pub invalidate: Option<u32>,
    /// The CQE the SEND carries.
    pub cqe: Cqe,
}

/// The deferred work one CQ poll released, in posting order: the RECVs of
/// capsules the flow held and has now copied out (one doorbell each, as for
/// [`Capsule::Repost`]), then every host-data READ staged since the last
/// flush (all on one doorbell). Both drain the flow's preallocated buffers;
/// whatever the shell does not take is discarded when they drop.
pub(in crate::rdma) struct Flush<'a> {
    /// Capsule buffers to re-post.
    pub reposts: vec::Drain<'a, u32>,
    /// Host-data READs to post.
    pub reads: vec::Drain<'a, PendingRead>,
}

/// A command-flow failure. Each one is fatal to the queue: the shell ends its
/// reap loop on it, or, for a short Connect capsule, fails the bootstrap
/// before the loop starts.
///
/// The variants that name a slot of this queue (`SpuriousCompletion`,
/// `NoPendingRead`, `Poisoned`) come with the queue poisoned, as slot
/// lifecycle violations. The others are input errors with no slot to blame
/// and leave the poison state alone: a buffer index or tag out of range, a
/// short capsule, a host past its queue depth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::rdma) enum FlowError {
    /// The capsule is too short to hold the SQE (or inline connect data).
    ShortCapsule,
    /// A RECV completion names a capsule buffer this queue does not have.
    BadIndex(u32),
    /// A completion or response names a tag this queue does not have (for a
    /// completion, the low bits of its wr_id are out of range).
    BadTag(u32),
    /// The host sent a command while every tag was held and the parking lot
    /// was full: more commands outstanding than the negotiated queue depth.
    DepthExceeded,
    /// A response-WR completion for a tag with no response WR in flight. The
    /// flow has poisoned the queue.
    SpuriousCompletion(u16),
    /// A host-data READ completion for a tag with no READ posted. The flow
    /// has poisoned the queue.
    NoPendingRead(u16),
    /// The queue is poisoned: this call, an earlier one, or a slot task made
    /// a slot transition that was refused. Nothing more was done.
    Poisoned(Violation),
}

impl From<FlowError> for io::Error {
    fn from(e: FlowError) -> Self {
        match e {
            FlowError::ShortCapsule => {
                io::Error::other("capsule too short for its SQE or connect data")
            }
            FlowError::BadIndex(idx) => io::Error::other(format!(
                "rdma RECV completion for capsule buffer {idx}, not a buffer of this queue"
            )),
            FlowError::BadTag(tag) => io::Error::other(format!(
                "rdma completion for tag {tag}, not a tag of this queue"
            )),
            // An rxe test matches "command overflow".
            FlowError::DepthExceeded => {
                io::Error::other("command overflow: host exceeded negotiated queue depth")
            }
            FlowError::SpuriousCompletion(tag) => io::Error::other(format!(
                "rdma response completion for tag {tag} with no response in flight"
            )),
            FlowError::NoPendingRead(tag) => io::Error::other(format!(
                "rdma READ completion for tag {tag} with no READ posted"
            )),
            FlowError::Poisoned(v) => io::Error::other(format!("slot lifecycle violation: {v:?}")),
        }
    }
}

/// One RDMA queue's command flow: the per-command state between the verbs
/// shell and the slot engine.
///
/// Every buffer is sized to the queue depth (`nslots`) here and never grows:
/// a tag stages at most one READ and holds at most one `pool_wait` entry
/// until it is released, there are `nslots` capsule buffers to hold, and the
/// parking lot is bounded by [`FlowError::DepthExceeded`]. The intake and
/// response methods allocate nothing.
pub(in crate::rdma) struct CommandFlow {
    /// The queue's slot engine.
    core: Rc<QueueCore<Sqe>>,
    /// SQ-head counter stamped into this queue's CQEs; shared with the
    /// dispatch context.
    sqhd: Rc<SqHead>,
    /// The queue's send list: finished responses, pushed by the slot tasks
    /// (and by the flow's validation failures), drained by the reap loop.
    responses: Rc<SendList<RdmaResp>>,
    /// The queue is an IO queue (dispatch role `Role::Io`): only IO queues
    /// carry host data in (write, DSM).
    io_queue: bool,
    /// Outstanding response WRs (WRITE + SEND) per tag; the tag is released
    /// when its count drops to 0.
    inflight: Box<[u8]>,
    /// Per tag: the write command whose host-data READ is staged or in
    /// flight, submitted to its slot when the READ completes.
    pending_read: Box<[Sqe]>,
    /// Per tag: a host-data READ was staged (handed to the shell to post)
    /// and has not completed. A READ completion for a tag without one is a
    /// violation, not a submit.
    read_posted: Box<[bool]>,
    /// Host-data READs staged since the last flush, posted on one doorbell
    /// per CQ poll.
    read_batch: Vec<PendingRead>,
    /// Commands parked because every slot tag is held, with the capsule
    /// buffer each holds (in-capsule writes only). RDMA-only ordering
    /// window: the response SEND delivers the CQE to the host — freeing its
    /// SQ slot — before our own SEND completion is reaped and the tag
    /// released, so a conforming host can deliver the next command while all
    /// tags are busy. Park it and drain oldest-first as tags free (nvmet
    /// parks the same way on `rsp_wr_wait_list`); the old treat-as-fatal
    /// behavior tore down healthy queues under full-depth 64k bursts. More
    /// than `nslots` parked means the host broke the depth.
    parked: VecDeque<(Sqe, Option<u32>)>,
    /// Write commands (tag claimed) whose pool lease could not be satisfied,
    /// with the capsule buffer each holds (in-capsule writes only). The RDMA
    /// READ of the host data must land in the registered pool arena, so
    /// `lease_or_owned`'s private-heap fallback is unusable here; failing
    /// the command instead (the old behavior) returned DATA_XFER_ERROR with
    /// DNR — an instant EIO to the host under full-depth write bursts, since
    /// the pool is deliberately smaller than depth x MDTS. Defer instead
    /// (SPDK's pending_buf_queue shape) and retry front-only as completions
    /// release leases.
    pool_wait: VecDeque<(u16, Sqe, Option<u32>)>,
    /// Held capsule buffers released since the last flush, to re-post.
    reposts: Vec<u32>,
}

impl CommandFlow {
    /// A flow over the slot engine `core` and its send list `responses`.
    /// Allocates every buffer it will use, sized to `core`'s depth.
    pub(in crate::rdma) fn new(
        core: Rc<QueueCore<Sqe>>,
        sqhd: Rc<SqHead>,
        responses: Rc<SendList<RdmaResp>>,
        io_queue: bool,
    ) -> Self {
        let nslots = usize::from(core.sqsize);
        CommandFlow {
            core,
            sqhd,
            responses,
            io_queue,
            inflight: vec![0; nslots].into_boxed_slice(),
            pending_read: vec![Sqe::zeroed(); nslots].into_boxed_slice(),
            read_posted: vec![false; nslots].into_boxed_slice(),
            read_batch: Vec::with_capacity(nslots),
            parked: VecDeque::with_capacity(nslots),
            pool_wait: VecDeque::with_capacity(nslots),
            reposts: Vec::with_capacity(nslots),
        }
    }

    /// The queue's send list, which the reap loop drains.
    pub(in crate::rdma) fn responses(&self) -> &Rc<SendList<RdmaResp>> {
        &self.responses
    }

    /// The write command last staged for a host-data READ on `tag`, for
    /// diagnostics (its keyed SGL names the host region a failed READ hit).
    pub(in crate::rdma) fn pending_read(&self, tag: usize) -> Option<&Sqe> {
        self.pending_read.get(tag)
    }

    /// Take the command capsule in buffer `idx` of `capsules` (the queue's
    /// RECV buffer region): claim a tag and submit it, or stage its host
    /// data first, or park it. The answer says whether the buffer can be
    /// re-posted now. `capsules` is read during the call only; a held
    /// capsule is read again from the region passed to [`Self::flush`].
    ///
    /// - No host data in (or an admin queue): submitted at once.
    /// - Keyed SGL: leases the slot's pool buffer and stages the RDMA READ
    ///   ([`Flush::reads`]); [`Self::on_read_done`] submits it.
    /// - In-capsule data: copied into a pool lease and submitted; the buffer
    ///   is held while it waits for a tag or a lease.
    /// - Invalid SGLs fail without dispatch, with a queued error CQE:
    ///   `SGL_INVALID_TYPE|DNR` for an in-capsule descriptor that is not an
    ///   offset data block, `DATA_SGL_LEN_INVALID|DNR` for an empty or
    ///   out-of-bounds one.
    ///
    /// Errors: `BadIndex` when the region has no buffer `idx`,
    /// `DepthExceeded` when the parking lot is full, `Poisoned` when the
    /// queue is poisoned (before or by this call).
    pub(in crate::rdma) fn on_recv(
        &mut self,
        capsules: &[u8],
        idx: u32,
    ) -> Result<Capsule, FlowError> {
        self.live()?;
        let buf = capsule(capsules, idx).ok_or(FlowError::BadIndex(idx))?;
        let sqe = Sqe::read_from_bytes(&buf[..SQE_LEN]).map_err(|_| FlowError::ShortCapsule)?;
        // A write whose payload is IN the capsule (non-keyed SGL) holds its
        // buffer until the payload is copied into a pool lease. That is safe
        // for the ring: the command has no response yet, so the host cannot
        // send a replacement capsule for its slot (nvmet holds its recv
        // through processing for the same reason).
        let held = (host_data_in(self.io_queue, sqe.opcode)
            && sqe.as_bytes()[SGL_TYPE_OFFSET] >> 4 != KEYED_SGL_TYPE_HI)
            .then_some(idx);
        let state = match self.core.claim_tag() {
            Some(tag) => self.route(capsules, tag, sqe, held)?,
            None => {
                // Every tag is held: park, don't kill (see `parked`). Only a
                // host past the negotiated depth overruns the lot.
                if self.parked.len() >= usize::from(self.core.sqsize) {
                    return Err(FlowError::DepthExceeded);
                }
                self.parked.push_back((sqe, held));
                if held.is_some() {
                    Capsule::Hold
                } else {
                    Capsule::Repost
                }
            }
        };
        self.live()?;
        Ok(state)
    }

    /// The host-data READ of `tag` (the low bits of the completion's wr_id)
    /// completed: the slot holds the write data, so submit the command.
    ///
    /// Errors: `BadTag` when it is not a tag of this queue; `NoPendingRead`
    /// when the tag has no READ posted, which also poisons the queue (a
    /// submit would hand a stale command to the slot task); `Poisoned`.
    pub(in crate::rdma) fn on_read_done(&mut self, tag: u32) -> Result<(), FlowError> {
        self.live()?;
        let tag = self.tag(tag)?;
        let i = usize::from(tag);
        if !self.read_posted[i] {
            self.core.slots.poison(Violation {
                tag,
                op: "rdma read completion",
                found: self.core.slots.slot(tag).state(),
            });
            return Err(FlowError::NoPendingRead(tag));
        }
        self.read_posted[i] = false;
        self.core.submit(tag, self.pending_read[i]);
        self.live()
    }

    /// After a CQ poll: run the deferred work its completions may have
    /// unblocked, and hand back what to post. Retries `pool_wait` front-first
    /// (leases freed), then un-parks commands oldest-first (tags freed), so
    /// freed pages go to commands that already hold tags, and un-parked
    /// writes join this poll's READ batch. `capsules` is the region
    /// [`Self::on_recv`] read the held capsules from.
    ///
    /// The once-per-poll poison check: `Poisoned` when the queue is poisoned
    /// (by the poll's events, a slot task, or this call), and then nothing
    /// is handed back.
    pub(in crate::rdma) fn flush(&mut self, capsules: &[u8]) -> Result<Flush<'_>, FlowError> {
        self.live()?;
        // Leases freed by this poll's response completions: the oldest
        // deferred stage first, and none past it (head-of-line, like SPDK's
        // pending queues: a big front request is not starved by smaller ones
        // behind it).
        while let Some(&(tag, sqe, held)) = self.pool_wait.front() {
            let staged = match held {
                Some(idx) => self.try_stage_inline(capsules, tag, sqe, idx)?,
                None => self.try_stage_write(tag, sqe, staged_len(&sqe)),
            };
            if !staged {
                break;
            }
            self.pool_wait.pop_front();
            if let Some(idx) = held {
                self.reposts.push(idx);
            }
            self.live()?;
        }
        // Tags freed by this poll's response completions: un-park the oldest
        // commands, after the deferred stages took the freed pages.
        while let Some(&(sqe, held)) = self.parked.front() {
            let Some(tag) = self.core.claim_tag() else {
                break;
            };
            self.parked.pop_front();
            if let (Some(idx), Capsule::Repost) = (held, self.route(capsules, tag, sqe, held)?) {
                self.reposts.push(idx);
            }
            self.live()?;
        }
        self.live()?;
        Ok(Flush {
            reposts: self.reposts.drain(..),
            reads: self.read_batch.drain(..),
        })
    }

    /// Plan the work requests of the finished response `resp`: an RDMA WRITE
    /// of its read data to the command's keyed SGL (when it has any), then
    /// the SEND of its CQE, with invalidation when the command asked for it.
    /// Counts them in flight for its tag (1, or 2 with the WRITE), so the
    /// tag is released once [`Self::on_response_done`] has seen them all.
    ///
    /// Refusals: `Poisoned` when the tag still has response WRs in flight (a
    /// second response's SEND completion would release the slot under the
    /// other), which poisons the queue, or when the queue is already
    /// poisoned; `BadTag` when it is not a tag of this queue. Allocates
    /// nothing.
    pub(in crate::rdma) fn plan_response(
        &mut self,
        resp: &RdmaResp,
    ) -> Result<ResponseWrs, FlowError> {
        self.live()?;
        let tag = resp.tag;
        // Unreachable from the slot tasks (their tags come from this queue);
        // refused without panicking all the same.
        let Some(inflight) = self.inflight.get_mut(usize::from(tag)) else {
            return Err(FlowError::BadTag(u32::from(tag)));
        };
        if *inflight != 0 {
            let v = Violation {
                tag,
                op: "rdma response post",
                found: self.core.slots.slot(tag).state(),
            };
            self.core.slots.poison(v);
            return Err(FlowError::Poisoned(v));
        }
        let write = (resp.outcome.data_len > 0).then(|| {
            let dst = parse_keyed_sgl(&resp.cmd);
            HostRegion {
                rkey: dst.rkey,
                addr: dst.addr,
                len: resp.outcome.data_len,
            }
        });
        *inflight = if write.is_some() { 2 } else { 1 };
        Ok(ResponseWrs {
            tag,
            write,
            invalidate: invalidate_rkey_for(&resp.cmd),
            cqe: resp.outcome.cqe,
        })
    }

    /// One response WR of `tag` (the read-data WRITE or the CQE SEND)
    /// completed: count it down, and release the slot after the last one,
    /// when the NIC no longer reads the slot's data or its CQE staging.
    ///
    /// `tag` is the low bits of the completion's wr_id. Errors: `BadTag` when
    /// it is not a tag of this queue; `SpuriousCompletion` when the tag has
    /// no response WR in flight, which also poisons the queue (releasing
    /// would hand the slot to a new command while the NIC may still read it);
    /// `Poisoned`, including when the release itself was refused.
    pub(in crate::rdma) fn on_response_done(&mut self, tag: u32) -> Result<(), FlowError> {
        self.live()?;
        let tag = self.tag(tag)?;
        let n = &mut self.inflight[usize::from(tag)];
        if *n == 0 {
            self.core.slots.poison(Violation {
                tag,
                op: "rdma response completion",
                found: self.core.slots.slot(tag).state(),
            });
            return Err(FlowError::SpuriousCompletion(tag));
        }
        *n -= 1;
        if *n == 0 {
            self.core.slots.release_tag(tag);
            // A refused release (the slot was not `Responding`) poisoned the
            // queue: report it now, so the batch goes no further.
            self.live()?;
        }
        Ok(())
    }

    /// `Err(Poisoned)` once the queue is poisoned: a poisoned flow makes no
    /// further slot transition. One `Cell` read.
    fn live(&self) -> Result<(), FlowError> {
        match self.core.slots.violation() {
            None => Ok(()),
            Some(v) => Err(FlowError::Poisoned(v)),
        }
    }

    /// `raw` (the low bits of a completion's wr_id) as a tag of this queue.
    fn tag(&self, raw: u32) -> Result<u16, FlowError> {
        u16::try_from(raw)
            .ok()
            .filter(|&t| t < self.core.sqsize)
            .ok_or(FlowError::BadTag(raw))
    }

    /// Route a claimed command (from [`Self::on_recv`], or un-parked by
    /// [`Self::flush`]): submit it, or stage its host data, or fail it
    /// without dispatch. `held` is the capsule buffer an in-capsule write
    /// still holds; the answer is `Hold` only while it still does.
    fn route(
        &mut self,
        capsules: &[u8],
        tag: u16,
        sqe: Sqe,
        held: Option<u32>,
    ) -> Result<Capsule, FlowError> {
        if !host_data_in(self.io_queue, sqe.opcode) {
            self.core.submit(tag, sqe);
            return Ok(Capsule::Repost);
        }
        if let Some(idx) = held {
            // In-capsule write data (IOCCSZ advertises one page). Anything
            // but a data-block/offset descriptor within the in-capsule bounds
            // is rejected (mirrors nvmet_rdma_map_sgl_inline); the payload is
            // then not used, so the buffer is released.
            if sqe.as_bytes()[SGL_TYPE_OFFSET] != INLINE_SGL_TYPE {
                self.fail(tag, &sqe, status::SGL_INVALID_TYPE | status::DNR);
                return Ok(Capsule::Repost);
            }
            if inline_payload(&sqe).is_none() {
                self.fail(tag, &sqe, status::DATA_SGL_LEN_INVALID | status::DNR);
                return Ok(Capsule::Repost);
            }
            if self.try_stage_inline(capsules, tag, sqe, idx)? {
                return Ok(Capsule::Repost);
            }
            self.pool_wait.push_back((tag, sqe, held));
            return Ok(Capsule::Hold);
        }
        let len = staged_len(&sqe);
        if len == 0 {
            self.fail(tag, &sqe, status::DATA_SGL_LEN_INVALID | status::DNR);
            return Ok(Capsule::Repost);
        }
        if !self.try_stage_write(tag, sqe, len) {
            // Pool momentarily full: the lease must come from the registered
            // arena (it is the RDMA READ's local target), so defer, do NOT
            // fail; `flush` retries it as leases free.
            self.pool_wait.push_back((tag, sqe, None));
        }
        Ok(Capsule::Repost)
    }

    /// Stage an in-capsule write whose descriptor `route` validated: lease
    /// the pool buffer, copy the payload out of capsule buffer `idx`, and
    /// submit (the data is already here: no RDMA READ). `false` when the
    /// pool cannot satisfy the lease right now (the capsule stays held).
    fn try_stage_inline(
        &mut self,
        capsules: &[u8],
        tag: u16,
        sqe: Sqe,
        idx: u32,
    ) -> Result<bool, FlowError> {
        // `route` validated the descriptor against the capsule size, so only
        // a region without buffer `idx` can fail here.
        let payload = capsule(capsules, idx)
            .zip(inline_payload(&sqe))
            .and_then(|(buf, range)| buf.get(range))
            .ok_or(FlowError::BadIndex(idx))?;
        if !self.core.slots.try_lease(tag, payload.len()) {
            return Ok(false);
        }
        let slot = self.core.slots.slot(tag);
        // At most ICD_LEN (one page).
        slot.set_data_len(u32::try_from(payload.len()).unwrap_or(u32::MAX));
        // ~100 ns for a 4k page: three orders cheaper than the RDMA READ
        // round trip it replaces.
        slot.data().write_at(0, payload);
        self.core.submit(tag, sqe);
        Ok(true)
    }

    /// Stage a validated keyed write of `len` (> 0, <= MDTS) bytes: lease
    /// its pool buffer, stash the SQE, and stage the host-data RDMA READ in
    /// this poll's batch; the READ's completion submits it
    /// ([`Self::on_read_done`]). `false` (nothing staged) when the pool
    /// cannot satisfy the lease right now.
    fn try_stage_write(&mut self, tag: u16, sqe: Sqe, len: usize) -> bool {
        if !self.core.slots.try_lease(tag, len) {
            return false;
        }
        // At most MDTS (`staged_len`).
        let len = u32::try_from(len).unwrap_or(u32::MAX);
        // io::write/dsm check `data_len()` (the *received* length), so set it
        // to the SGL-advertised length the RDMA READ will fill.
        self.core.slots.slot(tag).set_data_len(len);
        let sgl = parse_keyed_sgl(&sqe);
        let i = usize::from(tag);
        self.pending_read[i] = sqe;
        self.read_posted[i] = true;
        self.read_batch.push(PendingRead {
            tag,
            src: HostRegion {
                rkey: sgl.rkey,
                addr: sgl.addr,
                len,
            },
        });
        true
    }

    /// Fail a still-`Receiving` command without dispatching it (the slot task
    /// never sees it): step the slot to `Responding` and queue an error CQE,
    /// built as dispatch builds its CQEs (this queue's id, the next SQ head).
    /// A refused step poisons the queue and queues nothing.
    fn fail(&self, tag: u16, sqe: &Sqe, status: u16) {
        if !self.core.slots.respond_receiving(tag) {
            return;
        }
        let cqe = Cqe::new(0, self.sqhd.advance(), self.core.qid, sqe.cid.get(), status);
        self.responses.push(RdmaResp {
            tag,
            cmd: *sqe,
            outcome: Outcome::status(cqe),
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::task::{Context, Poll, Waker};

    use crate::MDTS_BYTES;
    use crate::spec::io_opcode;
    use ioutgt::engine::pool::PAGE;
    use ioutgt::engine::slotq::SlotState;

    use super::*;

    /// Slots (and capsule buffers) in the test queue.
    const NSLOTS: u16 = 4;
    /// Keyed SGL type byte: data block, no invalidation.
    const KEYED: u8 = 0x40;
    /// Keyed SGL type byte: data block, invalidate the host's rkey.
    const KEYED_INVALIDATE: u8 = 0x4F;

    /// A flow over a fresh IO queue of [`NSLOTS`] slots and a 16-page pool.
    fn flow() -> CommandFlow {
        flow_with(true, 16 * PAGE)
    }

    /// A flow over a fresh queue of [`NSLOTS`] slots: an IO queue (qid 1) or
    /// the admin queue (qid 0), with a `pool_bytes` pool.
    fn flow_with(io_queue: bool, pool_bytes: usize) -> CommandFlow {
        let qid = u16::from(io_queue);
        let core = QueueCore::new(qid, NSLOTS, pool_bytes, Sqe::zeroed());
        CommandFlow::new(
            core,
            SqHead::new(NSLOTS, false),
            Rc::new(SendList::new(NSLOTS)),
            io_queue,
        )
    }

    /// `n` as a `u32` length.
    fn n32(n: usize) -> u32 {
        u32::try_from(n).expect("fits u32")
    }

    /// The queue's RECV buffer region: [`NSLOTS`] zeroed capsule buffers.
    fn capsules() -> Vec<u8> {
        vec![0; usize::from(NSLOTS) * CAPSULE_LEN]
    }

    /// Write `cmd` into capsule buffer `idx`.
    fn put(caps: &mut [u8], idx: u32, cmd: &Sqe) {
        caps[idx as usize * CAPSULE_LEN..][..SQE_LEN].copy_from_slice(cmd.as_bytes());
    }

    /// Write `data` into capsule buffer `idx`'s in-capsule data at `off`.
    fn put_data(caps: &mut [u8], idx: u32, off: usize, data: &[u8]) {
        caps[idx as usize * CAPSULE_LEN + SQE_LEN + off..][..data.len()].copy_from_slice(data);
    }

    /// `cmd` with its opcode and command id set.
    fn with_op(mut cmd: Sqe, opcode: u8, cid: u16) -> Sqe {
        cmd.opcode = opcode;
        cmd.cid.set(cid);
        cmd
    }

    /// Claim a tag and step it to `Responding`, where a slot task leaves it
    /// once its response is queued.
    fn responding(flow: &CommandFlow) -> u16 {
        let tag = flow.core.claim_tag().expect("a free tag");
        assert!(flow.core.respond_receiving(tag));
        tag
    }

    /// Claim a tag holding a `len`-byte pool lease, stepped to `Responding`:
    /// pool pages that come back when the tag is [`release`]d.
    fn hog(flow: &CommandFlow, len: usize) -> u16 {
        let tag = flow.core.claim_tag().expect("a free tag");
        assert!(flow.core.slots.try_lease(tag, len), "the pool has {len} B");
        assert!(flow.core.respond_receiving(tag));
        tag
    }

    /// A command whose keyed SGL (type byte `ty`) names `len` bytes at
    /// `addr` under `rkey`.
    fn keyed_cmd(ty: u8, rkey: u32, addr: u64, len: u32) -> Sqe {
        let mut sqe = Sqe::zeroed();
        let b = sqe.as_mut_bytes();
        b[24..32].copy_from_slice(&addr.to_le_bytes());
        b[32..35].copy_from_slice(&len.to_le_bytes()[..3]);
        b[35..39].copy_from_slice(&rkey.to_le_bytes());
        b[SGL_TYPE_OFFSET] = ty;
        sqe
    }

    /// An IO write of `len` bytes of host-resident data (keyed SGL).
    fn keyed_write(cid: u16, rkey: u32, addr: u64, len: u32) -> Sqe {
        with_op(keyed_cmd(KEYED, rkey, addr, len), io_opcode::WRITE, cid)
    }

    /// An IO write whose `len` bytes of data ride in the capsule at `off`,
    /// under SGL type byte `ty` ([`INLINE_SGL_TYPE`] when valid).
    fn inline_write(cid: u16, ty: u8, off: u64, len: u32) -> Sqe {
        let mut sqe = Sqe::zeroed();
        let b = sqe.as_mut_bytes();
        b[24..32].copy_from_slice(&off.to_le_bytes());
        b[32..36].copy_from_slice(&len.to_le_bytes());
        b[SGL_TYPE_OFFSET] = ty;
        with_op(sqe, io_opcode::WRITE, cid)
    }

    /// An IO read: no host data in.
    fn io_read(cid: u16) -> Sqe {
        with_op(keyed_cmd(KEYED, 0xAB, 0x1000, 4096), io_opcode::READ, cid)
    }

    /// `tag`'s response to `cmd`, with `data_len` bytes of read data.
    fn resp(tag: u16, cmd: Sqe, data_len: u32) -> RdmaResp {
        let cqe = Cqe::new(0, 1, 1, 0x1234, 0);
        RdmaResp {
            tag,
            cmd,
            outcome: Outcome::with_data(cqe, data_len),
        }
    }

    fn inflight(flow: &CommandFlow, tag: u16) -> u8 {
        flow.inflight[usize::from(tag)]
    }

    /// Claim every free tag, asserting they are all distinct.
    fn claim_all(flow: &CommandFlow) -> Vec<u16> {
        let tags: Vec<u16> = std::iter::from_fn(|| flow.core.claim_tag()).collect();
        let distinct: BTreeSet<u16> = tags.iter().copied().collect();
        assert_eq!(distinct.len(), tags.len(), "duplicate tags: {tags:?}");
        tags
    }

    /// The tags whose slots are in `state`.
    fn tags_in(flow: &CommandFlow, state: SlotState) -> Vec<u16> {
        (0..NSLOTS)
            .filter(|&t| flow.core.slot(t).state() == state)
            .collect()
    }

    /// The one tag whose slot is in `state`.
    fn the_tag(flow: &CommandFlow, state: SlotState) -> u16 {
        let tags = tags_in(flow, state);
        assert_eq!(tags.len(), 1, "{state:?} tags: {tags:?}");
        tags[0]
    }

    /// The first `len` bytes of `tag`'s slot data.
    fn data(flow: &CommandFlow, tag: u16, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        flow.core
            .slot(tag)
            .data()
            .for_each_seg(0, len, |s| out.extend_from_slice(s));
        out
    }

    /// The status code (SCT << 8 | SC, with DNR) of a queued response.
    fn status_of(r: &RdmaResp) -> u16 {
        r.outcome.cqe.status.get() >> 1
    }

    /// Flush, collecting what the shell would post.
    fn flushed(flow: &mut CommandFlow, caps: &[u8]) -> (Vec<u32>, Vec<PendingRead>) {
        let Flush { reposts, reads } = flow.flush(caps).expect("flush");
        (reposts.collect(), reads.collect())
    }

    /// Run `tag`'s slot task up to its response, as `ioutgt::queue` does:
    /// take the command (Ready → Executing) and step to Responding.
    fn execute(flow: &CommandFlow, tag: u16) -> Sqe {
        let mut fut = std::pin::pin!(flow.core.await_command(tag));
        let Poll::Ready(cmd) = fut.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
            panic!("tag {tag} is not Ready");
        };
        assert!(flow.core.begin_respond(tag));
        cmd
    }

    /// Finish `tag` the way the reap loop would: respond (from where the flow
    /// left it), plan the response and complete its SEND, which releases the
    /// tag and its lease.
    fn release(flow: &mut CommandFlow, tag: u16) {
        match flow.core.slot(tag).state() {
            SlotState::Receiving => assert!(flow.core.respond_receiving(tag)),
            SlotState::Ready => {
                execute(flow, tag);
            }
            SlotState::Responding => {}
            s => panic!("tag {tag} is {s:?}"),
        }
        flow.plan_response(&resp(tag, Sqe::zeroed(), 0))
            .expect("planned");
        assert_eq!(flow.on_response_done(u32::from(tag)), Ok(()));
        assert_eq!(flow.core.slot(tag).state(), SlotState::Free);
    }

    /// The capacities of the flow's growable buffers.
    fn capacities(flow: &CommandFlow) -> [usize; 4] {
        [
            flow.reposts.capacity(),
            flow.read_batch.capacity(),
            flow.parked.capacity(),
            flow.pool_wait.capacity(),
        ]
    }

    fn test_violation() -> Violation {
        Violation {
            tag: 1,
            op: "test",
            found: SlotState::Free,
        }
    }

    // ---- response side ----

    #[test]
    fn plan_bare_cqe_one_wr() {
        let mut flow = flow();
        let tag = responding(&flow);
        let r = resp(tag, keyed_cmd(KEYED, 0xAB, 0x1000, 4096), 0);
        let wrs = flow.plan_response(&r).expect("planned");
        assert_eq!(wrs.tag, tag);
        assert_eq!(wrs.write, None, "no read data: no WRITE");
        assert_eq!(wrs.invalidate, None);
        assert_eq!(wrs.cqe.as_bytes(), r.outcome.cqe.as_bytes());
        assert_eq!(inflight(&flow, tag), 1, "the SEND alone");
        assert_eq!(flow.core.violation(), None);
    }

    #[test]
    fn plan_read_data_writes_then_sends() {
        let mut flow = flow();
        let tag = responding(&flow);
        // The SGL offers 64 KiB; dispatch produced 8 KiB.
        let r = resp(
            tag,
            keyed_cmd(KEYED, 0xDEAD_BEEF, 0x1_0000_2000, 64 * 1024),
            8192,
        );
        let wrs = flow.plan_response(&r).expect("planned");
        assert_eq!(
            wrs.write,
            Some(HostRegion {
                rkey: 0xDEAD_BEEF,
                addr: 0x1_0000_2000,
                len: 8192,
            }),
            "the WRITE goes to the command's keyed SGL, for the data length"
        );
        assert_eq!(wrs.invalidate, None);
        assert_eq!(wrs.cqe.as_bytes(), r.outcome.cqe.as_bytes());
        assert_eq!(inflight(&flow, tag), 2, "the WRITE and the SEND");
    }

    #[test]
    fn plan_honors_send_with_invalidate() {
        let mut flow = flow();
        let tag = responding(&flow);
        let wrs = flow
            .plan_response(&resp(
                tag,
                keyed_cmd(KEYED_INVALIDATE, 0xCAFE, 0x2000, 4096),
                4096,
            ))
            .expect("planned");
        assert_eq!(wrs.invalidate, Some(0xCAFE));
        assert_eq!(wrs.write.map(|w| w.rkey), Some(0xCAFE));

        // Invalidation does not depend on read data (a failed read too).
        let tag = responding(&flow);
        let wrs = flow
            .plan_response(&resp(
                tag,
                keyed_cmd(KEYED_INVALIDATE, 0xBEEF, 0x2000, 4096),
                0,
            ))
            .expect("planned");
        assert_eq!((wrs.write, wrs.invalidate), (None, Some(0xBEEF)));

        // A plain keyed SGL asks for none.
        let tag = responding(&flow);
        let wrs = flow
            .plan_response(&resp(tag, keyed_cmd(KEYED, 0xF00D, 0x2000, 4096), 4096))
            .expect("planned");
        assert_eq!(wrs.invalidate, None);
    }

    #[test]
    fn plan_response_with_inflight_nonzero_is_fatal() {
        let mut flow = flow();
        let tag = responding(&flow);
        let first = resp(tag, keyed_cmd(KEYED, 1, 0x1000, 4096), 4096);
        assert!(flow.plan_response(&first).is_ok());
        assert_eq!(inflight(&flow, tag), 2);

        // A second response while the first's WRs are in flight: its SEND
        // completion would release the slot under the other.
        let second = resp(tag, Sqe::zeroed(), 0);
        let err = flow.plan_response(&second).expect_err("no WRs");
        let v = flow.core.violation().expect("the queue is poisoned");
        assert_eq!(err, FlowError::Poisoned(v));
        assert_eq!((v.tag, v.found), (tag, SlotState::Responding));
        assert_eq!(inflight(&flow, tag), 2, "the count is not overwritten");
    }

    #[test]
    fn release_after_last_response_wr() {
        let mut flow = flow();
        let tag = responding(&flow);
        let r = resp(tag, keyed_cmd(KEYED, 1, 0x1000, 4096), 4096);
        assert!(flow.plan_response(&r).is_ok());
        let free = flow.core.free_tags();

        // The WRITE completes: the SEND still reads the slot.
        assert_eq!(flow.on_response_done(u32::from(tag)), Ok(()));
        assert_eq!(inflight(&flow, tag), 1);
        assert_eq!(flow.core.slot(tag).state(), SlotState::Responding);
        assert_eq!(flow.core.free_tags(), free);

        // The SEND completes: the slot is free, its tag on the freelist once.
        assert_eq!(flow.on_response_done(u32::from(tag)), Ok(()));
        assert_eq!(inflight(&flow, tag), 0);
        assert_eq!(flow.core.slot(tag).state(), SlotState::Free);
        assert_eq!(flow.core.free_tags(), free + 1);
        let claimed = claim_all(&flow);
        assert_eq!(claimed.iter().filter(|&&t| t == tag).count(), 1);
        assert_eq!(flow.core.violation(), None);
    }

    #[test]
    fn spurious_response_completion_is_fatal() {
        let mut flow = flow();
        let tag = responding(&flow);
        assert!(flow.plan_response(&resp(tag, Sqe::zeroed(), 0)).is_ok());
        assert_eq!(flow.on_response_done(u32::from(tag)), Ok(()));
        assert_eq!(flow.core.slot(tag).state(), SlotState::Free);
        let free = flow.core.free_tags();

        // A second completion for the released tag must not release it again.
        assert_eq!(
            flow.on_response_done(u32::from(tag)),
            Err(FlowError::SpuriousCompletion(tag))
        );
        assert_eq!(flow.core.free_tags(), free, "nothing released");
        let v = flow.core.violation().expect("the queue is poisoned");
        assert_eq!((v.tag, v.found), (tag, SlotState::Free));
        // The tag is on the freelist once: the next NSLOTS claims are distinct.
        let claimed: Vec<u16> = (0..NSLOTS)
            .map(|_| flow.core.claim_tag().expect("a free tag"))
            .collect();
        let distinct: BTreeSet<u16> = claimed.iter().copied().collect();
        assert_eq!(distinct.len(), usize::from(NSLOTS), "claims: {claimed:?}");
    }

    /// A tag this queue does not have is an input error on every path: no
    /// panic, no slot touched, and no poison, since there is no slot whose
    /// lifecycle broke (see `FlowError`).
    #[test]
    fn out_of_range_tag_is_fatal() {
        let mut flow = flow();
        for tag in [
            u32::from(NSLOTS),
            u32::from(u16::MAX),
            u32::from(u16::MAX) + 1,
            u32::MAX,
        ] {
            assert_eq!(flow.on_response_done(tag), Err(FlowError::BadTag(tag)));
            assert_eq!(flow.on_read_done(tag), Err(FlowError::BadTag(tag)));
        }
        // A response for a tag this queue does not have plans no WRs.
        assert_eq!(
            flow.plan_response(&resp(NSLOTS, Sqe::zeroed(), 4096))
                .map(|w| w.tag),
            Err(FlowError::BadTag(u32::from(NSLOTS)))
        );
        assert_eq!(flow.core.free_tags(), usize::from(NSLOTS));
        assert_eq!(flow.core.violation(), None);
    }

    /// A release the slot engine refuses (the slot is not `Responding`) is
    /// reported, so the shell stops the CQ batch right there.
    #[test]
    fn refused_release_is_reported_as_poisoned() {
        let mut flow = flow();
        // Planned while still Receiving: no slot task responded.
        let tag = flow.core.claim_tag().expect("a free tag");
        assert!(flow.plan_response(&resp(tag, Sqe::zeroed(), 0)).is_ok());
        let got = flow.on_response_done(u32::from(tag));
        let v = flow.core.violation().expect("release_tag refused");
        assert_eq!(
            (v.tag, v.op, v.found),
            (tag, "release_tag", SlotState::Receiving)
        );
        assert_eq!(got, Err(FlowError::Poisoned(v)));
        assert_eq!(flow.core.slot(tag).state(), SlotState::Receiving);
    }

    // ---- intake ----

    #[test]
    fn io_read_submits_and_reposts() {
        let mut flow = flow();
        let mut caps = capsules();
        let cmd = io_read(7);
        put(&mut caps, 2, &cmd);
        assert_eq!(flow.on_recv(&caps, 2), Ok(Capsule::Repost));
        let tag = the_tag(&flow, SlotState::Ready);
        assert_eq!(flow.core.slot(tag).cmd().as_bytes(), cmd.as_bytes());
        assert!(
            flow.core.slot(tag).data().is_empty(),
            "no data in: no lease"
        );
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
        assert!(flow.responses.try_next().is_none());
        assert_eq!(flow.core.violation(), None);
    }

    #[test]
    fn keyed_write_stages_read_then_submits_on_read_done() {
        let mut flow = flow();
        let mut caps = capsules();
        let cmd = keyed_write(9, 0xBEEF, 0x1_0000_0000, 8192);
        put(&mut caps, 1, &cmd);
        assert_eq!(
            flow.on_recv(&caps, 1),
            Ok(Capsule::Repost),
            "keyed data is not in the capsule"
        );
        let tag = the_tag(&flow, SlotState::Receiving);
        assert_eq!(flow.core.slot(tag).data_len(), 8192);
        assert!(flow.core.slot(tag).data().len() >= 8192, "leased");

        let (reposts, reads) = flushed(&mut flow, &caps);
        assert!(reposts.is_empty());
        assert_eq!(
            reads,
            vec![PendingRead {
                tag,
                src: HostRegion {
                    rkey: 0xBEEF,
                    addr: 0x1_0000_0000,
                    len: 8192,
                },
            }]
        );
        assert_eq!(
            flow.core.slot(tag).state(),
            SlotState::Receiving,
            "not submitted before the data is in"
        );
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "staged once");

        assert_eq!(flow.on_read_done(u32::from(tag)), Ok(()));
        assert_eq!(flow.core.slot(tag).state(), SlotState::Ready);
        assert_eq!(flow.core.slot(tag).cmd().as_bytes(), cmd.as_bytes());
        assert_eq!(flow.core.violation(), None);
    }

    #[test]
    fn keyed_write_zero_len_fails_dnr() {
        let mut flow = flow();
        let mut caps = capsules();
        put(&mut caps, 0, &keyed_write(0x55, 0xBEEF, 0x2000, 0));
        assert_eq!(flow.on_recv(&caps, 0), Ok(Capsule::Repost));
        let tag = the_tag(&flow, SlotState::Responding);
        assert_eq!(flow.core.executing(), 0, "never dispatched");
        assert!(flow.core.slot(tag).data().is_empty(), "no lease");
        let r = flow.responses.try_next().expect("an error response");
        assert_eq!(r.tag, tag);
        assert_eq!(status_of(&r), status::DATA_SGL_LEN_INVALID | status::DNR);
        assert_eq!(r.outcome.cqe.cid.get(), 0x55);
        assert_eq!(r.outcome.data_len, 0);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "no READ");
    }

    #[test]
    fn keyed_write_len_clamped_to_mdts() {
        let mut flow = flow_with(true, 2 * MDTS_BYTES as usize);
        let mut caps = capsules();
        put(&mut caps, 0, &keyed_write(1, 7, 0x4000, 0xFF_FFFF));
        assert_eq!(flow.on_recv(&caps, 0), Ok(Capsule::Repost));
        let tag = the_tag(&flow, SlotState::Receiving);
        assert_eq!(flow.core.slot(tag).data_len(), MDTS_BYTES);
        let (_, reads) = flushed(&mut flow, &caps);
        assert_eq!(
            reads,
            vec![PendingRead {
                tag,
                src: HostRegion {
                    rkey: 7,
                    addr: 0x4000,
                    len: MDTS_BYTES,
                },
            }]
        );
    }

    #[test]
    fn inline_write_copies_payload_and_reposts() {
        let mut flow = flow();
        let mut caps = capsules();
        let payload: Vec<u8> = (0..=255u8).cycle().skip(3).take(1000).collect();
        let cmd = inline_write(3, INLINE_SGL_TYPE, 16, 1000);
        put(&mut caps, 3, &cmd);
        put_data(&mut caps, 3, 16, &payload);
        assert_eq!(
            flow.on_recv(&caps, 3),
            Ok(Capsule::Repost),
            "the payload is copied out"
        );
        let tag = the_tag(&flow, SlotState::Ready);
        assert_eq!(flow.core.slot(tag).cmd().as_bytes(), cmd.as_bytes());
        assert_eq!(flow.core.slot(tag).data_len(), 1000);
        assert_eq!(data(&flow, tag, 1000), payload);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "no READ");

        // The whole in-capsule allowance is accepted.
        let full: Vec<u8> = (0..=255u8).cycle().take(ICD_LEN).collect();
        put(
            &mut caps,
            0,
            &inline_write(4, INLINE_SGL_TYPE, 0, n32(ICD_LEN)),
        );
        put_data(&mut caps, 0, 0, &full);
        assert_eq!(flow.on_recv(&caps, 0), Ok(Capsule::Repost));
        let tags = tags_in(&flow, SlotState::Ready);
        let tag = tags.into_iter().find(|&t| t != tag).expect("a second");
        assert_eq!(data(&flow, tag, ICD_LEN), full);
        assert!(flow.responses.try_next().is_none());
    }

    #[test]
    fn inline_bad_type_fails_and_reposts() {
        let mut flow = flow();
        let mut caps = capsules();
        // Not keyed (high nibble != 4), and not a data block with offset.
        for (idx, ty) in [(0u32, 0x00u8), (1, 0x5A), (2, 0x0F)] {
            let cid = 0x100 + u16::from(ty);
            put(&mut caps, idx, &inline_write(cid, ty, 0, 512));
            assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Repost), "{ty:#x}");
            let r = flow.responses.try_next().expect("an error response");
            assert_eq!(
                status_of(&r),
                status::SGL_INVALID_TYPE | status::DNR,
                "{ty:#x}"
            );
            assert_eq!(r.outcome.cqe.cid.get(), cid);
            assert_eq!(flow.core.slot(r.tag).state(), SlotState::Responding);
            assert!(flow.core.slot(r.tag).data().is_empty(), "no lease");
        }
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
    }

    #[test]
    fn inline_out_of_bounds_fails_and_reposts() {
        let mut flow = flow();
        let mut caps = capsules();
        let icd = n32(ICD_LEN);
        for (idx, off, len) in [
            (0u32, 0u64, 0u32),
            (1, 0, icd + 1),
            (2, 1, icd),
            (3, u64::MAX, 1),
        ] {
            put(
                &mut caps,
                idx,
                &inline_write(0x200, INLINE_SGL_TYPE, off, len),
            );
            assert_eq!(
                flow.on_recv(&caps, idx),
                Ok(Capsule::Repost),
                "off {off} len {len}"
            );
            let r = flow.responses.try_next().expect("an error response");
            assert_eq!(
                status_of(&r),
                status::DATA_SGL_LEN_INVALID | status::DNR,
                "off {off} len {len}"
            );
            assert_eq!(flow.core.slot(r.tag).state(), SlotState::Responding);
            assert!(flow.core.slot(r.tag).data().is_empty(), "no lease");
        }
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
    }

    #[test]
    fn admin_queue_never_stages_host_data() {
        let mut flow = flow_with(false, 16 * PAGE);
        let mut caps = capsules();
        // IO host-data opcodes, as the admin queue sees them: plain commands.
        let cmds = [
            keyed_write(1, 1, 0x1000, 4096),
            inline_write(2, INLINE_SGL_TYPE, 0, 512),
            with_op(keyed_cmd(KEYED, 1, 0x1000, 4096), io_opcode::DSM, 3),
            keyed_write(4, 1, 0x1000, 0),
        ];
        for (idx, cmd) in (0u32..).zip(&cmds) {
            put(&mut caps, idx, cmd);
            assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Repost));
        }
        assert_eq!(tags_in(&flow, SlotState::Ready).len(), cmds.len());
        for tag in 0..NSLOTS {
            assert!(flow.core.slot(tag).data().is_empty(), "no lease");
        }
        assert!(flow.responses.try_next().is_none(), "nothing failed");
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "no READ");
    }

    #[test]
    fn tag_exhaustion_parks_and_unparks_fifo() {
        let mut flow = flow();
        let mut caps = capsules();
        let busy: Vec<u16> = (0..NSLOTS).map(|_| responding(&flow)).collect();
        for (idx, cid) in [(0u32, 10u16), (1, 11), (2, 12)] {
            put(&mut caps, idx, &io_read(cid));
            assert_eq!(
                flow.on_recv(&caps, idx),
                Ok(Capsule::Repost),
                "a parked command keeps a copy of its SQE"
            );
        }
        assert_eq!(flow.parked.len(), 3);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "no tag freed");
        assert!(tags_in(&flow, SlotState::Ready).is_empty());

        // Each freed tag un-parks the oldest command.
        for (i, cid) in [10u16, 11, 12].into_iter().enumerate() {
            release(&mut flow, busy[i]);
            assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
            let tag = the_tag(&flow, SlotState::Ready);
            assert_eq!(execute(&flow, tag).cid.get(), cid);
        }
        assert!(flow.parked.is_empty());
        assert_eq!(flow.core.violation(), None);
    }

    #[test]
    fn parked_inline_holds_capsule_until_unparked() {
        let mut flow = flow();
        let mut caps = capsules();
        let busy: Vec<u16> = (0..NSLOTS).map(|_| responding(&flow)).collect();
        put(&mut caps, 1, &io_read(20));
        assert_eq!(flow.on_recv(&caps, 1), Ok(Capsule::Repost));
        let payload = [0xA5u8; 512];
        put(&mut caps, 3, &inline_write(21, INLINE_SGL_TYPE, 0, 512));
        put_data(&mut caps, 3, 0, &payload);
        assert_eq!(
            flow.on_recv(&caps, 3),
            Ok(Capsule::Hold),
            "its payload is still in the capsule"
        );
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "still held");

        // The first freed tag goes to the older command, a read: its capsule
        // was re-posted on arrival.
        release(&mut flow, busy[0]);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
        let tag = the_tag(&flow, SlotState::Ready);
        assert_eq!(execute(&flow, tag).cid.get(), 20);

        // The next one un-parks the write: payload copied, capsule released.
        release(&mut flow, busy[1]);
        assert_eq!(flushed(&mut flow, &caps), (vec![3], vec![]));
        let tag = the_tag(&flow, SlotState::Ready);
        assert_eq!(flow.core.slot(tag).cmd().cid.get(), 21);
        assert_eq!(flow.core.slot(tag).data_len(), 512);
        assert_eq!(data(&flow, tag, 512), payload);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "reposted once");
    }

    /// An un-parked in-capsule write that finds the pool full waits in
    /// `pool_wait`, still holding its capsule; the buffer is re-posted only
    /// by the later flush that stages it.
    #[test]
    fn unparked_inline_without_lease_waits_holding_capsule() {
        let mut flow = flow();
        let mut caps = capsules();
        let hog = hog(&flow, 16 * PAGE);
        let busy: Vec<u16> = (1..NSLOTS).map(|_| responding(&flow)).collect();
        let payload = [0x3Cu8; 512];
        put(&mut caps, 2, &inline_write(70, INLINE_SGL_TYPE, 0, 512));
        put_data(&mut caps, 2, 0, &payload);
        assert_eq!(flow.on_recv(&caps, 2), Ok(Capsule::Hold), "parked");

        // A tag frees, no pages: un-parked into `pool_wait`, still held.
        release(&mut flow, busy[0]);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "still held");
        assert!(flow.parked.is_empty());
        assert_eq!(flow.pool_wait.len(), 1);
        let tag = the_tag(&flow, SlotState::Receiving);

        // The pages free: staged, and only now re-posted.
        release(&mut flow, hog);
        assert_eq!(flushed(&mut flow, &caps), (vec![2], vec![]));
        assert_eq!(the_tag(&flow, SlotState::Ready), tag);
        assert_eq!(data(&flow, tag, 512), payload);
        assert!(flow.pool_wait.is_empty());
    }

    /// An un-parked in-capsule write whose descriptor `route` rejects is
    /// failed, and its capsule re-posted, in the same flush.
    #[test]
    fn unparked_bad_inline_fails_and_reposts_at_once() {
        let mut flow = flow();
        let mut caps = capsules();
        let busy: Vec<u16> = (0..NSLOTS).map(|_| responding(&flow)).collect();
        put(&mut caps, 2, &inline_write(71, 0x00, 0, 512));
        assert_eq!(flow.on_recv(&caps, 2), Ok(Capsule::Hold), "parked");

        release(&mut flow, busy[0]);
        assert_eq!(flushed(&mut flow, &caps), (vec![2], vec![]));
        let r = flow.responses.try_next().expect("an error response");
        assert_eq!(status_of(&r), status::SGL_INVALID_TYPE | status::DNR);
        assert_eq!(r.outcome.cqe.cid.get(), 71);
        assert!(flow.parked.is_empty() && flow.pool_wait.is_empty());
    }

    #[test]
    fn parking_beyond_depth_is_fatal() {
        let mut flow = flow();
        let mut caps = capsules();
        for _ in 0..NSLOTS {
            responding(&flow);
        }
        for (idx, cid) in (0..u32::from(NSLOTS)).zip(30u16..) {
            put(&mut caps, idx, &io_read(cid));
            assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Repost));
        }
        assert_eq!(flow.parked.len(), usize::from(NSLOTS));

        // One command more than the depth: the host broke it.
        put(&mut caps, 0, &io_read(99));
        assert_eq!(flow.on_recv(&caps, 0), Err(FlowError::DepthExceeded));
        assert_eq!(flow.parked.len(), usize::from(NSLOTS), "the lot is full");
        let err = io::Error::from(FlowError::DepthExceeded);
        assert!(err.to_string().contains("command overflow"), "{err}");
    }

    #[test]
    fn pool_exhaustion_defers_then_flush_stages() {
        let mut flow = flow();
        let mut caps = capsules();
        let hog = hog(&flow, 16 * PAGE);
        put(&mut caps, 0, &keyed_write(40, 0x11, 0x8000, 8192));
        assert_eq!(
            flow.on_recv(&caps, 0),
            Ok(Capsule::Repost),
            "keyed: nothing to hold"
        );
        let payload = [0x5Cu8; 256];
        put(&mut caps, 1, &inline_write(41, INLINE_SGL_TYPE, 0, 256));
        put_data(&mut caps, 1, 0, &payload);
        assert_eq!(
            flow.on_recv(&caps, 1),
            Ok(Capsule::Hold),
            "in-capsule: held until copied out"
        );
        assert_eq!(
            tags_in(&flow, SlotState::Receiving).len(),
            2,
            "both keep their tags"
        );
        assert_eq!(flow.pool_wait.len(), 2);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]), "pool full");

        release(&mut flow, hog);
        let (reposts, reads) = flushed(&mut flow, &caps);
        assert_eq!(reposts, vec![1], "the in-capsule write's buffer");
        let wtag = the_tag(&flow, SlotState::Receiving);
        assert_eq!(
            reads,
            vec![PendingRead {
                tag: wtag,
                src: HostRegion {
                    rkey: 0x11,
                    addr: 0x8000,
                    len: 8192,
                },
            }]
        );
        let itag = the_tag(&flow, SlotState::Ready);
        assert_eq!(flow.core.slot(itag).cmd().cid.get(), 41);
        assert_eq!(data(&flow, itag, 256), payload);
        assert!(flow.pool_wait.is_empty());
    }

    #[test]
    fn pool_wait_is_head_of_line() {
        let mut flow = flow();
        let mut caps = capsules();
        let big_hog = hog(&flow, 15 * PAGE);
        let small_hog = hog(&flow, PAGE);
        // A needs the whole pool, B one page; both wait, A first.
        put(&mut caps, 0, &keyed_write(50, 1, 0xA000, n32(16 * PAGE)));
        assert_eq!(flow.on_recv(&caps, 0), Ok(Capsule::Repost));
        put(&mut caps, 1, &keyed_write(51, 2, 0xB000, n32(PAGE)));
        assert_eq!(flow.on_recv(&caps, 1), Ok(Capsule::Repost));
        assert_eq!(flow.pool_wait.len(), 2);

        // One page frees: enough for B, but B does not pass A.
        release(&mut flow, small_hog);
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
        assert_eq!(flow.pool_wait.len(), 2);

        // The whole pool frees: A goes, and B waits again at the front.
        release(&mut flow, big_hog);
        let (_, reads) = flushed(&mut flow, &caps);
        let addrs: Vec<u64> = reads.iter().map(|r| r.src.addr).collect();
        assert_eq!(addrs, vec![0xA000]);
        assert_eq!(flow.pool_wait.len(), 1);
        assert_eq!(flow.pool_wait.front().map(|w| w.1.cid.get()), Some(51));
    }

    #[test]
    fn pool_wait_drains_before_parked() {
        let mut flow = flow();
        let mut caps = capsules();
        let _kept = hog(&flow, 14 * PAGE);
        let freed = hog(&flow, 2 * PAGE);
        // A holds a tag and waits for two pages.
        put(&mut caps, 0, &keyed_write(60, 1, 0xA000, n32(2 * PAGE)));
        assert_eq!(flow.on_recv(&caps, 0), Ok(Capsule::Repost));
        let _busy = responding(&flow);
        // C finds no tag.
        put(&mut caps, 1, &keyed_write(61, 2, 0xB000, n32(2 * PAGE)));
        assert_eq!(flow.on_recv(&caps, 1), Ok(Capsule::Repost));
        assert_eq!((flow.pool_wait.len(), flow.parked.len()), (1, 1));

        // A tag and two pages free: enough for one of them. The pages go to
        // A, which already holds a tag; C takes the tag and waits for pages.
        release(&mut flow, freed);
        let (_, reads) = flushed(&mut flow, &caps);
        let addrs: Vec<u64> = reads.iter().map(|r| r.src.addr).collect();
        assert_eq!(addrs, vec![0xA000]);
        assert!(flow.parked.is_empty());
        assert_eq!(flow.pool_wait.len(), 1);
        assert_eq!(flow.pool_wait.front().map(|w| w.1.cid.get()), Some(61));
    }

    #[test]
    fn read_done_without_posted_read_is_fatal() {
        // A READ completion for a tag that was never claimed.
        let mut fresh = flow();
        assert_eq!(fresh.on_read_done(2), Err(FlowError::NoPendingRead(2)));
        let v = fresh.core.violation().expect("the queue is poisoned");
        assert_eq!((v.tag, v.found), (2, SlotState::Free));
        assert_eq!(
            fresh.core.free_tags(),
            usize::from(NSLOTS),
            "nothing claimed"
        );

        // A second completion for a READ that already completed must not
        // submit the command again.
        let mut flow = flow();
        let mut caps = capsules();
        put(&mut caps, 0, &keyed_write(70, 1, 0x1000, 4096));
        assert_eq!(flow.on_recv(&caps, 0), Ok(Capsule::Repost));
        let tag = the_tag(&flow, SlotState::Receiving);
        assert_eq!(flushed(&mut flow, &caps).1.len(), 1);
        assert_eq!(flow.on_read_done(u32::from(tag)), Ok(()));
        execute(&flow, tag);
        assert_eq!(
            flow.on_read_done(u32::from(tag)),
            Err(FlowError::NoPendingRead(tag))
        );
        let v = flow.core.violation().expect("the queue is poisoned");
        assert_eq!((v.tag, v.found), (tag, SlotState::Responding));
        assert_eq!(flow.core.slot(tag).state(), SlotState::Responding);
    }

    #[test]
    fn fail_cqe_carries_cid_qid_and_advances_sqhd() {
        let core = QueueCore::new(5, NSLOTS, 16 * PAGE, Sqe::zeroed());
        let mut flow = CommandFlow::new(
            core,
            SqHead::new(NSLOTS, false),
            Rc::new(SendList::new(NSLOTS)),
            true,
        );
        let mut caps = capsules();
        let cmds = [
            keyed_write(0x1234, 1, 0x1000, 0),
            keyed_write(0x4321, 1, 0x1000, 0),
        ];
        for (idx, cmd) in (0u32..).zip(&cmds) {
            put(&mut caps, idx, cmd);
            assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Repost));
        }
        let code = status::DATA_SGL_LEN_INVALID | status::DNR;
        for (sqhd, cmd) in (1u16..).zip(&cmds) {
            let r = flow.responses.try_next().expect("an error response");
            let want = Cqe::new(0, sqhd, 5, cmd.cid.get(), code);
            assert_eq!(r.outcome.cqe.as_bytes(), want.as_bytes(), "sqhd {sqhd}");
            assert_eq!(r.cmd.as_bytes(), cmd.as_bytes(), "the command rides along");
        }
    }

    #[test]
    fn recv_index_out_of_range_is_fatal() {
        let mut flow = flow();
        let caps = capsules();
        for idx in [u32::from(NSLOTS), u32::MAX] {
            assert_eq!(flow.on_recv(&caps, idx), Err(FlowError::BadIndex(idx)));
        }
        // A region that ends mid-capsule has no such capsule either.
        assert_eq!(
            flow.on_recv(&caps[..2 * CAPSULE_LEN - 1], 1),
            Err(FlowError::BadIndex(1))
        );
        assert_eq!(
            flow.core.free_tags(),
            usize::from(NSLOTS),
            "nothing claimed"
        );
        assert_eq!(flow.core.violation(), None, "no slot involved");
    }

    #[test]
    fn flush_never_grows_buffers() {
        let mut flow = flow();
        let mut caps = capsules();
        let before = capacities(&flow);
        let n = u32::from(NSLOTS);
        let mut cid = 0u16;
        for _ in 0..3 {
            // Every tag stages a READ: a full READ batch.
            for idx in 0..n {
                cid += 1;
                put(&mut caps, idx, &keyed_write(cid, 1, 0x1000, n32(PAGE)));
                assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Repost));
            }
            // Every capsule buffer parks an in-capsule write: a full lot.
            for idx in 0..n {
                cid += 1;
                put(&mut caps, idx, &inline_write(cid, INLINE_SGL_TYPE, 0, 64));
                assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Hold));
            }
            let (reposts, reads) = flushed(&mut flow, &caps);
            assert_eq!((reposts.len(), reads.len()), (0, usize::from(NSLOTS)));
            assert_eq!(capacities(&flow), before);
            for r in &reads {
                assert_eq!(flow.on_read_done(u32::from(r.tag)), Ok(()));
            }
            for tag in 0..NSLOTS {
                release(&mut flow, tag);
            }
            // Every parked write un-parks and gives its buffer back.
            let (reposts, reads) = flushed(&mut flow, &caps);
            assert_eq!((reposts.len(), reads.len()), (usize::from(NSLOTS), 0));
            assert_eq!(capacities(&flow), before);
            for tag in 0..NSLOTS {
                release(&mut flow, tag);
            }
        }
        // Every tag waits for a lease larger than the pool: a full pool_wait.
        for idx in 0..n {
            put(&mut caps, idx, &keyed_write(1, 1, 0x1000, MDTS_BYTES));
            assert_eq!(flow.on_recv(&caps, idx), Ok(Capsule::Repost));
        }
        assert_eq!(flow.pool_wait.len(), usize::from(NSLOTS));
        assert_eq!(flushed(&mut flow, &caps), (vec![], vec![]));
        assert_eq!(capacities(&flow), before);
        assert_eq!(flow.core.violation(), None);
    }

    #[test]
    fn flush_reports_poisoned_queue() {
        let mut flow = flow();
        let caps = capsules();
        flow.core.poison(test_violation());
        assert!(matches!(
            flow.flush(&caps),
            Err(FlowError::Poisoned(v)) if v == test_violation()
        ));
    }

    /// A poisoned flow refuses every event and makes no slot transition, so
    /// the shell's CQ batch stops at the first event after the poison.
    #[test]
    fn poisoned_flow_makes_no_transitions() {
        let mut flow = flow();
        let mut caps = capsules();
        let tag = responding(&flow);
        assert!(flow.plan_response(&resp(tag, Sqe::zeroed(), 0)).is_ok());
        let v = test_violation();
        flow.core.poison(v);

        put(&mut caps, 0, &io_read(1));
        assert_eq!(flow.on_recv(&caps, 0), Err(FlowError::Poisoned(v)));
        assert_eq!(
            flow.on_read_done(u32::from(tag)),
            Err(FlowError::Poisoned(v))
        );
        assert_eq!(
            flow.on_response_done(u32::from(tag)),
            Err(FlowError::Poisoned(v))
        );
        let other = flow.core.claim_tag().expect("a free tag");
        assert!(flow.core.respond_receiving(other));
        assert_eq!(
            flow.plan_response(&resp(other, Sqe::zeroed(), 0))
                .map(|w| w.tag),
            Err(FlowError::Poisoned(v))
        );
        assert_eq!(inflight(&flow, other), 0, "nothing planned");
        assert_eq!(flow.core.slot(tag).state(), SlotState::Responding);
        assert_eq!(
            flow.core.free_tags(),
            usize::from(NSLOTS) - 2,
            "nothing claimed or released"
        );
    }
}
