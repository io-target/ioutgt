//! The NVMe/RDMA command flow: the per-command decisions of one RDMA queue,
//! apart from the verbs that carry them out.
//!
//! [`CommandFlow`] owns the per-command state and answers each event with
//! plain data, such as the work requests a finished response needs, or
//! whether a response completion releases its slot. The verbs shell
//! ([`crate::target::RdmaQueue`]) is its only caller: it posts what the flow
//! returns and reports the completions back. The flow touches no verbs
//! object, so it is unit-tested against a real slot engine and send list.

use std::io;
use std::rc::Rc;

use ioutgt_core::queue::QueueCore;
use ioutgt_core::slotq::{SendList, SlotState, Violation};
use ioutgt_nvme::dispatch::Outcome;
use ioutgt_nvme::spec::{Cqe, Sqe};

use crate::sgl::{invalidate_rkey_for, parse_keyed_sgl};

/// A finished command's response, handed from a slot task (or the reap loop's
/// validation-failure path) to the reap loop, which plans it with
/// [`CommandFlow::plan_response`] and posts it.
pub(crate) struct RdmaResp {
    /// The command's slot tag.
    pub(crate) tag: u16,
    /// The command, for the keyed SGL its response data and invalidation use.
    pub(crate) cmd: Sqe,
    /// The CQE and the read-data length dispatch produced.
    pub(crate) outcome: Outcome,
}

/// A host memory region named by a command's keyed SGL: the remote side of an
/// RDMA READ or WRITE.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HostRegion {
    /// Host memory key.
    pub rkey: u32,
    /// Host virtual address.
    pub addr: u64,
    /// Bytes to transfer.
    pub len: u32,
}

/// The work requests one response needs, in posting order: the RDMA WRITE of
/// its read data to the host (if any), then the SEND of its CQE. Plain data;
/// the shell builds the WRs from it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ResponseWrs {
    /// The command's slot tag: the WRs' wr_id, and the CQE staging slot.
    pub tag: u16,
    /// Where to RDMA WRITE `len` bytes of the slot's data, before the SEND.
    pub write: Option<HostRegion>,
    /// The host rkey the SEND must invalidate (`SEND_WITH_INV`), if asked.
    pub invalidate: Option<u32>,
    /// The CQE the SEND carries.
    pub cqe: Cqe,
}

/// A command-flow failure. Each one is fatal to the queue: the shell ends its
/// reap loop on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FlowError {
    /// The capsule is too short to hold the SQE (or inline connect data).
    ShortCapsule,
    /// A completion names a tag this queue does not have (the low bits of
    /// its wr_id are out of range).
    BadTag(u32),
    /// A response-WR completion for a tag with no response WR in flight. The
    /// flow has poisoned the queue.
    SpuriousCompletion(u16),
}

impl From<FlowError> for io::Error {
    fn from(e: FlowError) -> Self {
        match e {
            FlowError::ShortCapsule => io::Error::other("short connect capsule"),
            FlowError::BadTag(tag) => io::Error::other(format!(
                "rdma completion for tag {tag}, not a tag of this queue"
            )),
            FlowError::SpuriousCompletion(tag) => io::Error::other(format!(
                "rdma response completion for tag {tag} with no response in flight"
            )),
        }
    }
}

/// One RDMA queue's command flow: the per-command state between the verbs
/// shell and the slot engine.
pub(crate) struct CommandFlow {
    /// The queue's slot engine.
    core: Rc<QueueCore<Sqe>>,
    /// The queue's send list: finished responses, pushed by the slot tasks
    /// (and by the shell's validation failures), drained by the reap loop.
    responses: Rc<SendList<RdmaResp>>,
    /// The queue is an IO queue (dispatch role `Role::Io`): only IO queues
    /// carry host data in (write, DSM).
    io_queue: bool,
    /// Outstanding response WRs (WRITE + SEND) per tag; the tag is released
    /// when its count drops to 0.
    inflight: Box<[u8]>,
}

impl CommandFlow {
    /// A flow over the slot engine `core` and its send list `responses`.
    pub(crate) fn new(
        core: Rc<QueueCore<Sqe>>,
        responses: Rc<SendList<RdmaResp>>,
        io_queue: bool,
    ) -> Self {
        let nslots = usize::from(core.sqsize);
        CommandFlow {
            core,
            responses,
            io_queue,
            inflight: vec![0; nslots].into_boxed_slice(),
        }
    }

    /// The queue's send list, which the reap loop drains.
    pub(crate) fn responses(&self) -> &Rc<SendList<RdmaResp>> {
        &self.responses
    }

    /// Whether this is an IO queue (see [`crate::sgl::host_data_in`]).
    pub(crate) fn io_queue(&self) -> bool {
        self.io_queue
    }

    /// Plan the work requests of the finished response `resp`: an RDMA WRITE
    /// of its read data to the command's keyed SGL (when it has any), then
    /// the SEND of its CQE, with invalidation when the command asked for it.
    /// Counts them in flight for its tag (1, or 2 with the WRITE), so the
    /// tag is released once [`Self::on_response_done`] has seen them all.
    ///
    /// `None` refuses the response, and the queue is then poisoned: the tag
    /// still has response WRs in flight (a second response's SEND completion
    /// would release the slot under the other), or is not a tag of this
    /// queue. Allocates nothing.
    pub(crate) fn plan_response(&mut self, resp: &RdmaResp) -> Option<ResponseWrs> {
        let tag = resp.tag;
        let Some(inflight) = self.inflight.get_mut(usize::from(tag)) else {
            // Unreachable from the slot tasks (their tags come from this
            // queue); refused without panicking all the same. There is no
            // slot to report the state of, so it reads as free.
            self.core.slots.poison(Violation {
                tag,
                op: "rdma response post: no such tag",
                found: SlotState::Free,
            });
            return None;
        };
        if *inflight != 0 {
            self.core.slots.poison(Violation {
                tag,
                op: "rdma response post",
                found: self.core.slots.slot(tag).state(),
            });
            return None;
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
        Some(ResponseWrs {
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
    /// would hand the slot to a new command while the NIC may still read it).
    pub(crate) fn on_response_done(&mut self, tag: u32) -> Result<(), FlowError> {
        let Some(tag) = u16::try_from(tag)
            .ok()
            .filter(|&t| usize::from(t) < self.inflight.len())
        else {
            return Err(FlowError::BadTag(tag));
        };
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
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use ioutgt_core::pool::PAGE;
    use zerocopy::IntoBytes;

    use super::*;
    use crate::sgl::SGL_TYPE_OFFSET;

    /// Slots in the test queue.
    const NSLOTS: u16 = 4;
    /// Keyed SGL type byte: data block, no invalidation.
    const KEYED: u8 = 0x40;
    /// Keyed SGL type byte: data block, invalidate the host's rkey.
    const KEYED_INVALIDATE: u8 = 0x4F;

    /// A flow over a fresh IO queue of [`NSLOTS`] slots.
    fn flow() -> CommandFlow {
        let core = QueueCore::new(1, NSLOTS, 16 * PAGE, false, Sqe::zeroed());
        CommandFlow::new(core, Rc::new(SendList::new(NSLOTS)), true)
    }

    /// Claim a tag and step it to `Responding`, where a slot task leaves it
    /// once its response is queued.
    fn responding(flow: &CommandFlow) -> u16 {
        let tag = flow.core.claim_tag().expect("a free tag");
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
        assert!(flow.plan_response(&first).is_some());
        assert_eq!(inflight(&flow, tag), 2);

        // A second response while the first's WRs are in flight: its SEND
        // completion would release the slot under the other.
        let second = resp(tag, Sqe::zeroed(), 0);
        assert!(flow.plan_response(&second).is_none(), "no WRs");
        let v = flow.core.violation().expect("the queue is poisoned");
        assert_eq!((v.tag, v.found), (tag, SlotState::Responding));
        assert_eq!(inflight(&flow, tag), 2, "the count is not overwritten");
    }

    #[test]
    fn release_after_last_response_wr() {
        let mut flow = flow();
        let tag = responding(&flow);
        let r = resp(tag, keyed_cmd(KEYED, 1, 0x1000, 4096), 4096);
        assert!(flow.plan_response(&r).is_some());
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
        assert!(flow.plan_response(&resp(tag, Sqe::zeroed(), 0)).is_some());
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
        }
        assert_eq!(flow.core.free_tags(), usize::from(NSLOTS));

        // A response for a tag this queue does not have plans no WRs and
        // poisons the queue.
        assert!(
            flow.plan_response(&resp(NSLOTS, Sqe::zeroed(), 4096))
                .is_none()
        );
        assert_eq!(flow.core.violation().map(|v| v.tag), Some(NSLOTS));
    }
}
