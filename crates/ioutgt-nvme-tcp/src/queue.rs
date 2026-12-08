//! The NVMe/TCP per-connection rendezvous: the core's
//! [`QueueCore<Sqe>`][QueueCore] plus this transport's ordered send
//! list, both owned by the connection's `ioutgt_queue::Queue`. The recv
//! loop and the send loop share one `Rc<NvmeTcpQueue>`; the queue's slot
//! tasks share the same core and send list. None of them call each
//! other. The send-work types are owned here (an NVMe/RDMA transport has
//! no R2T; an NBD transport has no CQE — the work type is transport
//! property).

use std::cell::Cell;
use std::rc::Rc;

use ioutgt_core::queue::QueueCore;
use ioutgt_core::slotq::{SendList, SlotState, Violation};
use ioutgt_nvme::spec::{Cqe, Sqe};

/// A completed command waiting for the send path.
#[derive(Debug, Clone, Copy)]
#[allow(missing_docs)]
pub struct Completion {
    pub tag: u16,
    pub cqe: Cqe,
    /// Bytes of read data in the slot buffer to send as C2HData
    /// before (or instead of, with the success flag) the response
    /// capsule.
    pub data_len: u32,
}

/// One unit of work for the send path. R2Ts originate from the
/// receive path (solicit write data) but must serialize with
/// responses on the wire, so they travel through the same list.
#[derive(Debug, Clone, Copy)]
#[allow(missing_docs)]
pub enum SendWork {
    Response(Completion),
    R2t {
        tag: u16,
        cid: u16,
        offset: u32,
        length: u32,
    },
}

/// The connection's shared queue state: the transport's view of an
/// `ioutgt_queue::Queue<Sqe, SendWork>`.
pub struct NvmeTcpQueue {
    /// Core-side NVMe queue context (slots, sqhd, stats).
    pub nvme: Rc<QueueCore<Sqe>>,
    /// This transport's send list, which the slot tasks also push to.
    pub send: Rc<SendList<SendWork>>,
    /// A command was submitted since the traffic beacon last looked
    /// ([`submit`](Self::submit) / [`take_traffic`](Self::take_traffic)).
    traffic: Cell<bool>,
}

impl std::ops::Deref for NvmeTcpQueue {
    type Target = QueueCore<Sqe>;

    fn deref(&self) -> &Self::Target {
        &self.nvme
    }
}

impl NvmeTcpQueue {
    /// Wrap a queue's slot engine and send list (`Queue::core` /
    /// `Queue::send`) for the recv and send paths.
    pub fn new(nvme: Rc<QueueCore<Sqe>>, send: Rc<SendList<SendWork>>) -> Rc<NvmeTcpQueue> {
        Rc::new(NvmeTcpQueue {
            nvme,
            send,
            traffic: Cell::new(false),
        })
    }

    /// Deliver a fully received command to its slot task (recv path),
    /// noting the traffic on the way through.
    ///
    /// Shadows [`SlotArray::submit`][ioutgt_core::slotq::SlotArray::submit],
    /// which this forwards to: every command on this connection passes
    /// here, which makes it the one place the traffic-based keep-alive
    /// beacon needs — a thread-local `Cell` store of a constant, the same
    /// point nvmet sets `reset_tbkas` from (`nvmet_req_init`).
    pub fn submit(&self, tag: u16, cmd: Sqe) {
        self.traffic.set(true);
        self.nvme.submit(tag, cmd);
    }

    /// Consume the "commands were submitted" mark (traffic beacon).
    pub fn take_traffic(&self) -> bool {
        self.traffic.replace(false)
    }

    /// Fail a command still in the receive phase (payload/digest)
    /// without dispatching it — e.g. a data-digest mismatch, where
    /// executing the write would persist corrupt data.
    pub fn complete_receiving(&self, tag: u16, cqe: Cqe) {
        if !self.nvme.respond_receiving(tag) {
            return;
        }
        self.send.push(SendWork::Response(Completion {
            tag,
            cqe,
            data_len: 0,
        }));
    }

    /// Queue an R2T soliciting write data for `tag` (recv path side;
    /// the slot stays `Receiving`).
    pub fn solicit(&self, tag: u16, cid: u16, offset: u32, length: u32) {
        let found = self.nvme.slot(tag).state();
        if found != SlotState::Receiving {
            self.nvme.poison(Violation {
                tag,
                op: "solicit",
                found,
            });
            return;
        }
        self.send.push(SendWork::R2t {
            tag,
            cid,
            offset,
            length,
        });
    }
}
