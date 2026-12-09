//! "blk": a test-only block frontend on the protocol-neutral `ioutgt`
//! library, with no NVMe code, plus a blocking client.
//!
//! The frontend is the minimal worked example of a `Transport`: the
//! control thread accepts and routes every connection `Route::Any`, then
//! hands its socket over as a plain fd; on the queue thread `run_queue`
//! installs a `Queue<BlkReq, BlkReply>`, reads requests with a
//! `StreamReader` (claim a tag, fill the slot, `submit`), executes them on
//! the slot tasks through the `Backend` trait, and writes replies with
//! owned-buffer `uring` sends from the send list, releasing each tag after
//! its send completes. Replies carry no tag, so the send loop answers in
//! request order: the recv loop records each claimed tag in `order`, and a
//! reply that finishes early waits in `done` until the replies ahead of it
//! have gone out.
//!
//! It is a test frontend and takes shortcuts a production frontend must not
//! copy: the send loop allocates and copies every reply (breaking the
//! zero-steady-state-allocation invariant), and a lease falls back to the
//! heap when the pool is full. A production frontend sends from the slot
//! through `StreamSender` / `GatherBatch`.

#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use ioutgt::backend::{AnyBackend, MemoryBackend};
use ioutgt::control::server::{CtlOps, Response};
use ioutgt::engine::permit::{ConnPermit, record_leaked_connection};
use ioutgt::engine::pool::MAX_TRANSFER_BYTES;
use ioutgt::engine::queue::{QueueCore, stat_add};
use ioutgt::engine::slotq::{SendList, SlotState, Violation};
use ioutgt::engine::{Backend, BackendError, MAX_QUEUE_ENTRIES};
use ioutgt::harness::{ConnHandles, CtrlLink, OnCtx, Route, TargetConfig, Transport};
use ioutgt::queue::{Queue, QueueConfig, TEARDOWN_BUDGET, Teardown};
use ioutgt::stream::StreamReader;
use ioutgt::uring::ops;

// ---- wire protocol ----------------------------------------------------------

/// log2 of the block size (the memory backend's 512-byte blocks).
const BLOCK_SHIFT: u8 = 9;
/// Bytes per block.
pub const BLOCK: usize = 1 << BLOCK_SHIFT;
/// Request header length.
pub const REQ_LEN: usize = 16;
/// Reply header length.
pub const REPLY_LEN: usize = 8;
/// Read `nblocks` at `lba`.
pub const OP_READ: u8 = 0;
/// Write `nblocks` at `lba`; `nblocks × 512` data bytes follow the header.
pub const OP_WRITE: u8 = 1;
/// Persist completed writes.
pub const OP_FLUSH: u8 = 2;
/// Reply status: success.
pub const STATUS_OK: u8 = 0;
/// Reply status: the range is past the end of the store.
pub const STATUS_RANGE: u8 = 1;
/// Reply status: any other failure (an unknown op, an oversize read).
pub const STATUS_IO: u8 = 2;
/// The largest transfer: the engine's per-command maximum.
const MAX_BLOCKS: u32 = MAX_TRANSFER_BYTES >> BLOCK_SHIFT;

/// A request header: `op: u8`, `pad: [u8; 3]`, `nblocks: u32`, `lba: u64`,
/// little-endian.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlkReq {
    /// `OP_READ`, `OP_WRITE` or `OP_FLUSH`.
    pub op: u8,
    /// Blocks to transfer.
    pub nblocks: u32,
    /// First block.
    pub lba: u64,
}

impl BlkReq {
    /// The header's wire form.
    pub fn encode(self) -> [u8; REQ_LEN] {
        let mut b = [0u8; REQ_LEN];
        b[0] = self.op;
        b[4..8].copy_from_slice(&self.nblocks.to_le_bytes());
        b[8..].copy_from_slice(&self.lba.to_le_bytes());
        b
    }

    /// Parse a header (any 16 bytes parse; the server validates `op` and
    /// `nblocks`).
    pub fn decode(b: &[u8; REQ_LEN]) -> BlkReq {
        let [op, _, _, _, n0, n1, n2, n3, lba @ ..] = *b;
        BlkReq {
            op,
            nblocks: u32::from_le_bytes([n0, n1, n2, n3]),
            lba: u64::from_le_bytes(lba),
        }
    }
}

/// A slot's reply: its status and the read data length. The slot task
/// builds it; the send loop encodes it and releases `tag`.
#[derive(Clone, Copy, Debug)]
pub struct BlkReply {
    tag: u16,
    status: u8,
    len: u32,
}

// ---- transport (control thread) ---------------------------------------------

/// Protocol configuration (`TargetConfig::proto`).
#[derive(Clone, Debug)]
pub struct BlkConfig {
    /// Store size in MiB.
    pub size_mb: u64,
    /// Command slots per connection.
    pub queue_depth: u16,
}

/// Per-bind state: the store every connection serves.
pub struct BlkPort {
    /// A `MemoryBackend` of `size_mb` MiB.
    pub backend: Arc<AnyBackend>,
}

/// What a queue thread receives to run one connection.
pub struct BlkConn {
    sock: OwnedFd,
    /// `QueueStats::owner`: the client's TCP source port.
    owner: u32,
    depth: u16,
    pool_bytes: usize,
    backend: Arc<AnyBackend>,
    permit: ConnPermit,
}

/// The blk transport: TCP, no handshake bytes, any IO thread.
pub struct BlkTransport;

impl Transport for BlkTransport {
    type Conn = BlkConn;
    type Raw = tokio::net::TcpStream;
    type Listener = tokio::net::TcpListener;
    type Config = BlkConfig;
    type Port = BlkPort;
    type Event = ();
    const OWNER_KEY: &'static str = "conn";

    fn peer(raw: &Self::Raw) -> String {
        raw.peer_addr()
            .map_or_else(|_| "?".to_owned(), |a| a.to_string())
    }

    async fn bind(cfg: &TargetConfig<BlkConfig>) -> io::Result<(Self::Listener, SocketAddr)> {
        let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
        let local = listener.local_addr()?;
        Ok((listener, local))
    }

    async fn accept(listener: &Self::Listener) -> io::Result<Self::Raw> {
        Ok(listener.accept().await?.0)
    }

    fn build_port(cfg: &TargetConfig<BlkConfig>, _bound: SocketAddr) -> io::Result<Arc<BlkPort>> {
        let depth = cfg.proto.queue_depth;
        if !(1..=MAX_QUEUE_ENTRIES).contains(&depth) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("queue_depth {depth} outside 1..={MAX_QUEUE_ENTRIES}"),
            ));
        }
        let store = MemoryBackend::new(cfg.proto.size_mb << 20, BLOCK_SHIFT);
        Ok(Arc::new(BlkPort {
            backend: Arc::new(AnyBackend::Memory(store)),
        }))
    }

    fn ctl_ops(
        _port: &Arc<BlkPort>,
        _notify: Box<dyn Fn(()) + Send + Sync>,
        _io_thread_groups: &[String],
    ) -> Box<dyn CtlOps> {
        Box::new(BlkOps)
    }

    async fn handshake(
        raw: Self::Raw,
        cfg: Arc<TargetConfig<BlkConfig>>,
        port: Arc<BlkPort>,
        permit: ConnPermit,
    ) -> io::Result<(Route, BlkConn)> {
        raw.set_nodelay(true)?;
        let owner = u32::from(raw.peer_addr()?.port());
        // Queue threads run no Tokio IO driver: hand the socket over as a
        // plain fd, which the queue thread drives through `ioutgt::uring`.
        let sock = OwnedFd::from(raw.into_std()?);
        Ok((
            Route::Any,
            BlkConn {
                sock,
                owner,
                depth: cfg.proto.queue_depth,
                pool_bytes: cfg.queue_buf_bytes,
                backend: Arc::clone(&port.backend),
                permit,
            },
        ))
    }

    async fn run_queue(conn: BlkConn, on_ctx: OnCtx<()>) {
        run_queue(conn, on_ctx).await;
    }
}

/// The protocol's control ops: `PING`, plus `"proto"` in `GET_STATS`.
struct BlkOps;

impl CtlOps for BlkOps {
    fn handle(&self, op: &str, _request: serde_json::Value) -> Option<Response> {
        (op == "PING").then(|| Response::ok(Some(serde_json::json!({ "pong": true }))))
    }

    fn stats_extra(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut extra = serde_json::Map::new();
        extra.insert("proto".into(), "blk".into());
        extra
    }
}

// ---- connection (queue thread) ----------------------------------------------

/// Drive one connection until EOF or error, then drain or leak its queue.
async fn run_queue(conn: BlkConn, on_ctx: OnCtx<()>) {
    let BlkConn {
        sock,
        owner,
        depth,
        pool_bytes,
        backend,
        permit,
    } = conn;
    let fd = sock.as_raw_fd();
    let mut q: Queue<BlkReq, BlkReply> = Queue::install(QueueConfig {
        qid: 1,
        sqsize: depth,
        pool_bytes,
        init: BlkReq::default(),
        send_arena_bytes: 0,
        teardown_budget: TEARDOWN_BUDGET,
    });
    let core = Rc::clone(q.core());
    core.stats.owner.set(owner);
    on_ctx(ConnHandles {
        stats: Rc::clone(&core.stats),
        // No events: the harness keeps links only for admin connections.
        events: CtrlLink {
            alive: Box::new(|| false),
            deliver: Box::new(|_| {}),
        },
    });
    // A dead send path poisons the queue: shut the socket down so a recv
    // parked on it returns. `Queue::shutdown` disarms this before the fd
    // can close.
    core.set_poison_hook(Some(Box::new(move || shutdown(fd))));
    let mut held = Held {
        res: Some((sock, permit)),
        freed: false,
    };
    q.start({
        let core = Rc::clone(&core);
        async move |tag, req| execute(&core, &backend, tag, req).await
    });
    let order = Rc::new(RefCell::new(VecDeque::with_capacity(usize::from(depth))));
    q.spawn_sender(send_loop(
        Rc::clone(&core),
        Rc::clone(q.send()),
        Rc::clone(&order),
        fd,
    ));
    recv_loop(&core, q.send(), &order, fd).await;
    // Intake has stopped. Free the socket and permit after a clean drain;
    // otherwise they leak with the queue (`held` counts it when it drops).
    let teardown = q.shutdown(|_| shutdown(fd), held.res.take()).await;
    held.freed = teardown == Teardown::Clean;
}

/// The socket and permit until they go to `Queue::shutdown`, the only
/// place that may free them once the slot tasks run, and then whether it
/// did. Every leak is counted once, when this drops: still held (a panic
/// in `run_queue`; they leak with the started queue, whose tasks may still
/// use the fd number), or handed to a `shutdown` that did not end `Clean`
/// (it returned `Leaked`, or its future was dropped).
struct Held {
    res: Option<(OwnedFd, ConnPermit)>,
    freed: bool,
}

impl Drop for Held {
    fn drop(&mut self) {
        match self.res.take() {
            Some((sock, permit)) => {
                shutdown(sock.as_raw_fd());
                std::mem::forget(sock);
                // Counts the leak (`record_leaked_connection`).
                permit.leak();
            }
            None if !self.freed => record_leaked_connection(),
            None => {}
        }
    }
}

/// `shutdown(2)` both ways: a parked recv or send completes; the fd stays
/// open.
fn shutdown(fd: RawFd) {
    // SAFETY: every caller passes the connection's socket while it is
    // still open (the poison hook and `unwedge` run before
    // `Queue::shutdown` can drop it, `Held` forgets it); shutdown only
    // signals.
    unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
}

/// Recv path: one header at a time; a write's payload goes straight into
/// its slot's lease. Returns on EOF, a socket error, a short frame, a
/// poisoned queue, or an oversize write (its payload cannot be skipped).
async fn recv_loop(
    core: &QueueCore<BlkReq>,
    send: &SendList<BlkReply>,
    order: &RefCell<VecDeque<u16>>,
    fd: RawFd,
) {
    let mut reader = StreamReader::new(fd, 64 * 1024);
    loop {
        let mut hdr = [0u8; REQ_LEN];
        let fill = |off: usize, b: &[u8]| hdr[off..off + b.len()].copy_from_slice(b);
        if !read_exact(&mut reader, REQ_LEN, fill).await {
            return;
        }
        let req = BlkReq::decode(&hdr);
        // Tag exhaustion is backpressure: park until the send path frees one.
        let Some(tag) = core.await_tag().await else {
            return;
        };
        order.borrow_mut().push_back(tag);
        let oversize = req.op != OP_FLUSH && req.nblocks > MAX_BLOCKS;
        if req.op == OP_WRITE && oversize {
            return;
        }
        if oversize || !matches!(req.op, OP_READ | OP_WRITE | OP_FLUSH) {
            stat_add(&core.stats.errors, 1);
            if core.respond_receiving(tag) {
                send.push(BlkReply {
                    tag,
                    status: STATUS_IO,
                    len: 0,
                });
            }
            continue;
        }
        if req.op == OP_WRITE {
            let len = (req.nblocks as usize) << BLOCK_SHIFT;
            // Never park the serial recv loop on the pool.
            core.lease_or_owned(tag, len);
            let slot = core.slot(tag);
            let fill = |off: usize, b: &[u8]| slot.data().write_at(off, b);
            if !read_exact(&mut reader, len, fill).await {
                return;
            }
        }
        core.submit(tag, req);
    }
}

/// Feed exactly `len` stream bytes to `sink(offset, chunk)`; `false` on EOF
/// or a socket error first.
async fn read_exact(
    reader: &mut StreamReader,
    len: usize,
    mut sink: impl FnMut(usize, &[u8]),
) -> bool {
    let mut off = 0;
    while off < len {
        let win = match reader.fill().await {
            Ok(win) if !win.is_empty() => win,
            _ => return false,
        };
        let n = win.len().min(len - off);
        sink(off, &win[..n]);
        reader.consume(n);
        off += n;
    }
    true
}

/// Slot task: execute one validated request on the backend.
// The slot-data borrow across the backend await is sound: the slot is
// `Executing`, so neither the recv nor the send path touches it until the
// slot task responds; everything is one thread.
#[allow(clippy::await_holding_refcell_ref)]
async fn execute(
    core: &QueueCore<BlkReq>,
    backend: &AnyBackend,
    tag: u16,
    req: BlkReq,
) -> BlkReply {
    let (stats, read) = (&core.stats, req.op == OP_READ);
    let len = (req.nblocks as usize) << BLOCK_SHIFT;
    let (cmds, bytes) = match req.op {
        OP_READ => (&stats.read_cmds, Some(&stats.read_bytes)),
        OP_WRITE => (&stats.write_cmds, Some(&stats.write_bytes)),
        _ => (&stats.flush_cmds, None),
    };
    stat_add(cmds, 1);
    let result = if req.op == OP_FLUSH {
        backend.flush().await
    } else if let Err(err) = backend.check_range(req.lba, req.nblocks.into()) {
        Err(err)
    } else {
        if read {
            // Not `lease_await`: a lease parked behind replies that wait
            // their turn in the send loop would never be served.
            core.lease_or_owned(tag, len);
        }
        let data = core.slot(tag).data();
        let (segs, index) = (data.segs(), data.buf_index());
        // SAFETY: the lease is this `Executing` slot's alone until it
        // responds (a write's was filled by the recv loop before `submit`);
        // teardown waits for `executing == 0` before freeing it, and leaks
        // it if the op never ends.
        unsafe {
            if read {
                backend.read_segs(req.lba, segs, len, index).await
            } else {
                backend.write_segs(req.lba, segs, len, index).await
            }
        }
    };
    let status = match result {
        Ok(()) => {
            if let Some(bytes) = bytes {
                stat_add(bytes, len as u64);
            }
            STATUS_OK
        }
        Err(BackendError::OutOfRange) => STATUS_RANGE,
        Err(_) => STATUS_IO,
    };
    if status != STATUS_OK {
        stat_add(&stats.errors, 1);
    }
    let len = if read && status == STATUS_OK {
        req.nblocks << BLOCK_SHIFT
    } else {
        0
    };
    BlkReply { tag, status, len }
}

/// Send path, run as the queue's sender: replies in request order, each
/// tag released once its send has completed. On a send error it poisons
/// the queue, which stops intake whether it is parked on a tag or on the
/// socket, and returns.
async fn send_loop(
    core: Rc<QueueCore<BlkReq>>,
    send: Rc<SendList<BlkReply>>,
    order: Rc<RefCell<VecDeque<u16>>>,
    fd: RawFd,
) {
    let mut done: Vec<Option<BlkReply>> = vec![None; usize::from(core.sqsize)];
    while let Some(reply) = send.next().await {
        done[usize::from(reply.tag)] = Some(reply);
        while let Some(reply) = next_in_order(&order, &mut done) {
            let mut buf = Vec::with_capacity(REPLY_LEN + reply.len as usize);
            buf.extend_from_slice(&[reply.status, 0, 0, 0]);
            buf.extend_from_slice(&reply.len.to_le_bytes());
            // Copied out: the send references no slot memory.
            core.slot(reply.tag)
                .data()
                .for_each_seg(0, reply.len as usize, |seg| buf.extend_from_slice(seg));
            if send_all(fd, buf).await.is_err() {
                core.poison(Violation {
                    tag: reply.tag,
                    op: "blk send",
                    found: SlotState::Responding,
                });
                return;
            }
            core.release_tag(reply.tag);
        }
    }
}

/// The reply at the head of the request order, once its slot has finished.
fn next_in_order(
    order: &RefCell<VecDeque<u16>>,
    done: &mut [Option<BlkReply>],
) -> Option<BlkReply> {
    let mut order = order.borrow_mut();
    let reply = done[usize::from(*order.front()?)].take()?;
    order.pop_front();
    Some(reply)
}

/// Send all of `buf` with owned-buffer sends, resuming after a short one.
async fn send_all(fd: RawFd, buf: Vec<u8>) -> io::Result<()> {
    let mut buf = buf.into_boxed_slice();
    loop {
        let (res, sent) = ops::send(fd, buf)?.await;
        let n = res? as usize;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        if n >= sent.len() {
            return Ok(());
        }
        buf = sent[n..].into();
    }
}

// ---- client -----------------------------------------------------------------

/// A non-zero reply status: the source of the client's
/// `io::ErrorKind::Other` errors.
#[derive(Debug)]
pub struct BlkStatus(pub u8);

impl std::fmt::Display for BlkStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "blk status {}", self.0)
    }
}

impl std::error::Error for BlkStatus {}

/// The reply status a client error carries, if it is one.
pub fn status_of(err: &io::Error) -> Option<u8> {
    err.get_ref()?.downcast_ref::<BlkStatus>().map(|s| s.0)
}

/// A blocking blk client over one TCP connection.
pub struct BlkClient {
    stream: TcpStream,
}

impl BlkClient {
    /// Connect to a blk target.
    pub fn connect(addr: SocketAddr) -> io::Result<BlkClient> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        // A wedged target fails the test instead of hanging it.
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        Ok(BlkClient { stream })
    }

    /// The connection's local (source) port.
    pub fn local_port(&self) -> u16 {
        self.stream.local_addr().map_or(0, |a| a.port())
    }

    /// The socket, for raw writes (a batch of requests in one write).
    pub fn stream(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    /// Send one request header, then `data` (a write's payload).
    pub fn send_request(&mut self, op: u8, lba: u64, nblocks: u32, data: &[u8]) -> io::Result<()> {
        let mut buf = BlkReq { op, nblocks, lba }.encode().to_vec();
        buf.extend_from_slice(data);
        self.stream.write_all(&buf)
    }

    /// Receive one reply: its data on status 0, else a `BlkStatus` error.
    pub fn recv_reply(&mut self) -> io::Result<Vec<u8>> {
        let mut hdr = [0u8; REPLY_LEN];
        self.stream.read_exact(&mut hdr)?;
        let [status, _, _, _, l0, l1, l2, l3] = hdr;
        let mut data = vec![0u8; u32::from_le_bytes([l0, l1, l2, l3]) as usize];
        self.stream.read_exact(&mut data)?;
        match status {
            STATUS_OK => Ok(data),
            status => Err(io::Error::other(BlkStatus(status))),
        }
    }

    /// Write `data` (whole blocks) at `lba`.
    pub fn write(&mut self, lba: u64, data: &[u8]) -> io::Result<()> {
        let nblocks = u32::try_from(data.len() / BLOCK)
            .ok()
            .filter(|_| data.len().is_multiple_of(BLOCK))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "not whole blocks"))?;
        self.send_request(OP_WRITE, lba, nblocks, data)?;
        self.recv_reply().map(drop)
    }

    /// Read `nblocks` at `lba`.
    pub fn read(&mut self, lba: u64, nblocks: u32) -> io::Result<Vec<u8>> {
        self.send_request(OP_READ, lba, nblocks, &[])?;
        self.recv_reply()
    }

    /// Flush.
    pub fn flush(&mut self) -> io::Result<()> {
        self.send_request(OP_FLUSH, 0, 0, &[])?;
        self.recv_reply().map(drop)
    }
}
