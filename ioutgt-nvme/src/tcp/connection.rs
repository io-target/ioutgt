//! Queue-thread connection lifecycle: install the connection's
//! [`Queue`], drive it (Connect, then the recv loop), and tear it down.
//! All IO goes through the thread's io_uring reactor.
//!
//! The queue's lifetime (fixed-buffer registration, one task per command
//! slot, drain-or-leak teardown) is `ioutgt::queue`'s. The recv state
//! machine (capsule commands with in-capsule or R2T-solicited data, DDGST
//! verification) lives in [`crate::tcp::recv`]; the ordered send path
//! (C2HData, R2Ts, response capsules) lives in [`crate::tcp::send`]. This
//! module wires them together.

use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::dispatch::{self, ConnCtx};
use crate::fabrics::ConnectData;
use crate::liveness::Verdict;
use crate::registry::Registry;
use crate::spec::Sqe;
use crate::sqhd::SqHead;
use crate::subsystem::PortConfig;
use crate::tcp::queue::{Completion, NvmeTcpQueue, SendWork};
use crate::tcp::recv::recv_loop;
use crate::tcp::send::{self, ARENA_PER_ITEM};
use ioutgt::engine::backend::Backend;
use ioutgt::engine::pool::BufPool;
use ioutgt::engine::queue::QueueCore;
use ioutgt::queue::{Queue, QueueConfig, TEARDOWN_BUDGET, Teardown, Unwedge};
use ioutgt::uring::ops;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

pub use ioutgt::engine::permit::ConnPermit;

/// Everything a queue thread receives to run one connection.
#[allow(missing_docs)]
pub struct QueueConn<B> {
    pub fd: OwnedFd,
    pub hdr_digest: bool,
    pub data_digest: bool,
    pub qid: u16,
    /// Queue depth in entries (Connect sqsize + 1).
    pub sqsize: u16,
    /// SQ flow control disabled (Connect CATTR bit 2).
    pub sqhd_disabled: bool,
    /// Ship payload-carrying batches as SENDMSG_ZC, gating slot reuse
    /// on the zero-copy notification (--send-zc).
    pub send_zc: bool,
    /// The already-consumed Connect command, to be executed as this
    /// queue's first command.
    pub connect_sqe: Sqe,
    /// The Connect command's 1024-byte data payload.
    pub connect_data: Box<ConnectData>,
    /// Port configuration (subsystems reachable here).
    pub port: Arc<PortConfig<B>>,
    /// Cross-thread controller registry.
    pub registry: Arc<Registry>,
    /// Active-connection accounting: returned when the queue is torn down
    /// cleanly, leaked with the queue when it is not.
    pub permit: ConnPermit,
}

/// Drive one queue connection to completion (EOF, error, or term).
///
/// `on_ctx` runs once the dispatch context exists — the binary's admin
/// thread uses it to register live controllers for AER nudges.
pub async fn run_queue<B: Backend>(conn: QueueConn<B>, on_ctx: impl FnOnce(&Rc<ConnCtx<B>>)) {
    // The socket's raw fd, for the queue's tasks and the poison hook.
    let fd = conn.fd.as_raw_fd();
    // Admin: a pool sized so its (synchronous) data leases never block.
    // IO: a shared pool deliberately smaller than depth × MDTS — slots
    // lease on demand and park / fall back under pressure.
    let pool_bytes = if conn.qid == 0 {
        usize::from(conn.sqsize).max(1) * crate::ADMIN_DATA_MAX
    } else {
        conn.port.queue_buf_bytes
    };
    // `install` registers the whole pool arena as one io_uring fixed
    // buffer, so disk IO from pooled slots uses READV_FIXED/WRITEV_FIXED,
    // and reserves the send path's header arena from it, so arena and
    // payloads share one buf_index for vectored fixed-buffer ZC sends.
    let mut q: Queue<Sqe, SendWork> = Queue::install(QueueConfig {
        qid: conn.qid,
        sqsize: conn.sqsize,
        pool_bytes,
        init: Sqe::zeroed(),
        send_arena_bytes: 2 * usize::from(conn.sqsize) * ARENA_PER_ITEM,
        teardown_budget: TEARDOWN_BUDGET,
    });
    log_registration(conn.qid, q.core().pool());
    close_on_poison(q.core(), fd);
    // One SQ-head counter per connection, shared by the send/recv paths and
    // the dispatch context.
    let sqhd = SqHead::new(conn.sqsize, conn.sqhd_disabled);
    let queue = NvmeTcpQueue::new(Rc::clone(q.core()), Rc::clone(q.send()), Rc::clone(&sqhd));
    let peer = peer_of(fd);
    let ctx = if conn.qid == 0 {
        ConnCtx::new_admin(
            Rc::clone(q.core()),
            Rc::clone(&sqhd),
            Arc::clone(&conn.port),
            Arc::clone(&conn.registry),
            conn.connect_data,
            peer,
        )
    } else {
        ConnCtx::new_io(
            Rc::clone(q.core()),
            Rc::clone(&sqhd),
            Arc::clone(&conn.port),
            Arc::clone(&conn.registry),
            conn.connect_data,
            peer,
        )
    };

    on_ctx(&ctx);
    // Should this future be dropped before `retire` below (a panic, or a
    // cancellation), the queue leaks (see `ConnResources`), and this
    // abandons the controller: marks it gone, so its IO queues close, and
    // removes it from the registry if that cannot block or panic.
    let _abandon = ctx.abandon_on_drop();

    // From here on the socket and the permit are freed only by
    // `Queue::shutdown`; see `ConnResources`. Before this nothing but this
    // function used the fd, so an early panic closes the socket and
    // returns the permit (after the unstarted queue, declared later, has
    // disarmed its poison hook).
    let mut resources = ConnResources::new(conn.fd, conn.permit);
    // One task per command slot: wait for the tag's next command, execute
    // it, and queue the completion for the send path.
    let exec_ctx = Rc::clone(&ctx);
    q.start(async move |tag, sqe: Sqe| {
        let outcome = dispatch::execute(&exec_ctx, tag, &sqe).await;
        SendWork::Response(Completion {
            tag,
            cqe: outcome.cqe,
            data_len: outcome.data_len,
        })
    });
    let liveness = spawn_liveness_task(Rc::clone(&ctx), Rc::clone(&queue), fd);
    // The sender is the send task and then the flush wait: while bytes
    // the host has not acked sit in the socket, the sender counts as
    // running, so `Queue::shutdown` aborts a connection whose host never
    // takes them (see `wait_flushed`).
    q.spawn_sender({
        let send = send_task(
            Rc::clone(&queue),
            fd,
            conn.hdr_digest,
            conn.data_digest,
            conn.send_zc,
        );
        async move {
            send.await;
            wait_flushed(fd).await;
        }
    });

    // The Connect command was consumed on the control thread; run it
    // through the normal slot pipeline as this queue's first command.
    let tag = queue.claim_tag().expect("fresh queue has free tags");
    queue.submit(tag, conn.connect_sqe);

    // Receive path (this task). The admin queue (qid 0) never carries an H2C
    // write payload, so the zero-copy ring buys it nothing — skip it and keep
    // the classic recv path, sparing a ring's pinned memory + 2 fixed-buffer
    // slots + a bgid per controller on the (shared) admin thread.
    let recv_buf_bytes = if conn.qid == 0 {
        0
    } else {
        conn.port.recv_buf_bytes
    };
    if let Err(err) = recv_loop(
        &queue,
        fd,
        conn.hdr_digest,
        conn.data_digest,
        recv_buf_bytes,
    )
    .await
    {
        debug!(qid = conn.qid, "connection closed: {err}");
    }

    // Teardown. Stop the liveness task: it holds the raw fd, so it must be
    // gone before the fd can be closed (an aborted task is never polled
    // again). Nothing is lost: `ctx.close()` below marks an IO queue's
    // traffic one last time, and an admin queue's controller gone.
    liveness.abort();
    // Stop intake: resolve parked AERs (their slots count as executing but
    // reference no kernel-visible memory), so the drain terminates
    // promptly. On the admin queue this also marks the controller gone, so
    // its IO queues close on their next liveness tick.
    ctx.close();
    // Wait for executing slots (backend ops reference slot memory), close
    // the send list, shut the socket down to unwedge the send path (a send
    // parked on a full socket buffer), join the sender, aborting the
    // connection if it has not finished 1 s on (data the host never
    // acked, which also pins zero-copy notifications); then free the
    // queue, the socket and the permit — or leak them all on timeout or a
    // send-task panic. `Queue::shutdown` runs `unwedge` before it can drop
    // the resources, so `fd` is still the connection's socket.
    let unwedge = move |step| match step {
        // SAFETY: `fd` is the connection's open socket (see above);
        // shutdown only signals.
        Unwedge::Signal => unsafe {
            libc::shutdown(fd, libc::SHUT_RDWR);
        },
        Unwedge::Abort => abort_connection(fd),
    };
    let teardown = q.shutdown(unwedge, resources.hand_over()).await;
    resources.settle(teardown);
    if let Teardown::Leaked {
        executing,
        sender_running,
        sender_panicked,
    } = teardown
    {
        // A wedged backend op or send, or a send task that panicked past
        // its drain: the queue, its tasks, the socket and the permit are
        // leaked rather than freed under a kernel op that may still use
        // them. `resources` counts the leak when it drops.
        warn!(
            qid = conn.qid,
            executing,
            sender_running,
            sender_panicked,
            "teardown incomplete; leaking queue and tasks"
        );
    }
    // The controller leaves the registry with its admin queue, after the
    // drain (nvmet's order); a Connect that the drain let run was refused,
    // since the queue was closing. The permit was already returned inside
    // `shutdown` (on a clean drain), so the pool may count this connection
    // gone a moment before the registry does.
    ctx.retire();
}

/// The connection's socket and permit, from `Queue::start` until
/// `run_queue` hands them to `Queue::shutdown`, the one place that may free
/// them; and, from then on, whether it did. (Before `start`, as on RDMA,
/// nothing else uses them and they are freed normally.)
///
/// Once the queue has started, its tasks use the raw fd, and a started
/// [`Queue`] dropped without `shutdown` (the `run_queue` future dropped
/// mid-flight, or a panic) leaks those tasks. Dropping this guard leaks the
/// socket and permit with them: the fd number cannot be reused under a
/// leaked task, and the permit, never returned, keeps the queue-thread
/// pool (and so the tasks' `LocalSet`) alive. It does shut the socket
/// down, which only signals, so the host sees the connection end. The
/// one exception: once `hand_over` has given the pair to
/// `Queue::shutdown`, a `run_queue` dropped before `shutdown` has run its
/// `unwedge` leaks the socket without shutting it down.
///
/// Every leak of the pair is counted once, when this guard drops
/// ([`ioutgt::engine::permit::leaked_connections`]): still held, or handed
/// over to a `shutdown` that did not report [`Teardown::Clean`] (it
/// returned `Leaked`, or its future was dropped).
///
/// The controller is not leaked with them: `run_queue` also holds the
/// context's `abandon_on_drop` guard, through the drain, which marks the
/// controller gone and takes it out of the registry.
struct ConnResources {
    /// The socket and permit, until `hand_over`.
    held: Option<(OwnedFd, ConnPermit)>,
    /// `Queue::shutdown` drained cleanly and freed them.
    freed: bool,
}

impl ConnResources {
    fn new(fd: OwnedFd, permit: ConnPermit) -> Self {
        ConnResources {
            held: Some((fd, permit)),
            freed: false,
        }
    }

    /// Hand the socket and permit to `Queue::shutdown`. Until `settle`
    /// sees a clean teardown, the pair counts as leaked.
    fn hand_over(&mut self) -> (OwnedFd, ConnPermit) {
        self.held.take().expect("handed over once")
    }

    /// Record how the `Queue::shutdown` given the pair ended.
    fn settle(&mut self, teardown: Teardown) {
        self.freed = teardown == Teardown::Clean;
    }
}

impl Drop for ConnResources {
    fn drop(&mut self) {
        match self.held.take() {
            Some((fd, permit)) => {
                // SAFETY: the fd is open (it is leaked just below, never
                // closed); shutdown only signals.
                unsafe { libc::shutdown(fd.as_raw_fd(), libc::SHUT_RDWR) };
                std::mem::forget(fd);
                permit.leak();
            }
            // `Queue::shutdown` forgot them: it returned `Leaked`, or its
            // future was dropped before it finished.
            None if !self.freed => ioutgt::engine::permit::record_leaked_connection(),
            None => {}
        }
    }
}

/// Log how the pool-arena registration went. Only a full table is worth a
/// warning (the connection loses the optimization); no kernel support is
/// expected and stays quiet.
fn log_registration(qid: u16, pool: &BufPool) {
    match pool.buf_index() {
        Some(idx) => {
            let reserved = pool.send_arena().is_some();
            debug!(
                qid,
                idx, reserved, "pool buffer registered: fixed disk IO + send arena"
            );
        }
        None if ioutgt::uring::fixed_buffers_supported() => {
            warn!(
                qid,
                "fixed-buffer table full; disk IO on plain readv/writev"
            );
        }
        None => debug!(qid, "no kernel fixed-buffer support; plain readv/writev"),
    }
}

/// How often [`wait_flushed`] re-reads the socket's unacked byte count.
const FLUSH_TICK: Duration = Duration::from_millis(10);

/// How long [`wait_flushed`] waits at most: past the grace after which
/// `Queue::shutdown` aborts the connection (a tenth of its budget), and
/// well inside the budget, so a socket the abort cannot empty (not TCP)
/// still ends in a clean teardown.
const FLUSH_BUDGET: Duration = TEARDOWN_BUDGET.checked_div(4).expect("nonzero divisor");

/// The tail of the sender: wait until the host has acked everything the
/// socket holds (`SIOCOUTQ` reads 0), or the connection is gone
/// (`getpeername` fails).
///
/// The send task has returned, so this runs during teardown, after the
/// `shutdown(fd)`. A host that is there acks within a round trip and
/// gets its last bytes (a C2HTermReq among them) and the FIN. One that
/// never acks keeps the sender running past the grace, so
/// `Queue::shutdown` aborts the connection, which empties the write
/// queue and ends this wait. Without it the fd would be closed over
/// unacked data and the kernel would keep an orphaned socket
/// retransmitting for minutes; kernel nvmet avoids that with
/// `sock_no_linger()`.
///
/// `fd` must stay the connection's open socket until this returns, which
/// `Queue::shutdown` guarantees for its sender.
async fn wait_flushed(fd: RawFd) {
    let deadline = Instant::now() + FLUSH_BUDGET;
    loop {
        if !connected(fd) || unacked_bytes(fd) == 0 || Instant::now() >= deadline {
            return;
        }
        let Ok(tick) = ioutgt::uring::ops::sleep(FLUSH_TICK) else {
            return;
        };
        let _ = tick.await;
    }
}

/// Bytes the socket holds that the host has not acked (`SIOCOUTQ`); 0 if
/// the socket cannot say. `fd` must be an open socket.
fn unacked_bytes(fd: RawFd) -> libc::c_int {
    let mut unacked: libc::c_int = 0;
    // SAFETY: `fd` is an open socket (the caller's contract) and
    // `unacked` is the int that SIOCOUTQ (the same request as TIOCOUTQ)
    // writes.
    let rc = unsafe { libc::ioctl(fd, libc::TIOCOUTQ, &raw mut unacked) };
    if rc == 0 { unacked.max(0) } else { 0 }
}

/// Whether the socket still has a peer: false once the connection was
/// reset by the host, aborted by [`abort_connection`], or fully closed.
/// `SIOCOUTQ` cannot tell, since a disconnect leaves its sequence
/// arithmetic non-zero. `fd` must be an open socket.
fn connected(fd: RawFd) -> bool {
    // SAFETY: an all-zero `sockaddr_storage` is a valid value.
    let mut addr: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::sockaddr_storage>())
        .expect("sockaddr_storage fits socklen_t");
    // SAFETY: `fd` is an open socket (the caller's contract); `addr` and
    // `len` describe a writable buffer large enough for any address.
    unsafe { libc::getpeername(fd, (&raw mut addr).cast(), &raw mut len) == 0 }
}

/// Teardown's second unwedge step, for a sender that outlived the
/// `shutdown(fd)` (zero-copy notifications or plain bytes that a host
/// never acked): abort the connection while keeping `fd` open, so
/// nothing can reuse the number under the send task.
///
/// It is not the first step because a RST can overtake or discard bytes
/// the host has not read yet, a C2HTermReq among them; a host that is
/// still there gets the orderly close.
///
/// A TCP disconnect (`connect` to `AF_UNSPEC`, the kernel's
/// `tcp_disconnect()`) sends a RST, purges the write and retransmit
/// queues, and fails a send parked on a full socket buffer. Purging is
/// what matters under `--send-zc`: a zero-copy notification fires only
/// once the kernel frees the last skb holding the send's pages, and data
/// a host never acked (it stopped reading, or is unreachable) stays in
/// the write queue after `shutdown(SHUT_RDWR)`, so the send task's
/// notification drain would wait past the teardown budget and leak the
/// queue, the socket and the permit. Kernel nvmet gets the same abort on
/// release from `sock_no_linger()` (`SO_LINGER` `{1, 0}`), which acts only
/// on close, too late here: the fd must stay open until the send task
/// has finished.
///
/// A socket that cannot be disconnected (not TCP: the unit tests' Unix
/// socket pairs) is shut down instead, which still fails a parked send.
///
/// `fd` must be the connection's open socket.
fn abort_connection(fd: RawFd) {
    let unspec = libc::sockaddr {
        sa_family: libc::sa_family_t::try_from(libc::AF_UNSPEC).expect("AF_UNSPEC is 0"),
        sa_data: [0; 14],
    };
    let len = libc::socklen_t::try_from(std::mem::size_of::<libc::sockaddr>())
        .expect("sockaddr fits socklen_t");
    // SAFETY: `fd` is the connection's open socket (the caller's
    // contract); `unspec`/`len` describe a valid sockaddr. A disconnect
    // frees socket buffers inside the kernel only; the fd stays open.
    if unsafe { libc::connect(fd, &unspec, len) } != 0 {
        // SAFETY: as above; shutdown only signals.
        unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
    }
}

/// Shut the socket down as soon as the queue is poisoned, so a recv loop
/// parked on the socket completes and the normal teardown runs.
/// `Queue::shutdown` (or the `Queue`'s drop) disarms it before the fd can
/// be closed.
fn close_on_poison(queue: &QueueCore<Sqe>, fd: RawFd) {
    queue.set_poison_hook(Some(Box::new(move || {
        // SAFETY: the hook is disarmed before the fd is closed, so `fd` is
        // still the connection's socket; shutdown only signals.
        unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
    })));
}

/// The queue's liveness task (`crate::liveness`): every
/// `liveness_interval`, hand the queue's activity since the last tick to
/// `liveness_tick`, and shut the socket down on any verdict but `Alive`,
/// which unwinds the whole connection:
///
/// - admin queue: keep-alive expired (the controller is marked gone);
/// - IO queue: its controller is gone (its admin queue closed or
///   expired), so it follows it down.
///
/// The interval is re-read before every sleep, so a KATO set by Set
/// Features is followed from the next tick on. One relaxed store per tick
/// at most; nothing per command.
fn spawn_liveness_task<B: Backend>(
    ctx: Rc<ConnCtx<B>>,
    queue: Rc<NvmeTcpQueue>,
    fd: RawFd,
) -> JoinHandle<()> {
    tokio::task::spawn_local(async move {
        loop {
            let Ok(sleep) = ops::sleep(ctx.liveness_interval()) else {
                return;
            };
            if sleep.await.is_err() {
                return;
            }
            let verdict = ctx.liveness_tick(queue.take_activity());
            if verdict != Verdict::Alive {
                info!(
                    qid = queue.qid,
                    cntlid = queue.stats.owner.get(),
                    ?verdict,
                    "closing connection"
                );
                // SAFETY: the fd is closed only after `run_queue` has
                // aborted this task (or never: `ConnResources` leaks it if
                // `run_queue` is dropped first); shutdown only signals.
                unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
                return;
            }
        }
    })
}

/// Send path, run as the queue's sender: `Queue::shutdown` joins it
/// before freeing anything its gather send references.
async fn send_task(
    queue: Rc<NvmeTcpQueue>,
    fd: RawFd,
    hdr_digest: bool,
    data_digest: bool,
    send_zc: bool,
) {
    if let Err(err) = send::send_loop(&queue, fd, hdr_digest, data_digest, send_zc).await {
        debug!(qid = queue.qid, "send loop ended: {err}");
        // A dead send path leaves the connection half-alive: the recv
        // loop keeps accepting commands whose responses can never ship,
        // and the host only notices at its IO timeout (~30 s). Shut the
        // socket down so the recv loop sees EOF and teardown runs now.
        // SAFETY: the fd is closed only after this task has finished (or
        // never, if the queue leaks); shutdown only signals, never frees.
        unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
    }
}

/// Peer (remote) address of socket `fd` as `"ip:port"`, `"?"` on failure.
/// Used by `LIST_CONTROLLER` so the harness can map a connection's source
/// port to its qid for hardware NIC flow steering.
fn peer_of(fd: std::os::fd::RawFd) -> String {
    // SAFETY: a zeroed sockaddr_storage is a valid buffer for getpeername to
    // overwrite; `len` matches its size.
    let mut ss: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::sockaddr_storage>())
        .expect("sockaddr_storage fits socklen_t");
    // SAFETY: `fd` is a socket; ss/len describe a valid writable buffer of the
    // stated size.
    let rc = unsafe { libc::getpeername(fd, std::ptr::addr_of_mut!(ss).cast(), &mut len) };
    if rc != 0 {
        return "?".to_owned();
    }
    match i32::from(ss.ss_family) {
        libc::AF_INET => {
            // SAFETY: family is AF_INET, so `ss` is a sockaddr_in.
            let a = unsafe { &*std::ptr::addr_of!(ss).cast::<libc::sockaddr_in>() };
            let ip = std::net::Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr));
            format!("{ip}:{}", u16::from_be(a.sin_port))
        }
        libc::AF_INET6 => {
            // SAFETY: family is AF_INET6, so `ss` is a sockaddr_in6.
            let a = unsafe { &*std::ptr::addr_of!(ss).cast::<libc::sockaddr_in6>() };
            let ip = std::net::Ipv6Addr::from(a.sin6_addr.s6_addr);
            format!("[{ip}]:{}", u16::from_be(a.sin6_port))
        }
        _ => "?".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::io::{ErrorKind, Read};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use crate::subsystem::TransportType;
    use ioutgt::backend::AnyBackend;
    use ioutgt::engine::permit::leaked_connections;
    use ioutgt::engine::slotq::{SlotState, Violation};
    use ioutgt::uring::{QueueRuntime, RingConfig};
    use tokio::task::JoinHandle;
    use zerocopy::FromZeros;

    use super::*;

    fn violation() -> Violation {
        Violation {
            tag: 0,
            op: "test",
            found: SlotState::Free,
        }
    }

    #[test]
    fn poison_shuts_down_socket() {
        let (a, mut b) = UnixStream::pair().unwrap();
        b.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let core = QueueCore::new(1, 4, 4096, Sqe::zeroed());
        close_on_poison(&core, a.as_raw_fd());
        core.poison(violation());
        let mut buf = [0u8; 1];
        assert_eq!(b.read(&mut buf).unwrap(), 0);
    }

    /// An IO-queue connection on one end of a socket pair: the conn, the
    /// non-blocking peer end (the host), and the counter its permit holds.
    fn io_conn() -> (QueueConn<AnyBackend>, UnixStream, Arc<AtomicUsize>) {
        let (ours, peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        let active = Arc::new(AtomicUsize::new(1));
        // No subsystems: the Connect fails, but still gets a response.
        let port = Arc::new(PortConfig {
            traddr: String::new(),
            trsvcid: String::new(),
            trtype: TransportType::Tcp,
            max_qid: 1,
            io_queue_size: 4,
            queue_buf_bytes: 16 * ioutgt::engine::pool::PAGE,
            recv_buf_bytes: 0,
            poll: false,
            subsystems: BTreeMap::new(),
        });
        let conn = QueueConn {
            fd: OwnedFd::from(ours),
            hdr_digest: false,
            data_digest: false,
            qid: 1,
            sqsize: 4,
            sqhd_disabled: false,
            send_zc: false,
            connect_sqe: Sqe::zeroed(),
            connect_data: Box::new(ConnectData::new_zeroed()),
            port,
            registry: Registry::new(1, 0xffef),
            permit: ConnPermit::new(Arc::clone(&active)),
        };
        (conn, peer, active)
    }

    /// An admin-queue connection whose Connect, to the discovery
    /// controller, succeeds; otherwise as [`io_conn`].
    fn admin_conn() -> (QueueConn<AnyBackend>, UnixStream, Arc<AtomicUsize>) {
        use crate::fabrics::{ConnectCommand, DISCOVERY_NQN, fctype};
        use crate::spec::admin_opcode;
        use zerocopy::{FromBytes, IntoBytes};

        let (mut conn, peer, active) = io_conn();
        let mut cmd: ConnectCommand = FromZeros::new_zeroed();
        cmd.opcode = admin_opcode::FABRICS;
        cmd.fctype = fctype::CONNECT;
        cmd.cid.set(1);
        cmd.sqsize.set(3);
        cmd.kato.set(1_000);
        let mut data = ConnectData::new_zeroed();
        data.cntlid.set(0xFFFF);
        data.subsysnqn[..DISCOVERY_NQN.len()].copy_from_slice(DISCOVERY_NQN.as_bytes());
        let host = b"nqn.2014-08.org.nvmexpress:uuid:test-host";
        data.hostnqn[..host.len()].copy_from_slice(host);
        conn.qid = 0;
        conn.connect_sqe = Sqe::read_from_bytes(cmd.as_bytes()).expect("64-byte command");
        conn.connect_data = Box::new(data);
        (conn, peer, active)
    }

    /// Identity (device, inode) of the open file `fd` names, so a test can
    /// tell "still our socket" from "closed and the number reused".
    fn file_id(fd: RawFd) -> Option<(u64, u64)> {
        // SAFETY: a zeroed `stat` is a valid buffer for fstat to fill.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `st` is a valid, writable `stat`; a closed fd only fails.
        if unsafe { libc::fstat(fd, &mut st) } != 0 {
            return None;
        }
        Some((st.st_dev, st.st_ino))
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
            ops::sleep(Duration::from_millis(1))
                .expect("sleep op")
                .await
                .expect("sleep");
        }
    }

    /// Wait until the target has sent the host something (the Connect
    /// response).
    async fn await_response(peer: &mut UnixStream) {
        let mut buf = [0u8; 64];
        poll_until("the Connect response", || match peer.read(&mut buf) {
            Ok(0) => panic!("EOF before the Connect response"),
            Ok(_) => Some(()),
            Err(e) if e.kind() == ErrorKind::WouldBlock => None,
            Err(e) => panic!("read: {e}"),
        })
        .await;
    }

    /// Wait until the host side reads EOF: the target shut the socket
    /// down or closed it.
    async fn await_eof(peer: &mut UnixStream) {
        let mut buf = [0u8; 64];
        poll_until("EOF", || match peer.read(&mut buf) {
            Ok(0) => Some(()),
            Ok(_) => None,
            Err(e) if e.kind() == ErrorKind::WouldBlock => None,
            Err(e) => panic!("read: {e}"),
        })
        .await;
    }

    async fn await_finished(task: &JoinHandle<()>) {
        poll_until("run_queue to end", || task.is_finished().then_some(())).await;
    }

    #[test]
    fn poisoned_parked_recv_tears_down_and_returns_permit() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            let (conn, mut peer, active) = io_conn();
            let core = Rc::new(RefCell::new(None));
            let task = tokio::task::spawn_local(run_queue(conn, {
                let core = Rc::clone(&core);
                move |ctx| *core.borrow_mut() = Some(Rc::clone(&ctx.queue))
            }));
            // The response shows the slot task and the sender ran; the
            // recv loop is parked on the socket by now.
            await_response(&mut peer).await;
            let core = core.borrow_mut().take().expect("on_ctx ran");

            core.poison(violation());
            await_finished(&task).await;
            assert_eq!(
                active.load(Ordering::Relaxed),
                0,
                "a clean teardown returns the permit"
            );
            await_eof(&mut peer).await;
        });
    }

    #[test]
    fn cancelled_run_queue_leaks_socket_and_permit() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            let (conn, mut peer, active) = io_conn();
            let fd = conn.fd.as_raw_fd();
            let id = file_id(fd).expect("socket open");
            let task = tokio::task::spawn_local(run_queue(conn, |_| {}));
            await_response(&mut peer).await;
            let leaked = leaked_connections();

            // Dropped mid-recv: the started queue leaks with its tasks,
            // which still use the raw fd.
            task.abort();
            await_finished(&task).await;
            assert_eq!(
                active.load(Ordering::Relaxed),
                1,
                "the permit leaks with the queue"
            );
            // Process-wide and monotonic: other tests may add to it.
            assert!(leaked_connections() > leaked, "the leak is counted");
            assert_eq!(
                file_id(fd),
                Some(id),
                "the socket leaks with the queue: its fd number is not reused"
            );
            // Shut down, though, so the host sees the connection end.
            await_eof(&mut peer).await;
        });
    }

    /// Resources handed to a `Queue::shutdown` that forgot them (it
    /// returned `Leaked`, or its future was dropped) count as a leaked
    /// connection when the guard drops; the permit stays taken.
    #[test]
    fn resources_forgotten_by_shutdown_count_as_leaked() {
        let (ours, _peer) = UnixStream::pair().unwrap();
        let active = Arc::new(AtomicUsize::new(1));
        let mut resources =
            ConnResources::new(OwnedFd::from(ours), ConnPermit::new(Arc::clone(&active)));
        let leaked = leaked_connections();

        // What `Queue::shutdown` does with `R` on a leak.
        std::mem::forget(resources.hand_over());
        resources.settle(Teardown::Leaked {
            executing: 0,
            sender_running: true,
            sender_panicked: false,
        });
        drop(resources);
        assert!(leaked_connections() > leaked, "the leak is counted");
        assert_eq!(active.load(Ordering::Relaxed), 1, "the permit stays taken");
    }

    /// A clean teardown freed the pair: nothing is leaked when the guard
    /// drops after it.
    #[test]
    fn resources_freed_by_shutdown_return_the_permit() {
        let (ours, _peer) = UnixStream::pair().unwrap();
        let active = Arc::new(AtomicUsize::new(1));
        let mut resources =
            ConnResources::new(OwnedFd::from(ours), ConnPermit::new(Arc::clone(&active)));

        drop(resources.hand_over());
        resources.settle(Teardown::Clean);
        drop(resources);
        assert_eq!(active.load(Ordering::Relaxed), 0, "the permit came back");
    }

    /// A connection future dropped after its Connect leaks its queue, but
    /// not its controller: the controller is marked gone, so its IO queues
    /// follow, and leaves the registry (`LIST_CONTROLLER` reads it).
    #[test]
    fn cancelled_admin_run_queue_abandons_controller() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            let (conn, mut peer, active) = admin_conn();
            let registry = Arc::clone(&conn.registry);
            let task = tokio::task::spawn_local(run_queue(conn, |_| {}));
            await_response(&mut peer).await;
            let entry = registry
                .snapshot()
                .pop()
                .expect("Connect created the controller");
            let liveness = Arc::clone(&entry.liveness);

            task.abort();
            await_finished(&task).await;
            assert_eq!(active.load(Ordering::Relaxed), 1, "the permit leaks");
            assert!(liveness.is_gone(), "its IO queues are told to follow");
            assert!(registry.is_empty(), "no ghost controller is left");
            await_eof(&mut peer).await;
        });
    }
}
