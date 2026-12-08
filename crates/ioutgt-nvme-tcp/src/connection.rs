//! Queue-thread connection lifecycle: install the connection's
//! [`Queue`], drive it (Connect, then the recv loop), and tear it down.
//! All IO goes through the thread's io_uring reactor.
//!
//! The queue's lifetime (fixed-buffer registration, one task per command
//! slot, drain-or-leak teardown) is `ioutgt-queue`'s. The recv state
//! machine (capsule commands with in-capsule or R2T-solicited data, DDGST
//! verification) lives in [`crate::recv`]; the ordered send path
//! (C2HData, R2Ts, response capsules) lives in [`crate::send`]. This
//! module wires them together.

use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::rc::Rc;
use std::sync::Arc;

use crate::queue::{Completion, NvmeTcpQueue, SendWork};
use crate::recv::recv_loop;
use crate::send::{self, ARENA_PER_ITEM};
use ioutgt_core::backend::Backend;
use ioutgt_core::pool::BufPool;
use ioutgt_core::queue::QueueCore;
use ioutgt_core::registry::Registry;
use ioutgt_core::subsystem::PortConfig;
use ioutgt_nvme::dispatch::{self, ConnCtx, Role};
use ioutgt_nvme::fabrics::ConnectData;
use ioutgt_nvme::spec::Sqe;
use ioutgt_queue::{Queue, QueueConfig, TEARDOWN_BUDGET, Teardown};
use ioutgt_uring::ops;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

pub use ioutgt_core::permit::ConnPermit;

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
    // From here on the socket and the permit are freed only by
    // `Queue::shutdown`; see `ConnResources`.
    let resources = ConnResources(Some((conn.fd, conn.permit)));
    let fd = resources.raw_fd();
    // Admin: a pool sized so its (synchronous) data leases never block.
    // IO: a shared pool deliberately smaller than depth × MDTS — slots
    // lease on demand and park / fall back under pressure.
    let pool_bytes = if conn.qid == 0 {
        usize::from(conn.sqsize).max(1) * ioutgt_nvme::ADMIN_DATA_MAX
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
        sqhd_disabled: conn.sqhd_disabled,
        init: Sqe::zeroed(),
        send_arena_bytes: 2 * usize::from(conn.sqsize) * ARENA_PER_ITEM,
        teardown_budget: TEARDOWN_BUDGET,
    });
    log_registration(conn.qid, q.core().pool());
    close_on_poison(q.core(), fd);
    let queue = NvmeTcpQueue::new(Rc::clone(q.core()), Rc::clone(q.send()));
    let peer = peer_of(fd);
    let ctx = if conn.qid == 0 {
        ConnCtx::new_admin(
            Rc::clone(q.core()),
            Arc::clone(&conn.port),
            Arc::clone(&conn.registry),
            conn.connect_data,
            peer,
        )
    } else {
        ConnCtx::new_io(
            Rc::clone(q.core()),
            Arc::clone(&conn.port),
            Arc::clone(&conn.registry),
            conn.connect_data,
            peer,
        )
    };

    on_ctx(&ctx);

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
    let aux = match &ctx.role {
        Role::Admin(_) => spawn_keepalive_watchdog(Rc::clone(&ctx), fd),
        Role::Io(_) => spawn_traffic_beacon(Rc::clone(&ctx), Rc::clone(&queue)),
    };
    q.spawn_sender(send_task(
        Rc::clone(&queue),
        fd,
        conn.hdr_digest,
        conn.data_digest,
        conn.send_zc,
    ));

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

    // Teardown. Stop the watchdog or beacon. The watchdog holds the raw fd,
    // so it must be gone before the fd can be closed (an aborted task is
    // never polled again); the beacon has nothing left to do, since
    // `ctx.close()` below marks the controller's traffic itself.
    aux.abort();
    // Stop intake: resolve parked AERs (their slots count as executing but
    // reference no kernel-visible memory), so the drain terminates
    // promptly.
    ctx.close();
    // Wait for executing slots (backend ops reference slot memory), close
    // the send list, shut the socket down to unwedge a send parked on a
    // full socket buffer, join the send task; then free the queue, the
    // socket and the permit — or leak them all on timeout or a send-task
    // panic.
    let unwedge = move || {
        // SAFETY: `Queue::shutdown` runs this before it can drop the
        // resources, so `fd` is still the connection's socket; shutdown
        // only signals.
        unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
    };
    if let Teardown::Leaked {
        executing,
        sender_running,
        sender_panicked,
    } = q.shutdown(unwedge, resources.into_inner()).await
    {
        // A wedged backend op or send, or a send task that panicked past
        // its drain: the queue, its tasks, the socket and the permit are
        // leaked rather than freed under a kernel op that may still use
        // them.
        warn!(
            qid = conn.qid,
            executing,
            sender_running,
            sender_panicked,
            "teardown incomplete; leaking queue and tasks"
        );
    }
    // Tear down the controller when its admin queue dies.
    if let Role::Admin(admin) = &ctx.role {
        let cntlid = admin.cntlid.get();
        if cntlid != 0 {
            ctx.registry.remove(cntlid);
            info!(cntlid, "controller removed");
        }
    }
}

/// The connection's socket and permit, until `run_queue` hands them to
/// `Queue::shutdown`, the one place that may free them.
///
/// Once the queue has started, its tasks use the raw fd, and a started
/// [`Queue`] dropped without `shutdown` (the `run_queue` future dropped
/// mid-flight, or a panic) leaks those tasks. Dropping this guard leaks the
/// socket and permit with them: the fd number cannot be reused under a
/// leaked task, and the permit, never returned, keeps the queue-thread
/// pool (and so the tasks' `LocalSet`) alive. It does shut the socket
/// down, which only signals, so the host sees the connection end. The
/// one exception: once `into_inner` has handed the pair to
/// `Queue::shutdown`, a `run_queue` dropped before `shutdown` has run its
/// `unwedge` leaks the socket without shutting it down.
struct ConnResources(Option<(OwnedFd, ConnPermit)>);

impl ConnResources {
    /// The socket's raw fd, for the queue's tasks and the poison hook.
    fn raw_fd(&self) -> RawFd {
        self.0
            .as_ref()
            .map(|(fd, _)| fd.as_raw_fd())
            .expect("held until into_inner")
    }

    /// Hand the socket and permit over (to `Queue::shutdown`).
    fn into_inner(mut self) -> (OwnedFd, ConnPermit) {
        self.0.take().expect("held until into_inner")
    }
}

impl Drop for ConnResources {
    fn drop(&mut self) {
        if let Some(resources) = self.0.take() {
            // SAFETY: the fd is open (it is leaked just below, never
            // closed); shutdown only signals.
            unsafe { libc::shutdown(resources.0.as_raw_fd(), libc::SHUT_RDWR) };
            std::mem::forget(resources);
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
        None if ioutgt_uring::fixed_buffers_supported() => {
            warn!(
                qid,
                "fixed-buffer table full; disk IO on plain readv/writev"
            );
        }
        None => debug!(qid, "no kernel fixed-buffer support; plain readv/writev"),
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

/// Keep-alive watchdog (admin queues): close the socket when the host
/// goes silent past KATO + grace, which unwinds the whole connection.
/// "Silent" counts traffic on the controller's IO queues too — see
/// [`spawn_traffic_beacon`] and `AdminState::keepalive_expired`.
fn spawn_keepalive_watchdog<B: Backend>(ctx: Rc<ConnCtx<B>>, fd: RawFd) -> JoinHandle<()> {
    tokio::task::spawn_local(async move {
        loop {
            let Role::Admin(admin) = &ctx.role else {
                return;
            };
            // Re-read the KATO every round: it is 0 until this queue's
            // Connect executes, and the tick follows it from then on
            // (Set Features KATO included).
            let Ok(sleep) = ops::sleep(dispatch::keepalive_tick(admin.kato_ms())) else {
                return;
            };
            if sleep.await.is_err() {
                return;
            }
            if let Some(silent) = admin.keepalive_expired() {
                info!(
                    cntlid = admin.cntlid.get(),
                    silent_ms = silent,
                    "keep-alive expired; closing connection"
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

/// Traffic beacon (IO queues): the publishing half of traffic-based
/// keep-alive (`CTRATT.TBKAS`).
///
/// A controller's IO queues run on other threads than its admin queue, so
/// they cannot touch its keep-alive deadline — and writing the shared flag
/// per command would bounce its cacheline between the two threads. Instead
/// every `SlotArray::submit` marks the queue's thread-local activity `Cell`,
/// and this task forwards the mark (`take_activity`) once per keep-alive
/// tick into the controller's shared
/// [`Liveness`](ioutgt_core::registry::Liveness): one relaxed store per
/// tick per busy queue, and the admin watchdog takes it as "the host is
/// alive". That is what lets a host with IO in flight stop sending Keep
/// Alive commands, exactly as nvmet's `reset_tbkas` does.
///
/// It runs for the queue's whole life, KATO 0 included: the KATO is read
/// live every round, so a Set Features KATO after this queue connected
/// arms traffic-based keep-alive here too.
fn spawn_traffic_beacon<B: Backend>(
    ctx: Rc<ConnCtx<B>>,
    queue: Rc<NvmeTcpQueue>,
) -> JoinHandle<()> {
    tokio::task::spawn_local(async move {
        let Role::Io(io) = &ctx.role else {
            return;
        };
        loop {
            // Before Connect neither the KATO nor the liveness is known:
            // poll at the floor so a short-KATO controller is covered from
            // its very first command.
            let tick = match io.liveness.get() {
                None => dispatch::KEEPALIVE_TICK_MIN,
                Some(liveness) => dispatch::keepalive_tick(liveness.kato_ms()),
            };
            let Ok(sleep) = ops::sleep(tick) else {
                return;
            };
            if sleep.await.is_err() {
                return;
            }
            let Some(liveness) = io.liveness.get() else {
                continue;
            };
            if queue.take_activity() {
                liveness.mark_traffic();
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

    use ioutgt_backend::AnyBackend;
    use ioutgt_core::slotq::{SlotState, Violation};
    use ioutgt_core::subsystem::TransportType;
    use ioutgt_uring::{QueueRuntime, RingConfig};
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
        let core = QueueCore::new(1, 4, 4096, false, Sqe::zeroed());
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
            queue_buf_bytes: 16 * ioutgt_core::pool::PAGE,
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

            // Dropped mid-recv: the started queue leaks with its tasks,
            // which still use the raw fd.
            task.abort();
            await_finished(&task).await;
            assert_eq!(
                active.load(Ordering::Relaxed),
                1,
                "the permit leaks with the queue"
            );
            assert_eq!(
                file_id(fd),
                Some(id),
                "the socket leaks with the queue: its fd number is not reused"
            );
            // Shut down, though, so the host sees the connection end.
            await_eof(&mut peer).await;
        });
    }
}
