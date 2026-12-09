//! Transport-neutral NVMe-oF target harness.
//!
//! Spawns the control thread and wires connection handoff into the
//! queue-thread pool (admin thread + N IO threads), which is itself spawned
//! lazily on the first accepted connection. The pool, control API, stats, CPU
//! pinning, and idle teardown are all transport-neutral: they are generic over
//! a [`Transport`], which supplies the connection source (bind / accept /
//! handshake) and the per-queue driver (`run_queue`). A frontend instantiates
//! [`spawn`] with its transport (e.g. NVMe/TCP or NVMe/RDMA).

pub mod client;
pub mod nvme;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use ioutgt_backend::AnyBackend;
use ioutgt_control::config::BackendConfig;
use ioutgt_control::server::{CtlState, build_backend};
use ioutgt_core::CtrlEvent;
use ioutgt_core::permit::ConnPermit;
use ioutgt_core::queue::{QueueStats, QueueStatsSnapshot};
use ioutgt_core::registry::Registry;
pub use ioutgt_core::subsystem::TransportType;
use ioutgt_core::subsystem::{Namespace, PortConfig, Subsystem};
use ioutgt_cpus::{CpuTopology, spread_cpus};
use ioutgt_uring::mailbox::{Mailbox, MailboxSender, mailbox};
use ioutgt_uring::{QueueRuntime, RingConfig};
use nvme::config::{NamespaceConfig, SubsystemConfig};
use nvme::ctl::NvmeCtl;
use nvme::nvmet::NvmetTarget;
use tracing::{error, info, warn};

/// What a connection reports to its queue thread once its dispatch state
/// exists. Built by the transport's `run_queue` from its per-connection
/// context; the harness never sees that context itself.
pub struct ConnHandles {
    /// The queue's lifetime stats, recorded for GET_STATS aggregation.
    pub stats: Rc<QueueStats>,
    /// Controller-event link for this connection (a no-op on
    /// connections without async events, e.g. IO queues — those never
    /// reach the admin thread's link list anyway).
    pub events: CtrlLink,
}

/// A connection's controller-event link: a side-effect-free liveness
/// probe (so the pool can prune dead entries without delivering events)
/// plus the delivery itself. The connection filters events itself (e.g.
/// by subsystem) when they are delivered.
pub struct CtrlLink {
    /// `true` while the connection is alive; no side effects.
    pub alive: Box<dyn Fn() -> bool>,
    /// Deliver an event (a no-op once dead, or if it does not concern
    /// this connection).
    pub deliver: Box<dyn Fn(&CtrlEvent)>,
}

/// Install callback, run once a connection's dispatch context exists: the admin
/// thread keeps the connection's controller-event link, and every thread
/// records the queue's stats handle. Boxed so the generic pool can hand it to a
/// transport's `run_queue` without the pool being generic over the closure.
pub type OnCtx = Box<dyn FnOnce(ConnHandles)>;

/// Which queue thread serves a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// The admin thread.
    Admin,
    /// IO thread `n % io_threads`.
    Io(usize),
    /// Any IO thread; the harness round-robins.
    Any,
}

/// A fabric transport. All methods are associated (the implementing type is a
/// ZST marker); the harness threads `Self::Conn` through the queue-thread pool
/// and mailbox. Connection-source methods run on the control thread's
/// `LocalSet` (non-`Send` futures are fine); `run_queue` runs on a queue thread.
pub trait Transport: 'static {
    /// Everything a queue thread needs to run one connection. Sent across the
    /// mailbox to the queue thread, so it must be `Send`.
    type Conn: Send + 'static;
    /// A freshly accepted, pre-handshake connection. Lives only on the control
    /// thread, between [`Transport::accept`] and [`Transport::handshake`].
    type Raw;
    /// The bound listening endpoint.
    type Listener;

    /// Transport type recorded in the served port model (discovery log entries,
    /// `LIST_CONTROLLER`).
    fn trtype() -> TransportType;

    /// A short, human-readable description of the connection's peer (the TCP
    /// peer address, the RDMA source address), for accept-path diagnostics —
    /// computed before the handshake consumes the raw connection.
    fn peer(raw: &Self::Raw) -> String;

    /// Bind the listening endpoint; returns the listener and the actual bound
    /// address (an ephemeral port resolves to the real one).
    fn bind(cfg: &TargetConfig) -> impl Future<Output = io::Result<(Self::Listener, SocketAddr)>>;

    /// Accept one raw connection. Used inside a `select!`, so it must be cancel-safe.
    fn accept(listener: &Self::Listener) -> impl Future<Output = io::Result<Self::Raw>>;

    /// Complete the fabric handshake, yielding the queue id (for routing to a
    /// queue thread) and the queue `Conn`. Spawned per connection so a slow or
    /// hostile handshake never blocks [`Transport::accept`].
    fn handshake(
        raw: Self::Raw,
        cfg: Arc<TargetConfig>,
        port: Arc<PortConfig<AnyBackend>>,
        registry: Arc<Registry>,
        permit: ConnPermit,
    ) -> impl Future<Output = io::Result<(u16, Self::Conn)>>;

    /// Drive one queue connection to completion on the queue thread. `on_ctx`
    /// runs once the dispatch context exists.
    fn run_queue(conn: Self::Conn, on_ctx: OnCtx) -> impl Future<Output = ()>;
}

/// Target configuration. Built from CLI flags — optionally overlaid
/// with an nvmetcli-format file ([`TargetConfig::apply_file`]) — or
/// [`TargetConfig::single_memory`] in tests.
#[derive(Debug, Clone)]
#[allow(missing_docs)]
pub struct TargetConfig {
    pub listen: SocketAddr,
    /// Number of IO queue threads (in addition to the admin thread).
    pub io_threads: usize,
    pub allow_hdgst: bool,
    pub allow_ddgst: bool,
    /// Pin each IO queue thread to one CPU of its `spread_cpus`
    /// group (disable in tests).
    pub pin_threads: bool,
    /// Busy-poll the transport's completion sources on the IO queue threads
    /// instead of sleeping on events (`--poll`): trades one core per IO
    /// thread for per-IO latency. Transport-interpreted; TCP ignores it.
    pub poll: bool,
    /// Zero-copy sends (SENDMSG_ZC) with notification-gated buffer
    /// reuse.
    pub send_zc: bool,
    /// Advertised IO MAXCMD ceiling (entries): the maximum IO queue
    /// depth the host may use. The admin queue is unaffected.
    pub io_queue_size: u16,
    /// Per-IO-queue data-buffer pool size in bytes (slots lease on demand).
    pub queue_buf_bytes: usize,
    /// Per-CONNECTION receive-ring size in bytes (`0` = ring off; the classic
    /// per-recv scratch buffer is used). When non-zero and supported, each IO
    /// connection owns a provided-buffer ring of this size and recv draws from
    /// it (zero-copy receive); memory scales as (connections × this).
    pub recv_buf_bytes: usize,
    /// Unix socket path for the runtime control API.
    pub control_socket: Option<std::path::PathBuf>,
    /// Tear the queue-thread pool down after this long with zero active
    /// connections, respawning it on the next connect; `None` keeps the
    /// pool alive for the process lifetime once spawned.
    pub idle_teardown: Option<Duration>,
    /// Subsystems served on this port.
    pub subsystems: Vec<SubsystemConfig>,
    /// Allocatable cntlid slice, inclusive. Multi-port configs give
    /// each port process a disjoint slice (see
    /// [`TargetConfig::apply_file`]); single-port targets own the full
    /// spec range.
    pub cntlid_range: (u16, u16),
    /// Test-only: artificial per-write delay (microseconds) injected into
    /// memory-backed namespaces, emulating a slow real disk so recv-side data
    /// buffers stay referenced across the write. `0` keeps writes synchronous.
    pub mem_write_delay_us: u64,
}

impl TargetConfig {
    /// One subsystem, one memory namespace — the test/bring-up shape.
    pub fn single_memory(nqn: &str, size_mb: u64) -> TargetConfig {
        TargetConfig {
            listen: "0.0.0.0:4420".parse().expect("static addr"),
            io_threads: 2,
            allow_hdgst: true,
            allow_ddgst: true,
            pin_threads: false,
            send_zc: false,
            io_queue_size: 128,
            queue_buf_bytes: ioutgt_core::pool::DEFAULT_POOL_MB * 1024 * 1024,
            recv_buf_bytes: 0,
            control_socket: None,
            idle_teardown: Some(Duration::from_secs(30)),
            mem_write_delay_us: 0,
            poll: false,
            cntlid_range: (1, ioutgt_core::registry::CNTLID_MAX),
            subsystems: vec![SubsystemConfig {
                nqn: nqn.into(),
                serial: "IOUTGT0001".into(),
                model: "ioutgt".into(),
                allow_any_host: true,
                allowed_hosts: vec![],
                namespaces: vec![NamespaceConfig {
                    nsid: 1,
                    backend: BackendConfig::Memory { size_mb },
                    uuid: None,
                }],
            }],
        }
    }

    /// Overlay an nvmetcli-format config file (kernel nvmet's
    /// save/restore schema): the file owns the target model — listen
    /// address and subsystems — while engine tuning keeps whatever the
    /// flags/defaults set.
    ///
    /// A file defining several ports for `trtype` is served one
    /// process per port: this call forks the extra port processes and
    /// returns in every one of them with its own port's model. The
    /// calling (foreground) process keeps the lowest portid and its
    /// configured control socket; each forked port derives
    /// `<socket>.port<id>` and dies with the parent (`PDEATHSIG`).
    ///
    /// Must be called before [`spawn`]; the multi-port path verifies
    /// the process is still single-threaded and errors otherwise.
    pub fn apply_file(&mut self, path: &std::path::Path, trtype: TransportType) -> io::Result<()> {
        let targets = nvme::nvmet::load(path, trtype).map_err(io::Error::other)?;
        let ports = u16::try_from(targets.len()).map_err(|_| io::Error::other("too many ports"))?;
        let (index, mine) = fork_extra_ports(targets)?;
        self.listen = mine.listen;
        self.subsystems = mine.subsystems;
        // Disjoint cntlid slice per port process: cntlids are unique
        // per subsystem on the wire, and a subsystem exported on
        // several ports is served by several processes — overlapping
        // slices would hand a multipath host duplicate cntlids for one
        // subsystem, which it rejects (nvme_validate_cntlid).
        let slice = ioutgt_core::registry::CNTLID_MAX / ports;
        let min = 1 + index * slice;
        let max = if index + 1 == ports {
            ioutgt_core::registry::CNTLID_MAX
        } else {
            min + slice - 1
        };
        self.cntlid_range = (min, max);
        if index > 0
            && let Some(sock) = &mut self.control_socket
        {
            sock.as_mut_os_string()
                .push(format!(".port{}", mine.portid));
        }
        Ok(())
    }
}

/// Fork one process per port beyond the first; every process returns
/// with the index and target it serves (index > 0 = a forked port
/// process, which dies with its parent via `PDEATHSIG`). The calling
/// process keeps the first target and stays in the foreground.
fn fork_extra_ports(mut targets: Vec<NvmetTarget>) -> io::Result<(u16, NvmetTarget)> {
    if targets.len() > 1 {
        // fork() duplicates only the calling thread: any other thread's
        // held lock (allocator, tracing) would deadlock the child. The
        // config path runs before spawn(), so enforce that it stayed
        // single-threaded rather than trusting the docs.
        let threads = std::fs::read_dir("/proc/self/task")?.count();
        if threads != 1 {
            return Err(io::Error::other(format!(
                "multi-port fork needs a single-threaded process ({threads} threads running)"
            )));
        }
    }
    for (extra, target) in targets.drain(1..).enumerate() {
        // SAFETY: the process is single-threaded (verified above), so
        // the fork duplicates no locks, threads, or event loops.
        match unsafe { libc::fork() } {
            -1 => return Err(io::Error::last_os_error()),
            0 => {
                // SAFETY: plain prctl on the calling process with
                // immediate integer arguments.
                unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) };
                let index = u16::try_from(extra + 1).expect("port count fits u16");
                return Ok((index, target));
            }
            _ => {}
        }
    }
    Ok((0, targets.remove(0)))
}

/// Announce the bound address on stderr as one write syscall: with a
/// multi-port config several processes share stderr, and per-fragment
/// writes (`eprintln!`) would interleave mid-line across them — the
/// multi-port test parses these lines.
pub fn announce_listening(name: &str, addr: SocketAddr) {
    let _ = std::io::Write::write_all(
        &mut std::io::stderr(),
        format!("{name} listening on {addr}\n").as_bytes(),
    );
}

/// Maximum concurrent connections accepted. Bounds total preallocated
/// queue memory; a host that exceeds it is rejected at accept. (Deeper
/// mitigation — lazy slot-buffer allocation — is in the roadmap.) A
/// leaked connection (a teardown that could not drain) keeps its slot
/// until the process exits; `GET_STATS` reports them as
/// `leaked_connections`.
const MAX_CONNECTIONS: usize = 256;

/// A queue thread whose mailbox (and sender) already exist but whose OS
/// thread, io_uring ring, and runtime are not yet created. Calling it
/// spawns the thread; the pool is deferred until the first client
/// connects (see [`control_loop`]).
type PendingThread = Box<dyn FnOnce() -> io::Result<()> + Send>;

/// Reply channel for a stats request: the queue thread builds its JSON
/// on-thread (control-plane rate) and sends it back.
type StatsRequest = tokio::sync::oneshot::Sender<serde_json::Value>;

/// A queue thread's mailbox endpoints (sender kept by the control thread,
/// receiver moved onto the queue thread), parameterized by the transport's
/// connection type `C`.
type IoMailbox<C> = (MailboxSender<IoMsg<C>>, Mailbox<IoMsg<C>>);
type AdminMailbox<C, E> = (AdminSender<C, E>, Mailbox<AdminMsg<C, E>>);
/// The admin queue thread's mailbox sender.
type AdminSender<C, E> = MailboxSender<AdminMsg<C, E>>;

/// Messages to an IO queue thread. Generic over the transport's connection
/// type `C`; only `Conn` carries it.
enum IoMsg<C> {
    Conn(C),
    Stats {
        reply: StatsRequest,
        clear: bool,
    },
    /// Exit the mailbox loop so the thread (and its io_uring ring) is torn
    /// down. Sent only when the pool is idle (zero active connections).
    Shutdown,
}

/// Messages to the admin queue thread. Generic over the transport's connection
/// type `C` and its control-thread → admin-thread event type `E`.
enum AdminMsg<C, E> {
    Conn(C),
    /// A controller event: offered to every live admin connection, which
    /// filters it itself.
    Event(E),
    Stats {
        reply: StatsRequest,
        clear: bool,
    },
    /// Exit the mailbox loop so the thread (and its io_uring ring) is torn
    /// down. Sent only when the pool is idle (zero active connections).
    Shutdown,
}

/// Zero everything a queue thread counts: every live queue's counters,
/// the retired accumulator, and the thread's ring counters. Runs on the
/// owning thread (the only place the `Cell`s may be written).
fn clear_thread_stats(queues: &[Rc<QueueStats>], retired: &mut QueueStatsSnapshot) {
    for stats in queues {
        stats.reset();
    }
    *retired = QueueStatsSnapshot::default();
    let _ = ioutgt_uring::reset_reactor_stats();
}

/// Fold queues whose connection is gone (this list holds the only
/// remaining ref) into the retired accumulator, so lifetime totals stay
/// monotonic across reconnects. Called on every connection handoff and
/// stats request — each list entry was added by a handoff that pruned
/// first, which bounds the list under churn even if stats are never
/// queried.
fn prune_dead_queues(queues: &RefCell<Vec<Rc<QueueStats>>>, retired: &mut QueueStatsSnapshot) {
    queues.borrow_mut().retain(|stats| {
        if Rc::strong_count(stats) > 1 {
            return true;
        }
        retired.absorb(&stats.snapshot());
        false
    });
}

/// One queue thread's stats reply, built on the owning thread (the only
/// place its `Cell` counters may be read).
fn thread_stats_json(
    name: &str,
    queues: &[Rc<QueueStats>],
    retired: &QueueStatsSnapshot,
) -> serde_json::Value {
    fn counters_json(s: &QueueStatsSnapshot) -> serde_json::Value {
        serde_json::json!({
            "read_cmds": s.read_cmds, "write_cmds": s.write_cmds,
            "flush_cmds": s.flush_cmds, "other_cmds": s.other_cmds,
            "read_bytes": s.read_bytes, "write_bytes": s.write_bytes,
            "errors": s.errors,
        })
    }
    let ring = ioutgt_uring::reactor_stats().unwrap_or_default();
    let queues: Vec<_> = queues
        .iter()
        .map(|stats| {
            let snap = stats.snapshot();
            let mut value = counters_json(&snap);
            value["qid"] = snap.qid.into();
            value["cntlid"] = snap.owner.into();
            // Transport-specific per-queue counters (RDMA WR classes), if any.
            if let Some(wr) = stats.transport_snapshot() {
                value["wr"] = wr
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), serde_json::Value::from(v)))
                    .collect();
            }
            value
        })
        .collect();
    serde_json::json!({
        "name": name,
        "tid": ioutgt_cpus::thread::current_tid(),
        "fixed_bufs_free": ioutgt_uring::fixed_buffers_free(),
        "ring": { "parks": ring.parks, "sqes": ring.sqes,
                  "send_sqes": ring.send_sqes, "recv_sqes": ring.recv_sqes,
                  "read_sqes": ring.read_sqes, "write_sqes": ring.write_sqes,
                  "cqes": ring.cqes,
                  "rw_sq_b1": ring.rw_submit_hist[0], "rw_sq_b2": ring.rw_submit_hist[1],
                  "rw_sq_b4": ring.rw_submit_hist[2], "rw_sq_b8": ring.rw_submit_hist[3],
                  "rw_sq_b16": ring.rw_submit_hist[4], "rw_sq_b32": ring.rw_submit_hist[5] },
        "queues": queues,
        "retired": counters_json(retired),
    })
}

/// Build a queue thread's io_uring runtime. Runs as the thread's `init`
/// step, so a failure is reported back to [`spawn_queue_thread`]'s caller.
fn queue_runtime(name: &str) -> io::Result<QueueRuntime> {
    QueueRuntime::new(RingConfig::default())
        .map_err(|err| io::Error::new(err.kind(), format!("{name}: queue runtime failed: {err}")))
}

/// Answer a queue thread's stats request: prune dead queues, send the JSON
/// snapshot, then zero every counter if `clear` was set. Runs on the owning
/// thread (the only place its `Cell` counters may be touched).
fn reply_thread_stats(
    name: &str,
    queues: &RefCell<Vec<Rc<QueueStats>>>,
    retired: &mut QueueStatsSnapshot,
    reply: StatsRequest,
    clear: bool,
) {
    prune_dead_queues(queues, retired);
    let borrowed = queues.borrow();
    let _ = reply.send(thread_stats_json(name, &borrowed, retired));
    if clear {
        clear_thread_stats(&borrowed, retired);
    }
}

/// Create an IO queue thread's mailbox and return its sender plus a
/// deferred spawn closure (the ring/runtime/OS thread are built only when
/// the closure runs). IO queue threads receive connections and stats
/// requests; `T` is the fabric transport whose `run_queue` drives them.
fn make_io_thread<T: Transport>(
    name: String,
    core_id: Option<usize>,
) -> io::Result<(MailboxSender<IoMsg<T::Conn>>, PendingThread)> {
    let (tx, mut rx): IoMailbox<T::Conn> = mailbox()?;
    let spawn: PendingThread = Box::new(move || {
        let init_name = name.clone();
        spawn_queue_thread(
            name.clone(),
            core_id,
            move || queue_runtime(&init_name),
            move |rt| {
                rt.block_on(async move {
                    let queues: Rc<RefCell<Vec<Rc<QueueStats>>>> =
                        Rc::new(RefCell::new(Vec::new()));
                    let mut retired = QueueStatsSnapshot::default();
                    loop {
                        match rx.recv().await {
                            Ok(IoMsg::Conn(conn)) => {
                                prune_dead_queues(&queues, &mut retired);
                                let queues = Rc::clone(&queues);
                                let on_ctx: OnCtx = Box::new(move |handles| {
                                    queues.borrow_mut().push(Rc::clone(&handles.stats));
                                });
                                tokio::task::spawn_local(T::run_queue(conn, on_ctx));
                            }
                            Ok(IoMsg::Stats { reply, clear }) => {
                                reply_thread_stats(&name, &queues, &mut retired, reply, clear);
                            }
                            Ok(IoMsg::Shutdown) => return,
                            Err(err) => {
                                warn!("io mailbox failed: {err}");
                                return;
                            }
                        }
                    }
                });
            },
        )
    });
    Ok((tx, spawn))
}

/// Create the admin queue thread's mailbox and return its sender plus a
/// deferred spawn closure. The admin thread additionally keeps the live
/// connections' controller-event links.
fn make_admin_thread<T: Transport>(
    name: String,
) -> io::Result<(AdminSender<T::Conn, CtrlEvent>, PendingThread)> {
    let (tx, mut rx): AdminMailbox<T::Conn, CtrlEvent> = mailbox()?;
    let spawn: PendingThread = Box::new(move || {
        let init_name = name.clone();
        spawn_queue_thread(
            name.clone(),
            None,
            move || queue_runtime(&init_name),
            move |rt| {
                rt.block_on(async move {
                    // Controller-event links for the live admin connections;
                    // pruned alongside the stats list on every handoff so the
                    // list stays bounded under connect churn even if no
                    // namespace ever changes.
                    let live: Rc<RefCell<Vec<CtrlLink>>> = Rc::new(RefCell::new(Vec::new()));
                    let queues: Rc<RefCell<Vec<Rc<QueueStats>>>> =
                        Rc::new(RefCell::new(Vec::new()));
                    let mut retired = QueueStatsSnapshot::default();
                    loop {
                        match rx.recv().await {
                            Ok(AdminMsg::Conn(conn)) => {
                                prune_dead_queues(&queues, &mut retired);
                                live.borrow_mut().retain(|n| (n.alive)());
                                let live = Rc::clone(&live);
                                let queues = Rc::clone(&queues);
                                let on_ctx: OnCtx = Box::new(move |handles| {
                                    queues.borrow_mut().push(Rc::clone(&handles.stats));
                                    live.borrow_mut().push(handles.events);
                                });
                                tokio::task::spawn_local(T::run_queue(conn, on_ctx));
                            }
                            Ok(AdminMsg::Event(ev)) => {
                                live.borrow_mut().retain(|l| {
                                    let alive = (l.alive)();
                                    if alive {
                                        (l.deliver)(&ev);
                                    }
                                    alive
                                });
                            }
                            Ok(AdminMsg::Stats { reply, clear }) => {
                                reply_thread_stats(&name, &queues, &mut retired, reply, clear);
                            }
                            Ok(AdminMsg::Shutdown) => return,
                            Err(err) => {
                                warn!("admin mailbox failed: {err}");
                                return;
                            }
                        }
                    }
                });
            },
        )
    });
    Ok((tx, spawn))
}

/// For each IO queue thread, the CPU it is pinned to and the full online CPU
/// group it belongs to. CPUs are grouped evenly per NUMA/cluster/SMT locality
/// (`spread_cpus` — same spirit as the managed-IRQ spread nvme-tcp host queues
/// get, though not bit-identical to any particular kernel's grouping), one
/// group per IO thread; the thread is pinned to (and reported
/// as "active" on) the group's first online CPU, while the whole group is
/// surfaced (as a kernel cpulist, e.g. `"0-1,32-33"`) so the harness can steer
/// NIC IRQ affinity across it. Returns `(active_cpu, group_cpulist)` per thread
/// — `group` is `"*"` when the topology is unavailable or the group is empty.
fn io_thread_cpus(io_threads: usize) -> (Vec<Option<usize>>, Vec<String>) {
    let topo = match CpuTopology::from_sysfs() {
        Ok(topo) => topo,
        Err(err) => {
            warn!("cpu topology unavailable, io threads not pinned: {err}");
            return (vec![None; io_threads], vec!["*".to_owned(); io_threads]);
        }
    };
    let groups = spread_cpus(io_threads, &topo);
    let mut cpus = Vec::with_capacity(io_threads);
    let mut group_lists = Vec::with_capacity(io_threads);
    for i in 0..io_threads {
        // groups come back empty when io_threads > possible CPUs; a group of
        // only-offline CPUs yields no pinnable CPU.
        let group = groups.get(i);
        let online = group.map(|g| g.and(&topo.online));
        let cpu = online.as_ref().and_then(|g| g.first());
        let list = match &online {
            Some(g) if g.first().is_some() => g.to_string(),
            _ => "*".to_owned(),
        };
        match (cpu, group) {
            (Some(cpu), Some(group)) => info!(thread = i, cpus = %group, cpu, "io queue affinity"),
            (None, Some(group)) => {
                warn!(thread = i, cpus = %group, "no online cpu in group, thread not pinned");
            }
            (_, None) => warn!(
                thread = i,
                "more io threads than possible cpus, thread not pinned"
            ),
        }
        cpus.push(cpu);
        group_lists.push(list);
    }
    (cpus, group_lists)
}

/// Spawn a pinned queue thread and wait for its `init` step to finish.
///
/// `init` runs on the new thread (so its result `R` need not be `Send`);
/// on success `body` then runs with it. Returns `Err` with the init error,
/// or if the thread died (panicked) before reporting, so the caller never
/// publishes a mailbox whose receiver is already gone. Control-thread
/// code: blocking on the handshake is fine.
fn spawn_queue_thread<R>(
    name: String,
    core_id: Option<usize>,
    init: impl FnOnce() -> io::Result<R> + Send + 'static,
    body: impl FnOnce(R) + Send + 'static,
) -> io::Result<()> {
    let (ready_tx, ready_rx) = mpsc::sync_channel::<io::Result<()>>(1);
    let thread_name = name.clone();
    std::thread::Builder::new()
        .name(name.clone())
        .spawn(move || {
            if let Some(core) = core_id {
                let pinned = core_affinity::get_core_ids()
                    .and_then(|ids| ids.into_iter().find(|c| c.id == core))
                    .map(core_affinity::set_for_current)
                    .unwrap_or(false);
                if !pinned {
                    warn!(thread = %thread_name, core, "could not pin thread");
                }
            }
            // A panic in `init` unwinds past `ready_tx`, which the caller sees
            // as a disconnected channel.
            match init() {
                Ok(r) => {
                    let _ = ready_tx.send(Ok(()));
                    body(r);
                }
                Err(err) => {
                    let _ = ready_tx.send(Err(err));
                }
            }
        })?;
    match ready_rx.recv() {
        Ok(res) => res,
        Err(_) => Err(io::Error::other(format!(
            "queue thread {name} died during startup"
        ))),
    }
}

/// Run every deferred thread start in order, stopping at the first failure.
fn start_all(pending: Vec<PendingThread>) -> io::Result<()> {
    for spawn in pending {
        spawn()?;
    }
    Ok(())
}

/// Route an established connection to the queue thread `route` names:
/// the admin thread, IO thread `n % N`, or — for [`Route::Any`] — the IO
/// thread under the round-robin cursor `next`, which then advances.
/// `next` is owned by the control thread (only it routes). `Err(conn)`
/// hands the connection back when the target thread is gone (or there
/// are no IO threads) so the caller can close it instead of leaving it
/// stranded.
fn route<C: Send, E: Send>(
    route: Route,
    admin: &AdminSender<C, E>,
    io: &[MailboxSender<IoMsg<C>>],
    next: &Cell<usize>,
    conn: C,
) -> Result<(), C> {
    let n = match route {
        Route::Admin => {
            return admin.send(AdminMsg::Conn(conn)).map_err(|msg| match msg {
                AdminMsg::Conn(c) => c,
                _ => unreachable!("send returns the message it was given"),
            });
        }
        Route::Io(n) => n,
        Route::Any => {
            let n = next.get();
            next.set(n.wrapping_add(1));
            n
        }
    };
    let Some(tx) = io.get(n % io.len().max(1)) else {
        return Err(conn);
    };
    tx.send(IoMsg::Conn(conn)).map_err(|msg| match msg {
        IoMsg::Conn(c) => c,
        _ => unreachable!("send returns the message it was given"),
    })
}

/// Build the port snapshot from the configured subsystems.
/// `bound` is the listener's actual local address, so ephemeral ports
/// (`--listen …:0`) report the real port in discovery log entries and
/// LIST_CONTROLLER, not the configured 0. `trtype` is the serving fabric.
fn build_port(
    config: &TargetConfig,
    bound: SocketAddr,
    trtype: TransportType,
) -> io::Result<Arc<PortConfig<AnyBackend>>> {
    let mut subsystems = BTreeMap::new();
    for spec in &config.subsystems {
        let mut namespaces = BTreeMap::new();
        for ns in &spec.namespaces {
            let backend =
                build_backend(&ns.backend, config.recv_buf_bytes > 0).map_err(io::Error::other)?;
            // Test-only slow-disk emulation for memory namespaces.
            if config.mem_write_delay_us > 0
                && let AnyBackend::Memory(m) = &backend
            {
                m.set_write_delay_us(config.mem_write_delay_us);
            }
            // Configured identity wins; otherwise derive from (NQN, nsid).
            let uuid = ns
                .uuid
                .unwrap_or_else(|| ioutgt_core::subsystem::namespace_uuid(&spec.nqn, ns.nsid));
            namespaces.insert(
                ns.nsid,
                Arc::new(Namespace {
                    nsid: ns.nsid,
                    backend: Arc::new(backend),
                    uuid,
                }),
            );
        }
        let subsystem = Arc::new(Subsystem::new(
            spec.nqn.clone(),
            spec.serial.clone(),
            spec.model.clone(),
            spec.allow_any_host,
            spec.allowed_hosts.clone(),
            namespaces,
        ));
        subsystems.insert(spec.nqn.clone(), subsystem);
    }
    Ok(Arc::new(PortConfig {
        traddr: bound.ip().to_string(),
        trsvcid: bound.port().to_string(),
        trtype,
        max_qid: u16::try_from(config.io_threads.max(1)).unwrap_or(1),
        io_queue_size: config.io_queue_size,
        queue_buf_bytes: config.queue_buf_bytes,
        recv_buf_bytes: config.recv_buf_bytes,
        poll: config.poll,
        subsystems,
    }))
}

/// The live mailbox senders for a spawned queue-thread pool: the admin
/// thread plus one per IO thread. Held behind `Mutex<Option<_>>` in
/// [`control_loop`] — `None` means the pool is currently down (before the
/// first connection, or after an idle teardown). Generic over the transport's
/// connection type `C`.
struct PoolSenders<C> {
    admin: AdminSender<C, CtrlEvent>,
    io: Vec<MailboxSender<IoMsg<C>>>,
}

/// Build the pool's mailboxes: returns the senders plus the deferred
/// spawn closures (admin first, then one per IO thread). The OS threads /
/// io_uring rings are created only when the closures run.
fn build_pool<T: Transport>(
    io_cpus: &[Option<usize>],
) -> io::Result<(PoolSenders<T::Conn>, Vec<PendingThread>)> {
    let (admin, admin_pending) = make_admin_thread::<T>("ioutgt-admin".into())?;
    let mut io = Vec::with_capacity(io_cpus.len());
    let mut pending: Vec<PendingThread> = Vec::with_capacity(io_cpus.len() + 1);
    pending.push(admin_pending);
    for (i, core_id) in io_cpus.iter().enumerate() {
        let (tx, io_pending) = make_io_thread::<T>(format!("ioutgt-io{i}"), *core_id)?;
        io.push(tx);
        pending.push(io_pending);
    }
    Ok((PoolSenders { admin, io }, pending))
}

/// Spawn the queue-thread pool if it is currently down — the first
/// connection ever, or the first after an idle teardown. Idempotent;
/// runs the deferred spawn closures (each waits for its thread's startup
/// handshake) and publishes the senders only once every thread is up.
/// Publishing is all-or-nothing: if any thread fails to start, the ones
/// that did start are sent `Shutdown`, the pool stays unpublished, and
/// the next accept retries.
fn ensure_pool_up<T: Transport>(
    senders: &Mutex<Option<PoolSenders<T::Conn>>>,
    io_cpus: &[Option<usize>],
) {
    let mut guard = senders.lock().expect("pool senders mutex");
    if guard.is_some() {
        return;
    }
    match build_pool::<T>(io_cpus) {
        Ok((pool, pending)) => {
            match start_all(pending) {
                Ok(()) => {
                    *guard = Some(pool);
                    info!("queue-thread pool spawned");
                }
                Err(err) => {
                    // All-or-nothing: stop any thread that did start, leave
                    // the pool down; the next accept retries.
                    for io_tx in &pool.io {
                        let _ = io_tx.send(IoMsg::Shutdown);
                    }
                    let _ = pool.admin.send(AdminMsg::Shutdown);
                    error!("queue-thread pool failed to start: {err}");
                }
            }
        }
        Err(err) => error!("queue-thread pool build failed: {err}"),
    }
}

/// Tear the idle pool down: signal every thread to exit its mailbox loop,
/// then drop the senders. Each thread returns from `block_on`, dropping
/// its `QueueRuntime` (io_uring ring); the mailbox eventfds close once the
/// last sender clone is gone. Only called with zero active connections, so
/// no thread is mid-`run_queue` and no op-slab drain is needed.
///
/// Exit is fire-and-forget: this returns before the threads have actually
/// died, and a respawn ([`ensure_pool_up`]) does not wait for them — a
/// teardown immediately followed by a reconnect can briefly run the old
/// and new pools side by side. That is harmless (independent threads,
/// rings, and fresh mailboxes), just transiently more threads.
fn teardown_pool<C: Send>(senders: &Mutex<Option<PoolSenders<C>>>) {
    let Some(pool) = senders.lock().expect("pool senders mutex").take() else {
        return;
    };
    for io_tx in &pool.io {
        let _ = io_tx.send(IoMsg::Shutdown);
    }
    let _ = pool.admin.send(AdminMsg::Shutdown);
    info!("queue-thread pool torn down after idle");
    // `pool` (the last sender clones) drops here.
}

/// A zeroed per-thread stats snapshot, the reply for a stats query while
/// the pool is down (no thread to ask).
fn zeroed_stats(name: &str) -> serde_json::Value {
    let mut v = thread_stats_json(name, &[], &QueueStatsSnapshot::default());
    // No reactor on the control thread: "unknown", not "table exhausted".
    v["fixed_bufs_free"] = serde_json::Value::Null;
    v
}

/// One stats source per queue thread (admin + each IO). Each reads the
/// live sender through `senders`, so it tracks teardown/respawn; while the
/// pool is down it answers with a zeroed snapshot instead of blocking.
fn build_stats_sources<C: Send + 'static>(
    senders: &Arc<Mutex<Option<PoolSenders<C>>>>,
    io_threads: usize,
) -> Vec<ioutgt_control::server::StatsSource> {
    let mut sources: Vec<ioutgt_control::server::StatsSource> = Vec::with_capacity(1 + io_threads);
    let admin = Arc::clone(senders);
    sources.push(Box::new(move |clear, reply| {
        match admin.lock().expect("pool senders mutex").as_ref() {
            Some(pool) => {
                // Dead thread: dropping the returned message drops `reply`,
                // so the server answers "thread unresponsive" at once.
                let _ = pool.admin.send(AdminMsg::Stats { reply, clear });
            }
            None => {
                let _ = reply.send(zeroed_stats("ioutgt-admin"));
            }
        }
    }));
    for i in 0..io_threads {
        let io = Arc::clone(senders);
        let name = format!("ioutgt-io{i}");
        sources.push(Box::new(move |clear, reply| {
            match io
                .lock()
                .expect("pool senders mutex")
                .as_ref()
                .and_then(|pool| pool.io.get(i))
            {
                Some(io_tx) => {
                    let _ = io_tx.send(IoMsg::Stats { reply, clear });
                }
                None => {
                    let _ = reply.send(zeroed_stats(&name));
                }
            }
        }));
    }
    sources
}

/// Refuse to take over a control-socket path that a running instance owns.
///
/// A stale file from a dead instance refuses the connect (or is not a
/// socket at all) and is safe to unlink and rebind; a successful connect
/// means another target is serving this path — hijacking it would orphan
/// that instance's listener on an unlinked inode and leave OUR file dead
/// once we exit, a doubly-confusing failure (the survivor's clients get
/// ECONNREFUSED while `ss` still shows it listening).
fn refuse_live_socket(path: &std::path::Path) -> io::Result<()> {
    if std::os::unix::net::UnixStream::connect(path).is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!(
                "control socket {} is owned by a running instance",
                path.display()
            ),
        ));
    }
    Ok(())
}

/// Bind and serve the runtime control API on `path`, wiring its stats and
/// namespace-change hooks to the (possibly-down) pool through `senders`.
/// Must run on the control thread's `LocalSet` (uses `spawn_local`).
fn spawn_control_api<C: Send + 'static>(
    path: &std::path::Path,
    port: &Arc<PortConfig<AnyBackend>>,
    registry: &Arc<Registry>,
    senders: &Arc<Mutex<Option<PoolSenders<C>>>>,
    io_groups: &[String],
    io_threads: usize,
) -> io::Result<()> {
    refuse_live_socket(path)?;
    // The API mutates served storage (ADD/REMOVE_NAMESPACE): owner-only.
    // Prefer a private dir (the CLI defaults to $XDG_RUNTIME_DIR) over
    // world-writable /tmp, where a pre-bound squatter could intercept first.
    let _ = std::fs::remove_file(path);
    let listener = tokio::net::UnixListener::bind(path)?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;

    let nudge = Arc::clone(senders);
    let state = Arc::new(CtlState {
        ops: Box::new(NvmeCtl {
            port: Arc::clone(port),
            registry: Arc::clone(registry),
            notify: Box::new(move |ev| {
                // Pool down → no live controllers to AER; the namespace edit
                // still lands in the port model and shows up on the next connect.
                if let Some(pool) = nudge.lock().expect("pool senders mutex").as_ref() {
                    let _ = pool.admin.send(AdminMsg::Event(ev));
                }
            }),
            io_thread_groups: io_groups.to_vec(),
        }),
        stats_sources: build_stats_sources(senders, io_threads),
    });
    info!(path = %path.display(), "control socket listening");
    tokio::task::spawn_local(ioutgt_control::server::serve(listener, state));
    Ok(())
}

/// Drives idle-teardown of the queue-thread pool: a coarse poll timer plus
/// the timestamp of when the pool last went fully idle.
struct IdleTeardown {
    /// Tear down after this long fully idle; `None` disables teardown.
    grace: Option<Duration>,
    tick: tokio::time::Interval,
    idle_since: Option<Instant>,
}

impl IdleTeardown {
    fn new(grace: Option<Duration>) -> Self {
        // Poll often enough to fire within roughly the grace period; coarse
        // by design (no cross-thread "reached zero" signal). When disabled,
        // an effectively-never tick keeps the `select!` arm well-formed.
        let period = grace
            .map(|g| (g / 4).clamp(Duration::from_millis(100), Duration::from_secs(5)))
            .unwrap_or_else(|| Duration::from_secs(3600));
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        IdleTeardown {
            grace,
            tick,
            idle_since: None,
        }
    }

    async fn tick(&mut self) {
        self.tick.tick().await;
    }

    /// Connection activity: restart the idle clock.
    fn reset(&mut self) {
        self.idle_since = None;
    }

    /// Tear the pool down if it has had zero active connections for the
    /// whole grace period; otherwise track/clear the idle timestamp.
    fn maybe_teardown<C: Send>(
        &mut self,
        senders: &Mutex<Option<PoolSenders<C>>>,
        active: &AtomicUsize,
    ) {
        let Some(grace) = self.grace else {
            return; // teardown disabled
        };
        let up = senders.lock().expect("pool senders mutex").is_some();
        if up && active.load(Ordering::Relaxed) == 0 {
            let since = *self.idle_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= grace {
                teardown_pool(senders);
                self.idle_since = None;
            }
        } else {
            self.idle_since = None;
        }
    }
}

/// Handle one accepted connection: bring the pool up if down, account for the
/// connection, then spawn a per-connection task that finishes the transport's
/// handshake and routes the resulting `Conn` to a queue thread by qid. Runs on
/// the control thread's `LocalSet` (uses `spawn_local`). The first accept
/// after idle blocks the control thread briefly on the pool's startup
/// handshake; the per-connection handshake itself runs in the spawned task.
#[allow(clippy::too_many_arguments)]
fn handle_accept<T: Transport>(
    accepted: io::Result<T::Raw>,
    config: &Arc<TargetConfig>,
    senders: &Arc<Mutex<Option<PoolSenders<T::Conn>>>>,
    io_cpus: &[Option<usize>],
    active: &Arc<AtomicUsize>,
    registry: &Arc<Registry>,
    port: &Arc<PortConfig<AnyBackend>>,
    next: &Rc<Cell<usize>>,
) {
    let raw = match accepted {
        Ok(raw) => raw,
        Err(err) => {
            warn!("accept failed: {err}");
            return;
        }
    };
    let peer = T::peer(&raw);
    // Bring the pool up if it is down (first connect or post-teardown).
    ensure_pool_up::<T>(senders, io_cpus);
    // Clone the live senders for routing, then drop the lock before the
    // async setup task (never hold the mutex across an await).
    let (admin_tx, io_txs) = match senders.lock().expect("pool senders mutex").as_ref() {
        Some(pool) => (pool.admin.clone(), pool.io.clone()),
        None => {
            warn!(%peer, "queue-thread pool unavailable; dropping connection");
            return;
        }
    };
    let count = active.fetch_add(1, Ordering::Relaxed) + 1;
    if count > MAX_CONNECTIONS {
        active.fetch_sub(1, Ordering::Relaxed);
        // Leaked connections keep their slots until restart: say how many
        // of the limit they hold.
        let leaked = ioutgt_core::permit::leaked_connections();
        warn!(
            %peer,
            leaked,
            "connection limit {MAX_CONNECTIONS} reached ({leaked} held by leaked \
             connections until restart); rejecting"
        );
        return; // raw drops here, closing the connection
    }
    let permit = ConnPermit::new(Arc::clone(active));
    let config = Arc::clone(config);
    let registry = Arc::clone(registry);
    let port = Arc::clone(port);
    let next = Rc::clone(next);
    tokio::task::spawn_local(async move {
        match T::handshake(raw, config, port, registry, permit).await {
            Ok((qid, conn)) => {
                let to = if qid == 0 {
                    Route::Admin
                } else {
                    Route::Io(usize::from(qid) - 1)
                };
                if let Err(conn) = route(to, &admin_tx, &io_txs, &next, conn) {
                    if to != Route::Admin && io_txs.is_empty() {
                        error!(route = ?to, %peer, "no IO threads configured; closing connection");
                    } else {
                        error!(route = ?to, %peer, "queue thread gone; closing connection");
                    }
                    // Dropping closes the socket / destroys the cm_id and
                    // releases the ConnPermit.
                    drop(conn);
                }
            }
            Err(err) => warn!(%peer, "connection setup failed: {err}"),
        }
    });
}

/// The control thread's main loop, generic over the fabric transport `T`:
/// bind, build the served port, serve the control API, then accept
/// connections (routing each to a queue thread) and run idle teardown.
async fn control_loop<T: Transport>(
    config: TargetConfig,
    addr_tx: mpsc::Sender<io::Result<SocketAddr>>,
) {
    let registry = Registry::new(config.cntlid_range.0, config.cntlid_range.1);

    // The queue-thread pool is spawned lazily on the first connection and
    // torn down after an idle grace period; `senders` is the single source
    // of truth for whether it is up. `None` = down (pre-first-connect or
    // post-teardown) → control-socket stats reply with a zeroed snapshot
    // and namespace-change nudges no-op (no live controllers). Control-
    // plane only — never locked on the IO path, never held across an await.
    let senders: Arc<Mutex<Option<PoolSenders<T::Conn>>>> = Arc::new(Mutex::new(None));
    // Per-IO-thread CPU assignment is fixed for the process (topology is
    // stable), so compute it once and reuse it for every (re)spawn. `io_cpus`
    // is the pinned (active) CPU per thread; `io_groups` is each thread's full
    // online CPU group, surfaced via `list` so the harness can steer NIC IRQs.
    let (io_cpus, io_groups) = if config.pin_threads {
        io_thread_cpus(config.io_threads)
    } else {
        (
            vec![None; config.io_threads],
            vec!["*".to_owned(); config.io_threads],
        )
    };

    // Bind before building the port so the model carries the actual bound
    // address (ephemeral ports resolve to the real one). On any setup
    // failure, report it back through `addr_tx` and stop.
    let (listener, local) = match T::bind(&config).await {
        Ok(bound) => bound,
        Err(err) => {
            let _ = addr_tx.send(Err(err));
            return;
        }
    };
    let port = match build_port(&config, local, T::trtype()) {
        Ok(port) => port,
        Err(err) => {
            let _ = addr_tx.send(Err(err));
            return;
        }
    };
    if let Some(path) = &config.control_socket
        && let Err(err) = spawn_control_api(
            path,
            &port,
            &registry,
            &senders,
            &io_groups,
            config.io_threads,
        )
    {
        let _ = addr_tx.send(Err(err));
        return;
    }

    let _ = addr_tx.send(Ok(local));
    info!(%local, "ioutgt listening");

    // Config is shared into each per-connection handshake task.
    let config = Arc::new(config);
    // Bounds total preallocated queue memory across all queue threads.
    let active = Arc::new(AtomicUsize::new(0));
    // Round-robin cursor for `Route::Any`. Only this thread routes (the
    // per-connection handshake tasks are `spawn_local` here), so a plain
    // `Cell` shared by `Rc` suffices.
    let next = Rc::new(Cell::new(0));
    let mut idle = IdleTeardown::new(config.idle_teardown);
    loop {
        tokio::select! {
            accepted = T::accept(&listener) => {
                // An accepted connection is activity — restart the idle clock.
                // An accept *error* is not (and must not defer teardown).
                if accepted.is_ok() {
                    idle.reset();
                }
                handle_accept::<T>(
                    accepted, &config, &senders, &io_cpus, &active, &registry, &port, &next,
                );
            }
            _ = idle.tick() => idle.maybe_teardown(&senders, &active),
        }
    }
}

/// Start a target's control thread for transport `T`; returns the bound
/// address (for ephemeral-port tests). The queue-thread pool is spawned lazily
/// on the first connection and reclaimed after an idle grace period. Runs until
/// the process exits.
pub fn spawn<T: Transport>(config: TargetConfig) -> io::Result<SocketAddr> {
    // The control thread reports the bound address back synchronously.
    let (addr_tx, addr_rx) = mpsc::channel::<io::Result<SocketAddr>>();
    std::thread::Builder::new()
        .name("ioutgt-control".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    let _ = addr_tx.send(Err(err));
                    return;
                }
            };
            let local = tokio::task::LocalSet::new();
            rt.block_on(local.run_until(control_loop::<T>(config, addr_tx)));
        })?;
    addr_rx
        .recv()
        .map_err(|_| io::Error::other("control thread died during bind"))?
}

#[cfg(test)]
mod tests {
    use super::{
        AdminMsg, IoMsg, PendingThread, Route, refuse_live_socket, route, spawn_queue_thread,
        start_all,
    };
    use ioutgt_uring::mailbox::{Mailbox, mailbox};
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn zeroed_stats_reports_null_fixed_bufs_free() {
        let v = super::zeroed_stats("t");
        assert!(v["fixed_bufs_free"].is_null(), "{v}");
    }

    #[test]
    fn spawn_queue_thread_reports_init_error() {
        let res = spawn_queue_thread(
            "t-init-err".into(),
            None,
            || Err::<(), _>(std::io::Error::other("x")),
            |()| {},
        );
        assert!(res.is_err());
    }

    #[test]
    fn spawn_queue_thread_reports_init_panic() {
        let res = spawn_queue_thread(
            "t-init-panic".into(),
            None,
            || -> std::io::Result<()> { panic!("init boom") },
            |()| {},
        );
        assert!(res.is_err());
    }

    #[test]
    fn spawn_queue_thread_runs_body_after_ok_init() {
        let (tx, rx) = std::sync::mpsc::channel();
        spawn_queue_thread(
            "t-ok".into(),
            None,
            || Ok(5u32),
            move |v| tx.send(v).unwrap(),
        )
        .unwrap();
        assert_eq!(rx.recv().unwrap(), 5);
    }

    #[test]
    fn start_all_stops_at_first_failure() {
        let third_ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&third_ran);
        let pending: Vec<PendingThread> = vec![
            Box::new(|| Ok(())),
            Box::new(|| Err(std::io::Error::other("boom"))),
            Box::new(move || {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            }),
        ];
        assert!(start_all(pending).is_err());
        assert!(!third_ran.load(Ordering::SeqCst));
    }

    /// The connection the mailbox's next message carries, if it is a `Conn`.
    fn io_conn(rx: &Mailbox<IoMsg<u32>>) -> Option<u32> {
        match rx.try_recv() {
            Some(IoMsg::Conn(conn)) => Some(conn),
            _ => None,
        }
    }

    #[test]
    fn route_admin_io_any() {
        let (admin_tx, admin_rx) = mailbox::<AdminMsg<u32, ()>>().unwrap();
        let (io_tx, io_rx): (Vec<_>, Vec<_>) =
            (0..3).map(|_| mailbox::<IoMsg<u32>>().unwrap()).unzip();
        let next = Cell::new(0);

        route(Route::Admin, &admin_tx, &io_tx, &next, 1).unwrap();
        assert!(matches!(admin_rx.try_recv(), Some(AdminMsg::Conn(1))));

        // A fixed IO route wraps modulo the thread count.
        route(Route::Io(0), &admin_tx, &io_tx, &next, 10).unwrap();
        route(Route::Io(4), &admin_tx, &io_tx, &next, 14).unwrap();
        assert_eq!(io_conn(&io_rx[0]), Some(10));
        assert_eq!(io_conn(&io_rx[1]), Some(14));
        assert_eq!(io_conn(&io_rx[2]), None);

        // `Any` round-robins from io[0]; the fixed routes above did not
        // move the cursor.
        for conn in 100..106 {
            route(Route::Any, &admin_tx, &io_tx, &next, conn).unwrap();
        }
        for (rx, first) in io_rx.iter().zip(100u32..) {
            assert_eq!(io_conn(rx), Some(first));
            assert_eq!(io_conn(rx), Some(first + 3));
            assert_eq!(io_conn(rx), None);
        }
        assert!(admin_rx.try_recv().is_none());
    }

    #[test]
    fn route_without_io_threads_returns_the_conn() {
        let (admin_tx, admin_rx) = mailbox::<AdminMsg<u32, ()>>().unwrap();
        let next = Cell::new(0);
        assert_eq!(route(Route::Io(0), &admin_tx, &[], &next, 1), Err(1));
        assert_eq!(route(Route::Any, &admin_tx, &[], &next, 2), Err(2));
        assert_eq!(route(Route::Admin, &admin_tx, &[], &next, 3), Ok(()));
        assert!(matches!(admin_rx.try_recv(), Some(AdminMsg::Conn(3))));
    }

    #[test]
    fn connection_to_dead_thread_is_closed_not_hung() {
        let (admin_tx, _admin_rx) = mailbox::<AdminMsg<Arc<()>, ()>>().unwrap();
        let (io_tx, io_rx) = mailbox::<IoMsg<Arc<()>>>().unwrap();
        drop(io_rx); // the IO thread died
        let io = [io_tx];
        let conn = Arc::new(());

        let next = Cell::new(0);
        let back = route(Route::Io(0), &admin_tx, &io, &next, Arc::clone(&conn)).unwrap_err();
        assert_eq!(Arc::strong_count(&conn), 2);
        drop(back);
        assert_eq!(Arc::strong_count(&conn), 1);

        // The live admin mailbox still accepts.
        assert!(route(Route::Admin, &admin_tx, &io, &next, Arc::clone(&conn)).is_ok());
        // No IO threads at all: handed back too.
        assert!(route(Route::Io(0), &admin_tx, &[], &next, Arc::clone(&conn)).is_err());

        // Dead admin thread: handed back, no leaked reference.
        let conn = Arc::new(());
        let (dead_admin_tx, dead_admin_rx) = mailbox::<AdminMsg<Arc<()>, ()>>().unwrap();
        drop(dead_admin_rx);
        let back = route(Route::Admin, &dead_admin_tx, &io, &next, Arc::clone(&conn)).unwrap_err();
        assert_eq!(Arc::strong_count(&conn), 2);
        drop(back);
        assert_eq!(Arc::strong_count(&conn), 1);
    }

    #[test]
    fn socket_probe_distinguishes_live_stale_missing() {
        let dir = std::env::temp_dir().join(format!("ioutgt-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ctl.sock");

        // Missing: nothing to protect.
        assert!(refuse_live_socket(&path).is_ok());

        // Live: a bound listener owns the path — must refuse.
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let err = refuse_live_socket(&path).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);

        // Stale: listener gone, file left behind — safe to take over.
        drop(listener);
        assert!(refuse_live_socket(&path).is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
