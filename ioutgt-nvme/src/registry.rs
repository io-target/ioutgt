//! Cross-thread controller registry: which controllers live on this
//! port, which queues each has installed, and their routing identity
//! (thread, CPUs, peer). Control-plane rate only (Connect / teardown).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

/// A controller's liveness, shared by its admin queue and every IO queue
/// (one `Arc` per controller, handed out by the [`Registry`]).
///
/// A controller's queues live on different threads, so this is the one
/// place they meet for keep-alive:
///
/// - `kato_ms`: the keep-alive timeout, granted at Connect and changed by
///   Set Features KATO. Every queue reads the live value, so an IO queue
///   follows a KATO set after it connected.
/// - `traffic`: traffic-based keep-alive (Identify Controller
///   `CTRATT.TBKAS`). Queues [`mark_traffic`](Self::mark_traffic) when they
///   have seen commands; the admin queue's keep-alive check
///   [`take_traffic`](Self::take_traffic)s it and treats a set flag as "the
///   host is alive", exactly as nvmet's `reset_tbkas` does.
/// - `gone`: set when the controller goes away: its admin queue closes,
///   its keep-alive expires, or it leaves the registry. Every IO queue's
///   liveness tick reads it and closes the queue, so the controller's
///   queues follow it down without a registry lookup.
///
/// Touched only on the control and timer paths (Connect, Get/Set
/// Features, liveness ticks, teardown), never per command: each submit
/// marks only its queue's thread-local activity flag
/// ([`SlotArray::take_activity`](ioutgt::engine::slotq::SlotArray::take_activity)),
/// which the queue publishes here at most once per liveness tick. "Was
/// there traffic since the last check" is all the keep-alive check asks.
/// No data is published through these fields, so every access is
/// `Relaxed`.
#[derive(Debug, Default)]
pub struct Liveness {
    kato_ms: AtomicU32,
    traffic: AtomicBool,
    gone: AtomicBool,
}

impl Liveness {
    /// Liveness of a fresh controller granted `kato_ms` at Connect.
    pub fn new(kato_ms: u32) -> Liveness {
        Liveness {
            kato_ms: AtomicU32::new(kato_ms),
            ..Liveness::default()
        }
    }

    /// The current keep-alive timeout in milliseconds (0 = disabled).
    pub fn kato_ms(&self) -> u32 {
        self.kato_ms.load(Ordering::Relaxed)
    }

    /// Change the keep-alive timeout (Set Features KATO).
    pub fn set_kato_ms(&self, ms: u32) {
        self.kato_ms.store(ms, Ordering::Relaxed);
    }

    /// Record that this controller's host has been heard from.
    pub fn mark_traffic(&self) {
        self.traffic.store(true, Ordering::Relaxed);
    }

    /// Consume the traffic mark: whether traffic was recorded since the
    /// last take.
    pub fn take_traffic(&self) -> bool {
        self.traffic.swap(false, Ordering::Relaxed)
    }

    /// Record that the controller is gone, so its IO queues close.
    pub fn mark_gone(&self) {
        self.gone.store(true, Ordering::Relaxed);
    }

    /// Whether the controller is gone.
    pub fn is_gone(&self) -> bool {
        self.gone.load(Ordering::Relaxed)
    }
}

/// One installed queue's identity (recorded at Connect time, on the
/// owning queue thread).
#[derive(Debug, Clone)]
pub struct QueueInfo {
    /// Queue id (0 = admin, 1..=max_qid = IO).
    pub qid: u16,
    /// Queue depth in entries (wire sqsize + 1).
    pub sqsize: u16,
    /// Kernel thread id of the queue thread serving this queue.
    /// Meaningful only while the controller lives: the entry is reaped
    /// with its admin connection, before any tid could be reused.
    pub tid: i32,
    /// The serving thread's CPU affinity at Connect time: kernel
    /// cpulist ("3", "0-3,8"), or "*" when the mask covers every
    /// online CPU (unpinned).
    pub cpus: String,
    /// Peer (remote) address "ip:port" of this queue's TCP connection,
    /// so the harness can steer the flow's NIC RX to this queue.
    pub peer: String,
}

/// A live controller's routing info, visible to all threads.
#[derive(Debug, Clone)]
#[allow(missing_docs)] // routing record; fields named per NVMe terms
pub struct ControllerEntry {
    pub cntlid: u16,
    pub subsys_nqn: String,
    pub hostnqn: String,
    /// Highest IO qid this controller may install (offered queue count).
    pub max_qid: u16,
    /// Installed queues, admin first (Connect-time duplicate detection
    /// and LIST_CONTROLLER reporting).
    pub queues: Vec<QueueInfo>,
    /// Bound to the protocol's well-known discovery subsystem (serves
    /// log pages, no storage). Decided by the protocol layer at
    /// [`Registry::allocate`] time.
    pub discovery: bool,
    /// The controller's live KATO, traffic mark and gone flag, shared by
    /// every queue of this controller. Cloned along with the entry, so an
    /// IO queue gets it straight out of [`Registry::install_io_queue`],
    /// and a snapshot reports the live KATO.
    pub liveness: Arc<Liveness>,
}

/// Cross-thread controller registry. Control-plane rate only (Connect /
/// teardown); a mutex is fine.
pub struct Registry {
    /// Allocatable cntlid range, inclusive. CNTLIDs are unique per
    /// subsystem on the wire; a target split across processes (one per
    /// port) gives each process a disjoint slice so two paths to the
    /// same subsystem can never mint the same cntlid (Linux hosts
    /// reject a duplicate: `nvme_validate_cntlid`).
    cntlid_min: u16,
    cntlid_max: u16,
    inner: Mutex<RegistryInner>,
}

#[derive(Default)]
struct RegistryInner {
    next_cntlid: u16,
    controllers: HashMap<u16, ControllerEntry>,
}

/// Highest allocatable cntlid: 0xFFF0..=0xFFFF are reserved (0xFFFF is
/// the dynamic-controller wildcard in Connect), matching kernel nvmet.
pub const CNTLID_MAX: u16 = 0xFFEF;

impl Registry {
    /// Create a new, empty registry allocating cntlids from the
    /// inclusive `[cntlid_min, cntlid_max]` slice (callers serving a
    /// whole target pass `1..=`[`CNTLID_MAX`]).
    pub fn new(cntlid_min: u16, cntlid_max: u16) -> Arc<Registry> {
        assert!(
            1 <= cntlid_min && cntlid_min <= cntlid_max && cntlid_max <= CNTLID_MAX,
            "cntlid range {cntlid_min}..={cntlid_max} invalid"
        );
        Arc::new(Registry {
            cntlid_min,
            cntlid_max,
            inner: Mutex::new(RegistryInner {
                next_cntlid: cntlid_min,
                controllers: HashMap::new(),
            }),
        })
    }

    /// Allocate a cntlid for a new controller (admin Connect). `max_qid`
    /// is the highest IO queue id the controller may later install;
    /// `kato_ms` is the keep-alive timeout granted at Connect (it seeds
    /// the controller's [`Liveness`]); `admin_queue` is the admin queue's
    /// identity (qid 0); `discovery` marks a controller bound to the
    /// well-known discovery subsystem.
    pub fn allocate(
        &self,
        subsys_nqn: &str,
        hostnqn: &str,
        max_qid: u16,
        kato_ms: u32,
        admin_queue: QueueInfo,
        discovery: bool,
    ) -> Option<u16> {
        let mut inner = self.inner.lock().expect("registry poisoned");
        // Linear scan for a free id within the slice: controller counts
        // are tiny. u32 arithmetic so start+offset cannot wrap.
        let span = u32::from(self.cntlid_max - self.cntlid_min) + 1;
        let start = u32::from(inner.next_cntlid.clamp(self.cntlid_min, self.cntlid_max));
        for offset in 0..span {
            let index = (start - u32::from(self.cntlid_min) + offset) % span;
            let cntlid = self.cntlid_min + u16::try_from(index).expect("index < span <= u16 range");
            let inserted = match inner.controllers.entry(cntlid) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(ControllerEntry {
                        cntlid,
                        subsys_nqn: subsys_nqn.to_owned(),
                        hostnqn: hostnqn.to_owned(),
                        max_qid,
                        queues: vec![admin_queue.clone()],
                        discovery,
                        liveness: Arc::new(Liveness::new(kato_ms)),
                    });
                    true
                }
                std::collections::hash_map::Entry::Occupied(_) => false,
            };
            if inserted {
                inner.next_cntlid = cntlid.wrapping_add(1);
                return Some(cntlid);
            }
        }
        None
    }

    /// Validate an IO-queue Connect: cntlid exists and is not gone, same
    /// host, qid fresh.
    ///
    /// A controller marked gone (its admin queue is closing, or was
    /// abandoned) stays in the map until it is removed; a Connect to it
    /// gets the unknown-controller refusal, so no queue attaches to a
    /// controller that is going away.
    pub fn install_io_queue(
        &self,
        cntlid: u16,
        hostnqn: &str,
        queue: QueueInfo,
    ) -> Result<ControllerEntry, IoConnectError> {
        let mut inner = self.inner.lock().expect("registry poisoned");
        let entry = inner
            .controllers
            .get_mut(&cntlid)
            .filter(|entry| !entry.liveness.is_gone())
            .ok_or(IoConnectError::UnknownController)?;
        if entry.hostnqn != hostnqn {
            return Err(IoConnectError::HostMismatch);
        }
        // qid 0 is the admin queue; IO qids must be 1..=max_qid (the
        // count granted via Set Features NUM_QUEUES). Rejecting out-of-
        // range qids bounds the queue list and prevents a host creating
        // more queues than advertised.
        if queue.qid == 0 || queue.qid > entry.max_qid {
            return Err(IoConnectError::InvalidQid);
        }
        if entry.queues.iter().any(|q| q.qid == queue.qid) {
            return Err(IoConnectError::QueueExists);
        }
        entry.queues.push(queue);
        Ok(entry.clone())
    }

    /// Remove a controller (shutdown, keep-alive expiry, admin
    /// disconnect), marking its [`Liveness`] gone so every queue still
    /// holding it can tell.
    pub fn remove(&self, cntlid: u16) -> Option<ControllerEntry> {
        let entry = self
            .inner
            .lock()
            .expect("registry poisoned")
            .controllers
            .remove(&cntlid)?;
        entry.liveness.mark_gone();
        Some(entry)
    }

    /// [`remove`](Self::remove) for a path that may run while the thread
    /// unwinds (a connection's leak guard): it never blocks and never
    /// panics. A lock held by another thread at that instant leaves the
    /// entry in place and returns `None`; the caller marks the
    /// [`Liveness`] it holds gone itself, so the IO queues follow either
    /// way. A poisoned lock is recovered: no section that holds it leaves
    /// the map half-updated.
    pub fn try_remove(&self, cntlid: u16) -> Option<ControllerEntry> {
        let mut inner = match self.inner.try_lock() {
            Ok(inner) => inner,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        let entry = inner.controllers.remove(&cntlid)?;
        entry.liveness.mark_gone();
        Some(entry)
    }

    /// This controller's shared [`Liveness`] (the admin queue picks it up
    /// right after [`allocate`](Self::allocate); IO queues get it from
    /// their [`install_io_queue`](Self::install_io_queue) entry).
    pub fn liveness(&self, cntlid: u16) -> Option<Arc<Liveness>> {
        self.inner
            .lock()
            .expect("registry poisoned")
            .controllers
            .get(&cntlid)
            .map(|entry| Arc::clone(&entry.liveness))
    }

    /// Number of live controllers.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .expect("registry poisoned")
            .controllers
            .len()
    }

    /// True when no controllers are registered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clone out all live controllers, sorted by cntlid (control API).
    pub fn snapshot(&self) -> Vec<ControllerEntry> {
        let inner = self.inner.lock().expect("registry poisoned");
        let mut entries: Vec<ControllerEntry> = inner.controllers.values().cloned().collect();
        entries.sort_unstable_by_key(|e| e.cntlid);
        entries
    }
}

/// IO-queue Connect failure reasons (mapped to fabrics status by M4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum IoConnectError {
    UnknownController,
    HostMismatch,
    QueueExists,
    InvalidQid,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Discovery well-known NQN (NVMe-oF); tests exercise the flag, the
    /// registry itself treats the name as opaque.
    const DISCOVERY_NQN: &str = "nqn.2014-08.org.nvmexpress.discovery";

    fn qi(qid: u16) -> QueueInfo {
        QueueInfo {
            qid,
            sqsize: 32,
            tid: 42,
            cpus: "0-3".to_owned(),
            peer: "127.0.0.1:0".to_owned(),
        }
    }

    #[test]
    fn discovery_entries_flagged() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        registry
            .allocate(DISCOVERY_NQN, "nqn.host", 0, 120_000, qi(0), true)
            .unwrap();
        let snap = registry.snapshot();
        assert!(snap[0].discovery);
        assert_eq!(snap[0].liveness.kato_ms(), 120_000);
        // max_qid 0: any IO-queue Connect must be rejected.
        assert_eq!(
            registry
                .install_io_queue(snap[0].cntlid, "nqn.host", qi(1))
                .unwrap_err(),
            IoConnectError::InvalidQid
        );
    }

    #[test]
    fn cntlid_slice_respected_and_exhausted() {
        // A narrow slice: every id stays inside it, allocation wraps to
        // reclaim freed ids, and an exhausted slice refuses.
        let registry = Registry::new(10, 12);
        let ids: Vec<u16> = (0..3)
            .map(|_| {
                registry
                    .allocate("nqn.a", "nqn.host", 1, 0, qi(0), false)
                    .unwrap()
            })
            .collect();
        assert_eq!(ids, [10, 11, 12]);
        assert!(
            registry
                .allocate("nqn.a", "nqn.host", 1, 0, qi(0), false)
                .is_none(),
            "slice exhausted"
        );
        registry.remove(11).unwrap();
        assert_eq!(
            registry
                .allocate("nqn.a", "nqn.host", 1, 0, qi(0), false)
                .unwrap(),
            11,
            "freed id reclaimed within the slice"
        );
    }

    #[test]
    fn registry_allocates_unique_cntlids() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 60_000, qi(0), false)
            .unwrap();
        let b = registry
            .allocate("nqn.test", "nqn.host", 4, 60_000, qi(0), false)
            .unwrap();
        assert_ne!(a, b);
        assert!(a >= 1 && b >= 1);

        // IO queue install: unknown controller rejected, dup qid rejected.
        assert_eq!(
            registry
                .install_io_queue(0xBEEF, "nqn.host", qi(1))
                .unwrap_err(),
            IoConnectError::UnknownController
        );
        registry.install_io_queue(a, "nqn.host", qi(1)).unwrap();
        assert_eq!(
            registry.install_io_queue(a, "nqn.host", qi(1)).unwrap_err(),
            IoConnectError::QueueExists
        );
        assert_eq!(
            registry
                .install_io_queue(a, "nqn.other", qi(2))
                .unwrap_err(),
            IoConnectError::HostMismatch
        );
        // qid 0 and qid > max_qid are rejected.
        assert_eq!(
            registry.install_io_queue(a, "nqn.host", qi(0)).unwrap_err(),
            IoConnectError::InvalidQid
        );
        assert_eq!(
            registry.install_io_queue(a, "nqn.host", qi(5)).unwrap_err(),
            IoConnectError::InvalidQid
        );
        registry.remove(a).unwrap();
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn snapshot_reports_queues_and_kato() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 5000, qi(0), false)
            .unwrap();
        registry.install_io_queue(a, "nqn.host", qi(1)).unwrap();
        let snap = registry.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].cntlid, a);
        assert_eq!(snap[0].liveness.kato_ms(), 5000);
        let qids: Vec<u16> = snap[0].queues.iter().map(|q| q.qid).collect();
        assert_eq!(qids, vec![0, 1]);
        // Snapshot echoes the identity recorded at install time.
        assert!(snap[0].queues.iter().all(|q| q.tid == 42));
        assert!(snap[0].queues.iter().all(|q| q.cpus == "0-3"));
        assert!(!snap[0].queues[0].cpus.is_empty());
        assert!(!snap[0].discovery);
    }

    #[test]
    fn liveness_shared_by_all_queues() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 5000, qi(0), false)
            .unwrap();
        let admin = registry.liveness(a).unwrap();
        // The IO queue's entry carries the very same liveness, which is
        // the whole point: marking it there is visible to the admin queue.
        let io = registry.install_io_queue(a, "nqn.host", qi(1)).unwrap();
        assert!(!admin.take_traffic());
        io.liveness.mark_traffic();
        assert!(
            admin.take_traffic(),
            "io traffic visible to the admin queue"
        );
        assert!(!admin.take_traffic(), "take consumes the mark");
        // Each controller gets its own.
        let b = registry
            .allocate("nqn.test", "nqn.host", 4, 5000, qi(0), false)
            .unwrap();
        registry.liveness(b).unwrap().mark_traffic();
        assert!(!admin.take_traffic());
        assert!(registry.liveness(0xBEEF).is_none());
    }

    #[test]
    fn set_kato_visible_in_snapshot() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 0, qi(0), false)
            .unwrap();
        // A cloned entry (what a snapshot or an IO Connect hands out)
        // shares the live value: Set Features KATO on the admin queue
        // writes it, and every later reader sees it.
        let entry = registry.snapshot().remove(0);
        assert_eq!(entry.liveness.kato_ms(), 0);
        entry.liveness.set_kato_ms(5000);
        assert_eq!(registry.snapshot()[0].liveness.kato_ms(), 5000);
        assert_eq!(registry.liveness(a).unwrap().kato_ms(), 5000);
        let io = registry.install_io_queue(a, "nqn.host", qi(1)).unwrap();
        assert_eq!(io.liveness.kato_ms(), 5000);
    }

    #[test]
    fn remove_marks_liveness_gone() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 5000, qi(0), false)
            .unwrap();
        let io = registry.install_io_queue(a, "nqn.host", qi(1)).unwrap();
        let liveness = Arc::clone(&io.liveness);
        assert!(!liveness.is_gone());
        registry.remove(a).unwrap();
        assert!(liveness.is_gone(), "a held clone sees the controller go");
    }

    /// A controller marked gone (its admin queue is closing, or was
    /// abandoned while the registry lock was busy) stays in the registry
    /// until it is removed. An IO-queue Connect to it in that window is
    /// refused like one to an unknown controller, and attaches nothing.
    #[test]
    fn io_connect_to_gone_controller_refused() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 5000, qi(0), false)
            .unwrap();
        registry.liveness(a).unwrap().mark_gone();
        assert_eq!(
            registry.install_io_queue(a, "nqn.host", qi(1)).unwrap_err(),
            IoConnectError::UnknownController
        );
        let qids: Vec<u16> = registry.snapshot()[0]
            .queues
            .iter()
            .map(|q| q.qid)
            .collect();
        assert_eq!(qids, [0], "no queue attached to the gone controller");
    }

    #[test]
    fn try_remove_never_blocks_or_panics() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let a = registry
            .allocate("nqn.test", "nqn.host", 4, 5000, qi(0), false)
            .unwrap();
        let liveness = registry.liveness(a).unwrap();

        // Busy lock: no wait, nothing removed.
        let held = registry.inner.lock().unwrap();
        assert!(registry.try_remove(a).is_none());
        drop(held);
        assert_eq!(registry.len(), 1);
        assert!(!liveness.is_gone());

        // Poisoned lock: removed all the same, no panic.
        let poison = std::panic::catch_unwind(|| {
            let _held = registry.inner.lock().unwrap();
            panic!("poison the registry");
        });
        assert!(poison.is_err());
        assert_eq!(registry.try_remove(a).map(|e| e.cntlid), Some(a));
        assert!(liveness.is_gone(), "removal marks the liveness gone");
        assert!(registry.try_remove(a).is_none(), "already gone");
    }

    #[test]
    fn snapshot_sorts_by_cntlid() {
        let registry = Registry::new(1, super::CNTLID_MAX);
        let mut ids: Vec<u16> = (0..3)
            .map(|_| {
                registry
                    .allocate("nqn.test", "nqn.host", 4, 60_000, qi(0), false)
                    .unwrap()
            })
            .collect();
        ids.sort_unstable();
        // HashMap iteration order is random; snapshot() must still come
        // back sorted ascending by cntlid.
        let snap_ids: Vec<u16> = registry.snapshot().iter().map(|e| e.cntlid).collect();
        assert_eq!(snap_ids, ids);
        assert!(snap_ids.windows(2).all(|w| w[0] < w[1]));
    }
}
