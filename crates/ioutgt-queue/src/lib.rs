//! The queue lifetime every transport shares: install the queue and
//! register its buffer arena, run one task per command slot, and tear it
//! down by draining it or leaking it.
//!
//! A transport owns setup and the handshake, intake (`claim_tag` /
//! `await_tag`, `submit`, `respond_receiving`), the send path with its
//! tag release, and closing its protocol context. This crate owns what
//! sits between them, pieces 2 (install), 4 (slot task) and 6 (teardown)
//! of the transport contract in `docs/architecture.md` §5.1. It does no
//! logging: results come back as data and the transport logs them.
//!
//! A [`Queue<C, W>`] is generic over the per-slot command `C` (the SQE for
//! NVMe) and the transport's send-work item `W`. It lives on the queue
//! thread that installed it and is `!Send`.
//!
//! # Contract
//!
//! - **The caller stops intake first.** For NVMe that means `ctx.close()`.
//!   The drain itself only waits.
//! - **`shutdown` runs these steps:**
//!   1. quiesce until `executing == 0`;
//!   2. `send.close()`;
//!   3. `unwedge()`;
//!   4. quiesce until the sender has finished;
//!   5. on **Clean**: abort the tasks, drop the arena registration (take
//!      the pool's `buf_index`, then unregister), then drop the resources
//!      `R`, then drop the `Rc`s;
//!   6. on **Leaked**: forget `R` and the queue. The arena registration
//!      is leaked with `FixedBuffer::leak`, which keeps the kernel slot
//!      pinned but releases the reactor reference.
//!
//!   Each quiesce polls every 2 ms for up to `teardown_budget`. The poison
//!   hook is disarmed before any of this, so a leaked task that poisons
//!   the queue later can never act on a closed (and maybe reused) fd.
//! - **Leaking is the default on every unusual path.**
//!   - Dropping a *started* `Queue` without `shutdown` leaks it.
//!   - Cancelling `shutdown` leaks it, because `R` sits in a
//!     `ManuallyDrop` inside the future.
//!   - Dropping an *unstarted* `Queue` releases normally, so a transport's
//!     early error exits between `install` and `start` need no teardown.
//! - **Transports pass the connection's resources as `R`:** `(OwnedFd,
//!   ConnPermit)` for TCP, `(RdmaQueue, ConnPermit)` for RDMA. After a leak
//!   the permit is never returned, so the queue-thread pool never idles
//!   down: the detached tasks stay alive in their `LocalSet`, and the fd
//!   number cannot be reused while a leaked task still holds it.
//! - **The exec closure is stored once, in an `Rc<F>`** shared by the slot
//!   tasks. It is statically dispatched, with no per-command allocation
//!   and no `dyn`.

use std::rc::Rc;
use std::time::Duration;

use ioutgt_core::queue::QueueCore;
use ioutgt_core::slotq::SendList;
use tokio::task::JoinHandle;

mod arena;
mod slots;

use arena::ArenaRegistration;

/// Production budget for each teardown quiesce step.
pub const TEARDOWN_BUDGET: Duration = Duration::from_secs(10);

/// What [`Queue::install`] builds.
#[derive(Clone, Copy, Debug)]
pub struct QueueConfig<C> {
    /// Queue id (0 = admin).
    pub qid: u16,
    /// Queue depth: the number of command slots and slot tasks.
    pub sqsize: u16,
    /// Size of the shared data-buffer pool the slots lease from.
    pub pool_bytes: usize,
    /// SQ-head flow control disabled (always true for protocols without
    /// it).
    pub sqhd_disabled: bool,
    /// Initial value of every slot's command stash.
    pub init: C,
    /// Bytes to reserve from the registered pool arena for the send
    /// path's header gather (rounded up to whole pages); 0 = none. Only
    /// reserved when the arena registration succeeds.
    pub send_arena_bytes: usize,
    /// Budget for each teardown quiesce step: [`TEARDOWN_BUDGET`] in
    /// production, milliseconds in tests.
    pub teardown_budget: Duration,
}

/// One connection's queue: the slot engine, the send list, the pool
/// arena's fixed-buffer registration, and the slot tasks.
///
/// See the crate docs for the lifetime contract.
pub struct Queue<C: Copy + 'static, W: 'static> {
    /// `None` when the registration was skipped (no reactor, no kernel
    /// support, or a full table).
    arena: Option<ArenaRegistration>,
    core: Rc<QueueCore<C>>,
    send: Rc<SendList<W>>,
    /// One per slot once [`Queue::start`] has run.
    tasks: Vec<JoinHandle<()>>,
    phase: Phase,
}

/// Where a [`Queue`] is in its lifetime; decides what `Drop` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// No task spawned: nothing can reference slot memory, so dropping
    /// releases normally.
    Installed,
    /// Tasks may still reference slot memory: dropping leaks.
    Started,
    /// Everything was already released or leaked.
    Done,
}

impl<C: Copy + 'static, W: 'static> Queue<C, W> {
    /// Allocate the queue on its owning thread and register the pool
    /// arena as a fixed buffer.
    ///
    /// Registration is best-effort. Without a live reactor, without kernel
    /// support, or with a full table, `core().pool().buf_index()` stays
    /// `None` and the backend falls back to plain readv/writev. The send
    /// arena is reserved only when the registration succeeded; check
    /// `core().pool().send_arena()`.
    pub fn install(cfg: QueueConfig<C>) -> Self {
        let core = QueueCore::new(
            cfg.qid,
            cfg.sqsize,
            cfg.pool_bytes,
            cfg.sqhd_disabled,
            cfg.init,
        );
        let send = Rc::new(SendList::new(cfg.sqsize));
        let arena = ArenaRegistration::register(core.slots.pool());
        if arena.is_some() && cfg.send_arena_bytes > 0 {
            // Reserve now, before any slot leases, so a contiguous run is
            // guaranteed; `None` (no run that large) leaves `send_arena`
            // unset, which the transport can see.
            let _ = core.slots.pool().reserve_arena(cfg.send_arena_bytes);
        }
        Queue {
            arena,
            core,
            send,
            tasks: Vec::new(),
            phase: Phase::Installed,
        }
    }

    /// The slot engine, shared with the transport's intake and send path.
    pub fn core(&self) -> &Rc<QueueCore<C>> {
        &self.core
    }

    /// The send list the slot tasks push to and the send path drains.
    pub fn send(&self) -> &Rc<SendList<W>> {
        &self.send
    }

    /// Spawn one task per slot. Each loops `await_command` →
    /// `exec(tag, cmd)` → `begin_respond` → `send.push(work)`; when
    /// `begin_respond` is refused (the queue is poisoned) it pushes
    /// nothing and waits for the slot's next command.
    ///
    /// `exec` is stored once, in an `Rc<F>` the tasks share, and called
    /// through its concrete type: no per-command allocation and no `dyn`.
    /// Call it exactly once, before the first `submit`. From here on,
    /// dropping the queue without [`shutdown`](Self::shutdown) leaks it.
    ///
    /// # Panics
    ///
    /// If called twice, or outside a `LocalSet` (the tasks are spawned
    /// with `tokio::task::spawn_local`).
    pub fn start<F>(&mut self, exec: F)
    where
        F: AsyncFn(u16, C) -> W + 'static,
    {
        assert!(self.tasks.is_empty(), "Queue::start called twice");
        self.tasks = slots::spawn(&self.core, &self.send, exec);
        self.phase = Phase::Started;
    }

    /// Leak everything a running task, or the kernel, may still
    /// reference. The kernel slot stays registered (but its reactor
    /// reference is released), the arena and the send list are never
    /// freed, and the tasks are detached: they keep running in their
    /// `LocalSet`.
    fn leak(&mut self) {
        if let Some(arena) = self.arena.take() {
            arena.leak();
        }
        std::mem::forget(Rc::clone(&self.core));
        std::mem::forget(Rc::clone(&self.send));
        // Dropping a `JoinHandle` detaches its task; it does not abort it.
        self.tasks.clear();
        self.phase = Phase::Done;
    }
}

impl<C: Copy + 'static, W: 'static> Drop for Queue<C, W> {
    fn drop(&mut self) {
        // The transport's poison hook may capture a raw fd: disarm it
        // before the transport can close that fd.
        self.core.set_poison_hook(None);
        match self.phase {
            // Nothing ever ran on the arena. Release the registration
            // (take the index, then unregister) before the `Rc`s.
            Phase::Installed => drop(self.arena.take()),
            // Dropped without `shutdown`: a task may be inside a backend
            // op that references slot memory.
            Phase::Started => self.leak(),
            Phase::Done => {}
        }
    }
}
