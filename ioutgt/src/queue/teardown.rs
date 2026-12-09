//! Teardown: drain the queue, or leak it.

use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;

use crate::queue::{Phase, Queue};

/// How often a quiesce step re-checks its condition.
const QUIESCE_TICK: Duration = Duration::from_millis(2);

/// The fraction of the teardown budget the sender gets to finish after
/// [`Unwedge::Signal`] before [`Unwedge::Abort`]: a tenth, so 1 s in
/// production.
const ABORT_GRACE_DIVISOR: u32 = 10;

/// What [`Queue::shutdown`] asks of the transport's `unwedge` callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unwedge {
    /// Always, right after the send list is closed: end the connection in
    /// order, failing a send that is parked now (TCP: `shutdown(fd)`, so
    /// bytes already handed to the kernel, a C2HTermReq among them, still
    /// reach the host ahead of the FIN).
    Signal,
    /// Only if the sender has not finished a tenth of the teardown
    /// budget after `Signal`: free whatever still pins it, at the price
    /// of losing queued bytes (TCP: a disconnect, which purges data the
    /// host never acked). Not run for a slot that is still executing,
    /// which it could not help.
    Abort,
}

/// How [`Queue::shutdown`] ended. The transport logs a `Leaked` result.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Teardown {
    /// Drained: the tasks were aborted, the arena registration was
    /// released, and `R` was dropped.
    Clean,
    /// A quiesce step ran out of budget, or the sender panicked, so the
    /// queue, its arena registration and `R` were leaked rather than freed
    /// under a kernel op that may still use them.
    Leaked {
        /// Slots still executing a command when the budget ran out. A slot
        /// task that panicked inside `exec` stays counted here.
        executing: u16,
        /// The sender had not finished.
        sender_running: bool,
        /// The sender ended by panicking (or was cancelled) instead of
        /// returning, so it may have skipped its own drain.
        sender_panicked: bool,
    },
}

impl<C: Copy + 'static, W: 'static> Queue<C, W> {
    /// Drain the queue and free it, or leak it. The caller must have
    /// stopped intake first (for NVMe, `ctx.close()`); this only waits.
    ///
    /// The steps, steps 1 and 4 each bounded by `teardown_budget`:
    ///
    /// 1. close the buffer pool, then wait until no slot is executing.
    ///    Closing fails every slot parked on a full pool
    ///    ([`BufPool::close`](crate::engine::pool::BufPool::close)): the
    ///    pages it waits for are leased by responses that only the send
    ///    path frees, and that path may be dead already (a send error, or
    ///    RDMA's reap loop, which has returned) or is about to be shut down
    ///    (step 3), so the slot would wait out both budgets and leak the queue;
    /// 2. close the send list;
    /// 3. run `unwedge(`[`Unwedge::Signal`]`)` (TCP shuts the socket down,
    ///    so a send parked on a full socket buffer fails);
    /// 4. wait until the sender has finished and, again, no slot is
    ///    executing: a slot that was submitted but not yet picked up at
    ///    step 1 may start its exec during this step. If the sender is
    ///    still running a tenth of the budget in, run
    ///    `unwedge(`[`Unwedge::Abort`]`)` (TCP disconnects, which frees
    ///    data the host never acked and so completes zero-copy
    ///    notifications) before waiting out the rest of the budget.
    ///
    /// Then, if nothing is executing and the sender has returned (not
    /// panicked: a panic can unwind past the sender's own drain and leave
    /// sends in flight), the result is [`Teardown::Clean`]: the tasks are
    /// aborted, the arena registration is released (index taken, then
    /// unregistered), `R` is dropped, then the queue's `Rc`s. Otherwise it is
    /// [`Teardown::Leaked`]: the queue and `R` are leaked, and the arena
    /// stays registered while the reactor reference is released.
    ///
    /// The poison hook is disarmed when this is called, and `R` is held in
    /// a `ManuallyDrop` from then on: dropping the returned future before
    /// it completes, polled or not, leaks `R`, and the queue too once
    /// started (see the `Drop` rules in the module docs).
    pub fn shutdown<R>(
        self,
        mut unwedge: impl FnMut(Unwedge),
        resources: R,
    ) -> impl Future<Output = Teardown> {
        // Both before the future exists, so they also hold for a future
        // dropped without ever being polled.
        self.core.set_poison_hook(None);
        let resources = ManuallyDrop::new(resources);
        async move {
            let mut this = self;
            this.core.pool().close();
            quiesce(this.budget, || this.core.executing() == 0).await;
            this.send.close();
            unwedge(Unwedge::Signal);
            // Wait on both: a slot that was `Ready` (submitted, not yet
            // picked up) at step 1 can start its exec during this step.
            // The orderly signal gets a short grace first, so a healthy
            // host receives what was already sent to it; only a sender
            // that is still stuck costs the connection an abort.
            // The abort is for the sender alone (it cannot help a slot
            // that is still executing), and only after a grace that was
            // really waited: a ring that cannot take a timer gives none.
            let grace = this.budget / ABORT_GRACE_DIVISOR;
            let waited = quiesce(grace, || this.drained()).await;
            if waited && this.sender.running() {
                unwedge(Unwedge::Abort);
            }
            quiesce(this.budget - grace, || this.drained()).await;

            // Re-read both as the safety check: no await from here on, so
            // nothing can change between the check and the release.
            let executing = this.core.executing();
            let sender_running = this.sender.running();
            let sender_panicked = matches!(this.sender, Sender::Panicked);
            if executing > 0 || sender_running || sender_panicked {
                this.leak();
                // `resources` stays in its `ManuallyDrop`: forgotten.
                return Teardown::Leaked {
                    executing,
                    sender_running,
                    sender_panicked,
                };
            }
            this.release();
            drop(ManuallyDrop::into_inner(resources));
            drop(this);
            Teardown::Clean
        }
    }

    /// Step 4's condition: no slot is executing and the sender, if any,
    /// has ended.
    fn drained(&mut self) -> bool {
        self.core.executing() == 0 && !self.sender.running()
    }

    /// The clean path, once nothing references slot memory: abort the
    /// tasks (each is parked in `await_command`), then release the arena
    /// registration while the arena is still alive. The sender, if any, has
    /// already returned: `Clean` requires it.
    fn release(&mut self) {
        debug_assert!(
            !matches!(self.sender, Sender::Running(_)),
            "clean release with the sender still running"
        );
        for task in self.tasks.drain(..) {
            task.abort();
        }
        drop(self.arena.take());
        self.phase = Phase::Done;
    }
}

/// The transport's send loop, as far as teardown knows it.
pub(in crate::queue) enum Sender {
    /// None was spawned.
    None,
    /// Spawned, and not yet seen to end.
    Running(JoinHandle<()>),
    /// It returned: by the [`Queue::spawn_sender`] contract, nothing it
    /// sent is still in flight.
    Returned,
    /// It ended without returning (a panic, or a cancellation). The unwind
    /// may have skipped its drain, so sends may still be in flight.
    Panicked,
}

impl Sender {
    /// Whether the sender is still running. Collects a finished task's
    /// result the first time it is seen, so a panic is told apart from a
    /// return.
    pub(in crate::queue) fn running(&mut self) -> bool {
        let Sender::Running(handle) = self else {
            return false;
        };
        if !handle.is_finished() {
            return true;
        }
        // A finished task's output is ready: one poll collects it without
        // registering a real waker.
        let mut cx = Context::from_waker(Waker::noop());
        *self = match Pin::new(handle).poll(&mut cx) {
            Poll::Ready(Ok(())) => Sender::Returned,
            Poll::Ready(Err(_)) => Sender::Panicked,
            Poll::Pending => return true,
        };
        false
    }

    /// Detach a running sender (dropping a `JoinHandle` does not abort its
    /// task); a finished one is left as it is.
    pub(in crate::queue) fn detach(&mut self) {
        if let Sender::Running(_) = self {
            *self = Sender::None;
        }
    }
}

/// Poll `done` every [`QUIESCE_TICK`] until it holds or `budget` runs
/// out. Returns early, without waiting, if the ring cannot take a timer:
/// `false` then, `true` if `done` held or the whole budget was waited.
async fn quiesce(budget: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + budget;
    while !done() && Instant::now() < deadline {
        let Ok(tick) = crate::uring::ops::sleep(QUIESCE_TICK) else {
            return false;
        };
        let _ = tick.await;
    }
    true
}
