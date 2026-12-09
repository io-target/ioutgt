//! Queue lifetime tests on a toy echo protocol: `Req` in, `Reply` out,
//! run on a real queue runtime (io_uring reactor + Tokio current-thread).

use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use ioutgt::engine::pool::{BufPool, PAGE};
use ioutgt::engine::queue::QueueCore;
use ioutgt::engine::slotq::{SendList, SlotState, Violation};
use ioutgt::queue::{Queue, QueueConfig, TEARDOWN_BUDGET, Teardown, Unwedge};
use ioutgt::uring::{QueueRuntime, Reactor, RingConfig, ops};

/// Toy command: an id to echo back after `delay_ms`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Req {
    id: u32,
    delay_ms: u16,
}

/// Toy send work: the echoed id and the tag that carried it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reply {
    tag: u16,
    id: u32,
}

/// Small pools: the fixed-buffer registration pins them against
/// `RLIMIT_MEMLOCK`, and tests run in parallel.
const POOL_BYTES: usize = 4 * PAGE;

fn cfg(sqsize: u16) -> QueueConfig<Req> {
    QueueConfig {
        qid: 1,
        sqsize,
        pool_bytes: POOL_BYTES,
        init: Req::default(),
        send_arena_bytes: 0,
        teardown_budget: TEARDOWN_BUDGET,
    }
}

/// A teardown budget short enough for the leak tests.
const BUDGET: Duration = Duration::from_millis(50);

/// The request id whose exec never completes (a wedged backend op).
const WEDGE: u32 = u32::MAX;

fn runtime() -> QueueRuntime {
    QueueRuntime::new(RingConfig::default()).expect("queue runtime")
}

#[test]
fn install_without_runtime_skips_registration() {
    let q: Queue<Req, Reply> = Queue::install(QueueConfig {
        send_arena_bytes: 2 * PAGE,
        ..cfg(4)
    });
    assert_eq!(q.core().pool().buf_index(), None);
    assert!(q.core().pool().send_arena().is_none());
    assert_eq!(q.core().sqsize, 4);
    drop(q);
}

#[test]
fn install_registers_arena_and_reserves_send_arena() {
    let rt = runtime();
    rt.block_on(async {
        if !ioutgt::uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let base = rt.reactor().fixed_buffers_free();
        let want = 2 * PAGE + 100;
        let q: Queue<Req, Reply> = Queue::install(QueueConfig {
            pool_bytes: 8 * PAGE,
            send_arena_bytes: want,
            ..cfg(4)
        });
        let pool = q.core().pool();
        assert!(pool.buf_index().is_some(), "arena registered");
        assert_eq!(rt.reactor().fixed_buffers_free(), base - 1);
        let (ptr, len) = pool.send_arena().expect("send arena reserved");
        assert!(len >= want.div_ceil(PAGE) * PAGE, "{len} < {want} rounded");
        assert_eq!(len % PAGE, 0, "whole pages");
        // Carved out of the registered arena, so it shares its buf_index.
        let (abase, alen) = pool.arena();
        let (abase, ptr) = (abase as usize, ptr as usize);
        assert!(ptr >= abase && ptr + len <= abase + alen);
        drop(q);
        assert_eq!(rt.reactor().fixed_buffers_free(), base);
    });
}

#[test]
fn unstarted_drop_releases_fixed_buffer() {
    let rt = runtime();
    rt.block_on(async {
        if !ioutgt::uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let base = rt.reactor().fixed_buffers_free();
        // More cycles than the table has slots: a leaked index would run
        // the table dry and a later install would come back `None`.
        for i in 0..129 {
            let q: Queue<Req, Reply> = Queue::install(cfg(4));
            assert!(q.core().pool().buf_index().is_some(), "cycle {i}");
            drop(q);
        }
        assert_eq!(rt.reactor().fixed_buffers_free(), base);
    });
}

/// Sleep `ms` on the ring (the only timer on a queue thread).
async fn sleep_ms(ms: u64) {
    ops::sleep(Duration::from_millis(ms))
        .expect("sleep op")
        .await
        .expect("sleep");
}

/// Poll `done` every millisecond for up to 5 s; panics on timeout so a
/// regression fails instead of hanging the suite.
async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep_ms(1).await;
    }
}

/// The echo exec: answer `req.id` after `req.delay_ms`.
async fn echo(tag: u16, req: Req) -> Reply {
    if req.delay_ms > 0 {
        sleep_ms(u64::from(req.delay_ms)).await;
    }
    Reply { tag, id: req.id }
}

/// A well-behaved send loop: record each reply and release its tag; exit
/// once the list is closed and drained.
async fn echo_sender(
    core: Rc<QueueCore<Req>>,
    send: Rc<SendList<Reply>>,
    got: Rc<RefCell<Vec<Reply>>>,
) {
    while let Some(reply) = send.next().await {
        got.borrow_mut().push(reply);
        core.release_tag(reply.tag);
    }
}

/// The echo exec, except that `WEDGE` never completes.
async fn wedge_or_echo(tag: u16, req: Req) -> Reply {
    if req.id == WEDGE {
        std::future::pending::<()>().await;
    }
    echo(tag, req).await
}

/// The replies an `echo_sender` has seen.
type Got = Rc<RefCell<Vec<Reply>>>;

/// A queue started with `exec` and an `echo_sender`.
fn started_queue(
    cfg: QueueConfig<Req>,
    exec: impl AsyncFn(u16, Req) -> Reply + 'static,
) -> (Queue<Req, Reply>, Got) {
    let mut q = Queue::install(cfg);
    q.start(exec);
    let got = Rc::new(RefCell::new(Vec::new()));
    q.spawn_sender(echo_sender(
        Rc::clone(q.core()),
        Rc::clone(q.send()),
        Rc::clone(&got),
    ));
    (q, got)
}

/// A started queue running `wedge_or_echo`, with an `echo_sender`.
fn echo_queue(cfg: QueueConfig<Req>) -> (Queue<Req, Reply>, Got) {
    started_queue(cfg, async |tag, req| wedge_or_echo(tag, req).await)
}

/// A one-shot gate that execs wait on, so a test decides when they finish
/// instead of racing a timer against a loaded machine.
#[derive(Default)]
struct Gate {
    open: Cell<bool>,
    waiters: RefCell<Vec<Waker>>,
}

impl Gate {
    fn open(&self) {
        self.open.set(true);
        for waker in self.waiters.borrow_mut().drain(..) {
            waker.wake();
        }
    }

    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            if self.open.get() {
                Poll::Ready(())
            } else {
                self.waiters.borrow_mut().push(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

/// Submit `req` on a fresh tag and wait until its exec is running. Only
/// for execs that cannot finish on their own (`WEDGE`, or gated): a timed
/// exec could finish before this observes it.
async fn submit_executing(core: &QueueCore<Req>, req: Req) {
    let before = core.executing();
    let tag = core.claim_tag().expect("free tag");
    core.submit(tag, req);
    wait_until("the exec to start", || core.executing() == before + 1).await;
}

/// Stands in for the transport's resources `R`; records its drop.
struct Resources(Rc<Cell<bool>>);

impl Drop for Resources {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

fn resources() -> (Resources, Rc<Cell<bool>>) {
    let dropped = Rc::new(Cell::new(false));
    (Resources(Rc::clone(&dropped)), dropped)
}

#[test]
fn echo_round_trip_full_depth() {
    let rt = runtime();
    rt.block_on(async {
        let (q, got) = echo_queue(cfg(8));
        let core = Rc::clone(q.core());

        // 64 requests through 8 slots: intake parks on tag exhaustion and
        // resumes as the sender releases tags.
        const N: u32 = 64;
        const DELAYS: [u16; 5] = [0, 1, 3, 0, 2];
        for id in 0..N {
            let tag = core.await_tag().await.expect("queue not poisoned");
            core.submit(
                tag,
                Req {
                    id,
                    delay_ms: DELAYS[id as usize % DELAYS.len()],
                },
            );
        }
        wait_until("all replies", || {
            got.borrow().len() == N as usize && core.idle()
        })
        .await;

        let mut ids: Vec<u32> = got.borrow().iter().map(|r| r.id).collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            (0..N).collect::<Vec<_>>(),
            "each id answered exactly once"
        );
        assert!(got.borrow().iter().all(|r| r.tag < 8));
        assert!(core.idle());
        assert_eq!(core.executing(), 0);
        assert!(core.violation().is_none());
        assert_eq!(q.shutdown(|_| {}, ()).await, Teardown::Clean);
    });
}

#[test]
fn refused_begin_respond_skips_push() {
    let rt = runtime();
    rt.block_on(async {
        let mut q: Queue<Req, Reply> = Queue::install(cfg(2));
        let core = Rc::clone(q.core());
        // A rogue exec that responds on its own: the loop's begin_respond
        // then finds the slot `Responding`, is refused, and poisons the
        // queue. The loop must not push the reply.
        let rogue = Rc::clone(&core);
        q.start(async move |tag, req| {
            assert!(rogue.begin_respond(tag));
            Reply { tag, id: req.id }
        });
        let tag = core.claim_tag().unwrap();
        core.submit(tag, Req { id: 7, delay_ms: 0 });
        wait_until("the violation", || core.violation().is_some()).await;

        let v = core.violation().unwrap();
        assert_eq!(
            (v.tag, v.op, v.found),
            (tag, "begin_respond", SlotState::Responding)
        );
        assert!(
            q.send().try_next().is_none(),
            "no send work after a refusal"
        );
        // The task is back in await_command; the other slot still works.
        let other = core.claim_tag().unwrap();
        assert_ne!(other, tag);
    });
}

#[test]
fn dropped_running_handle_leaks() {
    let rt = runtime();
    let reactor = Rc::clone(rt.reactor());
    let (pool, base) = rt.block_on(async {
        let supported = ioutgt::uring::fixed_buffers_supported();
        let base = rt.reactor().fixed_buffers_free();
        let strong = Rc::strong_count(&reactor);
        let mut q: Queue<Req, Reply> = Queue::install(cfg(4));
        q.start(async |tag, req| echo(tag, req).await);
        let pool = Rc::downgrade(q.core().pool());
        drop(q);

        let held = pool.upgrade().expect("arena alive");
        assert_eq!(held.buf_index().is_some(), supported, "index still held");
        drop(held);
        if supported {
            assert_eq!(rt.reactor().fixed_buffers_free(), base - 1);
        }
        // The leak keeps the kernel slot, not the reactor.
        assert_eq!(Rc::strong_count(&reactor), strong);
        (pool, base)
    });
    // The LocalSet is gone and with it the slot tasks; the leaked queue
    // still holds the arena and its registration.
    let held = pool.upgrade().expect("arena outlives the slot tasks");
    if rt.reactor().fixed_buffers_supported() {
        assert!(held.buf_index().is_some());
        assert_eq!(rt.reactor().fixed_buffers_free(), base - 1);
    }
}

#[test]
fn exec_closure_dropped_after_clean_shutdown() {
    let rt = runtime();
    rt.block_on(async {
        let token = Rc::new(());
        let weak = Rc::downgrade(&token);
        let mut q: Queue<Req, Reply> = Queue::install(cfg(4));
        q.start(async move |tag, req| {
            std::hint::black_box(&token);
            echo(tag, req).await
        });
        let core = Rc::clone(q.core());
        let tag = core.claim_tag().unwrap();
        core.submit(tag, Req { id: 1, delay_ms: 0 });
        wait_until("the reply", || q.send().try_next().is_some()).await;
        core.release_tag(tag);
        assert!(weak.upgrade().is_some(), "the slot tasks hold the closure");

        assert_eq!(q.shutdown(|_| {}, ()).await, Teardown::Clean);
        // The aborted tasks drop their futures, and with them the last
        // `Rc<F>`, the next time the LocalSet runs: no cycle keeps the
        // connection alive.
        tokio::task::yield_now().await;
        assert!(weak.upgrade().is_none(), "exec closure still alive");
    });
}

#[test]
fn fixed_buffer_index_recycled_across_queues() {
    let rt = runtime();
    rt.block_on(async {
        if !ioutgt::uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let base = rt.reactor().fixed_buffers_free();
        for i in 0..129 {
            let (q, _got) = echo_queue(cfg(4));
            assert!(q.core().pool().buf_index().is_some(), "cycle {i}");
            assert_eq!(q.shutdown(|_| {}, ()).await, Teardown::Clean, "cycle {i}");
        }
        assert_eq!(rt.reactor().fixed_buffers_free(), base);
    });
}

#[test]
fn shutdown_drains_executing_before_closing_send() {
    let rt = runtime();
    rt.block_on(async {
        let gate = Rc::new(Gate::default());
        let (q, got) = started_queue(cfg(8), {
            let gate = Rc::clone(&gate);
            async move |tag, req| {
                gate.wait().await;
                echo(tag, req).await
            }
        });
        let core = Rc::clone(q.core());
        for id in 0..4 {
            submit_executing(&core, Req { id, delay_ms: 0 }).await;
        }
        assert_eq!(core.executing(), 4);
        // The four execs finish 20 ms into the drain.
        tokio::task::spawn_local(async move {
            sleep_ms(20).await;
            gate.open();
        });

        let seen = Rc::new(Cell::new(None));
        let unwedge = {
            let (seen, core) = (Rc::clone(&seen), Rc::clone(&core));
            move |step| {
                assert_eq!(step, Unwedge::Signal, "a prompt drain needs no abort");
                seen.set(Some(core.executing()));
            }
        };
        assert_eq!(q.shutdown(unwedge, ()).await, Teardown::Clean);
        assert_eq!(seen.get(), Some(0), "unwedge ran before the drain");
        let mut ids: Vec<u32> = got.borrow().iter().map(|r| r.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [0, 1, 2, 3], "every in-flight exec delivered");
        assert!(core.idle());
    });
}

#[test]
fn exec_started_during_drain_is_waited_for() {
    let rt = runtime();
    rt.block_on(async {
        let gate = Rc::new(Gate::default());
        let (q, _got) = started_queue(cfg(4), {
            let gate = Rc::clone(&gate);
            async move |tag, req| {
                gate.wait().await;
                echo(tag, req).await
            }
        });
        let core = Rc::clone(q.core());
        // Submitted but not yet picked up: the slot is `Ready`, so step 1
        // sees nothing executing and passes at once. Its task only starts
        // the exec once `shutdown` yields, during step 4.
        let tag = core.claim_tag().expect("free tag");
        core.submit(tag, Req { id: 1, delay_ms: 0 });
        assert_eq!(core.executing(), 0);
        // The exec finishes 20 ms into the drain, well inside the budget.
        tokio::task::spawn_local({
            let gate = Rc::clone(&gate);
            async move {
                sleep_ms(20).await;
                gate.open();
            }
        });

        let t = q.shutdown(|_| {}, ()).await;
        assert_eq!(t, Teardown::Clean, "a late exec is drained, not leaked");
        assert_eq!(core.executing(), 0);
    });
}

#[test]
fn unstarted_drop_with_executing_slot_leaks() {
    let rt = runtime();
    let reactor = Rc::clone(rt.reactor());
    rt.block_on(async {
        let supported = ioutgt::uring::fixed_buffers_supported();
        let base = rt.reactor().fixed_buffers_free();
        let strong = Rc::strong_count(&reactor);
        let q: Queue<Req, Reply> = Queue::install(cfg(4));
        let pool = Rc::downgrade(q.core().pool());
        // A transport that drives a slot itself (no `start`) can leave it
        // executing, i.e. inside a backend op that may reference slot
        // memory.
        let core = Rc::clone(q.core());
        let tag = core.claim_tag().expect("free tag");
        core.submit(tag, Req { id: 1, delay_ms: 0 });
        let _cmd = core.await_command(tag).await;
        assert_eq!(core.executing(), 1);
        drop(core);
        drop(q);

        let held = pool.upgrade().expect("arena leaked, not freed");
        assert_eq!(held.buf_index().is_some(), supported, "index still held");
        if supported {
            assert_eq!(rt.reactor().fixed_buffers_free(), base - 1);
        }
        // The leak keeps the kernel slot, not the reactor.
        assert_eq!(Rc::strong_count(&reactor), strong);
    });
}

#[test]
fn wedged_exec_leaks() {
    let rt = runtime();
    let weak = rt.block_on(async {
        let supported = ioutgt::uring::fixed_buffers_supported();
        let (q, _got) = echo_queue(QueueConfig {
            teardown_budget: BUDGET,
            ..cfg(4)
        });
        let weak = Rc::downgrade(q.core());
        submit_executing(
            q.core(),
            Req {
                id: WEDGE,
                delay_ms: 0,
            },
        )
        .await;

        let (r, dropped) = resources();
        let t = q.shutdown(|_| {}, r).await;
        assert_eq!(
            t,
            Teardown::Leaked {
                executing: 1,
                sender_running: false,
                sender_panicked: false,
            }
        );
        assert!(!dropped.get(), "R must be leaked with the queue");
        let core = weak.upgrade().expect("queue leaked");
        assert_eq!(core.pool().buf_index().is_some(), supported);
        weak
    });
    // The LocalSet (and the wedged task with it) is gone; the leaked queue
    // still keeps the arena.
    assert!(weak.upgrade().is_some());
}

#[test]
fn wedged_sender_leaks() {
    let rt = runtime();
    rt.block_on(async {
        let mut q: Queue<Req, Reply> = Queue::install(QueueConfig {
            teardown_budget: BUDGET,
            ..cfg(4)
        });
        q.start(async |tag, req| echo(tag, req).await);
        // A sender that ignores `close` (a send op that never completes).
        q.spawn_sender(std::future::pending::<()>());
        let pool = Rc::downgrade(q.core().pool());

        let (r, dropped) = resources();
        let t = q.shutdown(|_| {}, r).await;
        assert_eq!(
            t,
            Teardown::Leaked {
                executing: 0,
                sender_running: true,
                sender_panicked: false,
            }
        );
        assert!(!dropped.get(), "R must be leaked with the queue");
        assert!(pool.upgrade().is_some(), "arena alive");
    });
}

/// A sender that only the abort frees (TCP: zero-copy notifications
/// pinned by data the host never acked) gets it after the grace, not at
/// once, and the teardown is then clean.
#[test]
fn stuck_sender_is_aborted_after_the_grace() {
    let rt = runtime();
    rt.block_on(async {
        let budget = Duration::from_millis(500);
        let mut q: Queue<Req, Reply> = Queue::install(QueueConfig {
            teardown_budget: budget,
            ..cfg(4)
        });
        q.start(async |tag, req| echo(tag, req).await);
        let gate = Rc::new(Gate::default());
        q.spawn_sender({
            let gate = Rc::clone(&gate);
            async move { gate.wait().await }
        });

        let start = Instant::now();
        let steps = Rc::new(RefCell::new(Vec::new()));
        let unwedge = {
            let steps = Rc::clone(&steps);
            move |step| {
                steps.borrow_mut().push((step, start.elapsed()));
                if step == Unwedge::Abort {
                    gate.open();
                }
            }
        };
        assert_eq!(q.shutdown(unwedge, ()).await, Teardown::Clean);
        let steps = steps.borrow();
        assert_eq!(steps.len(), 2, "{steps:?}");
        assert_eq!((steps[0].0, steps[1].0), (Unwedge::Signal, Unwedge::Abort));
        assert!(
            steps[1].1 - steps[0].1 >= budget / 10,
            "abort before the grace ran out: {steps:?}"
        );
    });
}

/// The abort is for the sender: a slot still executing after the grace,
/// with the sender already done, must not cost the host a reset.
#[test]
fn late_exec_alone_draws_no_abort() {
    let rt = runtime();
    rt.block_on(async {
        let budget = Duration::from_millis(500);
        let gate = Rc::new(Gate::default());
        let (q, _got) = started_queue(
            QueueConfig {
                teardown_budget: budget,
                ..cfg(4)
            },
            {
                let gate = Rc::clone(&gate);
                async move |tag, req| {
                    gate.wait().await;
                    echo(tag, req).await
                }
            },
        );
        let core = Rc::clone(q.core());
        // `Ready` at step 1, so its exec starts during step 4 and runs
        // past the grace (50 ms).
        let tag = core.claim_tag().expect("free tag");
        core.submit(tag, Req { id: 1, delay_ms: 0 });
        tokio::task::spawn_local({
            let gate = Rc::clone(&gate);
            async move {
                sleep_ms(150).await;
                gate.open();
            }
        });

        let unwedge = |step| assert_eq!(step, Unwedge::Signal, "abort for a late exec");
        assert_eq!(q.shutdown(unwedge, ()).await, Teardown::Clean);
    });
}

#[test]
fn panicked_sender_leaks() {
    let rt = runtime();
    rt.block_on(async {
        let supported = ioutgt::uring::fixed_buffers_supported();
        let mut q: Queue<Req, Reply> = Queue::install(QueueConfig {
            teardown_budget: BUDGET,
            ..cfg(4)
        });
        q.start(async |tag, req| echo(tag, req).await);
        // A sender that unwinds instead of returning: a panic can skip its
        // own drain and leave zero-copy sends in flight on slot memory.
        let panicked = Rc::new(Cell::new(false));
        q.spawn_sender({
            let panicked = Rc::clone(&panicked);
            async move {
                panicked.set(true);
                panic!("sender panic (expected by this test)");
            }
        });
        wait_until("the sender to panic", || panicked.get()).await;
        let pool = Rc::downgrade(q.core().pool());

        let (r, dropped) = resources();
        let t = q.shutdown(|_| {}, r).await;
        assert_eq!(
            t,
            Teardown::Leaked {
                executing: 0,
                sender_running: false,
                sender_panicked: true,
            },
            "a panicked sender has not finished cleanly"
        );
        assert!(!dropped.get(), "R must be leaked with the queue");
        let pool = pool.upgrade().expect("arena alive");
        assert_eq!(pool.buf_index().is_some(), supported, "index still held");
    });
}

#[test]
fn panicked_exec_leaks() {
    let rt = runtime();
    rt.block_on(async {
        let (q, _got) = started_queue(
            QueueConfig {
                teardown_budget: BUDGET,
                ..cfg(4)
            },
            async |tag, req| {
                if req.id == WEDGE {
                    panic!("exec panic (expected by this test)");
                }
                echo(tag, req).await
            },
        );
        let pool = Rc::downgrade(q.core().pool());
        // The panic unwinds the slot task between `await_command` and
        // `begin_respond`, so the slot stays counted as executing.
        submit_executing(
            q.core(),
            Req {
                id: WEDGE,
                delay_ms: 0,
            },
        )
        .await;
        tokio::task::yield_now().await;
        assert_eq!(q.core().executing(), 1, "the slot stays executing");

        let (r, dropped) = resources();
        let t = q.shutdown(|_| {}, r).await;
        assert_eq!(
            t,
            Teardown::Leaked {
                executing: 1,
                sender_running: false,
                sender_panicked: false,
            }
        );
        assert!(!dropped.get(), "R must be leaked with the queue");
        assert!(pool.upgrade().is_some(), "arena alive");
    });
}

/// What [`PoolProbe`] saw when it dropped: the pool's fixed-buffer index
/// and the number of free fixed-buffer table slots.
type Seen = (Option<u16>, usize);

/// `R` for [`resources_dropped_after_fixed_buffer_release`]: records the
/// pool's index and the free table slots at the moment it drops.
struct PoolProbe {
    pool: Rc<BufPool>,
    reactor: Rc<Reactor>,
    seen: Rc<Cell<Option<Seen>>>,
}

impl Drop for PoolProbe {
    fn drop(&mut self) {
        self.seen.set(Some((
            self.pool.buf_index(),
            self.reactor.fixed_buffers_free(),
        )));
    }
}

#[test]
fn resources_dropped_after_fixed_buffer_release() {
    let rt = runtime();
    rt.block_on(async {
        if !ioutgt::uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let base = rt.reactor().fixed_buffers_free();
        let (q, _got) = echo_queue(cfg(4));
        // Without a registration there is nothing to release first, and
        // the assertions below would pass vacuously.
        assert!(q.core().pool().buf_index().is_some(), "arena registered");
        let seen = Rc::new(Cell::new(None));
        let probe = PoolProbe {
            pool: Rc::clone(q.core().pool()),
            reactor: Rc::clone(rt.reactor()),
            seen: Rc::clone(&seen),
        };
        assert_eq!(q.shutdown(|_| {}, probe).await, Teardown::Clean);
        let (index, free) = seen.get().expect("R dropped on a clean shutdown");
        assert_eq!(index, None, "index taken before R drops");
        assert_eq!(free, base, "slot unregistered before R drops");
    });
}

#[test]
fn cancelled_shutdown_leaks() {
    let rt = runtime();
    rt.block_on(async {
        let supported = ioutgt::uring::fixed_buffers_supported();
        let base = rt.reactor().fixed_buffers_free();
        let (q, _got) = echo_queue(cfg(4));
        let pool = Rc::downgrade(q.core().pool());
        submit_executing(
            q.core(),
            Req {
                id: WEDGE,
                delay_ms: 0,
            },
        )
        .await;

        let (r, dropped) = resources();
        {
            let mut fut = pin!(q.shutdown(|_| {}, r));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(fut.as_mut().poll(&mut cx).is_pending(), "draining");
        }
        assert!(!dropped.get(), "R must be leaked with the queue");
        let pool = pool.upgrade().expect("arena alive");
        if supported {
            assert!(pool.buf_index().is_some(), "index still held");
            assert_eq!(rt.reactor().fixed_buffers_free(), base - 1);
        }
    });
}

#[test]
fn unpolled_shutdown_drop_leaks() {
    let rt = runtime();
    rt.block_on(async {
        let (q, _got) = echo_queue(cfg(4));
        let pool = Rc::downgrade(q.core().pool());
        let (r, dropped) = resources();
        // Dropped before its first poll: R must not be released while the
        // started queue leaks.
        drop(q.shutdown(|_| {}, r));
        assert!(!dropped.get(), "R must be leaked with the queue");
        assert!(pool.upgrade().is_some(), "arena alive");
    });
}

#[test]
fn leaked_queue_releases_reactor_reference() {
    let rt = runtime();
    let reactor = Rc::clone(rt.reactor());
    rt.block_on(async {
        if !ioutgt::uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let strong = Rc::strong_count(&reactor);
        let base = rt.reactor().fixed_buffers_free();

        // A `Leaked` shutdown.
        let (q, _got) = echo_queue(QueueConfig {
            teardown_budget: BUDGET,
            ..cfg(4)
        });
        assert_eq!(Rc::strong_count(&reactor), strong + 1, "registration");
        submit_executing(
            q.core(),
            Req {
                id: WEDGE,
                delay_ms: 0,
            },
        )
        .await;
        let t = q.shutdown(|_| {}, ()).await;
        assert!(matches!(t, Teardown::Leaked { executing: 1, .. }), "{t:?}");
        assert_eq!(Rc::strong_count(&reactor), strong);
        assert_eq!(rt.reactor().fixed_buffers_free(), base - 1);

        // A started handle dropped without shutdown.
        let (q, _got) = echo_queue(cfg(4));
        drop(q);
        assert_eq!(Rc::strong_count(&reactor), strong);
        assert_eq!(rt.reactor().fixed_buffers_free(), base - 2);
    });
}

fn violation() -> Violation {
    Violation {
        tag: 0,
        op: "test",
        found: SlotState::Free,
    }
}

/// Arm a poison hook on `core` that sets the returned flag.
fn arm_hook(core: &QueueCore<Req>) -> Rc<Cell<bool>> {
    let fired = Rc::new(Cell::new(false));
    let f = Rc::clone(&fired);
    core.set_poison_hook(Some(Box::new(move || f.set(true))));
    fired
}

#[test]
fn shutdown_disarms_poison_hook() {
    let rt = runtime();
    rt.block_on(async {
        // Control: an armed hook fires on the first violation.
        let (q, _got) = echo_queue(cfg(4));
        let fired = arm_hook(q.core());
        q.core().poison(violation());
        assert!(fired.get(), "hook armed");
        assert_eq!(q.shutdown(|_| {}, ()).await, Teardown::Clean);

        let (q, _got) = echo_queue(cfg(4));
        let core = Rc::clone(q.core());
        let fired = arm_hook(&core);
        assert_eq!(q.shutdown(|_| {}, ()).await, Teardown::Clean);
        core.poison(violation());
        assert!(!fired.get(), "hook ran after shutdown");

        // Disarmed when shutdown starts, not only when it ends: a task that
        // poisons the queue mid-drain must not reach the transport's fd.
        let (q, _got) = echo_queue(cfg(4));
        let core = Rc::clone(q.core());
        let fired = arm_hook(&core);
        let poison = {
            let core = Rc::clone(&core);
            move |_| core.poison(violation())
        };
        assert_eq!(q.shutdown(poison, ()).await, Teardown::Clean);
        assert!(core.violation().is_some());
        assert!(!fired.get(), "hook ran during shutdown");
    });
}

#[test]
fn drop_disarms_poison_hook() {
    let rt = runtime();
    rt.block_on(async {
        let (q, _got) = echo_queue(cfg(4));
        let core = Rc::clone(q.core());
        let fired = arm_hook(&core);
        drop(q);
        core.poison(violation());
        assert!(!fired.get(), "hook ran after the queue was dropped");
    });
}

/// A slot task parked on a full pool, waiting for pages that only a send
/// path that is gone could free, must not hold up the drain. Both shapes
/// of a dead send path: no sender at all (RDMA, whose reap loop has
/// already returned) and a sender that returned without draining the list
/// (TCP after a send error).
#[test]
fn pool_waiter_does_not_hold_up_teardown() {
    let rt = runtime();
    rt.block_on(async {
        for with_sender in [false, true] {
            let mut q: Queue<Req, Reply> = Queue::install(QueueConfig {
                teardown_budget: BUDGET,
                ..cfg(4)
            });
            let core = Rc::clone(q.core());
            // Every exec leases the whole pool, as a read leases its buffer,
            // and logs whether it got it.
            let leases = Rc::new(RefCell::new(Vec::new()));
            q.start({
                let (core, leases) = (Rc::clone(&core), Rc::clone(&leases));
                async move |tag, req: Req| {
                    let leased = core.lease_await(tag, POOL_BYTES).await;
                    leases.borrow_mut().push((req.id, leased));
                    Reply { tag, id: req.id }
                }
            });
            if with_sender {
                q.spawn_sender(async {});
            }
            let send = Rc::clone(q.send());

            // The first exec takes every page, and its reply is never sent:
            // the send path is gone, so nothing releases its tag.
            let first = core.claim_tag().expect("free tag");
            core.submit(first, Req { id: 1, delay_ms: 0 });
            wait_until("the first reply", || {
                core.slot(first).state() == SlotState::Responding
            })
            .await;
            // The second parks on the empty pool, counted as executing.
            submit_executing(&core, Req { id: 2, delay_ms: 0 }).await;

            let (r, dropped) = resources();
            let t = q.shutdown(|_| {}, r).await;
            assert_eq!(t, Teardown::Clean, "with_sender={with_sender}");
            assert!(dropped.get(), "R released (with_sender={with_sender})");
            assert_eq!(
                *leases.borrow(),
                [(1, true), (2, false)],
                "the parked lease was refused, not served"
            );
            let ids: Vec<u32> = std::iter::from_fn(|| send.try_next())
                .map(|r| r.id)
                .collect();
            assert_eq!(ids, [1, 2], "the parked exec ended and was answered");
        }
    });
}
