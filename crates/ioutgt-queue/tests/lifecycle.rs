//! Queue lifetime tests on a toy echo protocol: `Req` in, `Reply` out,
//! run on a real queue runtime (io_uring reactor + Tokio current-thread).

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use ioutgt_core::pool::PAGE;
use ioutgt_core::queue::QueueCore;
use ioutgt_core::slotq::{SendList, SlotState};
use ioutgt_queue::{Queue, QueueConfig, TEARDOWN_BUDGET};
use ioutgt_uring::{QueueRuntime, RingConfig, ops};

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
        sqhd_disabled: true,
        init: Req::default(),
        send_arena_bytes: 0,
        teardown_budget: TEARDOWN_BUDGET,
    }
}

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
        if !ioutgt_uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let base = ioutgt_uring::fixed_buffers_free();
        let want = 2 * PAGE + 100;
        let q: Queue<Req, Reply> = Queue::install(QueueConfig {
            pool_bytes: 8 * PAGE,
            send_arena_bytes: want,
            ..cfg(4)
        });
        let pool = q.core().pool();
        assert!(pool.buf_index().is_some(), "arena registered");
        assert_eq!(ioutgt_uring::fixed_buffers_free(), base - 1);
        let (ptr, len) = pool.send_arena().expect("send arena reserved");
        assert!(len >= want.div_ceil(PAGE) * PAGE, "{len} < {want} rounded");
        assert_eq!(len % PAGE, 0, "whole pages");
        // Carved out of the registered arena, so it shares its buf_index.
        let (abase, alen) = pool.arena();
        let (abase, ptr) = (abase as usize, ptr as usize);
        assert!(ptr >= abase && ptr + len <= abase + alen);
        drop(q);
        assert_eq!(ioutgt_uring::fixed_buffers_free(), base);
    });
}

#[test]
fn unstarted_drop_releases_fixed_buffer() {
    let rt = runtime();
    rt.block_on(async {
        if !ioutgt_uring::fixed_buffers_supported() {
            eprintln!("kernel lacks fixed buffers; skipping");
            return;
        }
        let base = ioutgt_uring::fixed_buffers_free();
        // More cycles than the table has slots: a leaked index would run
        // the table dry and a later install would come back `None`.
        for i in 0..129 {
            let q: Queue<Req, Reply> = Queue::install(cfg(4));
            assert!(q.core().pool().buf_index().is_some(), "cycle {i}");
            drop(q);
        }
        assert_eq!(ioutgt_uring::fixed_buffers_free(), base);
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

#[test]
fn echo_round_trip_full_depth() {
    let rt = runtime();
    rt.block_on(async {
        let mut q: Queue<Req, Reply> = Queue::install(cfg(8));
        q.start(async |tag, req| echo(tag, req).await);
        let core = Rc::clone(q.core());
        let got = Rc::new(RefCell::new(Vec::new()));
        tokio::task::spawn_local(echo_sender(
            Rc::clone(&core),
            Rc::clone(q.send()),
            Rc::clone(&got),
        ));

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
        let supported = ioutgt_uring::fixed_buffers_supported();
        let base = ioutgt_uring::fixed_buffers_free();
        let strong = Rc::strong_count(&reactor);
        let mut q: Queue<Req, Reply> = Queue::install(cfg(4));
        q.start(async |tag, req| echo(tag, req).await);
        let pool = Rc::downgrade(q.core().pool());
        drop(q);

        let held = pool.upgrade().expect("arena alive");
        assert_eq!(held.buf_index().is_some(), supported, "index still held");
        drop(held);
        if supported {
            assert_eq!(ioutgt_uring::fixed_buffers_free(), base - 1);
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
