//! Queue lifetime tests on a toy echo protocol: `Req` in, `Reply` out,
//! run on a real queue runtime (io_uring reactor + Tokio current-thread).

use ioutgt_core::pool::PAGE;
use ioutgt_queue::{Queue, QueueConfig, TEARDOWN_BUDGET};
use ioutgt_uring::{QueueRuntime, RingConfig};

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
