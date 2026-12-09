//! --send-zc teardown against a host that stopped reading: zero-copy
//! sends whose data still sits unacked in the socket's write queue must
//! not pin the queue past teardown.
//!
//! A zero-copy notification fires only when the kernel frees the last
//! skb referencing the send's pages. A host that has stopped reading (or
//! dropped off the network) leaves those skbs in the write queue, and
//! `shutdown(SHUT_RDWR)` does not purge it, so a teardown that waits for
//! the notifications runs out of budget and leaks the connection's fd
//! and permit. The teardown must abort the connection once the send
//! task has outlived the shutdown by its 1 s grace, which purges the
//! write queue and fires the notifications.
//!
//! This file holds exactly one test: it watches the process-wide
//! queue-thread pool (reclaimed only once every connection permit is
//! back), so it must not share a binary with other targets.

mod common;

use std::net::Shutdown;
use std::time::{Duration, Instant};

use common::{Client, NQN, rw_sqe};
use ioutgt_nvme::spec;

const BLOCK: u64 = 512;
/// 128 KiB: a full-size payload riding the ZC path.
const BIG: u32 = 131_072;
const DEPTH: u16 = 32;

/// Number of queue-thread pool threads (`ioutgt-admin`, `ioutgt-io<N>`)
/// in this process.
fn pool_threads() -> usize {
    let Ok(entries) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    entries
        .flatten()
        .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
        .filter(|comm| {
            let name = comm.trim();
            name == "ioutgt-admin" || name.starts_with("ioutgt-io")
        })
        .count()
}

/// Poll until the pool is gone or `timeout` elapses; returns the
/// last thread count seen.
fn wait_pool_gone(timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let n = pool_threads();
        if n == 0 || Instant::now() >= deadline {
            return n;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// One target with an IO queue pool of `queue_buf_bytes`: fill the queue
/// with 128 KiB reads the host never reads back, then end the connection
/// and require every permit back well inside the 10 s teardown budget.
fn unacked_zc_teardown(queue_buf_bytes: usize) {
    let mut config = ioutgt_nvme::tcp::TargetConfig::single_memory(NQN, 64);
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.io_threads = 1;
    config.send_zc = true;
    config.queue_buf_bytes = queue_buf_bytes;
    // The pool is reclaimed once no connection holds a permit for this
    // long: the observable for "every permit came back".
    config.idle_teardown = Some(Duration::from_millis(300));
    let addr = ioutgt_nvme::tcp::spawn_target(config).expect("target start");

    let mut admin = Client::handshake(addr, false, false);
    let cntlid = admin.connect(0, 32, 0xFFFF, 1);
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, DEPTH, cntlid, 1);

    // A full queue of 128 KiB reads (4 MiB of C2HData), never read back:
    // the host's receive window closes and the rest of the zero-copy
    // data stays unacked in the target's write queue.
    let nlb0 = u16::try_from(u64::from(BIG) / BLOCK - 1).unwrap();
    for cid in 0..DEPTH {
        let mut sqe = rw_sqe(spec::io_opcode::READ, cid, 0, nlb0, BIG, true);
        sqe.nsid.set(1);
        io.send_capsule(&sqe, &[]);
    }
    // Let the target execute the reads and put their data on the wire.
    std::thread::sleep(Duration::from_millis(300));

    // The admin queue goes away cleanly; the IO queue sees EOF and tears
    // down, but its host keeps the socket open without reading, like a
    // host that is no longer there: no RST from the host purges the
    // target's write queue.
    drop(admin);
    io.stream().shutdown(Shutdown::Write).unwrap();

    // The teardown budget is 10 s per step; a teardown that waits for the
    // pinned notifications runs it out and leaks the permit, so the pool
    // is never reclaimed.
    let start = Instant::now();
    let left = wait_pool_gone(Duration::from_secs(7));
    assert_eq!(
        left,
        0,
        "queue-thread pool ({queue_buf_bytes} B queue pool) still up {:?} after \
         teardown: a connection permit leaked",
        start.elapsed()
    );
    drop(io);
}

/// Both zero-copy send shapes. The default 8 MiB pool does not fit a
/// default 8 MiB `RLIMIT_MEMLOCK` next to the admin pool, so its
/// registration fails and the IO queue sends plain `SENDMSG_ZC`; a 6 MiB
/// pool registers, and the IO queue sends vectored fixed-buffer ZC. (With
/// a larger limit both register; the test still holds.) 6 MiB also keeps
/// the 4 MiB of reads clear of pool pressure; reads parked on a full pool
/// at teardown are `io_pool_wait_teardown.rs`'s case.
#[test]
fn zc_teardown_with_unacked_sends_returns_permit() {
    unacked_zc_teardown(ioutgt_core::pool::DEFAULT_POOL_MB * 1024 * 1024);
    unacked_zc_teardown(6 * 1024 * 1024);
}
