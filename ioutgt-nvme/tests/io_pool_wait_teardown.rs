//! Teardown of an IO queue whose host went away in the middle of a read
//! burst that oversubscribes the queue's buffer pool.
//!
//! A read slot task leases its data buffer when it starts, and parks in
//! the pool when no pages are free. It counts as executing while it is
//! parked, and the pages it waits for are held by finished reads whose
//! responses the send path never put on the wire: once the host stops
//! reading, or the send path has failed, nothing frees them. A teardown
//! that only waits for the executing count to drop runs its budget out
//! and leaks the connection's fd and permit. The teardown must fail
//! those waits instead.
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
/// 128 KiB, MDTS: a full-size read.
const BIG: u32 = 131_072;
/// A full default-depth queue of reads: 16 MiB of read data.
const DEPTH: u16 = 128;
/// The IO queue's buffer pool: room for 8 of the 128 reads at a time.
const POOL: usize = 1024 * 1024;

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

/// Poll until the pool thread count is back to `base` or `timeout`
/// elapses; returns the last count seen.
fn wait_pool_back_to(base: usize, timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let n = pool_threads();
        if n <= base || Instant::now() >= deadline {
            return n;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// How the host leaves.
#[derive(Clone, Copy, Debug)]
enum Gone {
    /// It sends a FIN and keeps the socket open without reading, like a
    /// host that is no longer there: the target's send stays parked on a
    /// full socket buffer until the teardown shuts the socket down.
    Silent,
    /// It closes the socket with read data still unread, which resets the
    /// connection: the target's send path fails first.
    Reset,
}

/// One target, one IO queue: a full queue of 128 KiB reads against a
/// pool with room for eight, never read back; then the host leaves, and
/// every permit must be back well inside the 10 s teardown budget.
/// Returns how long that took, or `None` if it did not happen in time.
fn read_burst_then_gone(send_zc: bool, gone: Gone) -> Option<Duration> {
    // Pools leaked by an earlier case stay up for good: count from them.
    let base = pool_threads();
    let mut config = ioutgt_nvme::tcp::TargetConfig::single_memory(NQN, 64);
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.io_threads = 1;
    config.send_zc = send_zc;
    config.queue_buf_bytes = POOL;
    // The pool is reclaimed once no connection holds a permit for this
    // long: the observable for "every permit came back".
    config.idle_teardown = Some(Duration::from_millis(300));
    let addr = ioutgt_nvme::tcp::spawn_target(config).expect("target start");

    let mut admin = Client::handshake(addr, false, false);
    let cntlid = admin.connect(0, 32, 0xFFFF, 1);
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, DEPTH, cntlid, 1);

    let nlb0 = u16::try_from(u64::from(BIG) / BLOCK - 1).unwrap();
    for cid in 0..DEPTH {
        let slba = u64::from(cid) * (u64::from(BIG) / BLOCK);
        let sqe = rw_sqe(spec::io_opcode::READ, cid, slba, nlb0, BIG, true);
        io.send_capsule(&sqe, &[]);
    }
    // Let the target run the reads it has pages for and fill the socket.
    std::thread::sleep(Duration::from_millis(300));

    drop(admin);
    match gone {
        Gone::Silent => io.stream().shutdown(Shutdown::Write).unwrap(),
        Gone::Reset => drop(io),
    }

    let start = Instant::now();
    let left = wait_pool_back_to(base, Duration::from_secs(7));
    (left <= base).then(|| start.elapsed())
}

#[test]
fn read_burst_on_a_full_pool_tears_down_when_the_host_goes_away() {
    let mut failed = Vec::new();
    for (send_zc, gone) in [
        (false, Gone::Silent),
        (false, Gone::Reset),
        (true, Gone::Silent),
    ] {
        match read_burst_then_gone(send_zc, gone) {
            Some(took) => eprintln!("send_zc={send_zc} {gone:?}: permits back in {took:?}"),
            None => {
                eprintln!("send_zc={send_zc} {gone:?}: a permit still out after 7 s");
                failed.push((send_zc, gone));
            }
        }
    }
    assert!(
        failed.is_empty(),
        "teardown did not return every permit inside the budget: {failed:?}"
    );
}
