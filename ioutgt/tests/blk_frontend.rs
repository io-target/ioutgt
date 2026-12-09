//! End-to-end tests of the `ioutgt` harness, queue and control socket
//! through a tiny block frontend ("blk", `blk_common`) that uses no NVMe
//! code: a real target on an ephemeral port, driven by a blocking client.

#![cfg(feature = "harness")]

mod blk_common;

use std::io::{self, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use blk_common::{
    BLOCK, BlkClient, BlkConfig, BlkReq, BlkTransport, OP_FLUSH, OP_READ, OP_WRITE, status_of,
};
use ioutgt::harness::TargetConfig;

const GET_STATS: &str = r#"{"op":"GET_STATS"}"#;

/// Per-connection buffer pool: two maximum transfers. Small, because its
/// fixed-buffer registration counts against `RLIMIT_MEMLOCK` and the tests
/// run in parallel.
const POOL_BYTES: usize = 256 * 1024;

/// A blk target on an ephemeral port with its control socket in a private
/// temporary directory. The harness has no stop API: its threads live until
/// the test process exits.
struct Target {
    addr: SocketAddr,
    socket: PathBuf,
    _dir: tempfile::TempDir,
}

impl Target {
    /// A target with `io_threads` IO threads serving a `size_mb` MiB memory
    /// store at `queue_depth` per connection.
    fn spawn(
        io_threads: usize,
        size_mb: u64,
        queue_depth: u16,
        idle_teardown: Option<Duration>,
    ) -> Target {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("ctl.sock");
        let addr = ioutgt::harness::spawn::<BlkTransport>(TargetConfig {
            listen: "127.0.0.1:0".parse().expect("static addr"),
            io_threads,
            pin_threads: false,
            queue_buf_bytes: POOL_BYTES,
            control_socket: Some(socket.clone()),
            idle_teardown,
            proto: BlkConfig {
                size_mb,
                queue_depth,
            },
        })
        .expect("blk target start");
        Target {
            addr,
            socket,
            _dir: dir,
        }
    }

    /// One control-socket request; the parsed JSON reply.
    fn ctl(&self, request: &str) -> serde_json::Value {
        let line =
            ioutgt::harness::client::ctl_request(&self.socket, request).expect("control request");
        serde_json::from_str(&line).unwrap_or_else(|e| panic!("bad reply {line:?}: {e}"))
    }
}

/// `n` bytes of little-endian `u32`s counting up from `first`: no two
/// blocks (or pages) of one pattern are alike, so a misplaced block shows.
fn pattern(n: usize, first: u32) -> Vec<u8> {
    (first..).take(n / 4).flat_map(u32::to_le_bytes).collect()
}

/// The thread entries of a `GET_STATS` reply.
fn threads(stats: &serde_json::Value) -> &Vec<serde_json::Value> {
    stats["data"]["threads"]
        .as_array()
        .unwrap_or_else(|| panic!("no threads: {stats}"))
}

/// Whether no thread reports a live queue: every connection is torn down.
fn no_queues(stats: &serde_json::Value) -> bool {
    threads(stats)
        .iter()
        .all(|t| t["queues"].as_array().is_some_and(Vec::is_empty))
}

/// Whether every thread entry is the zeroed snapshot the harness answers
/// with while the queue-thread pool is down: no live thread, so no
/// fixed-buffer count and no queues.
fn pool_down(stats: &serde_json::Value) -> bool {
    threads(stats).iter().all(|t| {
        t["fixed_bufs_free"].is_null() && t["queues"].as_array().is_some_and(Vec::is_empty)
    })
}

#[test]
fn write_then_read_roundtrip() {
    let target = Target::spawn(1, 16, 8, None);
    let mut client = BlkClient::connect(target.addr).unwrap();
    let data = pattern(8 * BLOCK, 0);
    client.write(16, &data).unwrap();
    client.flush().unwrap();
    assert_eq!(client.read(16, 8).unwrap(), data);
    // Longer than a page: a multi-page lease, and a payload that may span
    // several receive windows.
    let big = pattern(64 * BLOCK, 1 << 20);
    client.write(100, &big).unwrap();
    assert_eq!(client.read(100, 64).unwrap(), big);
    // Unaligned to the first transfer: blocks land where they were sent.
    assert_eq!(client.read(20, 2).unwrap(), data[4 * BLOCK..6 * BLOCK]);
}

#[test]
fn out_of_range_read_is_status_1() {
    // 1 MiB of 512-byte blocks: lba 4096 is past the end.
    let target = Target::spawn(1, 1, 8, None);
    let mut client = BlkClient::connect(target.addr).unwrap();
    let err = client.read(4096, 1).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other, "{err}");
    assert_eq!(status_of(&err), Some(1), "{err}");
    // The connection survives a failed command.
    assert_eq!(client.read(0, 1).unwrap(), vec![0; BLOCK]);
}

#[test]
fn pipelined_requests_all_answered() {
    let target = Target::spawn(1, 16, 8, None);
    let mut client = BlkClient::connect(target.addr).unwrap();
    // Block i holds byte i, so each reply names the request it answers.
    for i in 0..32u8 {
        client.write(u64::from(i), &[i; BLOCK]).unwrap();
    }
    // Four times the queue depth back to back: the target parks its
    // intake on tag exhaustion and must still answer every request.
    for lba in 0..32 {
        client.send_request(OP_READ, lba, 1, &[]).unwrap();
    }
    for i in 0..32u8 {
        assert_eq!(client.recv_reply().unwrap(), [i; BLOCK], "reply {i}");
    }
}

/// What one request of a batch must be answered with.
#[derive(Debug, PartialEq)]
enum Want {
    Data(Vec<u8>),
    Status(u8),
}

#[test]
fn malformed_requests_answered_in_order() {
    // 1 MiB of 512-byte blocks: 2048 of them.
    let target = Target::spawn(1, 1, 16, None);
    let mut client = BlkClient::connect(target.addr).unwrap();
    for i in 0..3u8 {
        client.write(u64::from(i), &[i + 1; BLOCK]).unwrap();
    }
    let mut max = vec![0; 256 * BLOCK];
    max[..3 * BLOCK].copy_from_slice(&[[1; BLOCK], [2; BLOCK], [3; BLOCK]].concat());

    // One buffer, one `write_all`: the target decodes the whole batch
    // before it yields. A request it rejects at intake is answered at once
    // and so overtakes the reads before it, which their slot tasks answer
    // later; the send loop must hold it back. Fewer requests than tags, so
    // intake never parks.
    let unknown = 9;
    let batch: Vec<(BlkReq, &[u8], Want)> = vec![
        (req(OP_READ, 0, 1), &[], Want::Data(vec![1; BLOCK])),
        (req(unknown, 0, 1), &[], Want::Status(2)),
        (req(OP_READ, 1, 1), &[], Want::Data(vec![2; BLOCK])),
        // Oversize read: more than the 256-block maximum transfer.
        (req(OP_READ, 0, 257), &[], Want::Status(2)),
        (req(OP_READ, 2, 1), &[], Want::Data(vec![3; BLOCK])),
        (req(OP_READ, 4096, 1), &[], Want::Status(1)),
        // Out of range: its payload is consumed, the stream stays in step.
        (req(OP_WRITE, 2047, 2), &[7; 2 * BLOCK], Want::Status(1)),
        (req(OP_FLUSH, 0, 0), &[], Want::Data(vec![])),
        (req(0xff, u64::MAX, u32::MAX), &[], Want::Status(2)),
        // No other request of the batch touches lba 1000: commands in
        // flight are not ordered against each other.
        (req(OP_WRITE, 1000, 1), &[4; BLOCK], Want::Data(vec![])),
        (req(OP_READ, 0, 256), &[], Want::Data(max)),
        (req(unknown, 0, 0), &[], Want::Status(2)),
        (req(OP_READ, 2, 1), &[], Want::Data(vec![3; BLOCK])),
    ];
    let mut wire = Vec::new();
    for (header, payload, _) in &batch {
        wire.extend_from_slice(&header.encode());
        wire.extend_from_slice(payload);
    }
    client.stream().write_all(&wire).unwrap();
    for (i, (header, _, want)) in batch.iter().enumerate() {
        let got = match client.recv_reply() {
            Ok(data) => Want::Data(data),
            Err(err) => Want::Status(status_of(&err).unwrap_or_else(|| panic!("{err}"))),
        };
        assert!(got == *want, "reply {i} to {header:?}: got {got:?}");
    }
    // Rejections leave the connection usable; the failed write wrote
    // nothing, the good one landed.
    assert_eq!(client.read(2047, 1).unwrap(), [0; BLOCK]);
    assert_eq!(client.read(1000, 1).unwrap(), [4; BLOCK]);
    drop(client);

    // An oversize write's payload cannot be skipped: the target closes.
    let mut client = BlkClient::connect(target.addr).unwrap();
    client.send_request(OP_WRITE, 0, 257, &[]).unwrap();
    let err = client.recv_reply().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{err}");
    drop(client);

    // A header cut short by the client's FIN: the target closes too.
    let mut raw = TcpStream::connect(target.addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    raw.write_all(&req(OP_READ, 0, 1).encode()[..7]).unwrap();
    raw.shutdown(Shutdown::Write).unwrap();
    let mut rest = Vec::new();
    assert_eq!(io::Read::read_to_end(&mut raw, &mut rest).unwrap(), 0);
    drop(raw);

    // A leak is counted when a connection's teardown gives up, so the
    // count means something only once all three are torn down (a torn-down
    // queue leaves GET_STATS). Margin for a loaded machine.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stats = target.ctl(GET_STATS);
    while !no_queues(&stats) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        stats = target.ctl(GET_STATS);
    }
    assert_eq!(stats["data"]["leaked_connections"], 0, "{stats}");
    assert!(no_queues(&stats), "connections not torn down: {stats}");
}

/// A request header.
fn req(op: u8, lba: u64, nblocks: u32) -> BlkReq {
    BlkReq { op, nblocks, lba }
}

#[test]
fn route_any_spreads_connections() {
    let target = Target::spawn(2, 16, 8, None);
    // Both stay open while GET_STATS runs: dead queues are pruned.
    let mut a = BlkClient::connect(target.addr).unwrap();
    let mut b = BlkClient::connect(target.addr).unwrap();
    a.write(0, &[1; BLOCK]).unwrap();
    b.write(1, &[2; BLOCK]).unwrap();

    let stats = target.ctl(GET_STATS);
    let busy: Vec<_> = threads(&stats)
        .iter()
        .filter(|t| t["queues"].as_array().is_some_and(|q| !q.is_empty()))
        .collect();
    assert_eq!(busy.len(), 2, "one queue per IO thread: {stats}");
    let mut owners = Vec::new();
    for thread in busy {
        let name = thread["name"].as_str().unwrap_or_default();
        assert!(name.starts_with("ioutgt-io"), "{stats}");
        let queues = thread["queues"].as_array().unwrap();
        assert_eq!(queues.len(), 1, "{stats}");
        assert_eq!(queues[0]["write_cmds"], 1, "{stats}");
        let conn = queues[0]["conn"].as_u64();
        owners.push(conn.unwrap_or_else(|| panic!("row without \"conn\": {stats}")));
    }
    // The owner id is the client's TCP source port.
    owners.sort_unstable();
    let mut ports = vec![u64::from(a.local_port()), u64::from(b.local_port())];
    ports.sort_unstable();
    assert_eq!(owners, ports, "{stats}");
}

#[test]
fn control_socket_serves_protocol_ops() {
    let io_threads = 2;
    let target = Target::spawn(io_threads, 16, 8, None);
    // Bring the pool up so every thread answers for itself.
    let mut client = BlkClient::connect(target.addr).unwrap();
    client.write(0, &[3; BLOCK]).unwrap();

    let pong = target.ctl(r#"{"op":"PING"}"#);
    assert_eq!(pong["ok"], true, "{pong}");
    assert_eq!(pong["data"]["pong"], true, "{pong}");

    let stats = target.ctl(GET_STATS);
    assert_eq!(stats["ok"], true, "{stats}");
    assert_eq!(stats["data"]["proto"], "blk", "{stats}");
    assert!(stats["data"]["leaked_connections"].is_u64(), "{stats}");
    assert_eq!(threads(&stats).len(), 1 + io_threads, "{stats}");
    assert!(
        threads(&stats).iter().all(|t| t["name"].is_string()),
        "{stats}"
    );

    let bad = target.ctl(r#"{"op":"ADD_NAMESPACE"}"#);
    assert_eq!(bad["ok"], false, "{bad}");
    assert_eq!(
        bad["error"], "bad request: unknown op 'ADD_NAMESPACE'",
        "{bad}"
    );
}

#[test]
fn idle_teardown_then_reconnect() {
    let target = Target::spawn(1, 16, 8, Some(Duration::from_millis(200)));
    {
        let mut client = BlkClient::connect(target.addr).unwrap();
        client.write(0, &[7; BLOCK]).unwrap();
        let stats = target.ctl(GET_STATS);
        assert!(!pool_down(&stats), "pool up while connected: {stats}");
        // The client drops here: the connection ends, its permit returns.
    }

    std::thread::sleep(Duration::from_secs(1));
    // Margin for a loaded machine, as the NVMe idle-teardown test.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stats = target.ctl(GET_STATS);
    while !pool_down(&stats) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        stats = target.ctl(GET_STATS);
    }
    assert!(pool_down(&stats), "pool not reclaimed after idle: {stats}");

    // A new connection respawns the pool; the store outlived it.
    let mut client = BlkClient::connect(target.addr).unwrap();
    assert_eq!(client.read(0, 1).unwrap(), [7; BLOCK]);
    let data = pattern(4 * BLOCK, 0);
    client.write(8, &data).unwrap();
    assert_eq!(client.read(8, 4).unwrap(), data);
}
