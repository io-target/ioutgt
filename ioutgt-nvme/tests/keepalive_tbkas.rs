//! Traffic-based keep-alive (Identify Controller `CTRATT.TBKAS`): IO on
//! any queue of a controller keeps it alive, so a busy host never has to
//! send a Keep Alive command — and an idle one still gets reclaimed, its
//! IO queues with it.

mod common;

use std::io::{ErrorKind, Read};
use std::time::{Duration, Instant};

use common::{Client, NQN, rw_sqe};
use ioutgt_nvme::identify::{IdentifyController, ctratt};
use ioutgt_nvme::pdu::PduKind;
use ioutgt_nvme::{spec, status};
use zerocopy::FromBytes;

/// Short enough to make the test quick, long enough to survive a loaded
/// CI box: the liveness tick runs every KATO/2 and expires the controller
/// after KATO×2 + one tick = 2.5 s of silence.
const KATO_MS: u32 = 1_000;

/// A target with one 16 MiB memory namespace.
fn start_target() -> std::net::SocketAddr {
    let mut config = ioutgt_nvme::tcp::TargetConfig::single_memory(NQN, 16);
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.io_threads = 1;
    ioutgt_nvme::tcp::spawn_target(config).expect("target start")
}

/// Admin queue with a short KATO, controller enabled.
fn connect_admin(addr: std::net::SocketAddr) -> (Client, u16) {
    let mut admin = Client::handshake(addr, false, false);
    let cntlid = admin.connect_with_kato(0, 32, 0xFFFF, 1, KATO_MS);
    assert!(cntlid >= 1);
    admin.enable_controller(2);
    (admin, cntlid)
}

/// Admin queue with KATO `kato_ms`, controller enabled.
fn connect_admin_kato(addr: std::net::SocketAddr, kato_ms: u32) -> (Client, u16) {
    let mut admin = Client::handshake(addr, false, false);
    let cntlid = admin.connect_with_kato(0, 32, 0xFFFF, 1, kato_ms);
    assert!(cntlid >= 1);
    admin.enable_controller(2);
    (admin, cntlid)
}

/// Set Features KATO on the admin queue, asserting success.
fn set_kato(admin: &mut Client, kato_ms: u32, cid: u16) {
    let cqe = admin.set_features(spec::feat::KATO, kato_ms, cid);
    assert_eq!(cqe.status.get() >> 1, status::SUCCESS, "set features KATO");
}

/// Block until the target closes `client`'s connection, or `limit`
/// passes. A timeout fails the test, rather than passing for an EOF the
/// way `unwrap_or(0)` would.
fn await_closed(client: &mut Client, what: &str, limit: Duration) -> Duration {
    let start = Instant::now();
    client.stream().set_read_timeout(Some(limit)).unwrap();
    let mut buf = [0u8; 64];
    match client.stream().read(&mut buf) {
        Ok(0) => {}
        Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
        Ok(n) => panic!("{what}: unexpected {n} bytes instead of EOF"),
        Err(e) => panic!("{what}: not closed after {:?}: {e}", start.elapsed()),
    }
    start.elapsed()
}

/// Sleep until `at`, if it is still ahead.
fn sleep_until(at: Instant) {
    if let Some(left) = at.checked_duration_since(Instant::now()) {
        std::thread::sleep(left);
    }
}

/// One 4K read on an IO queue, drained to its response.
fn io_read(io: &mut Client, cid: u16) {
    let sqe = rw_sqe(spec::io_opcode::READ, cid, 0, 7, 4096, true);
    io.send_capsule(&sqe, &[]);
    let (decoded, _) = io.recv_pdu();
    assert!(matches!(decoded.kind, PduKind::C2HData { .. }), "read data");
    let cqe = io.recv_response();
    assert_eq!(cqe.status.get() >> 1, status::SUCCESS, "io read");
}

#[test]
fn tbkas_advertised_and_io_traffic_keeps_controller_alive() {
    let addr = start_target();
    let (mut admin, cntlid) = connect_admin(addr);

    // The host only skips Keep Alive commands because of this bit, so the
    // advertisement and the behavior below have to travel together.
    let payload = admin.identify(spec::cns::CONTROLLER, 0, 3);
    let id = IdentifyController::ref_from_bytes(&payload[..4096]).unwrap();
    assert_ne!(
        id.ctratt.get() & ctratt::TBKAS,
        0,
        "TCP controllers advertise traffic-based keep-alive"
    );

    let mut io = Client::handshake(addr, false, false);
    io.connect(1, 64, cntlid, 1);

    // Drive IO for well over two expiry windows (2×KATO + tick = 2.5 s)
    // while the admin queue stays completely silent. Without TBKAS the
    // keep-alive check would have shut this connection down mid-loop.
    let start = Instant::now();
    let mut cid = 0u16;
    while start.elapsed() < Duration::from_secs(6) {
        cid = cid.wrapping_add(1);
        io_read(&mut io, cid);
        std::thread::sleep(Duration::from_millis(200));
    }

    // Still alive: an admin command completes normally. (recv would hit
    // EOF and panic had keep-alive expiry closed the connection.)
    let payload = admin.identify(spec::cns::CONTROLLER, 0, 4);
    let id = IdentifyController::ref_from_bytes(&payload[..4096]).unwrap();
    assert_eq!(id.cntlid.get(), cntlid, "same controller throughout");
}

#[test]
fn idle_io_queue_does_not_keep_controller_alive() {
    // The other half: liveness must be traffic, not the mere existence of
    // an IO queue — a latched flag would leak controllers forever.
    let addr = start_target();
    let (mut admin, cntlid) = connect_admin(addr);
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, 64, cntlid, 1);
    // One command, then silence on both queues.
    io_read(&mut io, 1);

    let start = Instant::now();
    admin
        .stream()
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut buf = [0u8; 64];
    let n = admin.stream().read(&mut buf).unwrap_or(0);
    assert_eq!(n, 0, "server should close the silent connection");
    assert!(
        start.elapsed() < Duration::from_secs(15),
        "keep-alive expiry too slow: {:?}",
        start.elapsed()
    );
}

#[test]
fn set_features_kato_arms_tbkas_on_existing_io_queues() {
    // A controller connected with KATO 0 gets a KATO later, by Set
    // Features, with its IO queue already connected. That IO queue's
    // traffic must count from then on, or the busy controller expires.
    let addr = start_target();
    let (mut admin, cntlid) = connect_admin_kato(addr, 0);
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, 64, cntlid, 1);
    set_kato(&mut admin, KATO_MS, 3);

    // 9 s of IO and no Keep Alive. Ticks armed at KATO 0 sleep 5 s, so the
    // first that can see the new KATO wakes up to 5 s in; from then on the
    // new KATO expires the controller after 2×KATO + one tick (2.5 s)
    // without traffic. Less than ~8 s here would end before an expiry
    // could ever be seen.
    let start = Instant::now();
    let mut cid = 0u16;
    while start.elapsed() < Duration::from_secs(9) {
        cid = cid.wrapping_add(1);
        io_read(&mut io, cid);
        std::thread::sleep(Duration::from_millis(100));
    }

    let payload = admin.identify(spec::cns::CONTROLLER, 0, 4);
    let id = IdentifyController::ref_from_bytes(&payload[..4096]).unwrap();
    assert_eq!(id.cntlid.get(), cntlid, "same controller throughout");
}

#[test]
fn set_features_kato_zero_disables_expiry() {
    let addr = start_target();
    let (mut admin, cntlid) = connect_admin(addr);
    set_kato(&mut admin, 0, 3);
    // Silent well past the old expiry (2×KATO + tick = 2.5 s).
    std::thread::sleep(Duration::from_secs(4));
    let payload = admin.identify(spec::cns::CONTROLLER, 0, 4);
    let id = IdentifyController::ref_from_bytes(&payload[..4096]).unwrap();
    assert_eq!(id.cntlid.get(), cntlid, "KATO 0 never expires");
}

#[test]
fn controller_expiry_closes_io_queues() {
    // nvmet's keep-alive expiry takes every queue of the controller down
    // (`nvmet_ctrl_fatal_error` → `delete_ctrl`), not just the admin one.
    let addr = start_target();
    let (mut admin, cntlid) = connect_admin(addr);
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, 64, cntlid, 1);

    // Both queues idle from here. Expiry comes 2×KATO + one tick (2.5 s)
    // after the last traffic, seen on a 500 ms tick.
    let took = await_closed(&mut admin, "admin queue", Duration::from_secs(10));
    assert!(
        took < Duration::from_secs(6),
        "keep-alive expiry too slow: {took:?}"
    );
    // The IO queue follows its controller on its own next tick (500 ms).
    let took = await_closed(&mut io, "io queue", Duration::from_secs(5));
    assert!(
        took < Duration::from_secs(2),
        "io queue outlived its controller by {took:?}"
    );
}

#[test]
fn lowering_kato_under_io_does_not_expire_controller() {
    // A KATO lowered by Set Features while IO flows and no Keep Alive is
    // sent. The IO queue's tick is still asleep on the interval of the old
    // KATO (5 s); the admin tick must not apply the new, short limit before
    // that IO tick has had a chance to report the traffic it saw.
    //
    // The timing below reproduces the window. A queue's Connect runs before
    // its liveness task first reads the interval, so each queue's first
    // tick sleeps the 5 s of the KATO it connected under: the admin
    // queue's at t0 + 5 s, the IO queue's, connected at 3.5 s, at ~8.5 s.
    // Set Features lands at 4.25 s, before either. Without a grace after
    // the change, the admin tick, on the new 0.5 s interval from 5 s on,
    // would expire the controller ~2.5 s after the change (about 7 s),
    // before the IO tick reports at ~8.5 s.
    let addr = start_target();
    let (mut admin, cntlid) = connect_admin_kato(addr, 60_000);
    let t0 = Instant::now();
    sleep_until(t0 + Duration::from_millis(3_500));
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, 64, cntlid, 1);

    let mut cid = 0u16;
    let mut io_until = |io: &mut Client, until: Instant| {
        while Instant::now() < until {
            cid = cid.wrapping_add(1);
            io_read(io, cid);
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    io_until(&mut io, t0 + Duration::from_millis(4_250));
    set_kato(&mut admin, KATO_MS, 3);
    // Past the old 5 s IO tick plus 2×KATO + tick, with margin.
    io_until(&mut io, t0 + Duration::from_secs(14));

    let payload = admin.identify(spec::cns::CONTROLLER, 0, 4);
    let id = IdentifyController::ref_from_bytes(&payload[..4096]).unwrap();
    assert_eq!(id.cntlid.get(), cntlid, "same controller throughout");
}
