//! Teardown against a host that stopped reading, without --send-zc: the
//! data it never acked must not outlive the connection.
//!
//! `shutdown(fd)` fails the parked send, so the send task ends at once,
//! but the kernel keeps the unacked bytes in the socket's write queue.
//! Closing the fd then leaves an orphaned socket that retransmits or
//! probes a closed window for minutes. The teardown must abort such a
//! connection (a RST, which purges the queue) before it closes the fd,
//! as kernel nvmet does with `sock_no_linger()`.

mod common;

use std::io::Read;
use std::net::Shutdown;
use std::time::Duration;

use common::{Client, NQN, rw_sqe};
use ioutgt_nvme::spec;

const BLOCK: u64 = 512;
const BIG: u32 = 131_072;
const DEPTH: u16 = 32;

#[test]
fn unacked_data_is_purged_not_orphaned() {
    let mut config = ioutgt_nvme::tcp::TargetConfig::single_memory(NQN, 64);
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.io_threads = 1;
    let addr = ioutgt_nvme::tcp::spawn_target(config).expect("target start");

    let mut admin = Client::handshake(addr, false, false);
    let cntlid = admin.connect(0, 32, 0xFFFF, 1);
    let mut io = Client::handshake(addr, false, false);
    io.connect(1, DEPTH, cntlid, 1);

    // A full queue of 128 KiB reads (4 MiB of C2HData), never read back:
    // the host's receive window closes with data left in the target's
    // write queue.
    let nlb0 = u16::try_from(u64::from(BIG) / BLOCK - 1).unwrap();
    for cid in 0..DEPTH {
        let mut sqe = rw_sqe(spec::io_opcode::READ, cid, 0, nlb0, BIG, true);
        sqe.nsid.set(1);
        io.send_capsule(&sqe, &[]);
    }
    std::thread::sleep(Duration::from_millis(300));

    // The host goes quiet: a FIN, the socket left open and unread.
    io.stream().shutdown(Shutdown::Write).unwrap();
    // Past the teardown's 1 s grace and its abort.
    std::thread::sleep(Duration::from_millis(2500));

    // Reading now opens the window. An orphaned socket would deliver the
    // rest of its queue and a FIN; an aborted one ends in a reset.
    let stream = io.stream();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut buf = vec![0u8; 1 << 20];
    let end = loop {
        match stream.read(&mut buf) {
            Ok(0) => break Ok(()),
            Ok(_) => {}
            Err(e) => break Err(e.kind()),
        }
    };
    assert_eq!(
        end,
        Err(std::io::ErrorKind::ConnectionReset),
        "the target left its unacked data to an orphaned socket"
    );
    drop(admin);
}
