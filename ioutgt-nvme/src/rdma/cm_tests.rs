//! The RDMA-CM loopback gate for [`ioutgt::rdma::cm`], driven with NVMe/RDMA
//! private data ([`crate::rdma::cmproto`]): the CM layer is protocol-neutral,
//! so its NVMe-flavored end-to-end test lives here, on its public API.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::rdma::cmproto::{CM_FMT_1_0, CmRep, CmReq};
use ioutgt::rdma::cm::{CmChannel, EventType, Identifier};
use ioutgt::rdma::oerr;
use ioutgt::rdma::verbs::rdma_devices;
use ioutgt::uring::{QueueRuntime, RingConfig, ops};
use sideway::ibverbs::AccessFlags;
use sideway::ibverbs::completion::{GenericCompletionQueue, WorkCompletionStatus};
use sideway::ibverbs::device_context::DeviceContext;
use sideway::ibverbs::memory_region::MemoryRegion;
use sideway::ibverbs::protection_domain::ProtectionDomain;
use sideway::ibverbs::queue_pair::{
    GenericQueuePair, PostSendGuard, QueuePair, QueuePairState, SendOperationFlags,
    SetScatterGatherEntry, WorkRequestFlags,
};

type Held = (
    Arc<ProtectionDomain>,
    GenericCompletionQueue,
    GenericQueuePair,
);

/// A 64-byte sample command capsule (a stand-in SQE); each byte = its index.
fn sample_capsule() -> [u8; 64] {
    let mut b = [0u8; 64];
    for (i, x) in b.iter_mut().enumerate() {
        *x = u8::try_from(i).expect("index < 64");
    }
    b
}

/// Async busy-poll for a single WR on a private CQ — throwaway test
/// scaffolding. The real run_queue must instead drive a shared CQ via the
/// completion channel (req_notify + reactor `poll_add`, see `cq::wait`),
/// dispatch EVERY drained CQE to its slot by `wr_id`, and keep RECVs armed.
/// Yields (ring timer) between polls so the peer task runs; bounded so a
/// lost completion fails instead of spinning forever.
async fn busy_wc(cq: &GenericCompletionQueue, wr_id: u64) -> io::Result<()> {
    for _ in 0..5000 {
        if let Ok(poller) = cq.start_poll() {
            for wc in poller {
                if wc.status() != WorkCompletionStatus::Success as u32 {
                    return Err(io::Error::other(format!(
                        "wr {} status {}",
                        wc.wr_id(),
                        wc.status()
                    )));
                }
                if wc.wr_id() == wr_id {
                    return Ok(());
                }
            }
        }
        ops::sleep(Duration::from_millis(1)).unwrap().await.unwrap();
    }
    Err(io::Error::other(format!("wr {wr_id} never completed")))
}

/// Build an RC QP + CQ on the connection's device context (the one the cm_id
/// landed on). Returns all three so the caller keeps them alive.
fn build_qp(ctx: &Arc<DeviceContext>) -> io::Result<Held> {
    let mut cqb = ctx.create_cq_builder();
    cqb.setup_cqe(16);
    let cq = GenericCompletionQueue::from(cqb.build_ex().map_err(oerr)?);
    let pd = ctx.alloc_pd().map_err(oerr)?;
    let mut b = pd.create_qp_builder();
    b.setup_max_send_wr(16)
        .setup_max_recv_wr(16)
        .setup_max_send_sge(1)
        .setup_max_recv_sge(1)
        .setup_send_cq(cq.clone())
        .setup_recv_cq(cq.clone())
        .setup_send_ops_flags(
            SendOperationFlags::Send | SendOperationFlags::Write | SendOperationFlags::Read,
        );
    let qp: GenericQueuePair = b.build_ex().map_err(oerr)?.into();
    Ok((pd, cq, qp))
}

/// Listener side: accept one connection, returning the qid parsed from the
/// host's CmReq once the connection reaches ESTABLISHED.
async fn run_server(port: u16) -> io::Result<u16> {
    let ch = CmChannel::new()?;
    let listen_id = ch.create_id()?;
    listen_id.bind_addr(format!("0.0.0.0:{port}").parse().unwrap())?;
    listen_id.listen(1)?;
    eprintln!("[cm-server] bound + listening on {port}");

    let mut held: Option<Held> = None;
    let mut child: Option<Identifier> = None;
    let mut seen_qid = None;
    // Backing for the pre-posted command-capsule RECV (must outlive its MR).
    let mut recv_buf = vec![0u8; 64];
    let mut recv_mr: Option<Arc<MemoryRegion>> = None;
    loop {
        let event = ch.next_event().await?;
        let et = event.event_type();
        eprintln!("[cm-server] event {et:?}");
        match et {
            EventType::ConnectRequest => {
                let req = CmReq::parse(&event.private_data())?;
                seen_qid = Some(req.qid);
                let id = ch.adopt(&event)?;
                let ctx = id
                    .get_device_context()
                    .ok_or_else(|| io::Error::other("no device context"))?;
                let (pd, cq, qp) = build_qp(&ctx)?;
                id.get_qp_attr(QueuePairState::Init)?.apply(&qp)?;
                id.get_qp_attr(QueuePairState::ReadyToReceive)?.apply(&qp)?;
                id.get_qp_attr(QueuePairState::ReadyToSend)?.apply(&qp)?;
                // Pre-post a RECV for the host's first command capsule, so it
                // is ready before the connection establishes.
                // SAFETY: recv_buf is a live, stable, owned buffer that
                // outlives this MR (kept in recv_mr for the test); the NIC
                // writes it via LocalWrite.
                let mr = unsafe {
                    pd.reg_mr(
                        recv_buf.as_mut_ptr() as usize,
                        recv_buf.len(),
                        AccessFlags::LocalWrite,
                    )
                }
                .map_err(oerr)?;
                let mut qp = qp;
                {
                    let mut g = qp.start_post_recv();
                    let h = g.construct_wr(1);
                    // SAFETY: recv_buf is registered and lives for the test.
                    unsafe { h.setup_sge(mr.lkey(), recv_buf.as_ptr() as u64, 64) };
                    g.post().map_err(oerr)?;
                }
                recv_mr = Some(mr);
                let rep = CmRep {
                    recfmt: CM_FMT_1_0,
                    crqsize: req.hsqsize,
                }
                .to_bytes();
                id.accept(qp.qp_number(), &rep, 1, 1)?;
                held = Some((pd, cq, qp));
                child = Some(id);
                event.ack()?;
            }
            EventType::Established => {
                // Reap the host's command capsule (the client sends it now)
                // and verify the capsule transport round-tripped it. Hold the
                // QP/cm_id alive until the client disconnects.
                let cq = &held.as_ref().expect("qp built before established").1;
                busy_wc(cq, 1).await?;
                assert_eq!(recv_buf, sample_capsule(), "command capsule round-trip");
                // recv_mr is held in the outer scope (kept alive structurally).
                let _keep = &recv_mr;
                event.ack()?;
            }
            EventType::Disconnected => {
                // Client finished and tore the connection down — done.
                event.ack()?;
                drop(held);
                drop(child);
                return Ok(seen_qid.expect("qid set before disconnect"));
            }
            EventType::DeviceRemoval => {
                event.ack()?;
                return Err(io::Error::other("server CM event DeviceRemoval"));
            }
            _ => {
                event.ack()?;
            }
        }
    }
}

/// Client side: connect to `dst`, sending a CmReq with `qid`, drive to ESTABLISHED.
async fn run_client(dst: SocketAddr, qid: u16) -> io::Result<()> {
    let ch = CmChannel::new()?;
    let id = ch.create_id()?;
    // Bind the source to the rxe netdev's IP so resolution picks that device
    // (resolving the self-IP with no source can route via `lo`, which has no
    // RDMA device → AddressError).
    let src = SocketAddr::new(dst.ip(), 0);
    // The rxe RoCEv2 GID for a fresh netdev IP populates asynchronously; a
    // too-early resolve fails SYNCHRONOUSLY (EADDRNOTAVAIL/ENODEV) rather
    // than with an AddressError event, so retry both forms.
    let mut sync_retries = 0u32;
    loop {
        match id.resolve_addr(Some(src), dst, Duration::from_secs(5)) {
            Ok(()) => break,
            Err(e) if sync_retries < 20 => {
                sync_retries += 1;
                eprintln!("[cm-client] resolve_addr not ready ({e}); retry {sync_retries}");
                ops::sleep(Duration::from_millis(250))
                    .unwrap()
                    .await
                    .unwrap();
            }
            Err(e) => return Err(e),
        }
    }
    eprintln!("[cm-client] resolve_addr({src} -> {dst}) issued");
    let mut held: Option<Held> = None;
    let mut addr_retries = 0u32;
    loop {
        let event = ch.next_event().await?;
        let et = event.event_type();
        eprintln!("[cm-client] event {et:?}");
        match et {
            EventType::AddressResolved => {
                id.resolve_route(Duration::from_secs(5))?;
                event.ack()?;
            }
            EventType::AddressError => {
                event.ack()?;
                addr_retries += 1;
                if addr_retries > 5 {
                    return Err(io::Error::other("resolve_addr failed (AddressError x5)"));
                }
                ops::sleep(Duration::from_millis(200))
                    .unwrap()
                    .await
                    .unwrap();
                id.resolve_addr(Some(src), dst, Duration::from_secs(5))?;
            }
            EventType::RouteResolved => {
                let ctx = id
                    .get_device_context()
                    .ok_or_else(|| io::Error::other("no device context"))?;
                let (pd, cq, qp) = build_qp(&ctx)?;
                id.get_qp_attr(QueuePairState::Init)?.apply(&qp)?;
                let req = CmReq {
                    recfmt: CM_FMT_1_0,
                    qid,
                    hrqsize: 128,
                    hsqsize: 127,
                    cntlid: 0xffff,
                };
                id.connect(qp.qp_number(), &req.to_bytes(), 1, 1)?;
                held = Some((pd, cq, qp));
                event.ack()?;
            }
            EventType::ConnectResponse => {
                // Validate the target's accept reply (the reverse private-data
                // direction): the server set crqsize = our hsqsize.
                let rep = CmRep::parse(&event.private_data())?;
                assert_eq!(rep.crqsize, 127, "server crqsize round-trip");
                // Active side with an externally-managed QP: move it to RTS
                // and `establish()` — that completes the handshake; there is
                // NO separate Established event on the active side.
                {
                    let qp = &held.as_ref().expect("qp built before response").2;
                    id.get_qp_attr(QueuePairState::ReadyToReceive)?.apply(qp)?;
                    id.get_qp_attr(QueuePairState::ReadyToSend)?.apply(qp)?;
                }
                id.establish()?;
                event.ack()?;
                // Send a command capsule over the established QP (capsule
                // transport check); wait for the send to complete before
                // tearing the connection down.
                let send_buf = sample_capsule().to_vec();
                let send_mr = {
                    let pd = &held.as_ref().expect("qp built").0;
                    // SAFETY: send_buf is a live, stable, owned buffer that
                    // outlives this MR (dropped after the send completes). A
                    // SEND source is only locally read by the HCA, so it needs
                    // no access flag.
                    unsafe {
                        pd.reg_mr(
                            send_buf.as_ptr() as usize,
                            send_buf.len(),
                            AccessFlags::none(),
                        )
                    }
                    .map_err(oerr)?
                };
                {
                    let qp = &mut held.as_mut().expect("qp built").2;
                    let mut g = qp.start_post_send();
                    let h = g.construct_wr(2, WorkRequestFlags::Signaled).setup_send();
                    // SAFETY: send_buf is registered and lives across the wait.
                    unsafe { h.setup_sge(send_mr.lkey(), send_buf.as_ptr() as u64, 64) };
                    g.post().map_err(oerr)?;
                }
                busy_wc(&held.as_ref().expect("qp built").1, 2).await?;
                drop(send_mr);
                drop(send_buf);
                // Connected. Tearing down here disconnects, which the server
                // sees as Disconnected (its cue that we are done).
                id.disconnect()?;
                drop(held);
                return Ok(());
            }
            EventType::Established => {
                // Not expected for the active side, but harmless: done.
                event.ack()?;
                id.disconnect()?;
                drop(held);
                return Ok(());
            }
            EventType::Rejected => {
                event.ack()?;
                return Err(io::Error::other("client connect rejected"));
            }
            other => {
                event.ack()?;
                return Err(io::Error::other(format!("client CM event {other:?}")));
            }
        }
    }
}

/// In-process RDMA-CM loopback over soft-RoCE (rxe): a listener and a client
/// in one reactor establish an RC connection through `accept`/`connect` with
/// nvme-rdma private data, and the server validates the qid it round-tripped.
/// Skips without an RDMA device or `IOUTGT_RXE_IP` (the rxe netdev's IP).
#[test]
fn rxe_cm_loopback() -> io::Result<()> {
    if rdma_devices().is_empty() {
        eprintln!("skip rxe_cm_loopback: no RDMA device");
        return Ok(());
    }
    let Ok(ip) = std::env::var("IOUTGT_RXE_IP") else {
        eprintln!("skip rxe_cm_loopback: IOUTGT_RXE_IP unset");
        return Ok(());
    };
    let rt = QueueRuntime::new(RingConfig::default())?;
    rt.block_on(async move {
        const PORT: u16 = 18515;
        const QID: u16 = 7;
        let server = tokio::task::spawn_local(run_server(PORT));
        // Let the server bind+listen before the client resolves to it.
        ops::sleep(Duration::from_millis(100))
            .unwrap()
            .await
            .unwrap();
        let dst: SocketAddr = format!("{ip}:{PORT}").parse().unwrap();
        let client = tokio::task::spawn_local(run_client(dst, QID));

        // Whichever side finishes first is checked first, so an early
        // error surfaces immediately instead of being masked behind the
        // other side's (now hopeless) wait.
        let combined = async {
            let mut server = std::pin::pin!(server);
            let mut client = std::pin::pin!(client);
            tokio::select! {
                sr = &mut server => {
                    let sq = sr.unwrap()?;
                    client.await.unwrap()?;
                    Ok::<u16, io::Error>(sq)
                }
                cr = &mut client => {
                    cr.unwrap()?;
                    server.await.unwrap()
                }
            }
        };
        // Bound the whole handshake so a CM stall fails loudly (with the
        // per-event log above) instead of hanging the suite.
        tokio::select! {
            r = combined => {
                assert_eq!(r?, QID, "server saw the qid the client sent");
            }
            _ = ops::sleep(Duration::from_secs(25)).unwrap() => {
                panic!("rxe_cm_loopback timed out waiting for ESTABLISHED");
            }
        }
        Ok::<(), io::Error>(())
    })
}
