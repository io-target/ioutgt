//! NVMe/TCP implementation of the harness [`Transport`] seam: a `TcpListener`,
//! the ICReq/ICResp + first-Connect handshake, and the TCP `run_queue`. The
//! NVMe port state, control ops and qid routing are shared with the RDMA
//! transport through [`crate::target`].

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::sync::Arc;

use crate::TargetConfig;
use crate::config::NvmeConfig;
use crate::target::{self, NvmePort};
use crate::tcp::connection::{ConnPermit, QueueConn, run_queue as tcp_run_queue};
use crate::tcp::handshake::{accept_handshake, read_connect};
use ioutgt_backend::AnyBackend;
use ioutgt_control::server::CtlOps;
use ioutgt_core::CtrlEvent;
use ioutgt_core::subsystem::TransportType;
use ioutgt_harness::{ConnHandles, CtrlLink, OnCtx, Route, Transport};

use crate::tcp::{CONNECT_DISABLE_SQFLOW, sqsize_cap};

/// NVMe/TCP transport: a `TcpListener`, the ICReq/ICResp + first-Connect
/// handshake, and the TCP `run_queue`.
pub struct TcpTransport;

impl Transport for TcpTransport {
    type Conn = QueueConn<AnyBackend>;
    type Raw = (tokio::net::TcpStream, SocketAddr);
    type Listener = tokio::net::TcpListener;
    type Config = NvmeConfig;
    type Port = NvmePort;
    type Event = CtrlEvent;
    const OWNER_KEY: &'static str = "cntlid";

    fn peer(raw: &Self::Raw) -> String {
        raw.1.to_string()
    }

    async fn bind(cfg: &TargetConfig) -> io::Result<(Self::Listener, SocketAddr)> {
        let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
        let local = listener.local_addr()?;
        Ok((listener, local))
    }

    async fn accept(listener: &Self::Listener) -> io::Result<Self::Raw> {
        listener.accept().await
    }

    fn build_port(cfg: &TargetConfig, bound: SocketAddr) -> io::Result<Arc<NvmePort>> {
        target::build_port(cfg, bound, TransportType::Tcp)
    }

    fn ctl_ops(
        port: &Arc<NvmePort>,
        notify: Box<dyn Fn(CtrlEvent) + Send + Sync>,
        io_thread_groups: &[String],
    ) -> Box<dyn CtlOps> {
        target::ctl_ops(port, notify, io_thread_groups)
    }

    async fn handshake(
        raw: Self::Raw,
        cfg: Arc<TargetConfig>,
        port: Arc<NvmePort>,
        permit: ConnPermit,
    ) -> io::Result<(Route, Self::Conn)> {
        let (mut stream, _peer) = raw;
        stream.set_nodelay(true)?;
        let negotiated = accept_handshake(
            &mut stream,
            cfg.proto.allow_hdgst,
            cfg.proto.allow_ddgst,
            crate::tcp::MAX_H2C_DATA,
        )
        .await?;
        let first = read_connect(&mut stream, negotiated).await?;
        let connect = first.connect();
        let qid = connect.qid.get();
        let entries = connect.sqsize.get() as u32 + 1;
        // Enforce the advertised queue-size limit: each slot preallocates a
        // data buffer, so an oversized queue is a memory-amplification vector a
        // hostile host could exploit by ignoring the advertised ceiling.
        let cap = sqsize_cap(qid, port.port.io_queue_size);
        if !(2..=u32::from(cap)).contains(&entries) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "sqsize out of range",
            ));
        }
        let sqhd_disabled = connect.cattr & CONNECT_DISABLE_SQFLOW != 0;
        let std_stream = stream.into_std()?;
        let conn = QueueConn {
            fd: OwnedFd::from(std_stream),
            hdr_digest: negotiated.hdr_digest,
            data_digest: negotiated.data_digest,
            qid,
            #[allow(clippy::cast_possible_truncation)]
            sqsize: entries as u16,
            sqhd_disabled,
            send_zc: cfg.proto.send_zc,
            connect_sqe: first.sqe,
            connect_data: first.data,
            port: Arc::clone(&port.port),
            registry: Arc::clone(&port.registry),
            permit,
        };
        Ok((target::route_of(qid), conn))
    }

    fn run_queue(conn: Self::Conn, on_ctx: OnCtx<CtrlEvent>) -> impl Future<Output = ()> {
        // Adapt the harness callback: hand it the queue's stats and a
        // weak controller-event link instead of the dispatch context.
        tcp_run_queue(conn, |ctx| {
            let (alive, deliver) = ctx.ctrl_link();
            on_ctx(ConnHandles {
                stats: std::rc::Rc::clone(&ctx.queue.stats),
                events: CtrlLink { alive, deliver },
            });
        })
    }
}
