//! The NVMe side of the harness, shared by both transports: the port state
//! every connection of a bind shares ([`NvmePort`]), the NVMe control ops,
//! and routing a connection to a queue thread by its qid. The TCP and RDMA
//! [`Transport`](ioutgt_harness::Transport) impls delegate here.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use ioutgt_backend::AnyBackend;
use ioutgt_control::server::{CtlOps, build_backend};
use ioutgt_core::CtrlEvent;
use ioutgt_core::registry::Registry;
use ioutgt_core::subsystem::{Namespace, PortConfig, Subsystem, TransportType};
use ioutgt_harness::Route;

use crate::config::TargetConfig;
use crate::ctl::NvmeCtl;

/// NVMe state built once per bind and shared by every connection on it
/// (the transports' [`Transport::Port`](ioutgt_harness::Transport::Port)).
pub struct NvmePort {
    /// The served port model: subsystems with their namespace tables, plus
    /// the per-port limits a Connect is checked against.
    pub port: Arc<PortConfig<AnyBackend>>,
    /// The port's live controllers; cntlids come from the configured
    /// `cntlid_range`.
    pub registry: Arc<Registry>,
}

/// Build the port state from the configured subsystems. `bound` is the
/// listener's actual local address, so ephemeral ports (`--listen …:0`)
/// report the real port in discovery log entries and `LIST_CONTROLLER`,
/// not the configured 0. `trtype` is the serving fabric.
pub fn build_port(
    cfg: &TargetConfig,
    bound: SocketAddr,
    trtype: TransportType,
) -> io::Result<Arc<NvmePort>> {
    let nvme = &cfg.proto;
    let mut subsystems = BTreeMap::new();
    for spec in &nvme.subsystems {
        let mut namespaces = BTreeMap::new();
        for ns in &spec.namespaces {
            let backend =
                build_backend(&ns.backend, nvme.recv_buf_bytes > 0).map_err(io::Error::other)?;
            // Test-only slow-disk emulation for memory namespaces.
            if nvme.mem_write_delay_us > 0
                && let AnyBackend::Memory(m) = &backend
            {
                m.set_write_delay_us(nvme.mem_write_delay_us);
            }
            // Configured identity wins; otherwise derive from (NQN, nsid).
            let uuid = ns
                .uuid
                .unwrap_or_else(|| ioutgt_core::subsystem::namespace_uuid(&spec.nqn, ns.nsid));
            namespaces.insert(
                ns.nsid,
                Arc::new(Namespace {
                    nsid: ns.nsid,
                    backend: Arc::new(backend),
                    uuid,
                }),
            );
        }
        let subsystem = Arc::new(Subsystem::new(
            spec.nqn.clone(),
            spec.serial.clone(),
            spec.model.clone(),
            spec.allow_any_host,
            spec.allowed_hosts.clone(),
            namespaces,
        ));
        subsystems.insert(spec.nqn.clone(), subsystem);
    }
    let port = Arc::new(PortConfig {
        traddr: bound.ip().to_string(),
        trsvcid: bound.port().to_string(),
        trtype,
        max_qid: u16::try_from(cfg.io_threads.max(1)).unwrap_or(1),
        io_queue_size: nvme.io_queue_size,
        queue_buf_bytes: cfg.queue_buf_bytes,
        recv_buf_bytes: nvme.recv_buf_bytes,
        poll: nvme.poll,
        subsystems,
    });
    let registry = Registry::new(nvme.cntlid_range.0, nvme.cntlid_range.1);
    Ok(Arc::new(NvmePort { port, registry }))
}

/// The NVMe control ops over `port`. `notify` routes a controller event
/// (namespace change) to the admin queue thread; `groups` is each IO
/// thread's online CPU group, reported per queue by `LIST_CONTROLLER`.
pub fn ctl_ops(
    port: &Arc<NvmePort>,
    notify: Box<dyn Fn(CtrlEvent) + Send + Sync>,
    groups: &[String],
) -> Box<dyn CtlOps> {
    Box::new(NvmeCtl {
        port: Arc::clone(&port.port),
        registry: Arc::clone(&port.registry),
        notify,
        io_thread_groups: groups.to_vec(),
    })
}

/// The queue thread for a connection by its NVMe qid: the admin queue
/// (qid 0) goes to the admin thread, IO qid n to IO thread `(n - 1) % N`.
pub fn route_of(qid: u16) -> Route {
    match qid {
        0 => Route::Admin,
        n => Route::Io(usize::from(n) - 1),
    }
}

#[cfg(test)]
mod tests {
    use super::route_of;
    use ioutgt_harness::Route;

    #[test]
    fn route_of_maps_admin_and_io_qids() {
        assert_eq!(route_of(0), Route::Admin);
        assert_eq!(route_of(1), Route::Io(0));
        assert_eq!(route_of(5), Route::Io(4));
        assert_eq!(route_of(u16::MAX), Route::Io(usize::from(u16::MAX) - 1));
    }
}
