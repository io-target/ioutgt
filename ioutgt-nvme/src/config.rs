//! NVMe target configuration: [`NvmeConfig`], the protocol half of the
//! harness [`TargetConfig`](ioutgt_harness::TargetConfig), and the
//! target-model structures an nvmetcli-format config file
//! ([`crate::nvmet`]) loads into.

use std::io;
use std::path::Path;
use std::time::Duration;

use ioutgt_control::config::BackendConfig;
use ioutgt_core::registry::CNTLID_MAX;
use ioutgt_core::subsystem::TransportType;

/// The NVMe-owned part of the target configuration, carried in
/// [`TargetConfig::proto`](ioutgt_harness::TargetConfig::proto).
#[derive(Debug, Clone)]
pub struct NvmeConfig {
    /// Accept a host's header-digest request (TCP).
    pub allow_hdgst: bool,
    /// Accept a host's data-digest request (TCP).
    pub allow_ddgst: bool,
    /// Zero-copy sends (SENDMSG_ZC) with notification-gated buffer
    /// reuse (TCP).
    pub send_zc: bool,
    /// Busy-poll the transport's completion sources on the IO queue threads
    /// instead of sleeping on events (`--poll`): trades one core per IO
    /// thread for per-IO latency. Transport-interpreted; TCP ignores it.
    pub poll: bool,
    /// Advertised IO MAXCMD ceiling (entries): the maximum IO queue
    /// depth the host may use. The admin queue is unaffected.
    pub io_queue_size: u16,
    /// Per-CONNECTION receive-ring size in bytes (`0` = ring off; the classic
    /// per-recv scratch buffer is used). When non-zero and supported, each IO
    /// connection owns a provided-buffer ring of this size and recv draws from
    /// it (zero-copy receive); memory scales as (connections × this).
    pub recv_buf_bytes: usize,
    /// Subsystems served on this port.
    pub subsystems: Vec<SubsystemConfig>,
    /// Allocatable cntlid slice, inclusive. Multi-port configs give
    /// each port process a disjoint slice (see [`apply_file`]);
    /// single-port targets own the full spec range.
    pub cntlid_range: (u16, u16),
    /// Test-only: artificial per-write delay (microseconds) injected into
    /// memory-backed namespaces, emulating a slow real disk so recv-side data
    /// buffers stay referenced across the write. `0` keeps writes synchronous.
    pub mem_write_delay_us: u64,
}

/// The full NVMe target configuration: the harness engine knobs plus
/// [`NvmeConfig`]. Built from CLI flags — optionally overlaid with an
/// nvmetcli-format file ([`apply_file`]) — or [`single_memory`] in tests.
pub type TargetConfig = ioutgt_harness::TargetConfig<NvmeConfig>;

/// One subsystem, one memory namespace — the test/bring-up shape.
pub fn single_memory(nqn: &str, size_mb: u64) -> TargetConfig {
    TargetConfig {
        listen: "0.0.0.0:4420".parse().expect("static addr"),
        io_threads: 2,
        pin_threads: false,
        queue_buf_bytes: ioutgt_core::pool::DEFAULT_POOL_MB * 1024 * 1024,
        control_socket: None,
        idle_teardown: Some(Duration::from_secs(30)),
        proto: NvmeConfig {
            allow_hdgst: true,
            allow_ddgst: true,
            send_zc: false,
            poll: false,
            io_queue_size: 128,
            recv_buf_bytes: 0,
            subsystems: vec![SubsystemConfig {
                nqn: nqn.into(),
                serial: default_serial(),
                model: default_model(),
                allow_any_host: true,
                allowed_hosts: vec![],
                namespaces: vec![NamespaceConfig {
                    nsid: 1,
                    backend: BackendConfig::Memory { size_mb },
                    uuid: None,
                }],
            }],
            cntlid_range: (1, CNTLID_MAX),
            mem_write_delay_us: 0,
        },
    }
}

/// Overlay an nvmetcli-format config file (kernel nvmet's
/// save/restore schema): the file owns the target model — listen
/// address and subsystems — while engine tuning keeps whatever the
/// flags/defaults set.
///
/// A file defining several ports for `trtype` is served one
/// process per port: this call forks the extra port processes
/// ([`ioutgt_harness::fork_per_port`]) and returns in every one of them
/// with its own port's model. The calling (foreground) process keeps
/// the lowest portid and its configured control socket; each forked
/// port derives `<socket>.port<id>` and dies with the parent
/// (`PDEATHSIG`).
///
/// Must be called before the target is spawned; the multi-port path
/// verifies the process is still single-threaded and errors otherwise.
pub fn apply_file(cfg: &mut TargetConfig, path: &Path, trtype: TransportType) -> io::Result<()> {
    let targets = crate::nvmet::load(path, trtype).map_err(io::Error::other)?;
    let ports = u16::try_from(targets.len()).map_err(|_| io::Error::other("too many ports"))?;
    let (index, mine) = ioutgt_harness::fork_per_port(targets)?;
    cfg.listen = mine.listen;
    cfg.proto.subsystems = mine.subsystems;
    // Disjoint cntlid slice per port process: cntlids are unique
    // per subsystem on the wire, and a subsystem exported on
    // several ports is served by several processes — overlapping
    // slices would hand a multipath host duplicate cntlids for one
    // subsystem, which it rejects (nvme_validate_cntlid).
    let slice = CNTLID_MAX / ports;
    let min = 1 + index * slice;
    let max = if index + 1 == ports {
        CNTLID_MAX
    } else {
        min + slice - 1
    };
    cfg.proto.cntlid_range = (min, max);
    if index > 0
        && let Some(sock) = &mut cfg.control_socket
    {
        sock.as_mut_os_string()
            .push(format!(".port{}", mine.portid));
    }
    Ok(())
}

/// One NVM subsystem.
#[derive(Debug, Clone)]
#[allow(missing_docs)] // schema: field names are the documented format
pub struct SubsystemConfig {
    pub nqn: String,
    pub serial: String,
    pub model: String,
    pub allow_any_host: bool,
    /// Hostnqns admitted when `allow_any_host` is off (nvmet-style ACL).
    pub allowed_hosts: Vec<String>,
    pub namespaces: Vec<NamespaceConfig>,
}

pub(crate) fn default_serial() -> String {
    "IOUTGT0001".into()
}

pub(crate) fn default_model() -> String {
    "ioutgt".into()
}

/// One namespace.
#[derive(Debug, Clone)]
#[allow(missing_docs)] // schema: field names are the documented format
pub struct NamespaceConfig {
    pub nsid: u32,
    pub backend: BackendConfig,
    /// Namespace UUID (nvmet's `device.uuid`); `None` derives one from
    /// (subsystem NQN, nsid). Set to keep host-visible identity
    /// (`/dev/disk/by-id`) across targets.
    pub uuid: Option<[u8; 16]>,
}

/// Structural validation of a subsystem list, whatever source built it.
pub fn validate_subsystems(subsystems: &[SubsystemConfig]) -> Result<(), String> {
    if subsystems.is_empty() {
        return Err("at least one subsystem is required".into());
    }
    for subsys in subsystems {
        if subsys.nqn.is_empty() || subsys.nqn.len() > 223 {
            return Err(format!(
                "subsystem nqn '{}' invalid (1..=223 chars)",
                subsys.nqn
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for ns in &subsys.namespaces {
            if ns.nsid == 0 || ns.nsid == u32::MAX {
                return Err(format!("{}: nsid {} is reserved", subsys.nqn, ns.nsid));
            }
            if !seen.insert(ns.nsid) {
                return Err(format!("{}: duplicate nsid {}", subsys.nqn, ns.nsid));
            }
            if let BackendConfig::Memory { size_mb } | BackendConfig::Null { size_mb } = &ns.backend
                && *size_mb == 0
            {
                return Err(format!(
                    "{}: nsid {}: size_mb must be > 0",
                    subsys.nqn, ns.nsid
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subsystem(namespaces: Vec<NamespaceConfig>) -> SubsystemConfig {
        SubsystemConfig {
            nqn: "nqn.2026-06.io.ioutgt:a".into(),
            serial: default_serial(),
            model: default_model(),
            allow_any_host: true,
            allowed_hosts: vec![],
            namespaces,
        }
    }

    fn mem(nsid: u32, size_mb: u64) -> NamespaceConfig {
        NamespaceConfig {
            nsid,
            backend: BackendConfig::Memory { size_mb },
            uuid: None,
        }
    }

    #[test]
    fn valid_subsystems_pass() {
        validate_subsystems(&[subsystem(vec![mem(1, 64), mem(2, 64)])]).unwrap();
    }

    #[test]
    fn structural_defects_rejected() {
        assert!(
            validate_subsystems(&[])
                .unwrap_err()
                .contains("at least one subsystem")
        );
        assert!(
            validate_subsystems(&[subsystem(vec![mem(1, 1), mem(1, 1)])])
                .unwrap_err()
                .contains("duplicate nsid")
        );
        assert!(
            validate_subsystems(&[subsystem(vec![mem(0, 1)])])
                .unwrap_err()
                .contains("reserved")
        );
        assert!(
            validate_subsystems(&[subsystem(vec![mem(1, 0)])])
                .unwrap_err()
                .contains("size_mb")
        );
        let mut long_nqn = subsystem(vec![mem(1, 1)]);
        long_nqn.nqn = "n".repeat(224);
        assert!(
            validate_subsystems(&[long_nqn])
                .unwrap_err()
                .contains("nqn")
        );
    }
}
