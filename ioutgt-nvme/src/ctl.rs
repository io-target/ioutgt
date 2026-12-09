//! NVMe control ops (`ADD_NAMESPACE`, `REMOVE_NAMESPACE`,
//! `LIST_NAMESPACE`, `LIST_CONTROLLER`) and the NVMe fields of
//! `GET_STATS`, plugged into the neutral server as [`CtlOps`] (built by
//! [`crate::target::ctl_ops`]).
//!
//! Namespace mutations go through the subsystem's versioned table (IO
//! threads pick them up via their generation caches) and nudge
//! connected controllers' AERs through the `notify` callback (a mailbox
//! send to the admin thread).

use std::sync::Arc;

use crate::event::CtrlEvent;
use crate::registry::Registry;
use crate::subsystem::{Namespace, PortConfig, Subsystem};
use ioutgt::backend::AnyBackend;
use ioutgt::control::config::BackendConfig;
use ioutgt::control::server::{CtlOps, Response, build_backend};
use ioutgt::engine::Backend;
use serde::Deserialize;
use serde_json::json;
use tracing::info;

/// NVMe control request (the protocol ops; `GET_STATS` is the server's).
#[derive(Debug, Deserialize)]
#[serde(tag = "op", deny_unknown_fields)]
#[allow(non_camel_case_types)]
enum NvmeRequest {
    ADD_NAMESPACE {
        /// Defaults to the only subsystem when just one is configured.
        #[serde(default)]
        subsysnqn: Option<String>,
        nsid: u32,
        backend: BackendConfig,
    },
    REMOVE_NAMESPACE {
        #[serde(default)]
        subsysnqn: Option<String>,
        nsid: u32,
    },
    LIST_NAMESPACE {
        #[serde(default)]
        subsysnqn: Option<String>,
    },
    LIST_CONTROLLER,
}

/// The NVMe side of the control API.
pub struct NvmeCtl {
    /// The port model the namespace ops mutate.
    pub port: Arc<PortConfig<AnyBackend>>,
    /// Live controllers, for `LIST_CONTROLLER` and `GET_STATS`.
    pub registry: Arc<Registry>,
    /// Invoked after any namespace change: routes a typed controller event to the
    /// admin queue thread.
    pub notify: Box<dyn Fn(CtrlEvent) + Send + Sync>,
    /// Full online CPU group (kernel cpulist) for each IO thread, indexed by
    /// io-thread number (qid n maps to io thread `(n-1) % len`). The thread is
    /// pinned to the group's first CPU; `LIST_CONTROLLER` reports the whole
    /// group so the harness can steer NIC IRQ affinity across it.
    pub io_thread_groups: Vec<String>,
}

/// The ops [`NvmeCtl`] claims; each names an [`NvmeRequest`] variant
/// (kept in step by `ops_name_every_request_variant`).
const OPS: &[&str] = &[
    "ADD_NAMESPACE",
    "REMOVE_NAMESPACE",
    "LIST_NAMESPACE",
    "LIST_CONTROLLER",
];

impl CtlOps for NvmeCtl {
    fn handle(&self, op: &str, request: serde_json::Value) -> Option<Response> {
        if !OPS.contains(&op) {
            return None;
        }
        Some(match serde_json::from_value::<NvmeRequest>(request) {
            Ok(request) => self.execute(request),
            Err(err) => Response::err(format!("bad request: {err}")),
        })
    }

    fn stats_extra(&self) -> serde_json::Map<String, serde_json::Value> {
        let subsystems: Vec<_> = self
            .port
            .subsystems
            .values()
            .map(|subsys| {
                json!({
                    "nqn": subsys.nqn,
                    "namespaces": subsys.snapshot().len(),
                })
            })
            .collect();
        // Identity for the per-queue rows: which controller (and
        // subsystem/host) each cntlid belongs to.
        let controller_info: Vec<_> = self
            .registry
            .snapshot()
            .into_iter()
            .map(|entry| {
                json!({
                    "cntlid": entry.cntlid,
                    "subsysnqn": entry.subsys_nqn,
                    "hostnqn": entry.hostnqn,
                    "discovery": entry.discovery,
                })
            })
            .collect();
        let mut map = serde_json::Map::new();
        map.insert("controllers".into(), json!(self.registry.len()));
        map.insert("controller_info".into(), json!(controller_info));
        map.insert("subsystems".into(), json!(subsystems));
        map
    }
}

/// Namespace JSON body shared by `LIST_NAMESPACE` and `LIST_CONTROLLER`.
fn ns_json(ns: &Namespace<AnyBackend>) -> serde_json::Value {
    json!({
        "nsid": ns.nsid,
        "blocks": ns.backend.nr_blocks(),
        "block_shift": ns.backend.block_shift(),
    })
}

impl NvmeCtl {
    fn resolve(&self, subsysnqn: Option<&str>) -> Result<&Arc<Subsystem<AnyBackend>>, Response> {
        match subsysnqn {
            Some(nqn) => self
                .port
                .subsystem(nqn)
                .ok_or_else(|| Response::err(format!("unknown subsystem '{nqn}'"))),
            None if self.port.subsystems.len() == 1 => {
                Ok(self.port.subsystems.values().next().expect("len 1"))
            }
            None => Err(Response::err("subsysnqn required (multiple subsystems)")),
        }
    }

    fn execute(&self, request: NvmeRequest) -> Response {
        match request {
            NvmeRequest::ADD_NAMESPACE {
                subsysnqn,
                nsid,
                backend,
            } => {
                let subsys = match self.resolve(subsysnqn.as_deref()) {
                    Ok(subsys) => subsys,
                    Err(response) => return response,
                };
                if nsid == 0 || nsid == u32::MAX {
                    return Response::err("nsid reserved");
                }
                let backend = match build_backend(&backend, self.port.recv_buf_bytes > 0) {
                    Ok(backend) => backend,
                    Err(err) => return Response::err(err),
                };
                let ns = Namespace {
                    nsid,
                    backend: Arc::new(backend),
                    // Derived from the resolved subsystem NQN (not the request's
                    // optional selector), unique per subsystem. Deliberately no
                    // uuid in this payload: only the config file can pin one;
                    // runtime adds always take the derived identity.
                    uuid: crate::subsystem::namespace_uuid(&subsys.nqn, nsid),
                };
                if let Err(err) = subsys.add_namespace(ns) {
                    return Response::err(err);
                }
                info!(nsid, subsys = %subsys.nqn, "namespace added");
                (self.notify)(CtrlEvent::NsChanged {
                    subsys: subsys.nqn.as_str().into(),
                });
                Response::ok(None)
            }
            NvmeRequest::REMOVE_NAMESPACE { subsysnqn, nsid } => {
                let subsys = match self.resolve(subsysnqn.as_deref()) {
                    Ok(subsys) => subsys,
                    Err(response) => return response,
                };
                if let Err(err) = subsys.remove_namespace(nsid) {
                    return Response::err(err);
                }
                info!(nsid, subsys = %subsys.nqn, "namespace removed");
                (self.notify)(CtrlEvent::NsChanged {
                    subsys: subsys.nqn.as_str().into(),
                });
                Response::ok(None)
            }
            NvmeRequest::LIST_NAMESPACE { subsysnqn } => {
                let subsys = match self.resolve(subsysnqn.as_deref()) {
                    Ok(subsys) => subsys,
                    Err(response) => return response,
                };
                let table = subsys.snapshot();
                let list: Vec<_> = table.values().map(|ns| ns_json(ns)).collect();
                Response::ok(Some(json!({ "namespaces": list })))
            }
            NvmeRequest::LIST_CONTROLLER => self.list_controller(),
        }
    }

    fn list_controller(&self) -> Response {
        let controllers: Vec<_> = self
            .registry
            .snapshot()
            .into_iter()
            .map(|entry| {
                let namespaces: Vec<_> = self
                    .port
                    .subsystem(&entry.subsys_nqn)
                    .map(|subsys| subsys.snapshot().values().map(|ns| ns_json(ns)).collect())
                    .unwrap_or_default();
                let n = self.io_thread_groups.len();
                let queues: Vec<_> = entry
                    .queues
                    .iter()
                    .map(|q| {
                        // qid 0 is the admin thread (unpinned); io qid n is
                        // served by io thread (n-1) % n_io_threads.
                        let group = if q.qid == 0 || n == 0 {
                            "*"
                        } else {
                            &self.io_thread_groups[(usize::from(q.qid) - 1) % n]
                        };
                        // Live affinity (re-read by tid), so it reflects
                        // any post-connect re-pinning -- not the snapshot
                        // taken at Connect (q.cpus).
                        let cpus = ioutgt::cpus::thread::cpus_of(q.tid);
                        json!({ "qid": q.qid, "depth": q.sqsize, "tid": q.tid,
                                "cpus": cpus, "group_cpus": group, "peer": q.peer })
                    })
                    .collect();
                json!({
                    "cntlid": entry.cntlid,
                    "subsysnqn": entry.subsys_nqn,
                    "hostnqn": entry.hostnqn,
                    "discovery": entry.discovery,
                    "kato_ms": entry.liveness.kato_ms(),
                    "queues": queues,
                    "namespaces": namespaces,
                })
            })
            .collect();
        // Discoverable inventory: what the discovery log would
        // advertise, reported even with no controller connected.
        let port_subsystems: Vec<_> = self
            .port
            .subsystems
            .values()
            .map(|subsys| {
                let namespaces: Vec<_> = subsys.snapshot().values().map(|ns| ns_json(ns)).collect();
                json!({ "nqn": subsys.nqn, "namespaces": namespaces })
            })
            .collect();
        // An array from day one: multi-port is on the roadmap and
        // the wire shape shouldn't need a breaking rename then.
        Response::ok(Some(json!({
            "pid": std::process::id(),
            "ports": [{
                "traddr": self.port.traddr,
                "trsvcid": self.port.trsvcid,
                "subsystems": port_subsystems,
            }],
            "controllers": controllers,
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::{NvmeRequest, OPS};

    /// `OPS` and the `NvmeRequest` variants cannot drift: every name in
    /// `OPS` is a variant (a bare `{"op": name}` parses, or fails only
    /// for a missing field), and serde's list of expected variants is
    /// exactly `OPS`.
    #[test]
    fn ops_name_every_request_variant() {
        for op in OPS {
            if let Err(err) = serde_json::from_value::<NvmeRequest>(serde_json::json!({ "op": op }))
            {
                assert!(err.to_string().starts_with("missing field"), "{op}: {err}");
            }
        }
        let err = serde_json::from_value::<NvmeRequest>(serde_json::json!({ "op": "NO_SUCH_OP" }))
            .unwrap_err()
            .to_string();
        let expected: Vec<String> = OPS.iter().map(|op| format!("`{op}`")).collect();
        assert_eq!(
            err,
            format!(
                "unknown variant `NO_SUCH_OP`, expected one of {}",
                expected.join(", ")
            )
        );
    }
}
