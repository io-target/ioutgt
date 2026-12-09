//! Newline-delimited JSON control API over a Unix domain socket.
//!
//! Runs on the control thread, never on the IO path. The server owns
//! the transport (one JSON object per line) and `GET_STATS`
//! aggregation; every other op is handed to the protocol's [`CtlOps`].

use std::sync::Arc;

use crate::backend::{AnyBackend, FileBackend, MemoryBackend, NullBackend};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::warn;

use crate::control::config::BackendConfig;

/// Control response (one JSON object per line).
#[derive(Debug, Serialize)]
pub struct Response {
    /// Whether the op succeeded.
    pub ok: bool,
    /// Failure description when `ok` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Op-specific payload.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl Response {
    /// A success reply carrying `data`.
    pub fn ok(data: Option<serde_json::Value>) -> Response {
        Response {
            ok: true,
            error: None,
            data,
        }
    }

    /// A failure reply carrying `message`.
    pub fn err(message: impl Into<String>) -> Response {
        Response {
            ok: false,
            error: Some(message.into()),
            data: None,
        }
    }
}

/// Fires one queue thread's stats request (a mailbox send); the
/// thread's JSON reply lands on the provided sender. The `bool` asks
/// the thread to zero its counters after the snapshot.
pub type StatsSource =
    Box<dyn Fn(bool, tokio::sync::oneshot::Sender<serde_json::Value>) + Send + Sync>;

/// The protocol's side of the control API: ops beyond `GET_STATS`.
pub trait CtlOps: Send + Sync + 'static {
    /// Handle a protocol op. `request` is the whole request object,
    /// `"op"` included. `None` = this protocol has no such op.
    fn handle(&self, op: &str, request: serde_json::Value) -> Option<Response>;
    /// Extra top-level fields merged into the GET_STATS reply. The keys
    /// `leaked_connections` and `threads` are the server's own: a field
    /// returned under either name is overwritten.
    fn stats_extra(&self) -> serde_json::Map<String, serde_json::Value>;
}

/// Shared state the API operates on.
pub struct CtlState {
    /// The protocol's ops.
    pub ops: Box<dyn CtlOps>,
    /// One per queue thread (admin first, then io threads), for
    /// GET_STATS aggregation.
    pub stats_sources: Vec<StatsSource>,
}

/// `GET_STATS` request fields (the `"op"` key is checked by the caller).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetStats {
    #[serde(rename = "op")]
    _op: String,
    /// Zero every counter after this snapshot (the reply still
    /// carries the pre-clear totals).
    #[serde(default)]
    clear: bool,
}

/// Serve the control API until the listener fails. Spawn on the control
/// thread's LocalSet.
pub async fn serve(listener: tokio::net::UnixListener, state: Arc<CtlState>) {
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(err) => {
                warn!("control accept failed: {err}");
                return;
            }
        };
        let state = Arc::clone(&state);
        tokio::task::spawn_local(async move {
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                let response = dispatch(&state, &line).await;
                let mut out = serde_json::to_string(&response).expect("serializable");
                out.push('\n');
                if write.write_all(out.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

async fn dispatch(state: &CtlState, line: &str) -> Response {
    let request: serde_json::Value = match serde_json::from_str(line) {
        Ok(value) => value,
        Err(err) => return Response::err(format!("bad request: {err}")),
    };
    let Some(op) = request
        .get("op")
        .and_then(|op| op.as_str())
        .map(str::to_owned)
    else {
        return Response::err("bad request: expected an object with a string \"op\"");
    };
    if op == "GET_STATS" {
        return match serde_json::from_value::<GetStats>(request) {
            Ok(GetStats { clear, .. }) => get_stats(state, clear).await,
            Err(err) => Response::err(format!("bad request: {err}")),
        };
    }
    state
        .ops
        .handle(&op, request)
        .unwrap_or_else(|| Response::err(format!("bad request: unknown op '{op}'")))
}

async fn get_stats(state: &CtlState, clear: bool) -> Response {
    // Per-queue/per-thread counters: ask each queue thread to
    // snapshot (and on `clear`, then zero) its own Cell
    // counters — a mailbox round trip per thread.
    let mut threads = Vec::with_capacity(state.stats_sources.len());
    for source in &state.stats_sources {
        let (tx, rx) = tokio::sync::oneshot::channel();
        source(clear, tx);
        // A wedged queue thread must not hang the control API.
        let reply = tokio::time::timeout(std::time::Duration::from_millis(500), rx).await;
        threads.push(match reply {
            Ok(Ok(value)) => value,
            _ => json!({ "error": "thread unresponsive" }),
        });
    }
    let mut data = state.ops.stats_extra();
    debug_assert!(
        !data.contains_key("leaked_connections") && !data.contains_key("threads"),
        "CtlOps::stats_extra returned a key GET_STATS reserves"
    );
    // Process-wide and never cleared: each leaked connection
    // still holds a connection slot.
    data.insert(
        "leaked_connections".into(),
        json!(crate::engine::permit::leaked_connections()),
    );
    data.insert("threads".into(), json!(threads));
    Response::ok(Some(serde_json::Value::Object(data)))
}

/// Build a backend from its config. Memory/null stores use 512 B blocks; a
/// file/bdev store advertises the LBA size probed from the device
/// (`FileBackend::open`). `ring_enabled` is the port's recv-ring state: a
/// `FileBackend` only gates
/// O_DIRECT on `statx` DIO alignment when the ring is on (it may then write
/// from 4-byte-aligned ring memory); with the ring off it keeps O_DIRECT
/// whenever the fd opened (writes come from page-aligned pool buffers).
pub fn build_backend(config: &BackendConfig, ring_enabled: bool) -> Result<AnyBackend, String> {
    const BLOCK_SHIFT: u8 = 9;
    Ok(match config {
        BackendConfig::Memory { size_mb } => {
            AnyBackend::Memory(MemoryBackend::new(size_mb << 20, BLOCK_SHIFT))
        }
        BackendConfig::Null { size_mb } => {
            AnyBackend::Null(NullBackend::new(size_mb << 20, BLOCK_SHIFT))
        }
        BackendConfig::File { path } => {
            let file = FileBackend::open(path, ring_enabled).map_err(|e| e.to_string())?;
            if !file.is_direct() {
                warn!(?path, "O_DIRECT unavailable; using buffered IO");
            }
            AnyBackend::File(file)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct Stub;

    impl CtlOps for Stub {
        fn handle(&self, op: &str, _request: Value) -> Option<Response> {
            (op == "PING").then(|| Response::ok(Some(json!({ "pong": true }))))
        }

        fn stats_extra(&self) -> serde_json::Map<String, Value> {
            let mut map = serde_json::Map::new();
            map.insert("extra".into(), json!(1));
            map
        }
    }

    fn sources(n: usize) -> Vec<StatsSource> {
        (0..n)
            .map(|i| -> StatsSource {
                Box::new(move |_clear, tx| {
                    let _ = tx.send(json!({ "thread": i }));
                })
            })
            .collect()
    }

    /// Run `lines` over one connection to a fresh server; return the replies.
    fn exchange(stats_sources: Vec<StatsSource>, lines: &[&str]) -> Vec<Value> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("ctl.sock");
            let listener = tokio::net::UnixListener::bind(&path).unwrap();
            let state = Arc::new(CtlState {
                ops: Box::new(Stub),
                stats_sources,
            });
            tokio::task::spawn_local(serve(listener, state));
            let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut reader = BufReader::new(read).lines();
            let mut replies = Vec::new();
            for line in lines {
                write.write_all(line.as_bytes()).await.unwrap();
                write.write_all(b"\n").await.unwrap();
                let reply = reader.next_line().await.unwrap().unwrap();
                replies.push(serde_json::from_str(&reply).unwrap());
            }
            replies
        })
    }

    #[test]
    fn protocol_op_is_dispatched() {
        let r = exchange(sources(0), &[r#"{"op":"PING"}"#]);
        assert_eq!(r[0]["ok"], true);
        assert_eq!(r[0]["data"]["pong"], true);
    }

    #[test]
    fn get_stats_merges_protocol_fields() {
        let r = exchange(sources(3), &[r#"{"op":"GET_STATS"}"#]);
        assert_eq!(r[0]["ok"], true);
        let data = r[0]["data"].as_object().unwrap();
        let keys: std::collections::BTreeSet<&str> = data.keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            std::collections::BTreeSet::from(["extra", "leaked_connections", "threads"])
        );
        assert_eq!(data["threads"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn bad_requests_keep_the_connection() {
        let r = exchange(
            sources(0),
            &[
                r#"{"op":"NOPE"}"#,
                r#"{"clear":true}"#,
                "[1,2]",
                "not json",
                r#"{"op":"GET_STATS","bogus":1}"#,
                r#"{"op":"PING"}"#,
            ],
        );
        assert_eq!(r[0]["ok"], false);
        assert_eq!(r[0]["error"], "bad request: unknown op 'NOPE'");
        for reply in &r[1..5] {
            assert_eq!(reply["ok"], false);
            assert!(
                reply["error"]
                    .as_str()
                    .unwrap()
                    .starts_with("bad request: ")
            );
        }
        assert_eq!(r[5]["ok"], true);
    }

    #[test]
    fn unresponsive_stats_source_reports_error() {
        let silent: StatsSource = Box::new(|_clear, tx| drop(tx));
        let r = exchange(vec![silent], &[r#"{"op":"GET_STATS"}"#]);
        assert_eq!(
            r[0]["data"]["threads"][0],
            json!({ "error": "thread unresponsive" })
        );
    }
}
