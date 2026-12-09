//! The backend selection payload (the ADD_NAMESPACE control payload and
//! the config-file namespace backends); [`crate::control::server::build_backend`]
//! turns it into a live backend.

#![allow(missing_docs)] // schema: field names are the documented format

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Backend selection (the ADD_NAMESPACE control payload; config-file
/// namespaces are always file/bdev-backed, as in the kernel).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum BackendConfig {
    /// RAM-backed.
    Memory { size_mb: u64 },
    /// Discard writes, zero reads.
    Null { size_mb: u64 },
    /// O_DIRECT file or block device.
    File { path: PathBuf },
}
