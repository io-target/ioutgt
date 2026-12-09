//! NVMe-specific control-plane pieces, staged here while the harness
//! still builds the control state: the target-model config, the nvmetcli
//! config-file parser, and the NVMe control ops.

pub mod config;
pub mod ctl;
pub mod nvmet;
