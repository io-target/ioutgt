//! Typed controller events: control-plane notifications that the harness
//! fans out to live controllers, each of which decides at delivery time
//! whether the event concerns it.

use std::sync::Arc;

/// An event addressed to the controllers of a port.
#[derive(Clone, Debug)]
pub enum CtrlEvent {
    /// A namespace was added to or removed from subsystem `subsys` (its
    /// NQN). Only that subsystem's I/O controllers are notified, as in
    /// kernel nvmet; discovery controllers are not.
    NsChanged {
        /// NQN of the edited subsystem.
        subsys: Arc<str>,
    },
}
