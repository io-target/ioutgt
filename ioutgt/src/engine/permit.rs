//! Connection-count accounting shared by every transport's accept path.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Connections leaked in this process (see [`leaked_connections`]).
static LEAKED_CONNECTIONS: AtomicUsize = AtomicUsize::new(0);

/// RAII guard for the active-connection counter: the count is
/// incremented by the acceptor before the permit is built, and
/// decremented here when the permit drops. A transport hands the permit
/// to the `queue` module's `Queue::shutdown` with the connection's other
/// resources, which drops it once the queue has drained cleanly; a
/// connection that fails before its queue starts drops it at once, and
/// one whose queue leaks never returns it. This is how the control
/// thread bounds concurrent connections (and thus total preallocated
/// queue memory) across queue threads.
pub struct ConnPermit(Arc<AtomicUsize>);

impl ConnPermit {
    /// Wrap an already-incremented counter; drop decrements it.
    pub fn new(counter: Arc<AtomicUsize>) -> Self {
        ConnPermit(counter)
    }

    /// Leak the permit with its connection: it is never returned, so the
    /// connection keeps its place in the active count until the process
    /// exits. Counted in [`leaked_connections`].
    pub fn leak(self) {
        record_leaked_connection();
        std::mem::forget(self);
    }
}

impl Drop for ConnPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Count one connection whose permit was leaked without
/// [`ConnPermit::leak`]: forgotten with the queue's other resources by
/// `Queue::shutdown`, which a transport learns from `Teardown::Leaked` (or
/// from a teardown future dropped before it finished).
pub fn record_leaked_connection() {
    LEAKED_CONNECTIONS.fetch_add(1, Ordering::Relaxed);
}

/// Connections leaked in this process so far, by any transport: each still
/// holds its permit, and so one of the target's connection slots, until
/// the process exits. Never reset.
pub fn leaked_connections() -> usize {
    LEAKED_CONNECTIONS.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drop_returns_the_slot() {
        let active = Arc::new(AtomicUsize::new(1));
        drop(ConnPermit::new(Arc::clone(&active)));
        assert_eq!(active.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn leak_keeps_the_slot_and_is_counted() {
        let active = Arc::new(AtomicUsize::new(1));
        let before = leaked_connections();
        ConnPermit::new(Arc::clone(&active)).leak();
        assert_eq!(active.load(Ordering::Relaxed), 1, "the slot stays taken");
        // Process-wide and monotonic: other tests may add to it, never
        // take away.
        assert!(leaked_connections() > before);
    }

    #[test]
    fn record_counts_a_permit_leaked_elsewhere() {
        let before = leaked_connections();
        record_leaked_connection();
        assert!(leaked_connections() > before);
    }
}
