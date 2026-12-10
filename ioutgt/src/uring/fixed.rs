//! RAII ownership of one io_uring fixed-buffer table slot.

use std::rc::Rc;

use crate::uring::reactor::Reactor;

/// A registered fixed-buffer slot on the registering thread's reactor,
/// released (kernel pin cleared, index returned to the free list) on drop.
///
/// Holds its own `Rc<Reactor>` like [`crate::uring::BufRing`]: `QueueRuntime::drop`
/// clears the thread-local reactor before the runtime's fields drop, so an
/// unregister routed through the thread-local would silently do nothing.
///
/// The index is valid only on the reactor that minted it; the guard is
/// `!Send` (it holds an `Rc`), so it can never reach another thread's ring.
///
/// [`FixedBuffer::leak`] is the teardown-timeout path, where the kernel may
/// still be using the pinned memory. Do not `mem::forget` the guard: that
/// would also leak its `Rc<Reactor>`, and with it the thread's whole ring.
pub struct FixedBuffer {
    reactor: Rc<Reactor>,
    idx: u16,
}

impl FixedBuffer {
    /// The fixed-buffer table index, for `READV_FIXED`/`WRITEV_FIXED`.
    pub fn index(&self) -> u16 {
        self.idx
    }

    /// Consume the guard WITHOUT unregistering: the kernel slot stays pinned
    /// and the index stays out of the free list, but the `Rc<Reactor>` is
    /// released. This is the teardown-timeout path; the registration lives
    /// until the ring closes when its thread exits.
    pub fn leak(self) {
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: `this` is never used or dropped again, so the `Rc` is read
        // out exactly once and dropped here; `Drop::drop` (the unregister) is
        // skipped by `ManuallyDrop`.
        drop(unsafe { std::ptr::read(&this.reactor) });
    }
}

impl Drop for FixedBuffer {
    fn drop(&mut self) {
        self.reactor.unregister_buffer(self.idx);
    }
}

/// Pin `ptr..ptr+len` as one fixed buffer on the current thread's reactor.
/// `Some` means `READV_FIXED`/`WRITEV_FIXED` are usable against it; `None`
/// means no live reactor, no kernel support, or a full table (fall back to
/// plain readv/writev; see [`crate::uring::fixed_buffers_supported`]).
///
/// # Safety
///
/// `ptr..ptr+len` must stay valid, unmoved and not freed until the guard is
/// dropped (and forever if the guard is [`FixedBuffer::leak`]ed), because the
/// kernel may DMA into it. All ops naming the index must have drained
/// before the guard is dropped.
pub(crate) unsafe fn register_fixed_buffer(ptr: *const u8, len: usize) -> Option<FixedBuffer> {
    let reactor = Reactor::current().ok()?;
    // SAFETY: the caller's contract is `register_buffer`'s: the range
    // outlives the guard, whose drop is the unregister.
    let idx = unsafe { reactor.register_buffer(ptr, len) }?;
    Some(FixedBuffer { reactor, idx })
}

/// Free slots left in the current thread's fixed-buffer table; 0 with no
/// reactor or no kernel support.
#[cfg(feature = "harness")]
pub(crate) fn fixed_buffers_free() -> usize {
    Reactor::current().map_or(0, |r| r.fixed_buffers_free())
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::register_fixed_buffer;
    use crate::uring::{QueueRuntime, RingConfig};

    // A `FixedBuffer` guard returns its table slot on drop: churn far past the
    // table size without leaking.
    #[test]
    fn fixed_buffer_guard_returns_slot_on_drop() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        rt.block_on(async {
            if !crate::uring::fixed_buffers_supported() {
                eprintln!("kernel lacks fixed buffers; skipping");
                return;
            }
            let buf = vec![0u8; 4096];
            let base = rt.reactor().fixed_buffers_free();
            for _ in 0..200 {
                // SAFETY: `buf` outlives the guard, which is dropped each iteration.
                let g = unsafe { register_fixed_buffer(buf.as_ptr(), buf.len()) }
                    .expect("slot available");
                drop(g);
            }
            assert_eq!(rt.reactor().fixed_buffers_free(), base);
        });
    }

    // `leak()` keeps the kernel slot pinned (index not returned) but releases the
    // guard's reactor reference, unlike `mem::forget`.
    #[test]
    fn leaked_fixed_buffer_keeps_slot_and_releases_reactor() {
        let rt = QueueRuntime::new(RingConfig::default()).unwrap();
        let reactor = Rc::clone(rt.reactor());
        rt.block_on(async {
            if !crate::uring::fixed_buffers_supported() {
                eprintln!("kernel lacks fixed buffers; skipping");
                return;
            }
            // Leaked on purpose: the registration must outlive the guard.
            let buf: &'static [u8] = Box::leak(vec![0u8; 4096].into_boxed_slice());
            let strong = Rc::strong_count(&reactor);
            let base = reactor.fixed_buffers_free();
            // SAFETY: `buf` is leaked, so it outlives the leaked registration.
            let g =
                unsafe { register_fixed_buffer(buf.as_ptr(), buf.len()) }.expect("slot available");
            assert_eq!(Rc::strong_count(&reactor), strong + 1);
            g.leak();
            assert_eq!(reactor.fixed_buffers_free(), base - 1);
            assert_eq!(Rc::strong_count(&reactor), strong);
        });
    }
}
