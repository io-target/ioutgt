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
/// All ops naming the index must have drained before the guard is dropped.
///
/// # Safety
///
/// `ptr..ptr+len` must stay valid, unmoved and not freed until the guard is
/// dropped (and forever if the guard is [`FixedBuffer::leak`]ed), because the
/// kernel may DMA into it.
pub unsafe fn register_fixed_buffer(ptr: *const u8, len: usize) -> Option<FixedBuffer> {
    let reactor = Reactor::current().ok()?;
    let idx = reactor.register_buffer(ptr, len)?;
    Some(FixedBuffer { reactor, idx })
}

/// Free slots left in the current thread's fixed-buffer table; 0 with no
/// reactor or no kernel support.
pub fn fixed_buffers_free() -> usize {
    Reactor::current().map_or(0, |r| r.fixed_buffers_free())
}
