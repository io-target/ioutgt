//! The pool arena's io_uring fixed-buffer registration.

use std::rc::Rc;

use crate::engine::pool::BufPool;
use crate::uring::FixedBuffer;

/// The data-buffer pool arena registered as one io_uring fixed buffer, so
/// disk IO from pooled slots can use `READV_FIXED`/`WRITEV_FIXED` (and the
/// send path's reserved arena shares the same index).
///
/// The release order is enforced by structure. [`Drop`] first clears the
/// pool's `buf_index`, so no new op can name the index; then `fixed` drops
/// (the kernel slot is unregistered); then `pool` drops, so the arena
/// memory cannot be freed before the unregister.
pub(in crate::queue) struct ArenaRegistration {
    fixed: FixedBuffer,
    pool: Rc<BufPool>,
}

impl ArenaRegistration {
    /// Register `pool`'s whole arena on the current thread's reactor and
    /// publish the index through [`BufPool::set_buf_index`]. `None` (and
    /// the pool stays unregistered) with no live reactor, no kernel
    /// support, or a full table; the caller can tell those apart with
    /// [`crate::uring::fixed_buffers_supported`].
    pub(in crate::queue) fn register(pool: &Rc<BufPool>) -> Option<ArenaRegistration> {
        let (ptr, len) = pool.arena();
        // SAFETY: the arena belongs to `pool`, whose `Rc` this registration
        // holds: the memory neither moves nor is freed while it lives.
        // `fixed` is declared before `pool`, so on drop the slot is
        // unregistered before the `Rc` can free the arena; on `leak` the
        // `Rc` is forgotten, so a leaked registration's arena is never
        // freed.
        let fixed = unsafe { crate::uring::register_fixed_buffer(ptr, len) }?;
        pool.set_buf_index(fixed.index());
        Some(ArenaRegistration {
            fixed,
            pool: Rc::clone(pool),
        })
    }

    /// The leak path, for when the kernel may still use the arena: keep the
    /// kernel slot pinned and the pool's `buf_index` set (no unregister,
    /// no `take_buf_index`), and forget the pool `Rc` so the arena is never
    /// freed. The guard's reactor reference is released
    /// ([`FixedBuffer::leak`]): forgetting the guard itself would leak the
    /// thread's whole ring.
    pub(in crate::queue) fn leak(self) {
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: `this` is never used or dropped again, so each field is
        // moved out exactly once, and `Drop` (`take_buf_index`) is skipped.
        let (fixed, pool) = unsafe { (std::ptr::read(&this.fixed), std::ptr::read(&this.pool)) };
        fixed.leak();
        std::mem::forget(pool);
    }
}

impl Drop for ArenaRegistration {
    fn drop(&mut self) {
        // Stop handing out the index before the slot is released (the
        // `fixed` field drops after this body runs).
        self.pool.take_buf_index();
    }
}
