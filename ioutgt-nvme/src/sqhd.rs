//! NVMe SQ-head flow control: the SQHD value reported in each CQE.
//!
//! One [`SqHead`] per connection, created where the transport builds its
//! queue and shared (as `Rc`) by the holders that complete commands. It is
//! `Cell`-based: no locks, no atomics on the IO path.

use std::cell::Cell;
use std::rc::Rc;

/// SQ-head counter for one queue.
#[derive(Debug)]
pub struct SqHead {
    head: Cell<u16>,
    sqsize: u16,
    disabled: bool,
}

impl SqHead {
    /// New counter for a queue of `sqsize` entries. `disabled` is the
    /// host's Connect `SQFLOW` opt-out: the head then always reports 0.
    /// A `sqsize` of 0 is treated as 1 (the head stays 0), so `advance`
    /// never divides by zero whatever a transport negotiated.
    pub fn new(sqsize: u16, disabled: bool) -> Rc<SqHead> {
        Rc::new(SqHead {
            head: Cell::new(0),
            sqsize: sqsize.max(1),
            disabled,
        })
    }

    /// Advance the head (call once per completion) and return the new
    /// value: circular modulo the negotiated queue size, as in nvmet;
    /// always 0 when flow control is disabled.
    pub fn advance(&self) -> u16 {
        if self.disabled {
            return 0;
        }
        let next = (self.head.get() + 1) % self.sqsize;
        self.head.set(next);
        next
    }

    /// Whether SQ flow control is disabled on this queue.
    pub fn disabled(&self) -> bool {
        self.disabled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraps_modulo_sqsize_and_zero_when_disabled() {
        let h = SqHead::new(4, false);
        assert_eq!(
            [
                h.advance(),
                h.advance(),
                h.advance(),
                h.advance(),
                h.advance()
            ],
            [1, 2, 3, 0, 1]
        );
        let d = SqHead::new(4, true);
        assert_eq!([d.advance(), d.advance()], [0, 0]);
        assert!(d.disabled() && !h.disabled());
    }

    #[test]
    fn zero_sqsize_does_not_divide_by_zero() {
        let h = SqHead::new(0, false);
        assert_eq!([h.advance(), h.advance()], [0, 0]);
    }
}
