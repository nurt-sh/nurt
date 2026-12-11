//! What a clause may still take of what a connector sends it: bytes and rows, spent by everything
//! the clause holds together, and given back by what it drops.

use std::sync::atomic::{AtomicUsize, Ordering};

/// Bytes and rows a clause may still take, all its takers together; a spend that asks for more
/// than is left of either leaves nothing of it.
#[derive(Debug)]
pub struct Allowance {
    bytes: AtomicUsize,
    rows: AtomicUsize,
    /// The bytes and rows it was made with, which nothing given back passes.
    made: (usize, usize),
}

impl Allowance {
    /// An allowance of `bytes` and `rows`.
    pub fn new(bytes: usize, rows: usize) -> Self {
        Self {
            bytes: AtomicUsize::new(bytes),
            rows: AtomicUsize::new(rows),
            made: (bytes, rows),
        }
    }

    /// Takes `bytes` and `rows`; whether that much of both was left.
    pub fn spend(&self, bytes: usize, rows: usize) -> bool {
        let bytes = take(&self.bytes, bytes);
        let rows = take(&self.rows, rows);
        bytes && rows
    }

    /// Gives back `bytes` and `rows` that a spend within what was left took, once what they were
    /// spent on is dropped: never more than the allowance was made with.
    pub fn refund(&self, bytes: usize, rows: usize) {
        give(&self.bytes, bytes, self.made.0);
        give(&self.rows, rows, self.made.1);
    }

    /// The bytes and rows left.
    #[cfg(test)]
    pub(crate) fn left(&self) -> (usize, usize) {
        (
            self.bytes.load(Ordering::SeqCst),
            self.rows.load(Ordering::SeqCst),
        )
    }
}

/// Takes `spent` from what `left` holds; whether that much was left, none being left after.
fn take(left: &AtomicUsize, spent: usize) -> bool {
    let took = left.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
        Some(left.saturating_sub(spent))
    });
    took.is_ok_and(|left| left >= spent)
}

/// Adds `given` to what `left` holds, up to `made`.
fn give(left: &AtomicUsize, given: usize, made: usize) {
    let before = left.update(Ordering::SeqCst, Ordering::SeqCst, |left| {
        left.saturating_add(given).min(made)
    });
    debug_assert!(
        before.saturating_add(given) <= made,
        "a refund of {given} beyond the {made} the allowance was made with, {before} left: a \
         bug here, giving back what no spend took, or giving it back twice"
    );
}

#[cfg(test)]
mod tests;
