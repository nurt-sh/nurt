//! How a source is certified: what its certifier chooses, each with its default.

use std::time::Duration;

use super::limits::HELD_BYTES;

#[cfg(test)]
mod tests;

/// How a source is certified: the choices its certifier makes, each with its default.
///
/// ```
/// use nurt_connector::testing::{HELD_BYTES, SourceOptions};
///
/// // Ranges of up to 128 MiB of rows: each clause holds 256 MiB.
/// let options = SourceOptions::default().with_clause_memory(4 * HELD_BYTES);
/// assert_eq!(options.clause_memory(), 256 << 20);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceOptions {
    clause_memory: usize,
}

impl Default for SourceOptions {
    fn default() -> Self {
        Self {
            clause_memory: HELD_BYTES,
        }
    }
}

impl SourceOptions {
    /// These options, each source clause holding `bytes` of what the source sends at once rather
    /// than [`HELD_BYTES`], and every limit of the certification on what it holds in proportion.
    ///
    /// In proportion are:
    /// - the rows a clause holds;
    /// - the text it renders to compare;
    /// - what it reads in all, six times what it holds;
    /// - how long one read and one clause that reads may take, and, over the wire, the kill
    ///   clause, unless its bound is chosen: as many times as long as this is the default, so a
    ///   clause that holds more is not failed for taking longer to read it;
    /// - over the wire, what `K-SOURCE` loads and renders.
    ///
    /// A clause holds a partition's read and one read resumed from it, or planned again, and
    /// `S-PARTITION` the text of every row of a stream its two reads have not read alike so far.
    /// So a source needs more than the default where its largest partition is more than about
    /// half of [`HELD_BYTES`], a stream's rows render as more than about all of it, or the whole
    /// source, every stream together, is more than about one to 1.7 times it: what a clause reads
    /// in all is for the clause, across every stream, and `S-RESUME` reads a source about 3.5 to
    /// six times over, by where its checkpoints fall. A clause
    /// given less than a source sends is unobserved, never failed: with no bytes at all, every
    /// clause that reads is.
    ///
    /// Certifying holds up to about three times `bytes` at once. In process the most is
    /// `S-PARTITION`'s: a partition's read, `bytes`, and its tally, `bytes` of text and as many
    /// rows apart as a clause holds, `bytes / 64`, at about 72 bytes each. Over the wire it is
    /// `K-SOURCE`'s: two loads of `bytes` each, and the text they render, `bytes`.
    #[must_use]
    pub const fn with_clause_memory(mut self, bytes: usize) -> Self {
        self.clause_memory = bytes;
        self
    }

    /// The bytes each source clause holds at once of what the source sends.
    pub const fn clause_memory(&self) -> usize {
        self.clause_memory
    }

    /// `bound`, a time bound of a source's certification at the default clause memory, as many
    /// times over as this one is the default, rounded up, and never less.
    pub fn stretched(&self, bound: Duration) -> Duration {
        let times = self.clause_memory.div_ceil(HELD_BYTES).max(1);
        bound.saturating_mul(u32::try_from(times).unwrap_or(u32::MAX))
    }

    /// `limit`, a limit of a source's certification at the default clause memory, in proportion
    /// to this one: at most [`usize::MAX`].
    pub fn scaled(&self, limit: usize) -> usize {
        let wide = |value: usize| u128::try_from(value).unwrap_or(u128::MAX);
        let scaled = wide(limit).saturating_mul(wide(self.clause_memory)) / wide(HELD_BYTES);
        usize::try_from(scaled).unwrap_or(usize::MAX)
    }
}
