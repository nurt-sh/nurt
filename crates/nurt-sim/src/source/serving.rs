//! What a simulated read serves next, where it checkpoints, as its stream's draw and the
//! operator leave its source, and what it ended on.

use std::ops::Range;

use futures_util::FutureExt as _;
use nurt_connector::{Checkpointing, ConnectorErrorKind, Emitter, Partition, ReadMode, Result};

use super::SimCursor;
use super::plans::PlannedRead;
use crate::workload::SimStream;
use crate::world::{World, ends};

/// What a read serves next: as which read, up to which of its partition's rows, and where it
/// checkpoints.
#[derive(Clone, Copy)]
pub(super) struct Serving<'a> {
    pub(super) reading: &'a PlannedRead<'a>,
    pub(super) available: usize,
    pub(super) marks: Marks,
}

/// Where a read checkpoints.
#[derive(Clone, Copy, Debug)]
pub(super) struct Marks {
    /// Whether after its last batch.
    pub(super) last: bool,
    /// Whether anywhere at all.
    pub(super) any: bool,
}

impl Marks {
    /// Where a read of `partition` of `stream`, the world's stream `index`, checkpoints: after its
    /// last batch where the stream does or its source was mended to; and where it does not,
    /// nowhere in an incremental read of a partition that never ends of a stream that checkpoints
    /// on demand.
    pub(super) fn of(
        stream: &SimStream,
        world: &World,
        index: usize,
        partition: &Partition,
    ) -> Self {
        let last = stream.final_checkpoint || world.mended(index);
        let incremental = stream.reads[world.phase()] == ReadMode::Incremental;
        let on_demand = stream.checkpointing == Checkpointing::OnDemand;
        Self {
            last,
            any: last || !(incremental && partition.is_unbounded() && on_demand),
        }
    }

    /// Whether a read may checkpoint before the row at `next` of its partition's `held` rows:
    /// after its last only where it checkpoints there.
    pub(super) fn at(self, next: usize, held: usize) -> bool {
        self.any && (self.last || next < held)
    }
}

/// The cursor at `next` of a source pressing as `world` says.
pub(super) fn at(world: &World, next: usize) -> SimCursor {
    SimCursor {
        next: next as u64,
        pad: "p".repeat(world.pressure().pad),
    }
}

/// Notes, in `world`, what the read `reading` of stream `stream` ended on, where it sent the rows
/// at the offsets `sent` (`ends::end`) and is the first phase's.
pub(super) fn ended(world: &World, stream: usize, reading: &PlannedRead<'_>, sent: Range<usize>) {
    if let Some(end) = ends::end(reading.checkpointed(), sent)
        && world.phase() == 0
    {
        world.ends.note(stream, end);
    }
}

/// What a read of `stream` that ended as `read` says: a source of heavy values answers the
/// engine's request to stop by ending its read, as one waiting on it does, which leaves the read's
/// end to refuse a batch `out` left part way pushed.
pub(super) fn stopped(
    stream: &SimStream,
    read: Result<()>,
    out: &Emitter<SimCursor>,
) -> Result<()> {
    match read {
        Err(error)
            if stream.heavy
                && error.kind() == ConnectorErrorKind::Stopped
                && out.stopped().now_or_never().is_some() =>
        {
            Ok(())
        }
        other => other,
    }
}
