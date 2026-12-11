//! `S-PARTITION`: a stream's planned partitions cover it exactly once, and those planned again
//! from where they stood cover what is left exactly once.
//!
//! The truth is one uninterrupted read of every partition the stream's first plan names. The
//! clause then reads each of those partitions to its first checkpoint, plans the stream again from
//! where they stood, as the engine does after a commit, and reads what that plan names from
//! there: the rows of the two reads must be the same, each as many times.
//!
//! Each read is rendered as it is read, and dropped: the clause holds one partition's read at a
//! time, and the text of the rows the two reads have not read alike so far.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use super::json::Records;
use super::placed;
use super::recording::{Budget, Held, Recording, record};
use crate::catalog::{Catalog, StreamSpec};
use crate::id::PartitionId;
use crate::sink::Push;
use crate::source::{Partition, PartitionPlan, Source};
use crate::state::{PartitionState, StreamState};
use crate::testing::limits::YIELD_BYTES;
use crate::testing::render::{RenderError, Rendering};
use crate::testing::{Inapplicable, Outcome, Violation, bounded_call, outcome};

/// `S-PARTITION` against every stream of `catalog` that it can check.
pub(super) async fn partitions_cover_exactly_once(
    source: &dyn Source,
    catalog: &Catalog,
    budget: &Budget,
) -> Outcome {
    let (mut checked, mut uncheckpointed) = (false, false);
    for stream in catalog.iter() {
        match covered(source, stream, budget).await {
            Ok(Covered::Checked) => checked = true,
            Ok(Covered::Uncheckpointed) => uncheckpointed = true,
            Ok(Covered::Unbounded) => {}
            Err(violation) => return outcome(Err(violation)),
        }
    }
    if checked {
        Outcome::Passed
    } else if uncheckpointed {
        Outcome::Unobserved("no stream's partitions checkpoint before their end".into())
    } else {
        Outcome::Inapplicable(Inapplicable::Unbounded)
    }
}

/// What checking a stream came to.
enum Covered {
    /// Its partitions cover it exactly once, however planned.
    Checked,
    /// It plans a partition that never ends, which no single read covers.
    Unbounded,
    /// None of its partitions checkpoints before its end, so nothing is planned again.
    Uncheckpointed,
}

/// Checks `stream`, where its partitions end and one checkpoints before its end.
async fn covered(
    source: &dyn Source,
    stream: &StreamSpec,
    budget: &Budget,
) -> Result<Covered, Violation> {
    let fresh = StreamState::default();
    let first = planned(source, stream, &fresh).await?;
    if first.partitions.iter().any(Partition::is_unbounded) {
        return Ok(Covered::Unbounded);
    }
    let mut rendering = Rendering::new(budget.rendered());
    let mut tally = Tally::new(budget.more());
    // Where the partitions stood, held until the clause ends.
    let mut kept = Held::new(budget);
    let counting = (&mut tally, &mut rendering);
    let stood = read_whole(source, (stream, &first), (budget, &mut kept), counting).await?;
    if stood.is_empty() {
        return Ok(Covered::Uncheckpointed);
    }
    let state = StreamState {
        phase: first.phase.or(fresh.phase),
        partitions: stood,
        ..StreamState::default()
    };
    let again = planned(source, stream, &state).await?;
    for (partition, cursor) in placed(&again, &state) {
        let recording = record(source, (stream, &partition), cursor, budget).await?;
        let read = pushes(&recording);
        tally.add(&mut rendering, read, Read::Again).await?;
    }
    match tally.difference() {
        None => Ok(Covered::Checked),
        Some((missing, extra)) => Err(Violation::from(format!(
            "stream {}: planned again from its first checkpoints, its partitions read {missing} \
             rows fewer and {extra} more than one read of the whole stream",
            stream.name()
        ))),
    }
}

/// Reads each partition of `first`, `stream`'s first plan, to its end, counting its rows into
/// `tally` within `rendering`: where its partitions stood after their first checkpoints, each
/// cursor charged to `kept`, none where none checkpoints.
///
/// Nothing is rendered of a stream until one of its partitions checkpoints, as a stream none of
/// whose do is not checked: those read before it are read whole again then, one at a time.
async fn read_whole(
    source: &dyn Source,
    (stream, first): (&StreamSpec, &PartitionPlan),
    (budget, kept): (&Budget, &mut Held<'_>),
    (tally, rendering): (&mut Tally, &mut Rendering),
) -> Result<BTreeMap<PartitionId, PartitionState>, Violation> {
    let mut stood = BTreeMap::new();
    let mut unrendered = Vec::new();
    for (partition, cursor) in placed(first, &StreamState::default()) {
        let recording = record(source, (stream, &partition), cursor.clone(), budget).await?;
        if let Some(cursor) = recording.checkpoints.first() {
            kept.cursor(cursor)?;
            let state = PartitionState::Cursor(cursor.clone());
            stood.insert(partition.id().clone(), state);
        }
        if stood.is_empty() {
            unrendered.push((partition, cursor));
            continue;
        }
        tally.whole(rendering, &recording).await?;
        drop(recording);
        // Planned again from no cursor, each is read again whole there too.
        for (partition, cursor) in unrendered.drain(..) {
            let read = record(source, (stream, &partition), cursor, budget).await?;
            tally.add(rendering, pushes(&read), Read::Whole).await?;
        }
    }
    Ok(stood)
}

/// Every push of `recording`, in order.
fn pushes<'a>(recording: &'a Recording<'_>) -> impl Iterator<Item = &'a Push> {
    recording.segments.iter().flatten().chain(&recording.tail)
}

async fn planned(
    source: &dyn Source,
    stream: &StreamSpec,
    state: &StreamState,
) -> Result<PartitionPlan, Violation> {
    let name = stream.name();
    bounded_call("plan", source.plan(name, state))
        .await
        .map_err(|violation| violation.of(format_args!("plan {name}")))
}

/// Why rows that cannot be rendered leave the clause unobserved: a column that does not render,
/// or more text than a comparison holds, which a clause that holds more renders.
fn uncompared(error: RenderError, more: &str) -> Violation {
    match error {
        RenderError::Beyond(_) => Violation::unobserved(format_args!("{error}: {more}")),
        RenderError::Unrendered { .. } => Violation::unobserved(error),
    }
}

/// Which read a row came from: a read of the whole stream, or the reads planned again from where
/// its partitions first stood, the first segment of each among them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    Whole,
    Again,
}

/// Rows, rendered alike however they were pushed, each with how many more times the read of the
/// whole stream read it than the reads planned again did: a row both have read as many times so
/// far is not kept, and the text it was rendered as is given back to the rendering.
#[derive(Default)]
struct Tally {
    counts: BTreeMap<String, isize>,
    /// What a clause left unobserved by what it renders tells its certifier.
    more: String,
}

impl Tally {
    /// No rows yet; `more` says how to let a clause render more.
    fn new(more: String) -> Self {
        Self {
            counts: BTreeMap::new(),
            more,
        }
    }

    /// Counts the rows of `recording`, a partition read whole, and those of its first segment
    /// as read again too, where it checkpoints: a read planned again from its first checkpoint
    /// reads the rest.
    async fn whole(
        &mut self,
        rendering: &mut Rendering,
        recording: &Recording<'_>,
    ) -> Result<(), Violation> {
        self.add(rendering, pushes(recording), Read::Whole).await?;
        let first = recording
            .segments
            .first()
            .filter(|_| !recording.checkpoints.is_empty());
        self.add(rendering, first.into_iter().flatten(), Read::Again)
            .await
    }

    /// Counts each row of `pushes`, of `read`, rendered within `rendering`'s limit: a JSON row
    /// as its text, an Arrow row as each column's name and value.
    async fn add<'a>(
        &mut self,
        rendering: &mut Rendering,
        pushes: impl Iterator<Item = &'a Push>,
        read: Read,
    ) -> Result<(), Violation> {
        for push in pushes {
            // Rows that cannot be compared leave the clause unobserved: they break nothing.
            match push {
                Push::Json(text) => self.json(rendering, text, read).await?,
                Push::Arrow(batch) | Push::Changes(batch) => {
                    let rows = rendering.rows(batch, |_| true).await;
                    let rows = rows.map_err(|error| uncompared(error, &self.more))?;
                    for row in rows {
                        self.count(rendering, row, read);
                    }
                }
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Counts each row of `text`, a JSON push made canonical, of `read`: each record is its
    /// row's text, charged before it is kept.
    async fn json(
        &mut self,
        rendering: &mut Rendering,
        text: &[u8],
        read: Read,
    ) -> Result<(), Violation> {
        let mut yielded = 0;
        for record in Records::new(text) {
            let end = record.end;
            let row = String::from_utf8_lossy(&text[record]);
            let charged = rendering.charge(&row);
            charged.map_err(|error| uncompared(error, &self.more))?;
            self.count(rendering, row.into_owned(), read);
            if end - yielded >= YIELD_BYTES {
                yielded = end;
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    /// Counts `row`, rendered and charged to `rendering`, once, of `read`: its text is kept only
    /// where no other text of it is, and given back once both reads have read it alike.
    fn count(&mut self, rendering: &mut Rendering, row: String, read: Read) {
        let step = match read {
            Read::Whole => 1,
            Read::Again => -1,
        };
        match self.counts.entry(row) {
            Entry::Vacant(vacant) => {
                vacant.insert(step);
            }
            Entry::Occupied(mut occupied) => {
                rendering.refund(occupied.key().len());
                *occupied.get_mut() += step;
                if *occupied.get() == 0 {
                    let (row, _) = occupied.remove_entry();
                    rendering.refund(row.len());
                }
            }
        }
    }

    /// How many rows the reads planned again lack, and hold beyond the read of the whole stream,
    /// where they differ.
    fn difference(&self) -> Option<(usize, usize)> {
        let (mut missing, mut extra) = (0, 0);
        for times in self.counts.values() {
            if *times > 0 {
                missing += times.unsigned_abs();
            } else {
                extra += times.unsigned_abs();
            }
        }
        (missing + extra > 0).then_some((missing, extra))
    }
}
