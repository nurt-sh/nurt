//! `S-PARTITION`: a stream's planned partitions cover it exactly once, and those planned again
//! from where they stood cover what is left exactly once.
//!
//! The truth is one uninterrupted read of every partition the stream's first plan names. The
//! clause then reads each of those partitions to its first checkpoint, plans the stream again from
//! where they stood, as the engine does after a commit, and reads what that plan names from
//! there: the rows of the two reads must be the same, each as many times.
//!
//! Each read is rendered as it is read, and dropped: the clause holds one partition's read at a
//! time, and the text of the rows the two reads have not read alike so far, within the text and
//! the rows its clause memory allows. Rows it cannot compare leave the clause unobserved only
//! once every read and plan has run: a read or a plan that fails fails it first.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use super::json::Records;
use super::recording::{Budget, Held, Recording, record};
use super::{placed, starts};
use crate::catalog::{Catalog, StreamSpec};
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
    let mut tally = Tally::new(budget.rendered(), budget.rows(), budget.more());
    // Where the partitions stood, held until the clause ends.
    let mut kept = Held::new(budget);
    let mut stood = BTreeMap::new();
    let first_placed = placed(&first, &fresh);
    let _starts = starts(&first_placed, &fresh, budget)?;
    for (partition, cursor) in first_placed {
        let recording = record(source, (stream, &partition), cursor, budget).await?;
        let first_checkpoint = recording.checkpoints().first().cloned();
        tally.whole(&recording).await;
        drop(recording);
        if let Some(cursor) = first_checkpoint {
            kept.keep(&cursor)?;
            stood.insert(partition.id().clone(), PartitionState::Cursor(cursor));
        }
    }
    if stood.is_empty() {
        return Ok(Covered::Uncheckpointed);
    }
    let state = StreamState {
        phase: first.phase.or(fresh.phase),
        partitions: stood,
        ..StreamState::default()
    };
    let again = planned(source, stream, &state).await?;
    let again_placed = placed(&again, &state);
    let _again_starts = starts(&again_placed, &state, budget)?;
    for (partition, cursor) in again_placed {
        let recording = record(source, (stream, &partition), cursor, budget).await?;
        tally.add(recording.pushes(), Read::Again).await;
    }
    match tally.compared()? {
        None => Ok(Covered::Checked),
        Some((missing, extra)) => Err(Violation::from(format!(
            "stream {}: planned again from its first checkpoints, its partitions read {missing} \
             rows fewer and {extra} more than one read of the whole stream",
            stream.name()
        ))),
    }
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
fn unrendered(error: RenderError, more: &str) -> Violation {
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
///
/// It holds at most its rendering's limit of text and `rows` rows apart, each beside its text
/// about 72 bytes: a string's header, its count and its share of the map. Once rows cannot be
/// compared, it says why when asked, and counts nothing more.
struct Tally {
    counts: BTreeMap<String, isize>,
    rendering: Rendering,
    /// The rows it may still hold apart, of `rows`.
    room: usize,
    rows: usize,
    /// Why the rows read could not all be compared, once they could not.
    uncompared: Option<Violation>,
    /// What a clause left unobserved by what it renders tells its certifier.
    more: String,
}

impl Tally {
    /// No rows yet, within `rendered` bytes of text and `rows` rows apart; `more` says how to let
    /// a clause hold more.
    fn new(rendered: usize, rows: usize, more: String) -> Self {
        Self {
            counts: BTreeMap::new(),
            rendering: Rendering::new(rendered),
            room: rows,
            rows,
            uncompared: None,
            more,
        }
    }

    /// Counts the rows of `recording`, a partition read whole, and those of its first segment
    /// as read again too, where it checkpoints: a read planned again from its first checkpoint
    /// reads the rest.
    async fn whole(&mut self, recording: &Recording<'_>) {
        self.add(recording.pushes(), Read::Whole).await;
        let first = recording
            .segments()
            .first()
            .filter(|_| !recording.checkpoints().is_empty());
        self.add(first.into_iter().flatten(), Read::Again).await;
    }

    /// Counts each row of `pushes`, of `read`, rendered within the rendering's limit: a JSON row
    /// as its text, an Arrow row as each column's name and value.
    async fn add<'a>(&mut self, pushes: impl Iterator<Item = &'a Push>, read: Read) {
        for push in pushes {
            if self.uncompared.is_some() {
                return;
            }
            // Rows that cannot be compared leave the clause unobserved: they break nothing.
            let counted = match push {
                Push::Json(text) => self.json(text, read).await,
                Push::Arrow(batch) | Push::Changes(batch) => {
                    match self.rendering.rows(batch, |_| true).await {
                        Ok(rows) => rows.into_iter().try_for_each(|row| self.count(row, read)),
                        Err(error) => Err(unrendered(error, &self.more)),
                    }
                }
            };
            if let Err(violation) = counted {
                self.uncompared = Some(violation);
            }
            tokio::task::yield_now().await;
        }
    }

    /// Counts each row of `text`, a JSON push made canonical, of `read`: each record is its
    /// row's text, charged before it is kept.
    async fn json(&mut self, text: &[u8], read: Read) -> Result<(), Violation> {
        let mut yielded = 0;
        for record in Records::new(text) {
            let end = record.end;
            let row = String::from_utf8_lossy(&text[record]);
            let charged = self.rendering.charge(&row);
            charged.map_err(|error| unrendered(error, &self.more))?;
            self.count(row.into_owned(), read)?;
            if end - yielded >= YIELD_BYTES {
                yielded = end;
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    /// Counts `row`, rendered and charged to the rendering, once, of `read`: its text is kept only
    /// where no other text of it is, as one of the rows held apart, and given back once both
    /// reads have read it alike.
    fn count(&mut self, mut row: String, read: Read) -> Result<(), Violation> {
        let step = match read {
            Read::Whole => 1,
            Read::Again => -1,
        };
        match self.counts.entry(row) {
            Entry::Vacant(vacant) => {
                let Some(room) = self.room.checked_sub(1) else {
                    return Err(Violation::unobserved(format_args!(
                        "the rows read apart are more than the {} rows a comparison holds: {}",
                        self.rows, self.more
                    )));
                };
                self.room = room;
                row = vacant.into_key();
                row.shrink_to_fit();
                self.counts.insert(row, step);
            }
            Entry::Occupied(mut occupied) => {
                self.rendering.refund(occupied.key().len());
                *occupied.get_mut() += step;
                if *occupied.get() == 0 {
                    let (row, _) = occupied.remove_entry();
                    self.rendering.refund(row.len());
                    self.room += 1;
                }
            }
        }
        Ok(())
    }

    /// How many rows the reads planned again lack, and hold beyond the read of the whole stream,
    /// where they differ; why not, where the rows read could not all be compared.
    fn compared(self) -> Result<Option<(usize, usize)>, Violation> {
        if let Some(violation) = self.uncompared {
            return Err(violation);
        }
        // A row the read of the whole stream sent more times than the reads planned again is
        // missing from them, and one it sent fewer times extra; a row both sent alike is neither.
        let rows = |sign: fn(isize) -> bool| -> usize {
            let times = self.counts.values().filter(|times| sign(**times));
            times.map(|times| times.unsigned_abs()).sum()
        };
        let (missing, extra) = (rows(isize::is_positive), rows(isize::is_negative));
        Ok((missing + extra > 0).then_some((missing, extra)))
    }
}
