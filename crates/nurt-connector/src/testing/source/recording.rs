//! One partition's read, recorded: what it pushed, split at its checkpoints.

#[cfg(test)]
mod tests;

use std::num::NonZeroUsize;
use std::time::Duration;

use super::json;
use crate::catalog::StreamSpec;
use crate::cost::push_charge;
use crate::cursor::Cursor;
use crate::sink::{PartitionFeed, PartitionSink, Push, SourceEvent, partition_channel};
use crate::source::{Partition, ReadRequest, Source};
use crate::testing::limits::{
    CALL_TIMEOUT, CLAUSE_TIMEOUT, HELD_EVENT_BYTES, HELD_ROWS, READ_TIMES, RENDERED_BYTES,
};
use crate::testing::{Allowance, SourceOptions, Violation, bounded_by};

/// What one clause may still hold of what its reads send: bytes and rows, all it holds at once,
/// so neither the partitions nor the streams a source plans multiply it.
///
/// What a read sends is charged as it is [`Held`], and given back once that is dropped.
pub(in crate::testing) struct Budget {
    allowance: Allowance,
    /// What the clause may still read in all, [`READ_TIMES`] what it holds, never given back.
    read: Allowance,
    /// What the certifier chose, which the limits and the time bounds are in proportion to.
    options: SourceOptions,
    /// How the certifier lets each clause hold more, where it is certified.
    more: &'static str,
}

/// How a certifier in this process lets each clause hold more.
pub(in crate::testing) const MORE_IN_PROCESS: &str =
    "let each clause hold more, with `SourceOptions::with_clause_memory`";

/// How a certifier over the wire lets each clause hold more.
pub(in crate::testing) const MORE_OVER_THE_WIRE: &str = "let each clause hold more, with \
    `nurt certify --clause-memory`, nurt-certify's `Target::clause_memory` or Python's \
    `certify_source(clause_memory=...)`";

impl Budget {
    /// A clause's budget of the default options, in this process.
    #[cfg(test)]
    pub(in crate::testing) fn new() -> Self {
        Self::holding(SourceOptions::default(), MORE_IN_PROCESS)
    }

    /// A clause's budget as `options` choose: their clause memory, and rows in proportion,
    /// [`HELD_ROWS`] for the default; `more` says how a certifier lets a clause hold more.
    pub(in crate::testing) fn holding(options: SourceOptions, more: &'static str) -> Self {
        let (bytes, rows) = (options.clause_memory(), options.scaled(HELD_ROWS));
        let times = |limit: usize| limit.saturating_mul(READ_TIMES);
        Self {
            allowance: Allowance::new(bytes, rows),
            read: Allowance::new(times(bytes), times(rows)),
            options,
            more,
        }
    }

    /// Bytes of text the clause renders, or its reads expand to, to compare them: in proportion
    /// to what it holds, [`RENDERED_BYTES`] for the default.
    pub(in crate::testing) fn rendered(&self) -> usize {
        self.options.scaled(RENDERED_BYTES)
    }

    /// How long one of the clause's reads may take, in proportion to what it holds.
    pub(in crate::testing) fn read_time(&self) -> Duration {
        self.options.stretched(CALL_TIMEOUT)
    }

    /// How long the clause may take, its reads all together, in proportion to what it holds.
    pub(in crate::testing) fn clause_time(&self) -> Duration {
        self.options.stretched(CLAUSE_TIMEOUT)
    }

    /// Rows the clause holds at once, in proportion to its bytes: [`HELD_ROWS`] for the default.
    pub(in crate::testing) fn rows(&self) -> usize {
        self.options.scaled(HELD_ROWS)
    }

    /// What a clause left unobserved by what it holds tells its certifier: certify with less
    /// data, or let it hold more.
    pub(in crate::testing) fn more(&self) -> String {
        format!("certify it with less data, or {}", self.more)
    }

    /// Charges a push the clause holds, a JSON push for the records its text holds.
    async fn push(&self, push: &Push) -> Result<Charge, Violation> {
        let (bytes, rows) = measured(push).await?;
        self.charge(bytes, rows)
    }

    /// Charges a push the clause reads and holds none of, a JSON push for the records its text
    /// holds, to what it reads in all alone.
    pub(in crate::testing) async fn pass(&self, push: &Push) -> Result<(), Violation> {
        let (bytes, rows) = measured(push).await?;
        self.spend(bytes.saturating_add(HELD_EVENT_BYTES), rows)
    }

    /// Charges a checkpoint's cursor the clause holds.
    fn cursor(&self, cursor: &Cursor) -> Result<Charge, Violation> {
        self.charge(cursor.bytes().len(), 0)
    }

    /// Charges a cursor the clause keeps beyond its read, to what it holds alone: it was read
    /// once already.
    fn keep(&self, cursor: &Cursor) -> Result<Charge, Violation> {
        self.hold(cursor.bytes().len().saturating_add(HELD_EVENT_BYTES), 0)
    }

    /// Charges an event read of `bytes` and `rows`, to what the clause holds and what it reads
    /// in all: what was charged to the first, or a violation, of a clause not observed, once the
    /// source has sent more than either.
    fn charge(&self, bytes: usize, rows: usize) -> Result<Charge, Violation> {
        let bytes = bytes.saturating_add(HELD_EVENT_BYTES);
        let charge = self.hold(bytes, rows)?;
        self.spend(bytes, rows).inspect_err(|_| {
            // Not held after all: the read is stopped here.
            self.allowance.refund(charge.bytes, charge.rows);
        })?;
        Ok(charge)
    }

    /// Charges an event read of `bytes` and `rows` to what the clause reads in all, never given
    /// back: a violation, of a clause not observed, once the source has sent more.
    fn spend(&self, bytes: usize, rows: usize) -> Result<(), Violation> {
        if self.read.spend(bytes, rows) {
            return Ok(());
        }
        let times = |limit: usize| limit.saturating_mul(READ_TIMES);
        Err(Violation::unobserved(format_args!(
            "the source sends more than the {} and {} rows a clause reads in all, {READ_TIMES} \
             times what it holds at once: {}",
            Memory(times(self.options.clause_memory())),
            times(self.rows()),
            self.more()
        )))
    }

    /// Charges `bytes` and `rows` to what the clause holds at once.
    fn hold(&self, bytes: usize, rows: usize) -> Result<Charge, Violation> {
        if self.allowance.spend(bytes, rows) {
            return Ok(Charge { bytes, rows });
        }
        Err(Violation::unobserved(format_args!(
            "the source sends more than the {} and {} rows a clause holds at once: {}",
            Memory(self.options.clause_memory()),
            self.rows(),
            self.more()
        )))
    }
}

/// The bytes a push weighs in memory, and its rows: a JSON push's records, counted as its text is
/// read.
async fn measured(push: &Push) -> Result<(usize, usize), Violation> {
    let rows = match push {
        Push::Arrow(batch) | Push::Changes(batch) => batch.num_rows(),
        Push::Json(text) => json::counted(text).await?,
    };
    Ok((
        usize::try_from(push_charge(push)).unwrap_or(usize::MAX),
        rows,
    ))
}

/// Bytes as a certifier chooses them: whole mebibytes as such, any other count in bytes.
pub(in crate::testing) struct Memory(pub(in crate::testing) usize);

impl std::fmt::Display for Memory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const MEBIBYTE: usize = 1 << 20;
        match self.0 {
            bytes if bytes > 0 && bytes % MEBIBYTE == 0 => {
                write!(formatter, "{} MiB", bytes / MEBIBYTE)
            }
            1 => write!(formatter, "1 byte"),
            bytes => write!(formatter, "{bytes} bytes"),
        }
    }
}

/// Bytes and rows charged to a budget.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Charge {
    bytes: usize,
    rows: usize,
}

/// What a clause holds of a read, charged to its budget as it is held, and given back once this
/// is dropped.
///
/// Whatever holds what a read sent holds this beside it, in private fields read through accessors
/// that borrow, so nothing it holds is moved out and outlives the charge: a clause compares what
/// it borrows. A clone that outlives it, as a cursor a clause keeps, is charged where it is kept.
#[must_use]
pub(in crate::testing) struct Held<'a> {
    budget: &'a Budget,
    charged: Charge,
}

impl<'a> Held<'a> {
    /// Nothing held yet, of what is charged to `budget`.
    pub(in crate::testing) fn new(budget: &'a Budget) -> Self {
        Self {
            budget,
            charged: Charge::default(),
        }
    }

    /// Charges a push held, a JSON push for the records its text holds.
    async fn push(&mut self, push: &Push) -> Result<(), Violation> {
        let charge = self.budget.push(push).await?;
        self.add(charge);
        Ok(())
    }

    /// Charges a cursor a clause keeps beyond the read that sent it, once that read is dropped,
    /// to what the clause holds alone.
    pub(in crate::testing) fn keep(&mut self, cursor: &Cursor) -> Result<(), Violation> {
        let charge = self.budget.keep(cursor)?;
        self.add(charge);
        Ok(())
    }

    /// Charges a checkpoint's cursor held.
    pub(in crate::testing) fn cursor(&mut self, cursor: &Cursor) -> Result<(), Violation> {
        let charge = self.budget.cursor(cursor)?;
        self.add(charge);
        Ok(())
    }

    fn add(&mut self, charge: Charge) {
        self.charged = Charge {
            bytes: self.charged.bytes.saturating_add(charge.bytes),
            rows: self.charged.rows.saturating_add(charge.rows),
        };
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let Charge { bytes, rows } = self.charged;
        self.budget.allowance.refund(bytes, rows);
    }
}

/// Everything one partition read produced, split at checkpoints, charged to its clause's budget
/// until it is dropped.
pub(super) struct Recording<'a> {
    /// Data sealed by each checkpoint, in order.
    segments: Vec<Vec<Push>>,
    /// The checkpoint that sealed each segment.
    checkpoints: Vec<Cursor>,
    /// Data after the last checkpoint.
    tail: Vec<Push>,
    held: Held<'a>,
}

impl<'a> Recording<'a> {
    /// Nothing held yet, of what is charged to `budget`.
    fn new(budget: &'a Budget) -> Self {
        Self {
            segments: Vec::new(),
            checkpoints: Vec::new(),
            tail: Vec::new(),
            held: Held::new(budget),
        }
    }

    /// Data sealed by each checkpoint, in order.
    pub(super) fn segments(&self) -> &[Vec<Push>] {
        &self.segments
    }

    /// The checkpoint that sealed each segment.
    pub(super) fn checkpoints(&self) -> &[Cursor] {
        &self.checkpoints
    }

    /// Data after the last checkpoint.
    pub(super) fn tail(&self) -> &[Push] {
        &self.tail
    }

    /// Every push, in order.
    pub(super) fn pushes(&self) -> impl Iterator<Item = &Push> {
        self.segments.iter().flatten().chain(&self.tail)
    }

    /// Holds `event`, charged to the budget before it is held, or parsed.
    async fn hold(&mut self, event: SourceEvent) -> Result<(), Violation> {
        match event {
            SourceEvent::Push(push) => {
                self.held.push(&push).await?;
                if let Push::Changes(batch) = &push {
                    // The engine refuses a change batch it cannot read; so does the clause.
                    crate::change::validate_change_batch(batch)
                        .map_err(|error| Violation::from(format!("a change push: {error}")))?;
                }
                self.tail.push(normalize(push).await);
            }
            SourceEvent::Checkpoint { cursor, .. } => {
                self.held.cursor(&cursor)?;
                self.segments.push(std::mem::take(&mut self.tail));
                self.checkpoints.push(cursor);
            }
            SourceEvent::Replan | SourceEvent::Behind { .. } => {}
        }
        Ok(())
    }
}

/// What a read of `partition` of `stream` from `cursor` sends, held within `budget` until it is
/// dropped: a read that sends more is stopped, and what it sends after is dropped.
pub(super) async fn record<'a>(
    source: &dyn Source,
    read: (&StreamSpec, &Partition),
    cursor: Option<Cursor>,
    budget: &'a Budget,
) -> Result<Recording<'a>, Violation> {
    let channel = partition_channel(NonZeroUsize::new(64).expect("64 is non-zero"));
    record_watched(source, (read, cursor), channel, budget, |_, _| {}).await
}

/// What a read sends through `channel`, as [`record`] holds it, showing `watch` each event as
/// it is taken from the channel, before anything the read sends after it.
pub(super) async fn record_watched<'a>(
    source: &dyn Source,
    ((stream, partition), cursor): ((&StreamSpec, &Partition), Option<Cursor>),
    (sink, mut feed): (PartitionSink, PartitionFeed),
    budget: &'a Budget,
    mut watch: impl FnMut(&SourceEvent, &PartitionFeed),
) -> Result<Recording<'a>, Violation> {
    let request = ReadRequest::new(stream.name().clone(), partition.clone(), cursor);
    let collect = async {
        let mut recording = Recording::new(budget);
        while let Some(event) = feed.recv().await {
            watch(&event, &feed);
            if let Err(beyond) = recording.hold(event).await {
                feed.stop();
                while feed.recv().await.is_some() {}
                return Err(beyond);
            }
        }
        Ok(recording)
    };
    let what = format!("reading {} partition {}", stream.name(), partition.id());
    let (read, recording) = bounded_by(budget.read_time(), &what, async {
        tokio::join!(source.read(request, sink), collect)
    })
    .await?;
    // A read stopped for sending too much may end in an error of its own: the budget says why.
    let recording = recording?;
    read.map_err(|error| Violation::from(format!("{what}: {error}")))?;
    Ok(recording)
}

/// Rewrites a JSON push canonically, so equal rows compare equal whatever their formatting.
pub(in crate::testing) async fn normalize(push: Push) -> Push {
    match push {
        Push::Json(text) => Push::Json(json::canonical(&text).await),
        other => other,
    }
}
