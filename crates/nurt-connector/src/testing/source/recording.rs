//! One partition's read, recorded: what it pushed, split at its checkpoints.

#[cfg(test)]
mod tests;

use std::num::NonZeroUsize;

use super::json;
use crate::catalog::StreamSpec;
use crate::cost::push_charge;
use crate::cursor::Cursor;
use crate::sink::{PartitionFeed, PartitionSink, Push, SourceEvent, partition_channel};
use crate::source::{Partition, ReadRequest, Source};
use crate::testing::limits::{HELD_BYTES, HELD_EVENT_BYTES, HELD_ROWS, RENDERED_BYTES};
use crate::testing::{Allowance, Violation, bounded};

/// What one clause may still hold of what its reads send: bytes and rows, all it holds at once,
/// so neither the partitions nor the streams a source plans multiply it.
///
/// What a read sends is charged as it is [`Held`], and given back once that is dropped.
pub(in crate::testing) struct Budget {
    allowance: Allowance,
    /// The bytes it holds, which the rows it holds and the text its clause renders are in
    /// proportion to.
    held: usize,
}

/// How a certifier lets each clause hold more, as a clause left unobserved by what it holds says.
pub(in crate::testing) const HOLD_MORE: &str = "certify it with less data, or let each clause \
    hold more, as `certify_source_holding`, nurt-certify's `Target::holding` and `nurt certify \
    --holding` do";

impl Budget {
    /// A clause's budget: [`HELD_BYTES`] and [`HELD_ROWS`].
    pub(in crate::testing) fn new() -> Self {
        Self::holding(HELD_BYTES)
    }

    /// A budget of `held` bytes, and rows in proportion: [`HELD_ROWS`] for [`HELD_BYTES`].
    pub(in crate::testing) fn holding(held: usize) -> Self {
        Self {
            allowance: Allowance::new(held, scaled(HELD_ROWS, held)),
            held,
        }
    }

    /// Bytes of text the clause renders, or its reads expand to, to compare them: in proportion
    /// to what it holds, [`RENDERED_BYTES`] for [`HELD_BYTES`].
    pub(in crate::testing) fn rendered(&self) -> usize {
        scaled(RENDERED_BYTES, self.held)
    }

    /// Charges a push the clause holds, a JSON push for the records its text holds.
    async fn push(&self, push: &Push) -> Result<Charge, Violation> {
        let rows = match push {
            Push::Arrow(batch) | Push::Changes(batch) => batch.num_rows(),
            Push::Json(text) => json::counted(text).await?,
        };
        let bytes = push_charge(push);
        self.charge(usize::try_from(bytes).unwrap_or(usize::MAX), rows)
    }

    /// Charges a checkpoint's cursor the clause holds.
    fn cursor(&self, cursor: &Cursor) -> Result<Charge, Violation> {
        self.charge(cursor.bytes().len(), 0)
    }

    /// Charges an event of `bytes` and `rows`: what was charged, or a violation, of a clause not
    /// observed, once the source has sent more than the clause holds.
    fn charge(&self, bytes: usize, rows: usize) -> Result<Charge, Violation> {
        let bytes = bytes.saturating_add(HELD_EVENT_BYTES);
        let within = self.allowance.spend(bytes, rows);
        if within {
            Ok(Charge { bytes, rows })
        } else {
            let rows = scaled(HELD_ROWS, self.held);
            Err(Violation::unobserved(format_args!(
                "the source sends more than the {} bytes and {rows} rows a clause holds at once: \
                 {HOLD_MORE}",
                self.held
            )))
        }
    }
}

/// `limit`, a limit of a clause that holds [`HELD_BYTES`], for one that holds `held`: in
/// proportion, at most [`usize::MAX`].
fn scaled(limit: usize, held: usize) -> usize {
    let wide = |value: usize| u128::try_from(value).unwrap_or(u128::MAX);
    let scaled = wide(limit).saturating_mul(wide(held)) / wide(HELD_BYTES);
    usize::try_from(scaled).unwrap_or(usize::MAX)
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
/// Whatever holds what a read sent holds this beside it, and never lets what it holds be moved
/// out: a clause compares what it borrows of it, so the charge is given back only once nothing the
/// clause compares is held.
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
    pub(super) segments: Vec<Vec<Push>>,
    /// The checkpoint that sealed each segment.
    pub(super) checkpoints: Vec<Cursor>,
    /// Data after the last checkpoint.
    pub(super) tail: Vec<Push>,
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
    let (read, recording) = bounded(&what, async {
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
