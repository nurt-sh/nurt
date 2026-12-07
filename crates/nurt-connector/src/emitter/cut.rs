//! Cuts a batch beyond a frame in the engine's process, as a served read's batch is cut on the
//! wire: each piece is the longest run of rows a frame admits, encoded and decoded again so that
//! it holds its own rows and nothing else, and the next is cut only once the last was taken.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use nurt_wire::{
    Cut, Decoder, Encoder, Limit, Limits, Problem, Refusal, Weigher, WireError, schema_held_bytes,
};

use crate::cost::dictionary_copies;
use crate::error::codes::{UNENCODABLE_BATCH, UNSENDABLE_TYPE};
use crate::error::{ConnectorError, ConnectorErrorKind, Result};

/// A batch beyond a frame, and the rows of it cut so far.
#[derive(Debug)]
pub(super) struct Pieces {
    /// The batch's schema, which every piece is given.
    schema: SchemaRef,
    /// Bytes: what every piece keeps alive beside its rows, which the frame its rows are cut to
    /// leaves out.
    shared: u64,
    /// Bytes: the frame each piece keeps within, its rows and what it shares.
    frame: u64,
    cut: Cut,
    encoder: Encoder,
    decoder: Decoder,
}

impl Pieces {
    /// `batch` to be cut within `limits`: each piece keeps alive no more than a frame, its rows
    /// beside what every piece shares, its schema and a copy of each of its dictionaries.
    ///
    /// Every row is checked first against what a frame leaves it, as a piece of it alone would
    /// be framed, so no row is refused once a piece has gone.
    ///
    /// # Errors
    ///
    /// The refusal of a row beyond a frame, as [`Pieces::next`] words it; the error of a schema
    /// the wire cannot carry, as one of a dictionary of dictionaries.
    pub(super) fn new(batch: RecordBatch, limits: &Limits) -> Result<Self> {
        let schema = batch.schema();
        let shared = schema_held_bytes(&schema).saturating_add(dictionary_copies(&batch));
        let frame = limits.frame_bytes;
        let limits = Limits {
            frame_bytes: limits.frame_bytes.saturating_sub(shared),
            // Each piece holds the dictionaries it names, as a whole batch would: no reader keeps
            // them beside it.
            dictionary_bytes: u64::MAX,
            ..*limits
        };
        framed_alone(&batch, &limits).map_err(|refusal| against(refusal, frame, shared))?;
        let mut encoder = Encoder::default();
        let message = encoder.schema(&schema).map_err(|error| failed(&error))?;
        let mut decoder = Decoder::new(limits);
        decoder.schema(&message).map_err(|error| failed(&error))?;
        Ok(Self {
            schema,
            shared,
            frame,
            cut: Cut::new(batch, limits),
            encoder,
            decoder,
        })
    }

    /// The batch's schema.
    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The next piece, in the batch's schema; none once every row is in one.
    ///
    /// # Errors
    ///
    /// The refusal of a dictionary no frame holds beside what every piece shares, which comes
    /// with the first piece, before any piece goes: against the frame, as [`against`] words it.
    /// The error of a batch the wire cannot carry. The cut is then done.
    pub(super) fn next(&mut self) -> Result<Option<RecordBatch>> {
        let frames = self.encoder.piece(&mut self.cut);
        let Some(frames) = frames.map_err(|error| self.failed(&error))? else {
            return Ok(None);
        };
        let mut piece = None;
        for frame in frames {
            // Held in an allocation of its own, as a receiver holds what arrives.
            let decoded = self.decoder.frame(&frame.aligned());
            piece = decoded.map_err(|error| self.failed(&error))?;
        }
        let piece = piece.ok_or_else(|| unencodable("its frames held no batch"))?;
        let piece = piece.with_schema(Arc::clone(&self.schema));
        piece.map(Some).map_err(|error| unencodable(&error))
    }

    /// `error` as [`failed`] has it, a refusal as [`against`] words it.
    fn failed(&self, error: &WireError) -> ConnectorError {
        match error {
            WireError::Refused(refusal) => against(*refusal, self.frame, self.shared),
            other => failed(other),
        }
    }
}

/// Checks each row of `batch` alone within `limits`, as the cut frames a piece of one row: its
/// values, the bytes its views name, and its bytes beside a frame's padding and header, which
/// bound the frame it would go in, so a row that passes is never refused as it is cut.
fn framed_alone(batch: &RecordBatch, limits: &Limits) -> std::result::Result<(), Refusal> {
    let mut weigher = Weigher::new(batch);
    let overhead = weigher.overhead();
    for row in 0..batch.num_rows() {
        weigher.begin();
        let weight = weigher.weigh_rows(row..row.saturating_add(1));
        Limits::admit(Limit::BatchValues, limits.batch_values, weight.values)?;
        Limits::admit(Limit::ViewBytes, limits.frame_bytes, weight.view_bytes)?;
        let bytes = weight.frame_bytes().saturating_add(overhead);
        Limits::admit(Limit::FrameBytes, limits.frame_bytes, bytes)?;
    }
    Ok(())
}

/// `refusal`, met cutting a batch to `frame` less the `shared` bytes every piece keeps beside
/// its rows, as a limit the source was given: the rows or values a frame holds as they are,
/// since the cut holds them to the source's own limits; any other, which the cut holds to what
/// is left of the frame, as the frame's bytes against the frame, counting what every piece
/// shares beside what was refused.
fn against(refusal: Refusal, frame: u64, shared: u64) -> ConnectorError {
    if matches!(refusal.field, Limit::BatchRows | Limit::BatchValues) {
        return ConnectorError::from(refusal);
    }
    ConnectorError::from(Refusal {
        field: Limit::FrameBytes,
        limit: frame,
        actual: refusal.actual.saturating_add(shared),
    })
}

/// `error`, cutting a batch in process, as the read fails with it: a limit's refusal as it is,
/// a type the wire cannot carry as unsupported, and anything else as the batch's own fault.
fn failed(error: &WireError) -> ConnectorError {
    match error {
        WireError::Refused(refusal) => ConnectorError::from(*refusal),
        WireError::Malformed {
            problem: Problem::DictionaryOfDictionaries,
            ..
        } => ConnectorError::new(ConnectorErrorKind::Unsupported, error.to_string())
            .with_code(UNSENDABLE_TYPE),
        other => unencodable(other),
    }
}

/// The error of a batch that cannot be cut, for `why`.
fn unencodable(why: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::internal(format!("a batch beyond a frame could not be cut: {why}"))
        .with_code(UNENCODABLE_BATCH)
}
