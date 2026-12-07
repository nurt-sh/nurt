//! Cuts a batch beyond a frame in the engine's process, as a served read's batch is cut on the
//! wire: each piece is the longest run of rows a frame admits, encoded and decoded again so that
//! it holds its own rows and nothing else, and the next is cut only once the last was taken.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use nurt_wire::{
    Cut, Decoder, Encoder, Limit, Limits, Problem, Refusal, WireError, schema_held_bytes,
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
    /// # Errors
    ///
    /// The error of a schema the wire cannot carry, as one of a dictionary of dictionaries.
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
    /// The refusal of the limit one row, or a dictionary, is beyond, which no cut divides, a
    /// frame's bytes counting what every piece shares beside the row or the dictionary: so a
    /// dictionary is refused before any piece goes where it does not fit in a frame beside the
    /// schema and a copy of every dictionary, as where they take about half a frame. The error
    /// of a batch the wire cannot carry. The cut is then done.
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

    /// `error` as [`failed`] has it, a refusal of a frame's bytes, which the cut holds to what
    /// every piece leaves of it, counting what they share beside what was refused, against the
    /// frame itself.
    fn failed(&self, error: &WireError) -> ConnectorError {
        match error {
            WireError::Refused(refusal) if refusal.field == Limit::FrameBytes => {
                ConnectorError::from(Refusal {
                    limit: self.frame,
                    actual: refusal.actual.saturating_add(self.shared),
                    ..*refusal
                })
            }
            other => failed(other),
        }
    }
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
