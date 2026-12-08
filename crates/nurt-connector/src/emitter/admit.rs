//! Admits a batch a source pushes: one the engine holds as it is, within the limits a frame of it
//! would meet on the wire and within what it may keep alive, or else cut into pieces that are.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::{Array as _, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use nurt_wire::limits::{FRAME_BYTES, count};
use nurt_wire::{Limit, Limits, Refusal, Weigher, Weight, child_fields};

use super::cut::Pieces;
use crate::cost::{Allocations, spare};
use crate::error::Result;

/// Rows: how many are weighed between two checks of the limits.
const STRETCH: usize = 1024;

/// Bytes: the spare capacity a batch keeps whatever part of it that is, since giving back less
/// frees less than it costs.
const SPARE: u64 = 64 << 10;

/// A batch a source pushes, as it is to be held: whole, or cut a frame at a time.
#[derive(Debug)]
pub(super) enum Admitted {
    /// The batch, held as it is.
    Whole(RecordBatch),
    /// The batch, beyond a frame, cut into pieces as they are taken.
    Cut(Box<Pieces>),
}

impl Admitted {
    /// The batch's schema, which each of its pieces has.
    pub(super) fn schema(&self) -> &SchemaRef {
        match self {
            Self::Whole(batch) => batch.schema_ref(),
            Self::Cut(pieces) => pieces.schema(),
        }
    }
}

/// Checks `batch` against `limits`, those on a batch a source pushes, and answers it as it is
/// to be held.
///
/// Its rows, its columns and how deep they nest come first, whoever receives it. A batch held
/// `whole`, as the engine holds one pushed in its own process, is then weighed as the wire weighs
/// a frame holding its rows: its values, the bytes its views name and its bytes, each
/// dictionary's values weighed as the frame of their own they would go in. A batch whose spare
/// capacity is material then gives back that of every buffer it alone holds, as Arrow's
/// builders leave them. One within a frame by its weight and by the bytes it keeps alive, its
/// dictionaries among them, is held whole; any other is cut, as a served read's batch is cut as
/// it is sent.
///
/// # Errors
///
/// The first refusal found: of its rows, its columns or its depth, or of a dictionary beyond a
/// frame, which no cut divides; and the error of a batch the wire cannot carry, where it is cut.
pub(super) fn admit(batch: RecordBatch, whole: bool, limits: &Limits) -> Result<Admitted> {
    let rows = batch.num_rows();
    Limits::admit(Limit::BatchRows, limits.batch_rows, count(rows))?;
    columns(&batch.schema(), limits)?;
    if !whole {
        return Ok(Admitted::Whole(batch));
    }
    let mut weigher = Weigher::new(&batch);
    for dictionary in weigher.dictionaries() {
        within(&dictionary, limits)?;
    }
    weigher.begin();
    let mut weight = Weight::default();
    let mut framed = true;
    for start in (0..rows).step_by(STRETCH) {
        weight += weigher.weigh_rows(start..start.saturating_add(STRETCH));
        if within(&weight, limits).is_err() {
            framed = false;
            break;
        }
    }
    // The weigher shares buffers of the batch, which give back nothing while it does.
    drop(weigher);
    if !framed {
        // Its rows are copied into pieces, whatever capacity it keeps.
        return Ok(Admitted::Cut(Box::new(Pieces::new(batch, limits)?)));
    }
    let mut batch = batch;
    let mut held = Allocations::of(&batch).bytes();
    // Spare capacity is part of what is held: a batch holding no more than `SPARE` has none
    // material, and is not walked for it.
    if held > SPARE && material(spare(&batch), held) {
        batch = shrunk(batch);
        held = Allocations::of(&batch).bytes();
    }
    if held <= limits.frame_bytes {
        return Ok(Admitted::Whole(batch));
    }
    Ok(Admitted::Cut(Box::new(Pieces::new(batch, limits)?)))
}

/// Whether `spare` bytes of the `held` a batch keeps alive are worth giving back: more than
/// [`SPARE`], and more than a quarter of the rest.
fn material(spare: u64, held: u64) -> bool {
    spare > SPARE.max(held.saturating_sub(spare) / 4)
}

/// `batch` with the spare capacity of every buffer it alone holds given back; as it is where its
/// columns would not make a batch of its schema again.
fn shrunk(batch: RecordBatch) -> RecordBatch {
    let options = RecordBatchOptions::new()
        .with_match_field_names(false)
        .with_row_count(Some(batch.num_rows()));
    if remade(batch.schema(), batch.columns().to_vec(), &options).is_err() {
        return batch;
    }
    let (schema, mut columns, _) = batch.into_parts();
    for column in &mut columns {
        column.shrink_to_fit();
    }
    remade(schema, columns, &options)
        .expect("giving back capacity changes no column's type or rows")
}

/// The batch of `columns` in `schema`: checked against it, or, where `with_schema` widened their
/// types, made in their own types and given `schema` again.
fn remade(
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
    options: &RecordBatchOptions,
) -> Result<RecordBatch, ArrowError> {
    if let Ok(batch) =
        RecordBatch::try_new_with_options(Arc::clone(&schema), columns.clone(), options)
    {
        return Ok(batch);
    }
    let own: Vec<Field> = schema
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            field
                .as_ref()
                .clone()
                .with_data_type(column.data_type().clone())
        })
        .collect();
    let own = Schema::new_with_metadata(own, schema.metadata().clone());
    RecordBatch::try_new_with_options(Arc::new(own), columns, options)?.with_schema(schema)
}

/// Checks what a frame would hold, `weight`, against `limits`.
///
/// Its bytes are held to the most any frame holds, not to `limits`' frame: what a batch held
/// whole takes of whoever holds it is what it keeps alive, which is checked apart, and what its
/// rows become is lowered a piece at a time.
fn within(weight: &Weight, limits: &Limits) -> Result<(), Refusal> {
    Limits::admit(Limit::BatchValues, limits.batch_values, weight.values)?;
    Limits::admit(Limit::ViewBytes, FRAME_BYTES, weight.view_bytes)?;
    Limits::admit(Limit::BatchBytes, FRAME_BYTES, weight.frame_bytes())
}

/// Counts the columns of `schema`, nested ones too, and how deep they nest, a top-level column
/// being the first level; a type nested beyond the limit is not looked into.
fn columns(schema: &Schema, limits: &Limits) -> Result<(), Refusal> {
    let mut columns = 0_u64;
    let mut pending: Vec<(&Field, u64)> = schema
        .fields()
        .iter()
        .map(|field| (field.as_ref(), 1))
        .collect();
    while let Some((field, depth)) = pending.pop() {
        Limits::admit(Limit::NestingDepth, limits.nesting_depth, depth)?;
        columns += 1;
        Limits::admit(Limit::SchemaColumns, limits.schema_columns, columns)?;
        pending.extend(child_fields(field.data_type()).map(|child| (child, depth + 1)));
    }
    Ok(())
}
