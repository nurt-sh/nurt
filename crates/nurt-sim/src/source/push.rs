//! What a simulated source pushes: its rows as Arrow batches, or as JSON.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_buffer::{Buffer, MutableBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field as ArrowField, Schema};
use bytes::Bytes;
use nurt_connector::{ConnectorErrorKind, Emitter, Result};
use nurt_testkit::drawn::json::text;
use nurt_testkit::drawn::{Encoding, Scalar, Shape, array, field};
use serde_json::value::RawValue;
use serde_json::{Value, json};

use super::{SimCursor, SimSource, SimStreamReader};
use crate::oracle::aside;
use crate::reached::Reach;
use crate::workload::{Row, SimStream};
use crate::world::Pressure;
use crate::{fat, heavy};

impl SimStreamReader {
    /// Pushes `rows` as one Arrow batch.
    ///
    /// A push holding two heavy values passes the engine's frame and goes in pieces. Where faults
    /// are on, the source now and then gives such a push up after a while, as one timing its
    /// pushes out does, and pushes the batch again, which is refused where some of its pieces went.
    pub(super) async fn push(
        &self,
        source: &SimSource,
        out: &mut Emitter<SimCursor>,
        rows: &[Row],
    ) -> Result<()> {
        let world = &source.world;
        let stream = self.stream(source);
        let pressure = world.pressure();
        // The ballast's allocation is held until the batch is pushed, so the engine charges it
        // whole.
        let made = || {
            aside(|| {
                let (batch, allocation) = batch(stream, rows, pressure);
                let held = world.pushes.hold(batch.get_array_memory_size());
                ((batch, allocation), held)
            })
        };
        let cut = stream.heavy && rows.iter().filter(|row| heavy::carried(row)).count() > 1;
        let patience = if cut { world.patience() } else { None };
        let ((batch, allocation), held) = made();
        let Some(patience) = patience else {
            out.batch(batch).await?;
            if cut {
                world.reach(Reach::Cut);
            }
            return Ok(());
        };
        let pushed = tokio::select! {
            biased;
            // A push that ends as the source runs out of patience is not given up.
            pushed = out.batch(batch) => Some(pushed),
            () = tokio::time::sleep(patience) => None,
        };
        drop((allocation, held));
        if let Some(pushed) = pushed {
            pushed?;
            world.reach(Reach::Cut);
            return Ok(());
        }
        let ((batch, _allocation), _held) = made();
        let again = out.batch(batch).await;
        if again
            .as_ref()
            .is_err_and(|error| error.kind() == ConnectorErrorKind::Internal)
        {
            world.reach(Reach::Torn);
        }
        again?;
        world.reach(Reach::Cut);
        Ok(())
    }
}

/// `rows` of `stream` as one batch: the base columns, the key of a merge stream, every drift
/// column present where the rows were delivered, the heavy values of a stream carrying them and
/// the excluded columns the source sends; for a sliced stream, a slice of a batch holding the
/// rows three times.
///
/// Its ids lie in an allocation of the `pressure`'s ballast where that is more than they take,
/// which the batch keeps alive. The allocation is returned beside it, for the source to hold until
/// the batch is pushed, as a source sharing a buffer does: the engine gives back the spare capacity
/// of a buffer a batch alone holds, and charges a shared one whole.
fn batch(stream: &SimStream, rows: &[Row], pressure: Pressure) -> (RecordBatch, Buffer) {
    if !stream.sliced {
        return whole(stream, rows, pressure);
    }
    let tripled: Vec<Row> = rows.iter().chain(rows).chain(rows).cloned().collect();
    let (batch, allocation) = whole(stream, &tripled, pressure);
    (batch.slice(rows.len(), rows.len()), allocation)
}

/// The heavy values of `rows`, each `bytes` long or null where a row carries none, in buffers
/// with twice the room the values take, as a builder sized too large leaves them, which the
/// batch alone holds.
fn heavy_values(rows: &[Row], bytes: usize) -> ArrayRef {
    let carried = rows.iter().filter(|row| heavy::carried(row)).count();
    let mut values = StringBuilder::with_capacity(rows.len(), carried * bytes * 2);
    for row in rows {
        if heavy::carried(row) {
            values.append_value(heavy::value(row, bytes));
        } else {
            values.append_null();
        }
    }
    Arc::new(values.finish())
}

/// `rows`' ids, in an allocation of `ballast` bytes at least, never written beyond the ids, and
/// the allocation.
fn ids(rows: &[Row], ballast: usize) -> (Int64Array, Buffer) {
    let mut buffer = MutableBuffer::with_capacity(ballast.max(rows.len() * 8));
    for row in rows {
        buffer.push(row.id);
    }
    let buffer = Buffer::from(buffer);
    let ids = Int64Array::new(ScalarBuffer::from(buffer.clone()), None);
    (ids, buffer)
}

fn whole(stream: &SimStream, rows: &[Row], pressure: Pressure) -> (RecordBatch, Buffer) {
    let column =
        |value: fn(&Row) -> i64| Arc::new(Int64Array::from_iter_values(rows.iter().map(value)));
    let base = |name: &str| ArrowField::new(name, DataType::Int64, false);
    let mut fields = vec![base("id"), base("partition"), base("offset"), base("value")];
    let (ids, allocation) = ids(rows, pressure.ballast);
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(ids),
        column(|row| row.partition),
        column(|row| row.offset),
        column(|row| row.value),
    ];
    let (partition, delivered) = rows.first().map_or((0, 0), |row| {
        (usize::try_from(row.partition).unwrap_or(0), row.delivered)
    });
    if stream.keys > 0 {
        let (field, array) = keys(stream, rows, partition, delivered);
        fields.push(field);
        columns.push(array);
    }
    if stream.keys > 0 && stream.composite {
        fields.push(ArrowField::new("tag", DataType::Utf8, false));
        let tags = rows.iter().map(|row| row.tag.clone().unwrap_or_default());
        columns.push(Arc::new(StringArray::from_iter_values(tags)));
    }
    for (index, drift) in stream.drift.iter().enumerate() {
        if let Some(shape) = &drift.shapes[partition][delivered] {
            let values: Vec<&Scalar> = rows
                .iter()
                .map(|row| row.extras[index].as_ref().unwrap_or(&Scalar::Null))
                .collect();
            let array = array(shape, &values);
            fields.push(field(&drift.name, shape, &array, true));
            columns.push(array);
        }
    }
    if stream.heavy {
        fields.push(ArrowField::new(heavy::COLUMN, DataType::Utf8, true));
        columns.push(heavy_values(rows, pressure.heavy));
    }
    for (index, excluded) in stream.sent_excluded().iter().enumerate() {
        let values: Vec<Scalar> = rows
            .iter()
            .map(|row| stream.excluded_value(index, row))
            .collect();
        let array = array(&excluded.shape, &values.iter().collect::<Vec<_>>());
        fields.push(field(&excluded.name, &excluded.shape, &array, true));
        columns.push(array);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let batch = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options);
    (
        batch.expect("equal-length columns make a batch"),
        allocation,
    )
}

/// The merge key of `rows` of `stream`, delivered in phase `delivered` of `partition`, as the type
/// the partition sends it as then, and its field.
fn keys(
    stream: &SimStream,
    rows: &[Row],
    partition: usize,
    delivered: usize,
) -> (ArrowField, ArrayRef) {
    let logical = stream.key_type(partition, delivered);
    let shape = Shape {
        logical: logical.clone(),
        encoding: Encoding::Plain,
        children: Vec::new(),
    };
    let keys: Vec<Scalar> = rows.iter().map(|row| row.key_value(logical)).collect();
    let array = array(&shape, &keys.iter().collect::<Vec<_>>());
    (field("key", &shape, &array, false), array)
}

/// `rows` of `stream` as a JSON push with the columns a batch of them has: a JSON array when
/// `array`, else JSON lines; where the stream has fat values and a row is spaced, `spaces` spaces
/// after them.
pub(crate) fn json_push(stream: &SimStream, rows: &[Row], array: bool, spaces: usize) -> Bytes {
    let objects = objects(stream, rows);
    let mut text = if array {
        format!("[{}]", objects.join(","))
    } else {
        objects.join("\n")
    };
    if stream.fat > 0 && rows.iter().any(fat::spaced) {
        text.extend(std::iter::repeat_n(' ', spaces));
    }
    Bytes::from(text)
}

/// `rows` of `stream` as JSON values with the columns a batch of them has, each an object as
/// [`json_push`] writes it, for a source to push as rows.
pub(crate) fn json_rows(stream: &SimStream, rows: &[Row]) -> Vec<Box<RawValue>> {
    objects(stream, rows)
        .into_iter()
        .map(|object| RawValue::from_string(object).expect("an object is JSON"))
        .collect()
}

/// Each of `rows` of `stream` as the text of a JSON object.
fn objects(stream: &SimStream, rows: &[Row]) -> Vec<String> {
    // Each object is written as text, so an integer beyond 64 bits pushes as the integer it is.
    let objects = rows.iter().map(|row| {
        let mut fields = vec![
            ("id", json!(row.id).to_string()),
            ("partition", json!(row.partition).to_string()),
            ("offset", json!(row.offset).to_string()),
            ("value", json!(row.value).to_string()),
        ];
        if stream.keys > 0 {
            fields.push(("key", json!(row.key.unwrap_or_default()).to_string()));
        }
        if let Some(tag) = &row.tag {
            fields.push(("tag", json!(tag).to_string()));
        }
        let partition = usize::try_from(row.partition).unwrap_or(0);
        for (drift, extra) in stream.drift.iter().zip(&row.extras) {
            let shape = drift.shapes[partition][row.delivered].as_ref();
            if let (Some(extra), Some(shape)) = (extra, shape) {
                fields.push((drift.name.as_str(), text(extra, &shape.logical)));
            }
        }
        if stream.fat > 0 && fat::carried(row) {
            fields.push((fat::COLUMN, fat::value(row, stream.fat)));
        }
        for (index, excluded) in stream.sent_excluded().iter().enumerate() {
            let value = stream.excluded_value(index, row);
            fields.push((
                excluded.name.as_str(),
                text(&value, &excluded.shape.logical),
            ));
        }
        let fields: Vec<String> = fields
            .iter()
            .map(|(name, value)| format!("{}:{value}", Value::from(*name)))
            .collect();
        format!("{{{}}}", fields.join(","))
    });
    objects.collect()
}
