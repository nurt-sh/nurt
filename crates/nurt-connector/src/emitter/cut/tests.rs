use std::sync::Arc;

use arrow_array::{Array as _, RecordBatch};
use nurt_wire::Limits;

use super::Pieces;
use crate::cost::tests::{batch, built, every_type};

/// The pieces `batch` is cut into within `limits`.
fn cut(batch: RecordBatch, limits: &Limits) -> Vec<RecordBatch> {
    let mut pieces = Pieces::new(batch, limits).unwrap();
    let mut cut = Vec::new();
    while let Some(piece) = pieces.next().unwrap() {
        cut.push(piece);
    }
    cut
}

#[test]
fn every_layout_cut_in_process_keeps_its_rows_in_order_in_its_own_schema() {
    // Pieces of seven rows at most, whatever their bytes.
    let limits = Limits {
        batch_rows: 7,
        ..Limits::default()
    };
    let built = built()
        .into_iter()
        .map(|(name, column)| (name.to_owned(), column));
    let typed = every_type()
        .into_iter()
        .map(|column| (column.data_type().to_string(), column));
    let mut cuts = 0;
    for (name, column) in built.chain(typed) {
        let whole = batch(column);
        let rows = whole.num_rows();
        let sliced = whole.slice(rows.min(1), rows.saturating_sub(2));
        for given in [whole, sliced] {
            let pieces = cut(given.clone(), &limits);
            let mut at = 0;
            for piece in &pieces {
                assert!(
                    Arc::ptr_eq(piece.schema_ref(), given.schema_ref()),
                    "{name}"
                );
                assert_eq!(
                    *piece,
                    given.slice(at, piece.num_rows()),
                    "{name}, row {at}"
                );
                at += piece.num_rows();
            }
            assert_eq!(at, given.num_rows(), "{name}");
            cuts += usize::from(pieces.len() > 1);
        }
    }
    assert!(cuts > 30, "{cuts}");
}

#[test]
fn a_piece_holds_its_own_rows_and_nothing_of_the_buffers_they_were_cut_from() {
    // Three thousand rows of a buffer the batch shares with its source.
    let values: Vec<i64> = (0..100_000).collect();
    let source = arrow_array::Int64Array::from(values);
    let given = batch(Arc::new(source.slice(500, 3_000)));
    let limits = Limits {
        batch_rows: 1_000,
        ..Limits::default()
    };
    let pieces = cut(given, &limits);
    assert_eq!(pieces.len(), 3);
    for piece in pieces {
        let values = piece.column(0).get_buffer_memory_size();
        // A thousand values of eight bytes, and the padding of the allocation they arrived in.
        assert!(values < 8_000 + 128, "{values}");
    }
}
