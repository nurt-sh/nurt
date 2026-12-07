use std::sync::Arc;

use arrow_array::{Array as _, ArrayRef, DictionaryArray, Int32Array, RecordBatch};
use nurt_wire::Limits;

use super::Pieces;
use crate::cost::tests::{batch, built, every_type};
use crate::cost::{Allocations, dictionary_copies};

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

#[test]
fn every_type_of_values_two_fields_share_is_cut_into_pieces_within_the_frame() {
    let mut cuts = 0;
    for values in every_type().into_iter().filter(|values| !values.is_empty()) {
        let name = values.data_type().to_string();
        for values in [Arc::clone(&values), values.slice(1, values.len() - 1)] {
            let length = i32::try_from(values.len()).unwrap();
            let keyed = |values: &ArrayRef| -> Option<ArrayRef> {
                let keys = Int32Array::from_iter_values((0..4_000).map(|row| row % length.max(1)));
                let keyed = DictionaryArray::try_new(keys, Arc::clone(values)).ok()?;
                Some(Arc::new(keyed))
            };
            let (Some(left), Some(right)) = (keyed(&values), keyed(&values)) else {
                continue;
            };
            let given = RecordBatch::try_from_iter([("left", left), ("right", right)]).unwrap();
            // A frame each field's copy, room for one more, and a few hundred rows of keys fill.
            let frame_bytes = dictionary_copies(&given) * 3 / 2 + (4 << 10);
            let limits = Limits {
                frame_bytes,
                ..Limits::default()
            };
            let mut pieces = match Pieces::new(given.clone(), &limits) {
                Ok(pieces) => pieces,
                // A dictionary among a dictionary's values, which the wire does not send.
                Err(error) if error.code() == Some(crate::error::codes::UNSENDABLE_TYPE) => {
                    continue;
                }
                Err(error) => panic!("{name}: {error}"),
            };
            let mut at = 0;
            while let Some(piece) = pieces
                .next()
                .map_err(|error| format!("{name}: {error}"))
                .unwrap()
            {
                let held = Allocations::of(&piece).bytes();
                assert!(held <= frame_bytes, "{name}: {held} of {frame_bytes}");
                assert_eq!(piece, given.slice(at, piece.num_rows()), "{name}");
                at += piece.num_rows();
                cuts += 1;
            }
            assert_eq!(at, given.num_rows(), "{name}");
        }
    }
    assert!(cuts > 100, "{cuts}");
}

#[test]
fn every_type_s_row_the_check_admits_is_cut_unrefused() {
    for column in every_type().into_iter().filter(|column| !column.is_empty()) {
        let name = column.data_type().to_string();
        for row in [0, column.len() - 1] {
            let given = batch(column.slice(row, 1));
            // The least frame the check of each row admits it in.
            let mut weigher = nurt_wire::Weigher::new(&given);
            let weight = weigher.weigh_rows(0..1).frame_bytes() + weigher.overhead();
            let shared =
                nurt_wire::schema_held_bytes(given.schema_ref()) + dictionary_copies(&given);
            let limits = Limits {
                frame_bytes: shared + weight,
                ..Limits::default()
            };
            let mut pieces = Pieces::new(given.clone(), &limits).expect(&name);
            let piece = pieces
                .next()
                .map_err(|error| format!("{name}: {error}"))
                .unwrap();
            assert_eq!(piece, Some(given), "{name}");
        }
    }
}
