//! A frame a batch is encoded in keeps alive its bytes and no room beside them, and a piece cut
//! from a batch and read back into an allocation of its own, as the engine cuts one in its
//! process, is held twice at most once encoded: its frame and the copy.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use nurt_wire::{Cut, Decoder, Encoder, IpcFrame, Limits};

use super::HEAP;

/// Bytes: the value the batch holds, off a 64-byte boundary, so the padding written after it
/// grows the frame's body past its length.
const VALUE: usize = (8 << 20) + 7;

/// Bytes: what a frame takes beside the value: its header, its offsets and their padding.
const BESIDE: usize = 64 << 10;

/// A batch of one row holding a string of [`VALUE`] bytes, in buffers built to their size.
fn batch() -> RecordBatch {
    let value = "7".repeat(VALUE).into_bytes();
    let values = StringArray::new(
        OffsetBuffer::from_lengths([VALUE]),
        Buffer::from(value),
        None,
    );
    let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(values) as ArrayRef])
        .expect("the column is of the schema's type")
}

/// Bytes: what `frames` carry, their headers and bodies.
fn carried(frames: &[IpcFrame]) -> usize {
    frames
        .iter()
        .map(|frame| frame.header.len() + frame.body.len())
        .sum()
}

#[test]
fn a_frame_keeps_alive_its_bytes_and_no_room_beside_them() {
    let batch = batch();
    let mut encoder = Encoder::default();
    encoder.schema(&batch.schema()).expect("the schema encodes");
    let before = HEAP.current_usage();
    let frames = encoder.batch(&batch).expect("the batch encodes");
    let held = HEAP.current_usage().saturating_sub(before);
    let bytes = carried(&frames);
    assert!(
        held <= bytes + BESIDE,
        "frames of {bytes} bytes keep {held} alive"
    );
}

#[test]
fn a_piece_cut_in_process_is_held_twice_at_most_once_encoded() {
    let batch = batch();
    let limits = Limits::default();
    let mut encoder = Encoder::default();
    let schema = encoder.schema(&batch.schema()).expect("the schema encodes");
    let mut decoder = Decoder::new(limits);
    decoder.schema(&schema).expect("the schema decodes");
    let mut cut = Cut::new(batch, limits);
    let before = HEAP.current_usage();
    let frames = encoder.piece(&mut cut).expect("the batch encodes");
    let frames = frames.expect("a batch of a row is one piece");
    // How Arrow's writer grows the frame as it writes is left out: from here, the frame is held.
    HEAP.reset_peak_usage();
    let mut piece = None;
    for frame in frames {
        piece = decoder
            .frame(&frame.aligned())
            .expect("the frame decodes")
            .or(piece);
    }
    let peak = HEAP.peak_usage().saturating_sub(before);
    let piece = piece.expect("the last frame is the piece");
    assert_eq!(piece.num_rows(), 1);
    assert!(
        peak <= 2 * (VALUE + BESIDE),
        "a piece of {VALUE} bytes held {peak} read back"
    );
}
