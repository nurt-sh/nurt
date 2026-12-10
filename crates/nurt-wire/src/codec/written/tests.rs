use std::io::Write as _;
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray};
use arrow_ipc::writer::{
    DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteContext, IpcWriteOptions,
    StreamWriter,
};
use arrow_schema::DataType;

use super::Written;
use crate::codec::{Encoder, IpcFrame};

/// A batch of a dictionary column of `words` and a column of their lengths.
fn batch(words: &[&str]) -> RecordBatch {
    let keys: DictionaryArray<Int32Type> = words.iter().copied().collect();
    let lengths =
        Int64Array::from_iter_values(words.iter().map(|word| i64::try_from(word.len()).unwrap()));
    let words: Vec<&str> = words.to_vec();
    let text = StringArray::from(words);
    RecordBatch::try_from_iter([
        ("word", Arc::new(keys) as ArrayRef),
        ("length", Arc::new(lengths) as ArrayRef),
        ("text", Arc::new(text) as ArrayRef),
    ])
    .unwrap()
}

/// Arrow's own encoding of `batches` in turn, each its dictionaries' messages and then its own.
fn arrows(batches: &[RecordBatch]) -> Vec<EncodedData> {
    let (generator, options) = (IpcDataGenerator {}, IpcWriteOptions::default());
    let mut tracker = DictionaryTracker::new(false);
    generator.schema_to_bytes_with_dictionary_tracker(&batches[0].schema(), &mut tracker, &options);
    let mut context = IpcWriteContext::default();
    let mut encoded = Vec::new();
    for batch in batches {
        let (dictionaries, own) = generator
            .encode(batch, &mut tracker, &options, &mut context)
            .unwrap();
        encoded.extend(dictionaries);
        encoded.push(own);
    }
    encoded
}

/// The frames the encoder cuts `batches` into, in turn.
fn cut(batches: &[RecordBatch]) -> Vec<IpcFrame> {
    let mut encoder = Encoder::default();
    encoder.schema(&batches[0].schema()).unwrap();
    batches
        .iter()
        .flat_map(|batch| encoder.batch(batch).unwrap())
        .collect()
}

#[test]
fn frames_cut_from_the_stream_hold_what_arrow_encodes_and_nothing_beside() {
    // The second batch's dictionary differs, so it is sent again before it.
    let batches = [
        batch(&["apple", "banana", "apple"]),
        batch(&["cherry", "date"]),
    ];
    let arrows = arrows(&batches);
    let frames = cut(&batches);
    assert_eq!(frames.len(), arrows.len());
    assert_eq!(frames.len(), 4, "two dictionaries and two batches");
    for (frame, arrow) in frames.iter().zip(&arrows) {
        assert_eq!(frame.header[..], arrow.ipc_message[..]);
        assert_eq!(frame.body[..], arrow.arrow_data[..]);
        // The body begins at the first multiple of 64 bytes past the header.
        let start = frame.header.len().next_multiple_of(64);
        assert_eq!(frame.allocation.len(), start + frame.body.len());
        assert_eq!(frame.allocation[..frame.header.len()], frame.header[..]);
        assert_eq!(frame.allocation[start..], frame.body[..]);
    }
}

#[test]
fn the_schema_message_is_the_one_arrow_encodes() {
    let batch = batch(&["apple"]);
    let mut tracker = DictionaryTracker::new(false);
    let arrow = IpcDataGenerator {}.schema_to_bytes_with_dictionary_tracker(
        &batch.schema(),
        &mut tracker,
        &IpcWriteOptions::default(),
    );
    let schema = Encoder::default().schema(&batch.schema()).unwrap();
    assert_eq!(schema[..], arrow.ipc_message[..]);
}

#[test]
fn a_message_of_no_body_is_a_frame_of_its_header_alone() {
    // A schema whose message ends off the alignment a body would begin at.
    let schema = (1..64)
        .map(|length| {
            let field = arrow_schema::Field::new("x".repeat(length), DataType::Int64, false);
            arrow_schema::Schema::new(vec![field])
        })
        .find(|schema| {
            let mut tracker = DictionaryTracker::new(false);
            let options = IpcWriteOptions::default();
            let encoded = IpcDataGenerator {}.schema_to_bytes_with_dictionary_tracker(
                schema,
                &mut tracker,
                &options,
            );
            !encoded.ipc_message.len().is_multiple_of(64)
        })
        .unwrap();
    let options = IpcWriteOptions::default();
    let mut writer =
        StreamWriter::try_new_with_options(Written::default(), &schema, options).unwrap();
    let frame = writer.get_mut().last().unwrap();
    assert!(frame.body.is_empty());
    assert!(frame.allocation.is_empty());
    assert!(!frame.header.len().is_multiple_of(64));
}

#[test]
fn an_opening_written_in_pieces_opens_its_message_as_one_written_whole() {
    let batch = batch(&["apple"]);
    let options = IpcWriteOptions::default();
    let mut tracker = DictionaryTracker::new(false);
    let encoded = IpcDataGenerator {}.schema_to_bytes_with_dictionary_tracker(
        &batch.schema(),
        &mut tracker,
        &options,
    );
    let header = encoded.ipc_message.clone();
    let mut stream = Vec::new();
    arrow_ipc::writer::write_message(&mut stream, encoded, &options).unwrap();
    let mut written = Written::default();
    // Half the opening, then its other half with the metadata after it, then the padding.
    written.write_all(&stream[..4]).unwrap();
    written.write_all(&stream[4..8 + header.len()]).unwrap();
    written.write_all(&stream[8 + header.len()..]).unwrap();
    let frame = written.last().unwrap();
    assert_eq!(frame.header[..], header[..]);
    assert!(frame.body.is_empty());
}

#[test]
fn a_message_that_does_not_open_with_the_continuation_marker_is_refused() {
    let mut written = Written::default();
    let refused = written.write(&[0, 0, 0, 0, 8, 0, 0, 0]).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
    let mut written = Written::default();
    let refused = written
        .write(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0])
        .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn metadata_that_is_no_message_is_refused() {
    let mut written = Written::default();
    written
        .write_all(&[0xff, 0xff, 0xff, 0xff, 8, 0, 0, 0])
        .unwrap();
    let refused = written.write(&[1; 8]).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn a_message_forgotten_part_way_leaves_the_next_one_whole() {
    let batches = [batch(&["apple", "banana"])];
    let whole = cut(&batches);
    let options = IpcWriteOptions::default();
    let mut writer =
        StreamWriter::try_new_with_options(Written::default(), &batches[0].schema(), options)
            .unwrap();
    assert!(writer.get_mut().last().is_some(), "the schema's message");
    writer
        .get_mut()
        .write_all(&[0xff, 0xff, 0xff, 0xff, 64, 0, 0, 0])
        .unwrap();
    writer.get_mut().forget();
    writer.write(&batches[0]).unwrap();
    assert_eq!(writer.get_mut().take(), whole);
}
