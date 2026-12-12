use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::{BinaryViewBuilder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, Int64Array, ListArray, NullArray, RecordBatch, StructArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields};
use bytes::Bytes;
use nurt_testkit::cancel::{self, Ended};
use nurt_wire::Limits;
use nurt_wire::limits::{
    BATCH_ROWS, BATCH_VALUES, CURSOR_BYTES, FRAME_BYTES, JSON_PUSH_BYTES, MIN_CURSOR_BYTES,
    SCHEMA_COLUMNS,
};
use proptest::prelude::*;
use serde::Serialize;
use serde_json::Value;
use serde_json::value::RawValue;

use super::Emitter;
use crate::codes::LIMIT_EXCEEDED;
use crate::cost::Allocations;
use crate::cursor::Cursor;
use crate::error::{ConnectorErrorKind, LimitExceeded};
use crate::sink::{
    Admission, Headroom, PartitionFeed, Permit, Push, SourceEvent, admitted_partition_channel,
    partition_channel,
};
use crate::spec::BoxFuture;

#[derive(Serialize)]
struct Row {
    id: u32,
}

fn emitter() -> (Emitter<u64>, PartitionFeed) {
    let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    (Emitter::new(sink, 7, false), feed)
}

fn ids(values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(values)) as _)]).unwrap()
}

async fn drain<C: Serialize>(emitter: Emitter<C>, mut feed: PartitionFeed) -> Vec<SourceEvent> {
    drop(emitter);
    let mut events = Vec::new();
    while let Some(event) = feed.recv().await {
        events.push(event);
    }
    events
}

#[tokio::test]
async fn rows_become_one_push_of_a_json_line_each() {
    let (mut out, feed) = emitter();
    out.rows(&[Row { id: 1 }, Row { id: 2 }]).await.unwrap();
    out.rows::<Row>(&[]).await.unwrap();
    assert_eq!(
        drain(out, feed).await,
        vec![SourceEvent::Push(Push::Json(Bytes::from_static(
            b"{\"id\":1}\n{\"id\":2}\n"
        )))]
    );
}

#[tokio::test]
async fn rows_holding_raw_json_printed_over_lines_push_it_on_their_own_line() {
    #[derive(Serialize)]
    struct Document<'a> {
        id: u8,
        doc: &'a RawValue,
    }
    let printed = "{\n  \"a\": [1,\n2],\n  \"b\": \"x\\ny\"\n}";
    let raw = RawValue::from_string(printed.to_owned()).unwrap();
    let (mut out, feed) = emitter();
    let rows = [Document { id: 1, doc: &raw }, Document { id: 2, doc: &raw }];
    out.rows(&rows).await.unwrap();
    // Its line ends become spaces; the line end escaped in its string stays escaped.
    let row = |id: u8| format!(r#"{{"id":{id},"doc":{{   "a": [1, 2],   "b": "x\ny" }}}}"#);
    let lines = format!("{}\n{}\n", row(1), row(2));
    assert_eq!(
        drain(out, feed).await,
        vec![SourceEvent::Push(Push::Json(Bytes::from(lines)))]
    );
}

#[tokio::test]
async fn rows_holding_a_row_that_is_not_an_object_push_nothing_and_are_refused() {
    let refused: [&[&str]; 5] = [
        &[r#"[{"id":1},{"id":2}]"#],
        &["7"],
        &[r#""text""#],
        &["null"],
        &[r#"{"id":1}"#, "[1]"],
    ];
    for rows in refused {
        let rows: Vec<Box<RawValue>> = rows
            .iter()
            .map(|row| RawValue::from_string((*row).to_owned()).unwrap())
            .collect();
        let (mut out, feed) = emitter();
        let error = out.rows(&rows).await.unwrap_err();
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Data, Some("json_not_object")),
            "{rows:?}"
        );
        assert!(drain(out, feed).await.is_empty(), "{rows:?}");
    }
    let object = RawValue::from_string(r#"{"id":1}"#.to_owned()).unwrap();
    let (mut out, feed) = emitter();
    out.rows(&[object]).await.unwrap();
    assert_eq!(drain(out, feed).await.len(), 1);
}

/// A JSON object a few levels deep, its strings holding line ends, quotes and backslashes.
fn object() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        "[a\n\r\t\"\\\\ \u{e9}\u{2028}]{0,6}".prop_map(Value::from),
    ];
    let value = leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::btree_map("[a-c]", inner, 0..4)
                .prop_map(|fields| Value::Object(fields.into_iter().collect())),
        ]
    });
    prop::collection::btree_map("[a-d]", value, 0..4)
        .prop_map(|fields| Value::Object(fields.into_iter().collect()))
}

/// The value on each line of the push `rows` makes, whose last line must end too.
fn pushed_lines<T: Serialize>(rows: &[T]) -> Vec<Value> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let (mut out, feed) = emitter();
    runtime.block_on(out.rows(rows)).unwrap();
    let events = runtime.block_on(drain(out, feed));
    let [SourceEvent::Push(Push::Json(push))] = events.as_slice() else {
        panic!("rows make one JSON push: {events:?}");
    };
    let lines = push
        .strip_suffix(b"\n")
        .expect("the last row ends its line");
    lines
        .split(|byte| *byte == b'\n')
        .map(|line| serde_json::from_slice(line).expect("a line is one JSON value"))
        .collect()
}

proptest! {
    #[test]
    fn rows_are_pushed_one_record_a_line(rows in prop::collection::vec(object(), 1..6)) {
        prop_assert_eq!(&pushed_lines(&rows), &rows);
        let printed: Vec<Box<RawValue>> = rows
            .iter()
            .map(|row| RawValue::from_string(serde_json::to_string_pretty(row).unwrap()).unwrap())
            .collect();
        prop_assert_eq!(&pushed_lines(&printed), &rows);
    }
}

#[tokio::test]
async fn empty_batches_push_nothing() {
    let (mut out, feed) = emitter();
    out.batch(ids(vec![])).await.unwrap();
    out.batch(ids(vec![1])).await.unwrap();
    assert_eq!(
        drain(out, feed).await,
        vec![SourceEvent::Push(Push::Arrow(ids(vec![1])))]
    );
}

#[tokio::test]
async fn checkpoints_encode_the_cursor_and_answer_pending_barriers() {
    let (mut out, feed) = emitter();
    out.checkpoint(&5).await.unwrap();
    feed.request_checkpoint(1);
    assert!(out.checkpoint_due());
    out.checkpoint(&6).await.unwrap();
    assert!(!out.checkpoint_due());
    let events = drain(out, feed).await;
    assert_eq!(
        events,
        vec![
            SourceEvent::Checkpoint {
                cursor: Cursor::encode(7, &5u64).unwrap(),
                answers: None
            },
            SourceEvent::Checkpoint {
                cursor: Cursor::encode(7, &6u64).unwrap(),
                answers: Some(1)
            },
        ]
    );
}

#[tokio::test]
async fn replan_and_lag_signals_are_forwarded_with_their_headroom() {
    let (mut out, feed) = emitter();
    let headroom = Headroom {
        bytes: Some(1 << 30),
        time: Some(Duration::from_secs(3600)),
    };
    out.behind(12, headroom).await.unwrap();
    out.replan().await.unwrap();
    out.behind(0, Headroom::default()).await.unwrap();
    assert_eq!(
        drain(out, feed).await,
        vec![
            SourceEvent::Behind {
                records: 12,
                headroom
            },
            SourceEvent::Replan,
            SourceEvent::Behind {
                records: 0,
                headroom: Headroom::default()
            },
        ]
    );
}

#[tokio::test]
async fn json_over_the_limit_is_refused_before_it_is_sent() {
    let (mut out, feed) = emitter();
    let too_big = Bytes::from(vec![b' '; usize::try_from(JSON_PUSH_BYTES).unwrap() + 1]);
    let error = out.json(too_big).await.unwrap_err();
    assert_eq!(error.limit().unwrap().name, "json push bytes");
    assert!(drain(out, feed).await.is_empty());
}

#[tokio::test]
async fn emitting_after_a_stop_request_fails_with_stopped() {
    let (mut out, feed) = emitter();
    feed.stop();
    assert_eq!(
        out.rows(&[Row { id: 1 }]).await.unwrap_err().kind(),
        ConnectorErrorKind::Stopped
    );
}

#[tokio::test]
async fn a_json_push_exactly_at_the_limit_is_accepted() {
    let (mut out, _feed) = emitter();
    let at_limit = Bytes::from(vec![b' '; usize::try_from(JSON_PUSH_BYTES).unwrap()]);
    out.json(at_limit).await.unwrap();
}

#[tokio::test]
async fn batches_over_the_row_or_column_limit_are_refused() {
    let (mut out, feed) = emitter();
    let rows = usize::try_from(BATCH_ROWS).unwrap() + 1;
    let tall = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![0; rows])) as _)])
        .unwrap();
    assert_eq!(
        out.batch(tall).await.unwrap_err().limit().unwrap().name,
        "batch rows"
    );
    let columns = usize::try_from(SCHEMA_COLUMNS).unwrap() + 1;
    let wide = RecordBatch::try_from_iter((0..columns).map(|index| {
        (
            format!("c{index}"),
            Arc::new(Int64Array::from(vec![1])) as _,
        )
    }))
    .unwrap();
    assert_eq!(
        out.changes(wide).await.unwrap_err().limit().unwrap().name,
        "schema columns"
    );
    assert!(drain(out, feed).await.is_empty());
}

/// A batch of one column nested `levels` deep, a top-level column being the first level.
fn nested(levels: usize) -> RecordBatch {
    let mut inner: ArrayRef = Arc::new(Int64Array::from(vec![1_i64]));
    for _ in 1..levels {
        let fields = Fields::from(vec![Field::new("a", inner.data_type().clone(), true)]);
        inner = Arc::new(StructArray::new(fields, vec![inner], None));
    }
    RecordBatch::try_from_iter([("doc", inner)]).unwrap()
}

#[tokio::test]
async fn a_batch_nested_deeper_than_a_frame_may_be_is_refused() {
    let (mut out, feed) = emitter();
    out.batch(nested(64)).await.unwrap();
    // Deep enough to overflow the stack of anything that walked it a level a call.
    for levels in [65, 3_000] {
        let error = out.batch(nested(levels)).await.unwrap_err();
        assert_eq!(error.code(), Some("limit_exceeded"));
        assert_eq!(error.limit().unwrap().name, "nesting depth");
        let error = out.changes(nested(levels)).await.unwrap_err();
        assert_eq!(error.limit().unwrap().name, "nesting depth");
    }
    assert_eq!(drain(out, feed).await.len(), 1);
}

#[tokio::test]
async fn a_batch_of_more_values_than_a_frame_may_hold_is_refused() {
    let (mut out, feed) = emitter();
    // One row of two billion nulls takes no bytes.
    let items = 2_000_000_000_i32;
    let nulls = ListArray::new(
        Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(vec![0, items].into()),
        Arc::new(NullArray::new(usize::try_from(items).unwrap())),
        None,
    );
    let batch = RecordBatch::try_from_iter([("bomb", Arc::new(nulls) as ArrayRef)]).unwrap();
    let limit = out.batch(batch).await.unwrap_err().limit().unwrap();
    assert_eq!((limit.name, limit.limit), ("batch values", BATCH_VALUES));
    assert!(drain(out, feed).await.is_empty());
}

#[tokio::test]
async fn a_served_reads_batch_beyond_a_frame_is_sent_on_to_be_cut() {
    let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let mut out: Emitter<u64> = Emitter::new(sink.cut(), 7, false);
    // Three rows of a buffer beyond a frame keep all of it alive: the cut copies what they name.
    let bytes = usize::try_from(FRAME_BYTES).unwrap() + 1;
    let whole = arrow_array::UInt8Array::from(vec![0_u8; bytes]);
    let slice: ArrayRef = Arc::new(whole.slice(0, 3));
    let batch = RecordBatch::try_from_iter([("pinned", slice)]).unwrap();
    out.batch(batch).await.unwrap();
    assert_eq!(drain(out, feed).await.len(), 1);
}

/// A thousand rows from builders sized for a hundred thousand, as a source sizing its builders
/// for the most a batch may hold leaves them: far more capacity than data.
pub(super) fn grown() -> RecordBatch {
    let mut ids = Int64Builder::with_capacity(100_000);
    let mut names = StringBuilder::with_capacity(100_000, 1 << 20);
    for id in 0..1_000 {
        ids.append_value(id);
        names.append_value(format!("name {id}"));
    }
    let ids: ArrayRef = Arc::new(ids.finish());
    let names: ArrayRef = Arc::new(names.finish());
    RecordBatch::try_from_iter([("id", ids), ("name", names)]).unwrap()
}

/// An emitter whose pushes are held to frames of `frame_bytes`.
fn framed(frame_bytes: u64) -> (Emitter<u64>, PartitionFeed) {
    let limits = Limits {
        frame_bytes,
        ..Limits::default()
    };
    let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    (Emitter::new(sink.within(limits), 7, false), feed)
}

#[tokio::test]
async fn a_batch_its_builders_left_spare_capacity_is_pushed_holding_its_data_alone() {
    let frame_bytes = 1 << 20;
    assert!(Allocations::of(&grown()).bytes() > frame_bytes);
    let (mut out, feed) = framed(frame_bytes);
    out.batch(grown()).await.unwrap();
    let events = drain(out, feed).await;
    let [SourceEvent::Push(Push::Arrow(pushed))] = &events[..] else {
        panic!("one push of the batch: {events:?}");
    };
    assert_eq!(pushed, &grown());
    let held = Allocations::of(pushed).bytes();
    assert!(held <= frame_bytes, "{held}");
}

/// The batches of the pushes among `events`, in order.
fn pushed(events: &[SourceEvent]) -> Vec<&RecordBatch> {
    let pushes = events.iter().filter_map(|event| match event {
        SourceEvent::Push(Push::Arrow(batch) | Push::Changes(batch)) => Some(batch),
        _ => None,
    });
    pushes.collect()
}

/// Holds `pieces` to being `whole`'s rows in order, in its schema, each keeping alive no more than
/// `frame_bytes`.
fn assert_cut(pieces: &[&RecordBatch], whole: &RecordBatch, frame_bytes: u64) {
    let mut at = 0;
    for piece in pieces {
        assert_eq!(
            **piece,
            whole.slice(at, piece.num_rows()),
            "the piece at row {at}"
        );
        let held = Allocations::of(piece).bytes();
        assert!(
            held <= frame_bytes,
            "the piece at row {at} keeps {held} alive"
        );
        at += piece.num_rows();
    }
    assert_eq!(at, whole.num_rows(), "every row went");
}

#[tokio::test]
async fn a_batch_keeping_more_alive_than_a_frame_is_pushed_in_pieces_holding_their_rows_alone() {
    let (mut out, feed) = emitter();
    let bytes = usize::try_from(FRAME_BYTES).unwrap() + 1;
    // Three rows of a buffer the source keeps, which keep all of it alive.
    let whole = arrow_array::UInt8Array::from(vec![0_u8; bytes]);
    let slice: ArrayRef = Arc::new(whole.slice(0, 3));
    let pinned = RecordBatch::try_from_iter([("pinned", slice)]).unwrap();
    out.batch(pinned.clone()).await.unwrap();
    // Sixty-five views each naming a mebibyte: more bytes than a frame's views may name.
    let mut views = BinaryViewBuilder::new();
    let block = views.append_block(vec![7_u8; 1 << 20].into());
    for _ in 0..65 {
        views.try_append_view(block, 0, 1 << 20).unwrap();
    }
    let viewed = RecordBatch::try_from_iter([("views", Arc::new(views.finish()) as ArrayRef)]);
    let viewed = viewed.unwrap();
    out.batch(viewed.clone()).await.unwrap();
    let events = drain(out, feed).await;
    let pieces = pushed(&events);
    assert!(pieces.len() > 2, "{}", pieces.len());
    assert_cut(&pieces[..1], &pinned, FRAME_BYTES);
    assert_cut(&pieces[1..], &viewed, FRAME_BYTES);
}

#[tokio::test]
async fn a_batch_whose_data_passes_the_frame_is_pushed_in_pieces_each_within_it() {
    // The thousand rows' values and offsets take some twenty kilobytes.
    let frame_bytes = 16 << 10;
    let (mut out, feed) = framed(frame_bytes);
    out.batch(grown()).await.unwrap();
    out.changes(grown()).await.unwrap();
    let events = drain(out, feed).await;
    let arrow = events.iter().filter_map(|event| match event {
        SourceEvent::Push(Push::Arrow(batch)) => Some(batch),
        _ => None,
    });
    let changes = events.iter().filter_map(|event| match event {
        SourceEvent::Push(Push::Changes(batch)) => Some(batch),
        _ => None,
    });
    for pieces in [arrow.collect::<Vec<_>>(), changes.collect()] {
        assert!(pieces.len() > 1, "{}", pieces.len());
        assert_cut(&pieces, &grown(), frame_bytes);
    }
}

#[tokio::test]
async fn a_batch_whose_buffers_are_shared_is_pushed_in_pieces_of_their_own() {
    let frame_bytes = 1 << 20;
    let (mut out, feed) = framed(frame_bytes);
    let kept = grown();
    out.batch(kept.clone()).await.unwrap();
    let events = drain(out, feed).await;
    assert_cut(&pushed(&events), &kept, frame_bytes);
}

#[tokio::test]
async fn a_stop_asked_between_the_pieces_of_a_batch_answers_every_later_call_stopped() {
    let limits = Limits {
        frame_bytes: 64 << 10,
        ..Limits::default()
    };
    // Room for one piece, and nothing takes it.
    let (sink, feed) = partition_channel(NonZeroUsize::MIN);
    let mut out: Emitter<u64> = Emitter::new(sink.within(limits), 7, false);
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100_000));
    let batch = RecordBatch::try_from_iter([("n", ids)]).unwrap();
    let refused = {
        let pushing = out.batch(batch);
        tokio::pin!(pushing);
        // Polled once: its first piece goes, and its second waits for room.
        tokio::select! {
            biased;
            pushed = &mut pushing => panic!("the batch went whole: {pushed:?}"),
            () = std::future::ready(()) => {}
        }
        feed.stop();
        pushing.await.unwrap_err()
    };
    assert_eq!(refused.kind(), ConnectorErrorKind::Stopped);
    let after = out.checkpoint(&1).await.unwrap_err();
    assert_eq!(after.kind(), ConnectorErrorKind::Stopped);
    let rows = out
        .rows(&[serde_json::json!({ "n": 0 })])
        .await
        .unwrap_err();
    assert_eq!(rows.kind(), ConnectorErrorKind::Stopped);
}

#[tokio::test]
async fn a_row_beyond_a_frame_refuses_its_batch_before_any_piece_goes() {
    let frame_bytes = 64 << 10;
    let (mut out, feed) = framed(frame_bytes);
    let long = "x".repeat(100 << 10);
    let texts = arrow_array::StringArray::from(vec!["short", long.as_str(), "short"]);
    let batch = RecordBatch::try_from_iter([("text", Arc::new(texts) as ArrayRef)]).unwrap();
    let refused = out.batch(batch).await.unwrap_err();
    let limit = refused.limit().expect("a limit's refusal carries it");
    assert_eq!((limit.name, limit.limit), ("frame bytes", frame_bytes));
    // No row went, so the read may go on, as after a batch refused whole.
    out.checkpoint(&1).await.unwrap();
    assert!(pushed(&drain(out, feed).await).is_empty());
}

#[tokio::test]
async fn a_dictionary_beyond_what_a_reader_keeps_is_no_refusal_where_its_batch_is_cut() {
    let limits = Limits {
        frame_bytes: 256 << 10,
        dictionary_bytes: 1 << 10,
        ..Limits::default()
    };
    let (sink, feed) = partition_channel(NonZeroUsize::new(64).unwrap());
    let mut out: Emitter<u64> = Emitter::new(sink.within(limits), 7, false);
    let batch = keyed_and_wide();
    out.batch(batch.clone()).await.unwrap();
    let events = drain(out, feed).await;
    let pieces = pushed(&events);
    assert!(pieces.len() > 1, "{}", pieces.len());
    assert_cut(&pieces, &batch, limits.frame_bytes);
}

#[tokio::test]
async fn a_batch_to_be_cut_whose_dictionaries_take_half_a_frame_is_refused_against_the_frame() {
    let frame_bytes = 64 << 10;
    let (mut out, feed) = framed(frame_bytes);
    // Forty kilobytes of words each piece would keep, and a frame of its own for them within
    // what the pieces leave beside them: less than they take.
    let words: Vec<String> = (0..400).map(|word| format!("{word:0100}")).collect();
    let values: ArrayRef = Arc::new(arrow_array::StringArray::from(words));
    let keys = (0..20_000_i32).map(|row| row % 400);
    let keys = arrow_array::Int32Array::from_iter_values(keys);
    let keyed = arrow_array::DictionaryArray::try_new(keys, values).unwrap();
    let batch = RecordBatch::try_from_iter([("keyed", Arc::new(keyed) as ArrayRef)]).unwrap();
    let refused = out.batch(batch).await.unwrap_err();
    let limit = refused.limit().expect("a limit's refusal carries it");
    assert_eq!((limit.name, limit.limit), ("frame bytes", frame_bytes));
    // Refused before any piece went: the read goes on.
    out.checkpoint(&1).await.unwrap();
    assert!(pushed(&drain(out, feed).await).is_empty());
}

#[tokio::test]
async fn a_batch_to_be_cut_whose_dictionaries_each_fit_beside_the_rest_is_cut() {
    // Columns of keys into words of a hundred bytes, each going in a frame of its own well within
    // what the pieces leave beside them: two of their own; and three, then six, columns on one,
    // which each piece holds a copy of for each column, as the wire gives each its own.
    let cases = [
        (64 << 10, vec![(0, 120), (120, 120)]),
        (256 << 10, vec![(0, 200); 3]),
        (256 << 10, vec![(0, 100); 6]),
    ];
    for (frame_bytes, columns) in cases {
        let (mut out, feed) = framed(frame_bytes);
        let mut shared: Vec<((usize, usize), ArrayRef)> = Vec::new();
        let mut fields = Vec::new();
        for (index, (from, count)) in columns.iter().copied().enumerate() {
            let values = shared.iter().find(|(made, _)| *made == (from, count));
            let values = values.map_or_else(
                || {
                    let words = (from..from + count).map(|word| format!("{word:0100}"));
                    Arc::new(arrow_array::StringArray::from_iter_values(words)) as ArrayRef
                },
                |(_, values)| Arc::clone(values),
            );
            shared.push(((from, count), Arc::clone(&values)));
            let rows = (0..20_000_i32).map(|row| row % i32::try_from(count).unwrap());
            let keys = arrow_array::Int32Array::from_iter_values(rows);
            let keyed = arrow_array::DictionaryArray::try_new(keys, values).unwrap();
            fields.push((format!("keyed_{index}"), Arc::new(keyed) as ArrayRef));
        }
        let batch = RecordBatch::try_from_iter(fields).unwrap();
        out.batch(batch.clone()).await.unwrap();
        out.checkpoint(&1).await.unwrap();
        let events = drain(out, feed).await;
        let pieces = pushed(&events);
        assert!(pieces.len() > 1, "{}", pieces.len());
        assert_cut(&pieces, &batch, frame_bytes);
    }
}

#[tokio::test]
async fn a_dictionary_is_counted_as_its_copy_holds_it_not_as_its_builder_reserved_it() {
    let frame_bytes = 1 << 20;
    // A hundred short words in a builder that reserved a mebibyte for them.
    let mut words = StringBuilder::with_capacity(100, 1 << 20);
    for word in 0..100 {
        words.append_value(format!("w{word}"));
    }
    let values: ArrayRef = Arc::new(words.finish());
    let keys = (0..200_000_i32).map(|row| row % 100);
    let keyed = arrow_array::DictionaryArray::try_new(
        arrow_array::Int32Array::from_iter_values(keys),
        Arc::clone(&values),
    )
    .unwrap();
    let keyed = Arc::new(keyed) as ArrayRef;
    // The source keeps the values too, so their capacity is not given back: the batch is cut for
    // it alone, in one piece; and beside 1.6 MB of other rows, in several.
    let wide: ArrayRef = Arc::new(Int64Array::from_iter_values(0..200_000));
    let alone = RecordBatch::try_from_iter([("keyed", Arc::clone(&keyed))]).unwrap();
    let beside = RecordBatch::try_from_iter([("keyed", keyed), ("wide", wide)]).unwrap();
    for (batch, several) in [(alone, false), (beside, true)] {
        let (mut out, feed) = framed(frame_bytes);
        out.batch(batch.clone()).await.unwrap();
        let events = drain(out, feed).await;
        let pieces = pushed(&events);
        assert_eq!(pieces.len() > 1, several, "{}", pieces.len());
        assert_cut(&pieces, &batch, frame_bytes);
    }
    drop(values);
}

#[tokio::test]
async fn every_refusal_of_a_cut_names_a_limit_the_source_was_given() {
    let frame_bytes: u64 = 256 << 10;
    let words = |count: usize, bytes: usize| -> ArrayRef {
        let words = (0..count).map(|word| format!("{word:0bytes$}"));
        Arc::new(arrow_array::StringArray::from_iter_values(words))
    };
    let keyed = |values: &ArrayRef, count: i32| -> ArrayRef {
        let keys =
            arrow_array::Int32Array::from_iter_values((0..40_000_i32).map(|row| row % count));
        Arc::new(arrow_array::DictionaryArray::try_new(keys, Arc::clone(values)).unwrap())
    };
    // Seventy kilobytes of words three columns share; a dictionary of most of a frame; a row
    // beyond a frame among others.
    let shared = words(700, 100);
    let three = RecordBatch::try_from_iter(
        (0..3).map(|column| (format!("keyed_{column}"), keyed(&shared, 700))),
    )
    .unwrap();
    let most = words(2_000, 100);
    let one = RecordBatch::try_from_iter([("keyed", keyed(&most, 2_000))]).unwrap();
    let long = "x".repeat(300 << 10);
    let texts = (0..1_000).map(|row| if row == 500 { long.as_str() } else { "short" });
    let texts = arrow_array::StringArray::from_iter_values(texts);
    let row = RecordBatch::try_from_iter([("text", Arc::new(texts) as ArrayRef)]).unwrap();
    for (case, batch) in [("shared", three), ("most", one), ("row", row)] {
        let (mut out, feed) = framed(frame_bytes);
        let refused = out.batch(batch).await.unwrap_err();
        let limit = refused.limit().expect("a limit's refusal carries it");
        assert_eq!(
            (limit.name, limit.limit),
            ("frame bytes", frame_bytes),
            "{case}"
        );
        assert!(limit.actual > limit.limit, "{case}: {limit:?}");
        out.checkpoint(&1).await.unwrap();
        assert!(pushed(&drain(out, feed).await).is_empty(), "{case}");
    }
}

/// Two thousand rows of fifty columns of integers, beside one of keys naming ten kilobytes of
/// text in a dictionary: each piece cut from it keeps its schema and the dictionary alive.
fn keyed_and_wide() -> RecordBatch {
    const ROWS: usize = 2_000;
    let words: Vec<String> = (0..100).map(|word| format!("{word:0100}")).collect();
    let values: ArrayRef = Arc::new(arrow_array::StringArray::from(words));
    let keys = (0..ROWS).map(|row| i32::try_from(row % 100).unwrap());
    let keys = arrow_array::Int32Array::from_iter_values(keys);
    let keyed = arrow_array::DictionaryArray::try_new(keys, values).unwrap();
    let mut columns: Vec<(String, ArrayRef)> = vec![("keyed".to_owned(), Arc::new(keyed))];
    for column in 0..50_i64 {
        let values = (0..ROWS).map(|row| i64::try_from(row).unwrap() * column);
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
        columns.push((format!("column_{column}"), values));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Admits each event a while after it asks, within frames of its bytes.
struct Paced(u64);

impl Admission for Paced {
    fn admit(&self, _: &SourceEvent) -> BoxFuture<'_, crate::Result<Option<Permit>>> {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok(None)
        })
    }

    fn charge(&self, bytes: u64) -> crate::Result<Permit> {
        Ok(Box::new(bytes))
    }

    fn limits(&self) -> Limits {
        Limits {
            frame_bytes: self.0,
            ..Limits::default()
        }
    }
}

/// An emitter whose events are each admitted a while after they ask, and what receives them.
struct Cutting {
    out: Option<Emitter<u64>>,
    feed: PartitionFeed,
}

#[test]
fn a_batch_dropped_between_its_pieces_ends_the_read_and_one_dropped_before_any_does_not() {
    let frame_bytes = 16 << 10;
    for changes in [false, true] {
        let points = cancel::at_every_point(
            async || {
                let paced = Arc::new(Paced(frame_bytes));
                let channel = NonZeroUsize::new(64).unwrap();
                let (sink, feed) = admitted_partition_channel(channel, paced);
                Cutting {
                    out: Some(Emitter::new(sink, 7, false)),
                    feed,
                }
            },
            async |cutting: &mut Cutting| {
                let out = cutting.out.as_mut().expect("an emitter");
                if changes {
                    out.changes(grown()).await
                } else {
                    out.batch(grown()).await
                }
            },
            async |cutting: &mut Cutting, ended: Ended<crate::Result<()>>| {
                let mut out = cutting.out.take().expect("an emitter");
                let next = out.checkpoint(&1).await;
                drop(out);
                let mut events = Vec::new();
                while let Some(event) = cutting.feed.recv().await {
                    events.push(event);
                }
                let went = pushed(&events);
                match ended {
                    Ended::Returned(sent) => {
                        sent.expect("every piece goes");
                        assert_cut(&went, &grown(), frame_bytes);
                        next.expect("a checkpoint after the last piece goes");
                    }
                    Ended::Cancelled { at } if went.is_empty() => {
                        next.unwrap_or_else(|error| {
                            panic!("cut at wait {at}, before any piece: {error}")
                        });
                    }
                    Ended::Cancelled { at } => {
                        let kind = next.map_err(|error| error.kind());
                        assert_eq!(kind, Err(ConnectorErrorKind::Internal), "cut at wait {at}");
                    }
                }
            },
        );
        // A wait for each piece's admission.
        assert!(points > 1, "{points}");
    }
}

/// A row whose serialization fails.
struct Unserializable;

impl Serialize for Unserializable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("this row cannot be serialized"))
    }
}

#[tokio::test]
async fn rows_that_fail_to_serialize_are_a_data_error() {
    let (mut out, _feed) = emitter();
    let error = out.rows(&[Unserializable]).await.unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert!(error.to_string().contains("serializing rows"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn stopped_resolves_once_the_engine_asks_the_read_to_stop_or_goes() {
    let within = Duration::from_secs(1);
    let (out, feed) = emitter();
    let waiting = tokio::time::timeout(within, out.stopped()).await;
    assert!(waiting.is_err(), "nothing asked the read to stop yet");
    feed.stop();
    tokio::time::timeout(within, out.stopped())
        .await
        .expect("asked to stop");
    let (out, feed) = emitter();
    drop(feed);
    tokio::time::timeout(within, out.stopped())
        .await
        .expect("the engine went");
}

#[tokio::test]
async fn a_schema_whose_message_passes_the_schema_limit_is_refused_and_one_within_it_is_sent() {
    let batch = ids(vec![1, 2]);
    let message = u64::try_from(nurt_wire::schema_message_bytes(&batch.schema())).unwrap();
    assert!(message > 100, "{message}");
    for (limit, sent) in [(message - 1, false), (message, true), (message + 1, true)] {
        let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
        let limits = Limits {
            schema_bytes: limit,
            ..Limits::default()
        };
        let mut out = Emitter::<u64>::new(sink.within(limits), 7, false);
        let pushed = out.batch(batch.clone()).await;
        if sent {
            pushed.unwrap();
            assert_eq!(drain(out, feed).await.len(), 1);
        } else {
            let refused = pushed.unwrap_err().limit().unwrap();
            assert_eq!(
                (refused.name, refused.limit, refused.actual),
                ("schema bytes", limit, message)
            );
            assert!(drain(out, feed).await.is_empty());
        }
    }
}

#[tokio::test]
async fn a_schema_equal_to_the_last_ones_is_checked_once_and_one_differing_in_metadata_again() {
    let first = ids(vec![1]);
    let again = ids(vec![2]);
    assert!(!Arc::ptr_eq(&first.schema(), &again.schema()));
    let (mut out, _feed) = emitter();
    out.batch(first.clone()).await.unwrap();
    out.batch(again).await.unwrap();
    let kept = out.schema.clone().expect("a schema was checked");
    assert!(
        Arc::ptr_eq(&kept, &first.schema()),
        "an equal schema is not checked again"
    );
    let marked = first
        .schema()
        .as_ref()
        .clone()
        .with_metadata([("source".to_owned(), "a".to_owned())].into());
    let marked = first.clone().with_schema(Arc::new(marked)).unwrap();
    out.batch(marked.clone()).await.unwrap();
    let kept = out.schema.clone().expect("a schema was checked");
    assert!(
        Arc::ptr_eq(&kept, &marked.schema()),
        "a schema differing in its metadata is checked"
    );
}

#[cfg(feature = "wire")]
#[tokio::test]
async fn a_batch_too_wide_is_refused_as_schema_columns_in_process_and_on_the_wire() {
    let columns = usize::try_from(SCHEMA_COLUMNS).unwrap() + 1;
    let wide = RecordBatch::try_from_iter((0..columns).map(|index| {
        (
            format!("c{index}"),
            Arc::new(Int64Array::from(vec![1])) as _,
        )
    }))
    .unwrap();
    let (mut out, feed) = emitter();
    let refused = out.batch(wide.clone()).await.unwrap_err();
    assert_eq!(
        refused.limit().map(|limit| limit.name),
        Some("schema columns")
    );
    // A host's decoder refuses the same schema, arriving from a served source, by the same name.
    let message = nurt_wire::Encoder::default()
        .schema(&wide.schema())
        .unwrap();
    let decoded = nurt_wire::Decoder::new(Limits::default()).schema(&message);
    let Err(nurt_wire::WireError::Refused(refusal)) = decoded else {
        panic!("the decoder refuses the schema by a limit");
    };
    assert_eq!(refusal.field, nurt_wire::Limit::SchemaColumns);
    assert_eq!(
        crate::wire::frame_error(&nurt_wire::WireError::Refused(refusal))
            .limit()
            .map(|limit| limit.name),
        Some("schema columns")
    );
    assert!(drain(out, feed).await.is_empty());
}

#[tokio::test]
async fn a_batch_is_checked_and_pushed_without_the_columns_its_stream_excludes() {
    let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let wide =
        RecordBatch::try_from_iter([("id", Arc::clone(&id)), ("secret", Arc::clone(&id))]).unwrap();
    let limits = Limits {
        schema_columns: 1,
        ..Limits::default()
    };
    let exclusion = crate::Exclusion::new(["secret"]);
    let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let mut out = Emitter::<u64>::new(sink.within(limits).excluding(exclusion.clone()), 7, false);
    assert_eq!(out.excluded(), &exclusion);
    out.batch(wide.clone()).await.unwrap();
    out.changes(wide.clone()).await.unwrap();
    let narrow = wide.project(&[0]).unwrap();
    assert_eq!(
        drain(out, feed).await,
        [
            SourceEvent::Push(Push::Arrow(narrow.clone())),
            SourceEvent::Push(Push::Changes(narrow))
        ]
    );
    // Without the exclusion, its second column passes the limit.
    let (sink, _feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let mut out = Emitter::<u64>::new(sink.within(limits), 7, false);
    assert!(out.excluded().is_empty());
    let refused = out.batch(wide).await.unwrap_err().limit().unwrap();
    assert_eq!(refused.name, "schema columns");
}

#[test]
fn an_emitter_answers_the_limits_its_sink_holds_it_to() {
    let limits = Limits {
        json_push_bytes: 4096,
        nesting_depth: 9,
        ..Limits::default()
    };
    let (sink, _feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let emitter = Emitter::<u64>::new(sink.within(limits), 7, false);
    assert_eq!(emitter.limits().json_push_bytes, 4096);
    assert_eq!(emitter.limits().nesting_depth, 9);
}

/// An emitter of text cursors, whose checkpoints are held to cursors of `cursor_bytes`.
fn cursored<C: Serialize>(cursor_bytes: u64) -> (Emitter<C>, PartitionFeed) {
    let limits = Limits {
        cursor_bytes,
        ..Limits::default()
    };
    let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    (Emitter::new(sink.within(limits), 7, false), feed)
}

/// A text cursor whose JSON takes `bytes` bytes: its two quotes and an `x` for each other byte.
fn cursor_of(bytes: u64) -> String {
    "x".repeat(usize::try_from(bytes - 2).unwrap())
}

#[tokio::test]
async fn a_cursor_is_checked_as_its_checkpoint_is_at_the_read_s_limit_and_the_protocol_s() {
    // The read's own limit, and the protocol's where the read's is higher.
    for (limit, bound) in [
        (MIN_CURSOR_BYTES, MIN_CURSOR_BYTES),
        (u64::MAX, CURSOR_BYTES),
    ] {
        let (mut out, feed) = cursored::<String>(limit);
        let at = cursor_of(bound);
        assert!(out.check_cursor(&at).is_ok(), "{bound} bytes");
        out.checkpoint(&at).await.unwrap();
        let past = cursor_of(bound + 1);
        let checked = out.check_cursor(&past).unwrap_err();
        let refused = out.checkpoint(&past).await.unwrap_err();
        let exceeded = LimitExceeded::new("cursor bytes", bound, bound + 1);
        for error in [checked, refused] {
            assert_eq!(
                (error.kind(), error.code(), error.limit()),
                (
                    ConnectorErrorKind::Data,
                    Some(LIMIT_EXCEEDED),
                    Some(exceeded)
                ),
                "{error}"
            );
        }
        let events = drain(out, feed).await;
        assert_eq!(events.len(), 1, "only the checkpoint within the limit went");
    }
}

#[tokio::test]
async fn a_cursor_that_does_not_encode_is_checked_as_its_checkpoint_is() {
    let (mut out, _feed) = cursored::<Unserializable>(MIN_CURSOR_BYTES);
    let checked = out.check_cursor(&Unserializable).unwrap_err();
    let refused = out.checkpoint(&Unserializable).await.unwrap_err();
    assert_eq!(checked.kind(), ConnectorErrorKind::Internal);
    assert_eq!(
        (checked.kind(), checked.code(), checked.to_string()),
        (refused.kind(), refused.code(), refused.to_string())
    );
}

/// The length of each cursor `events` checkpoint at, in order.
fn checkpointed(events: &[SourceEvent]) -> Vec<usize> {
    events
        .iter()
        .map(|event| match event {
            SourceEvent::Checkpoint { cursor, .. } => cursor.bytes().len(),
            other => panic!("a checkpoint alone: {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn a_tried_checkpoint_goes_where_its_cursor_fits_and_is_passed_over_where_too_long() {
    let (mut out, feed) = cursored::<String>(MIN_CURSOR_BYTES);
    let within = cursor_of(MIN_CURSOR_BYTES);
    assert!(out.try_checkpoint(&within).await.unwrap(), "at the limit");
    let past = cursor_of(MIN_CURSOR_BYTES + 1);
    assert!(!out.try_checkpoint(&past).await.unwrap(), "one past it");
    assert!(
        out.try_checkpoint(&cursor_of(8)).await.unwrap(),
        "the read goes on"
    );
    let events = drain(out, feed).await;
    let limit = usize::try_from(MIN_CURSOR_BYTES).unwrap();
    assert_eq!(checkpointed(&events), [limit, 8]);
}

#[tokio::test]
async fn a_tried_checkpoint_is_refused_for_all_but_a_cursor_too_long() {
    let (mut out, _feed) = cursored::<Unserializable>(MIN_CURSOR_BYTES);
    let unencoded = out.try_checkpoint(&Unserializable).await.unwrap_err();
    assert_eq!(unencoded.kind(), ConnectorErrorKind::Internal);
    let (mut out, feed) = cursored::<String>(MIN_CURSOR_BYTES);
    out.torn = true;
    let torn = out.try_checkpoint(&cursor_of(8)).await.unwrap_err();
    assert_eq!(torn.kind(), ConnectorErrorKind::Internal);
    out.torn = false;
    feed.stop();
    let stopped = out.try_checkpoint(&cursor_of(8)).await.unwrap_err();
    assert_eq!(stopped.kind(), ConnectorErrorKind::Stopped);
}

proptest! {
    #[test]
    fn a_tried_checkpoint_goes_exactly_where_its_cursor_checks(
        limit in MIN_CURSOR_BYTES..MIN_CURSOR_BYTES + 64,
        bytes in MIN_CURSOR_BYTES - 32..MIN_CURSOR_BYTES + 96,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let (mut out, feed) = cursored::<String>(limit);
        let cursor = cursor_of(bytes);
        let checked = out.check_cursor(&cursor).is_ok();
        let went = runtime.block_on(out.try_checkpoint(&cursor)).unwrap();
        prop_assert_eq!(went, checked);
        let events = runtime.block_on(drain(out, feed));
        prop_assert_eq!(events.len(), usize::from(went));
    }

    #[test]
    fn a_cursor_checks_as_its_checkpoint_goes(
        limit in MIN_CURSOR_BYTES..MIN_CURSOR_BYTES + 64,
        bytes in MIN_CURSOR_BYTES - 32..MIN_CURSOR_BYTES + 96,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let (mut out, _feed) = cursored::<String>(limit);
        let cursor = cursor_of(bytes);
        let checked = out.check_cursor(&cursor).map_err(|error| error.limit());
        let went = runtime.block_on(out.checkpoint(&cursor)).map_err(|error| error.limit());
        prop_assert_eq!(checked, went);
        prop_assert_eq!(checked.is_ok(), bytes <= limit);
    }
}
