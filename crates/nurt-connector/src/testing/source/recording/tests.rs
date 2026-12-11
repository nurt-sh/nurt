use std::sync::Arc;

use arrow_array::builder::{ListViewBuilder, StringViewBuilder};
use arrow_array::types::{Int8Type, Int32Type, Int64Type, UInt16Type};
use arrow_array::{
    ArrayRef, BinaryArray, DictionaryArray, Int32Array, Int64Array, NullArray, RecordBatch,
    RunArray, StringArray,
};
use bytes::Bytes;
use nurt_wire::limits::MESSAGE_ROOM;

use super::{Budget, Held, MORE_IN_PROCESS, Memory, Recording};
use crate::cost::{Allocations, push_charge};
use crate::cursor::Cursor;
use crate::sink::{Push, SourceEvent};
use crate::testing::SourceOptions;
use crate::testing::limits::{HELD_BYTES, HELD_EVENT_BYTES, HELD_ROWS};

fn left(budget: &Budget) -> (usize, usize) {
    budget.allowance.left()
}

fn batch(column: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable([("column", column, true)]).unwrap()
}

/// Columns in every encoding: plain, views, list views, dictionaries, runs, and nulls.
fn encodings() -> Vec<ArrayRef> {
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["ann", "a longer name"]));
    let views = {
        let mut views = StringViewBuilder::new();
        views.append_value("a string longer than a view holds inline");
        views.append_value("short");
        Arc::new(views.finish()) as ArrayRef
    };
    let list_views = {
        let mut lists = ListViewBuilder::new(arrow_array::builder::Int64Builder::new());
        lists.append_value([Some(1), Some(2)]);
        lists.append_value([Some(3)]);
        Arc::new(lists.finish()) as ArrayRef
    };
    let dictionary = |keys: Vec<i8>| -> ArrayRef {
        Arc::new(DictionaryArray::<Int8Type>::try_new(keys.into(), Arc::clone(&texts)).unwrap())
    };
    let wide_keys: ArrayRef = Arc::new(
        DictionaryArray::<UInt16Type>::try_new(vec![1_u16; 100].into(), Arc::clone(&texts))
            .unwrap(),
    );
    let run = |ends: Vec<i32>| -> ArrayRef {
        let ends = Int32Array::from(ends);
        Arc::new(RunArray::<Int32Type>::try_new(&ends, &texts).unwrap())
    };
    let long_run: ArrayRef = {
        let ends = Int64Array::from(vec![1000_i64, 2000]);
        Arc::new(RunArray::<Int64Type>::try_new(&ends, &texts).unwrap())
    };
    vec![
        Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
        Arc::clone(&texts),
        views,
        list_views,
        dictionary(vec![0, 1, 1, 1]),
        wide_keys,
        run(vec![2, 5]),
        long_run,
        Arc::new(NullArray::new(1000)),
    ]
}

#[tokio::test]
async fn each_push_is_charged_its_bytes_its_rows_and_what_holds_it_whatever_its_encoding() {
    for column in encodings() {
        let kind = column.data_type().clone();
        let rows = column.len();
        let arrow = Push::Arrow(batch(Arc::clone(&column)));
        let changes = Push::Changes(batch(column));
        for push in [arrow, changes] {
            let budget = Budget::new();
            budget.push(&push).await.unwrap();
            let cost = push_charge(&push);
            let bytes = usize::try_from(cost).unwrap() + HELD_EVENT_BYTES;
            assert_eq!(
                left(&budget),
                (HELD_BYTES - bytes, HELD_ROWS - rows),
                "{kind}"
            );
        }
    }
    let budget = Budget::new();
    budget
        .push(&Push::Json(Bytes::from_static(b"[{\"a\":1}]")))
        .await
        .unwrap();
    // A JSON push is charged three bytes a byte of its text and a message's room, and a row
    // for each record its text holds.
    let json = 27 + usize::try_from(MESSAGE_ROOM).unwrap();
    assert_eq!(
        left(&budget),
        (HELD_BYTES - json - HELD_EVENT_BYTES, HELD_ROWS - 1)
    );
    budget.cursor(&Cursor::new(1, b"abc").unwrap()).unwrap();
    assert_eq!(
        left(&budget),
        (HELD_BYTES - json - 3 - 2 * HELD_EVENT_BYTES, HELD_ROWS - 1)
    );
}

#[tokio::test]
async fn a_clause_holds_up_to_its_rows_and_its_bytes_and_nothing_once_beyond_either() {
    let nulls = |rows: usize| Push::Arrow(batch(Arc::new(NullArray::new(rows))));
    let budget = Budget::new();
    budget.push(&nulls(HELD_ROWS - 1)).await.unwrap();
    budget.push(&nulls(1)).await.unwrap();
    budget.push(&nulls(0)).await.unwrap();
    assert!(budget.push(&nulls(1)).await.is_err());
    // Events of no bytes, empty cursors, are held as many as what holds them leaves room for.
    let budget = Budget::new();
    let cursor = Cursor::new(1, &[]).unwrap();
    for _ in 0..HELD_BYTES / HELD_EVENT_BYTES {
        budget.cursor(&cursor).unwrap();
    }
    let beyond = budget.cursor(&cursor).unwrap_err();
    assert!(beyond.unobserved, "a source that sends more broke nothing");
    // Beyond its bytes, a clause holds no push either, nor rows it had room for.
    assert!(budget.push(&nulls(1)).await.is_err());
    let budget = Budget::new();
    // Text charged three bytes a byte and a message's room, with what holds it, leaves a clause
    // less than a byte of text.
    let room = usize::try_from(MESSAGE_ROOM).unwrap();
    let third = Push::Json(Bytes::from(vec![
        b' ';
        (HELD_BYTES - HELD_EVENT_BYTES - room) / 3
    ]));
    budget.push(&third).await.unwrap();
    assert!(left(&budget).0 < 3, "{:?}", left(&budget));
    assert!(budget.cursor(&cursor).is_err());
}

#[tokio::test]
async fn a_push_is_charged_what_it_keeps_alive_not_what_it_expands_to() {
    // A value of 64 KiB named by every one of 1024 rows: 64 MiB once each row holds its own.
    let large = "x".repeat(1 << 16);
    let values = StringArray::from(vec![large.as_str()]);
    let keyed: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0; 1024]), Arc::new(values))
            .unwrap(),
    );
    let pushed = batch(keyed);
    // What it keeps alive, and its arrays: the dictionary's keys and its values.
    let held = usize::try_from(Allocations::of(&pushed).bytes() + 2 * 320).unwrap();
    let budget = Budget::new();
    budget.push(&Push::Arrow(pushed)).await.unwrap();
    assert_eq!(
        left(&budget),
        (HELD_BYTES - held - HELD_EVENT_BYTES, HELD_ROWS - 1024)
    );
}

#[tokio::test]
async fn a_recorded_change_push_that_is_invalid_fails_its_clause() {
    // The batch has no operation column, so the engine would refuse it.
    let batch =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    let budget = Budget::new();
    let mut recording = Recording::new(&budget);
    let error = recording
        .hold(SourceEvent::Push(Push::Changes(batch)))
        .await
        .unwrap_err();
    assert!(format!("{error:?}").contains("change batch"), "{error:?}");
}

#[tokio::test]
async fn a_recording_gives_back_what_it_was_charged_once_it_is_dropped() {
    let budget = Budget::new();
    let nulls = |rows: usize| Push::Arrow(batch(Arc::new(NullArray::new(rows))));
    let cursor = Cursor::new(1, b"abc").unwrap();
    let mut recording = Recording::new(&budget);
    recording.hold(SourceEvent::Push(nulls(3))).await.unwrap();
    let checkpoint = SourceEvent::Checkpoint {
        cursor: cursor.clone(),
        answers: None,
    };
    recording.hold(checkpoint).await.unwrap();
    recording.hold(SourceEvent::Push(nulls(2))).await.unwrap();
    // Each push its bytes and rows, the checkpoint its cursor's, and each what holds it.
    let charged = push_charge(&nulls(3)) + push_charge(&nulls(2));
    let bytes = usize::try_from(charged).unwrap() + 3 + 3 * HELD_EVENT_BYTES;
    assert_eq!(left(&budget), (HELD_BYTES - bytes, HELD_ROWS - 5));
    // A second recording beside it is charged as well, and each gives back its own alone.
    let mut beside = Recording::new(&budget);
    beside.hold(SourceEvent::Push(nulls(1))).await.unwrap();
    drop(recording);
    let one = usize::try_from(push_charge(&nulls(1))).unwrap() + HELD_EVENT_BYTES;
    assert_eq!(left(&budget), (HELD_BYTES - one, HELD_ROWS - 1));
    drop(beside);
    assert_eq!(left(&budget), (HELD_BYTES, HELD_ROWS));
}

#[tokio::test]
async fn a_clause_reads_six_times_what_it_holds_in_all_however_much_it_gives_back() {
    // Pushes of a mebibyte, each dropped once held: a clause of 64 MiB reads 384 MiB in all.
    let wide = || {
        let bytes = vec![0_u8; 1 << 20];
        Push::Arrow(batch(Arc::new(BinaryArray::from_iter_values([bytes]))))
    };
    let budget = Budget::new();
    let mut read = 0;
    let beyond = loop {
        let mut recording = Recording::new(&budget);
        if let Err(beyond) = recording.hold(SourceEvent::Push(wide())).await {
            break beyond;
        }
        read += 1;
        assert!(read <= 384, "read {read} MiB");
    };
    assert!((380..=384).contains(&read), "read {read} MiB");
    assert!(beyond.unobserved, "a source that sends more broke nothing");
    let said = format!("{:?}", beyond.reason);
    assert!(
        said.contains("384 MiB") && said.contains("in all"),
        "{said}"
    );
    // What it held at once was given back all along.
    assert_eq!(left(&budget), (HELD_BYTES, HELD_ROWS));
}

#[tokio::test]
async fn a_kept_cursor_is_charged_to_what_a_clause_holds_and_not_to_what_it_reads() {
    let budget = Budget::holding(
        SourceOptions::default().with_clause_memory(4 << 10),
        MORE_IN_PROCESS,
    );
    let cursor = Cursor::new(1, &[0; 1000]).unwrap();
    // Kept and given back again and again, it is charged to what the clause holds alone.
    for _ in 0..100 {
        let mut kept = Held::new(&budget);
        kept.keep(&cursor).unwrap();
    }
    let mut recording = Recording::new(&budget);
    let checkpoint = SourceEvent::Checkpoint {
        cursor,
        answers: None,
    };
    recording.hold(checkpoint).await.unwrap();
}

#[test]
fn a_clause_memory_reads_in_whole_mebibytes_where_it_is_some_and_in_bytes_otherwise() {
    let read = |bytes: usize| Memory(bytes).to_string();
    assert_eq!(read(64 << 20), "64 MiB");
    assert_eq!(read((64 << 20) + 1), "67108865 bytes");
    assert_eq!(read(2), "2 bytes");
    assert_eq!(read(1), "1 byte");
    assert_eq!(read(0), "0 bytes");
}
