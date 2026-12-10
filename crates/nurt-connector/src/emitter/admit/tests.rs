use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, Int64Builder, ListBuilder, StringBuilder};
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{
    ArrayRef, DictionaryArray, Int8Array, Int32Array, Int64Array, ListArray, ListViewArray,
    NullArray, RecordBatch, RunArray, StringArray, StructArray, UInt8Array, UnionArray,
};
use arrow_buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, UnionFields};

use nurt_wire::Limits;

use super::{Admitted, admit};
use crate::cost::tests::{batch, built, every_type, item, nested};
use crate::cost::{Allocations, spare};
use crate::emitter::tests::grown;

/// The batches `batch` is held as within `limits`: itself, or each of its pieces.
fn held(batch: RecordBatch, limits: &Limits) -> crate::Result<Vec<RecordBatch>> {
    match admit(batch, true, limits)? {
        Admitted::Whole(batch) => Ok(vec![batch]),
        Admitted::Cut(mut pieces) => {
            let mut held = Vec::new();
            while let Some(piece) = pieces.next()? {
                held.push(piece);
            }
            Ok(held)
        }
    }
}

/// `batch`, held whole within the default limits.
fn whole(batch: RecordBatch) -> RecordBatch {
    match admit(batch, true, &Limits::default()).unwrap() {
        Admitted::Whole(batch) => batch,
        Admitted::Cut(_) => panic!("the batch is held whole"),
    }
}

/// Whether `batch` is cut within the default limits, rather than held whole.
fn cut(batch: RecordBatch) -> bool {
    matches!(
        admit(batch, true, &Limits::default()).unwrap(),
        Admitted::Cut(_)
    )
}

/// The limit and its value that holding `batch` within the default limits, whole or cut, refuses
/// it for.
fn refused(batch: RecordBatch) -> (&'static str, u64) {
    let refusal = held(batch, &Limits::default()).unwrap_err();
    let limit = refusal.limit().expect("a limit's refusal carries it");
    assert!(limit.actual > limit.limit, "{limit:?}");
    (limit.name, limit.limit)
}

#[test]
fn a_batch_nested_beyond_the_limit_is_refused_however_deep() {
    whole(nested(64));
    assert_eq!(refused(nested(65)), ("nesting depth", 64));
    // Deep enough to overflow a stack that recursed a level at a time.
    assert_eq!(refused(nested(3_000)), ("nesting depth", 64));
}

#[test]
fn a_row_of_more_values_than_a_frame_holds_is_refused() {
    // One row holding two billion nulls takes no bytes.
    let items = 2_000_000_000_usize;
    let nulls = ListArray::new(
        item(DataType::Null),
        OffsetBuffer::new(vec![0_i32, i32::try_from(items).unwrap()].into()),
        Arc::new(NullArray::new(items)),
        None,
    );
    assert_eq!(refused(batch(Arc::new(nulls))), ("batch values", 64 << 20));
}

#[test]
fn a_batch_of_more_values_than_a_frame_holds_is_cut_into_pieces_within_it() {
    const ROWS: usize = 100;
    // A list view's sizes count, since its rows may name the same items: each names a hundred.
    let views = ListViewArray::new(
        item(DataType::Int8),
        ScalarBuffer::from(vec![0_i32; ROWS]),
        ScalarBuffer::from(vec![i32::try_from(ROWS).unwrap(); ROWS]),
        Arc::new(Int8Array::from(vec![0; ROWS])),
        None,
    );
    let limits = Limits {
        batch_values: 1_000,
        ..Limits::default()
    };
    let pieces = held(batch(Arc::new(views)), &limits).unwrap();
    assert!(pieces.len() >= 10, "{}", pieces.len());
    for piece in pieces {
        // A row and the items its view names.
        let values = (ROWS + 1) * piece.num_rows();
        assert!(values <= 1_000, "{values}");
    }
}

#[test]
fn a_batch_whose_views_name_more_than_a_frame_is_cut_and_a_dictionary_of_them_refused() {
    let mut views = BinaryViewBuilder::new();
    let block = views.append_block(vec![7_u8; 1 << 20].into());
    for _ in 0..65 {
        views.try_append_view(block, 0, 1 << 20).unwrap();
    }
    assert!(cut(batch(Arc::new(views.finish()))));
    // Within a dictionary's values, which go whole, they are not divided.
    let mut views = BinaryViewBuilder::new();
    let block = views.append_block(vec![7_u8; 1 << 20].into());
    for _ in 0..65 {
        views.try_append_view(block, 0, 1 << 20).unwrap();
    }
    let keyed =
        DictionaryArray::<Int64Type>::try_new(Int64Array::from(vec![0]), Arc::new(views.finish()))
            .unwrap();
    assert_eq!(refused(batch(Arc::new(keyed))), ("view bytes", 64 << 20));
}

#[test]
fn a_batch_keeping_more_alive_than_a_frame_is_cut() {
    let values = Buffer::from_vec(vec![0_u8; (64 << 20) + 1]);
    let whole = UInt8Array::new(ScalarBuffer::new(values, 0, (64 << 20) + 1), None);
    // Three rows of it keep all of it alive.
    let slice: ArrayRef = Arc::new(whole.slice(0, 3));
    assert!(cut(batch(slice)));
}

#[test]
fn a_batch_of_more_rows_or_columns_than_the_limit_is_refused() {
    let rows: ArrayRef = Arc::new(NullArray::new((1 << 20) + 1));
    assert_eq!(refused(batch(rows)), ("batch rows", 1 << 20));
    // Nested fields count as columns.
    let fields: Fields = (0..10_000)
        .map(|index| Field::new(format!("f{index}"), DataType::Null, true))
        .collect();
    let columns = fields
        .iter()
        .map(|_| Arc::new(NullArray::new(1)) as ArrayRef)
        .collect();
    let wide: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
    assert_eq!(refused(batch(wide)), ("schema columns", 10_000));
}

#[test]
fn every_type_within_the_limits_is_held_whole() {
    for column in every_type() {
        whole(batch(column));
    }
}

#[test]
fn an_encoded_column_counts_as_the_columns_its_layout_has() {
    // A dictionary column is one column, its values': ten thousand of them are within the limit.
    let words: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    let keyed = |_| {
        let keys = Int8Array::from(vec![0]);
        Arc::new(DictionaryArray::<Int8Type>::try_new(keys, Arc::clone(&words)).unwrap())
            as ArrayRef
    };
    let wide = |columns: usize, column: &dyn Fn(usize) -> ArrayRef| {
        RecordBatch::try_from_iter((0..columns).map(|index| (format!("c{index}"), column(index))))
            .unwrap()
    };
    whole(wide(10_000, &keyed));
    // A run-end encoded column is three: itself, its run ends and its values.
    let runs = |_| {
        let ends = arrow_array::Int16Array::from(vec![1]);
        Arc::new(RunArray::<Int16Type>::try_new(&ends, &words).unwrap()) as ArrayRef
    };
    whole(wide(3_333, &runs));
    assert_eq!(refused(wide(3_334, &runs)), ("schema columns", 10_000));
    // Its values count toward the batch's, beside its rows and its runs.
    let long = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1 << 20]), &NullArray::new(1))
        .unwrap();
    whole(batch(Arc::new(long)));
}

#[test]
fn rows_naming_one_value_are_weighed_each_time_they_name_it() {
    const ROWS: usize = 100;
    // A hundred rows each naming the same mebibyte: a frame of them holds a hundred.
    let long = StringArray::from(vec!["x".repeat(1 << 20)]);
    let views = ListViewArray::new(
        item(DataType::Utf8),
        ScalarBuffer::from(vec![0_i32; ROWS]),
        ScalarBuffer::from(vec![1_i32; ROWS]),
        Arc::new(long.clone()),
        None,
    );
    let views = batch(Arc::new(views));
    assert!(Allocations::of(&views).bytes() < 2 << 20);
    assert!(cut(views));
    let fields = UnionFields::try_new([0], [Field::new("s", DataType::Utf8, true)]).unwrap();
    let dense = UnionArray::try_new(
        fields,
        ScalarBuffer::from(vec![0_i8; ROWS]),
        Some(ScalarBuffer::from(vec![0_i32; ROWS])),
        vec![Arc::new(long)],
    );
    assert!(cut(batch(Arc::new(dense.unwrap()))));
}

#[test]
fn a_slice_is_weighed_by_what_its_rows_name() {
    // Two rows, the first of two billion nulls: the second alone names none of them.
    let items = 2_000_000_000_usize;
    let nulls = ListArray::new(
        item(DataType::Null),
        OffsetBuffer::<i32>::from_lengths([items, 0]),
        Arc::new(NullArray::new(items)),
        None,
    );
    let whole_batch = batch(Arc::new(nulls));
    assert_eq!(refused(whole_batch.clone()), ("batch values", 64 << 20));
    whole(whole_batch.slice(1, 1));
}

#[test]
fn a_dictionary_is_weighed_as_the_frame_of_its_own_it_would_go_in() {
    // Seventy million values no key names: beyond a frame's, whatever the rows hold.
    let values = NullArray::new(70_000_000);
    let keyed =
        DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0]), Arc::new(values)).unwrap();
    assert_eq!(refused(batch(Arc::new(keyed))), ("batch values", 64 << 20));
}

#[test]
fn a_batch_that_is_cut_as_it_is_sent_is_held_to_its_rows_and_schema_alone() {
    // Two billion nulls in one row: beyond a frame's values, which the cut refuses or divides.
    let items = 2_000_000_000_usize;
    let nulls = ListArray::new(
        item(DataType::Null),
        OffsetBuffer::<i32>::from_lengths([items]),
        Arc::new(NullArray::new(items)),
        None,
    );
    let sent = admit(batch(Arc::new(nulls)), false, &Limits::default()).unwrap();
    assert!(matches!(sent, Admitted::Whole(_)));
    let rows: ArrayRef = Arc::new(NullArray::new((1 << 20) + 1));
    let refusal = admit(batch(rows), false, &Limits::default()).unwrap_err();
    let limit = refusal.limit().unwrap();
    assert_eq!((limit.name, limit.limit), ("batch rows", 1 << 20));
    let refusal = admit(nested(65), false, &Limits::default()).unwrap_err();
    let limit = refusal.limit().unwrap();
    assert_eq!((limit.name, limit.limit), ("nesting depth", 64));
}

#[test]
fn a_batch_whose_spare_capacity_is_immaterial_is_answered_as_it_is() {
    // Builders sized for more rows than they are given: some kilobytes spare beside a few, and
    // 80 KB beside 720 KB, past 64 KiB but within a quarter of the rest.
    for (capacity, rows) in [(1_000, 100), (100_000, 90_000)] {
        let mut ids = Int64Builder::with_capacity(capacity);
        ids.append_slice(&vec![7; rows]);
        let given = batch(Arc::new(ids.finish()));
        let held = Allocations::of(&given).bytes();
        let admitted = whole(given);
        assert_eq!(
            Allocations::of(&admitted).bytes(),
            held,
            "{rows} of {capacity}"
        );
    }
}

#[test]
fn spare_capacity_is_material_only_beyond_64_kib_and_beyond_a_quarter_of_the_rest() {
    const KIB: u64 = 1 << 10;
    const MIB: u64 = 1 << 20;
    // Spare bytes, of what a batch holds, at each threshold and a byte past it: beside little
    // else, 64 KiB; beside 4 MiB, a quarter of it.
    let cases = [
        (64 * KIB, 64 * KIB, false),
        (64 * KIB + 1, 64 * KIB + 1, true),
        (MIB, 5 * MIB, false),
        (MIB + 1, 5 * MIB + 1, true),
    ];
    for (spare, held, material) in cases {
        assert_eq!(super::material(spare, held), material, "{spare} of {held}");
    }
}

#[test]
fn a_batch_whose_columns_the_source_still_holds_has_no_spare_capacity_to_give_back() {
    let given = grown();
    let kept = given.clone();
    // Nothing of a column the source shares can be given back, so none of it is looked at.
    assert_eq!(spare(&given), 0);
    drop(kept);
    assert!(spare(&given) > 0);
}

#[test]
fn a_batch_whose_buffers_the_source_still_holds_has_no_spare_capacity_to_give_back() {
    let given = grown();
    // The source keeps every buffer of the columns, though not the columns themselves.
    let kept: Vec<_> = given
        .columns()
        .iter()
        .map(|column| column.to_data())
        .collect();
    assert_eq!(spare(&given), 0);
    drop(kept);
    assert!(spare(&given) > 0);
}

#[test]
fn a_batch_within_the_frame_gives_back_material_spare_capacity() {
    let held = Allocations::of(&grown()).bytes();
    let admitted = whole(grown());
    assert_eq!(admitted, grown());
    let kept = Allocations::of(&admitted).bytes();
    assert!(kept * 10 < held, "{kept} of {held}");
}

#[test]
fn a_batch_whose_rows_weigh_more_than_it_holds_gives_back_material_spare_capacity() {
    // Eight rows naming one mebibyte, built in four times the room it takes: a frame of them
    // holds eight, the batch four.
    let viewed = || {
        let mut long = StringBuilder::with_capacity(1, 4 << 20);
        long.append_value("x".repeat(1 << 20));
        let views = ListViewArray::new(
            item(DataType::Utf8),
            ScalarBuffer::from(vec![0_i32; 8]),
            ScalarBuffer::from(vec![1_i32; 8]),
            Arc::new(long.finish()),
            None,
        );
        batch(Arc::new(views))
    };
    let held = Allocations::of(&viewed()).bytes();
    let admitted = whole(viewed());
    assert_eq!(admitted, viewed());
    let kept = Allocations::of(&admitted).bytes();
    assert!(kept * 3 < held, "{kept} of {held}");
}

#[test]
fn every_layout_a_builder_makes_keeps_its_rows_and_gives_back_its_spare_capacity() {
    let layouts = built().into_iter().zip(built());
    assert_eq!(layouts.len(), 18);
    for ((name, column), (_, same)) in layouts {
        let given = batch(column);
        let held = Allocations::of(&given).bytes();
        let shrunk = super::shrunk(given);
        assert_eq!(shrunk, batch(same), "{name}");
        let kept = Allocations::of(&shrunk).bytes();
        assert!(kept * 4 < held, "{name}: {kept} of {held}");
    }
}

#[test]
fn every_type_keeps_its_rows_and_holds_no_more_once_its_spare_capacity_is_given_back() {
    for (column, same) in every_type().into_iter().zip(every_type()) {
        let kind = column.data_type().clone();
        let expected = batch(same);
        let shrunk = super::shrunk(batch(column));
        assert_eq!(shrunk, expected, "{kind}");
        let held = Allocations::of(&shrunk).bytes();
        assert!(held <= Allocations::of(&expected).bytes(), "{kind}");
    }
}

#[test]
fn a_batch_whose_schema_widened_its_columns_gives_back_its_spare_capacity_and_keeps_its_schema() {
    let item = |nullable| Arc::new(Field::new("item", DataType::Int64, nullable));
    let items = Int64Builder::with_capacity(1 << 20);
    let mut lists = ListBuilder::new(items).with_field(item(false));
    lists.values().append_value(1);
    lists.append(true);
    let lists: ArrayRef = Arc::new(lists.finish());
    // The schema says the items may be null, where the column says they may not.
    let wider = Schema::new(vec![Field::new("column", DataType::List(item(true)), true)]);
    let widened = batch(lists).with_schema(Arc::new(wider.clone())).unwrap();
    let held = Allocations::of(&widened).bytes();
    let admitted = whole(widened);
    assert_eq!(*admitted.schema(), wider);
    let kept = Allocations::of(&admitted).bytes();
    assert!(kept * 100 < held, "{kept} of {held}");
}

/// A list of each kind holding `item`, by name: a map's entries hold a key beside it.
fn lists(item: &Arc<Field>) -> Vec<(&'static str, DataType)> {
    let key = Arc::new(Field::new("key", DataType::Utf8, false));
    let entries = Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![key, Arc::clone(item)])),
        false,
    );
    vec![
        ("list", DataType::List(Arc::clone(item))),
        ("large list", DataType::LargeList(Arc::clone(item))),
        ("list view", DataType::ListView(Arc::clone(item))),
        ("large list view", DataType::LargeListView(Arc::clone(item))),
        (
            "fixed size list",
            DataType::FixedSizeList(Arc::clone(item), 2),
        ),
        ("map", DataType::Map(Arc::new(entries), false)),
    ]
}

/// The limit a schema of one column of `kind` is refused by, within `columns` and `depth`.
fn refused_by(kind: DataType, columns: u64, depth: u64) -> Option<&'static str> {
    let limits = Limits {
        schema_columns: columns,
        nesting_depth: depth,
        ..Limits::default()
    };
    let schema = Schema::new(vec![Field::new("c", kind, true)]);
    super::columns(&schema, &limits)
        .err()
        .map(|refused| refused.field.name())
}

#[test]
fn every_kind_of_list_counts_its_columns_and_levels() {
    for (name, kind) in lists(&Arc::new(Field::new("item", DataType::Int8, true))) {
        // The list and its items: two levels and two columns; a map's entries are a level more,
        // and a column more with their keys beside the values.
        let (columns, depth) = if name == "map" { (4, 3) } else { (2, 2) };
        // Each is a type an array holds.
        assert_eq!(
            arrow_array::new_empty_array(&kind).data_type(),
            &kind,
            "{name}"
        );
        assert_eq!(refused_by(kind.clone(), columns, depth), None, "{name}");
        assert_eq!(
            refused_by(kind.clone(), columns, depth - 1),
            Some("nesting depth"),
            "{name}"
        );
        assert_eq!(
            refused_by(kind, columns - 1, depth),
            Some("schema columns"),
            "{name}"
        );
    }
}

#[test]
fn a_union_s_members_count_below_it_and_a_dictionary_counts_as_its_values() {
    let fields = UnionFields::try_new(
        [0, 1],
        [
            Field::new("a", DataType::Int8, true),
            Field::new("b", DataType::Int8, true),
        ],
    )
    .unwrap();
    let union = DataType::Union(fields, arrow_schema::UnionMode::Dense);
    assert_eq!(refused_by(union.clone(), 3, 2), None);
    assert_eq!(refused_by(union.clone(), 2, 2), Some("schema columns"));
    assert_eq!(refused_by(union, 3, 1), Some("nesting depth"));
    let dictionary =
        |kind: DataType| DataType::Dictionary(Box::new(DataType::Int8), Box::new(kind));
    assert_eq!(refused_by(dictionary(DataType::Int8), 1, 1), None);
    let listed = DataType::List(Arc::new(Field::new("item", DataType::Int8, true)));
    assert_eq!(refused_by(dictionary(listed.clone()), 2, 2), None);
    assert_eq!(refused_by(dictionary(listed), 2, 1), Some("nesting depth"));
}
