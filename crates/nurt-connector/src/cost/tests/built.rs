//! Columns of each layout Arrow's builders make, each from a builder that reserved far more room
//! than its rows take.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder, FixedSizeListBuilder, Int32Builder,
    Int64Builder, LargeBinaryBuilder, LargeListBuilder, ListBuilder, ListViewBuilder, MapBuilder,
    PrimitiveRunBuilder, StringBuilder, StringDictionaryBuilder, StringViewBuilder, StructBuilder,
    UnionBuilder,
};
use arrow_array::types::{Int32Type, Int64Type};
use arrow_schema::{DataType, Field, Fields};

/// Rows a column of each layout holds, beside capacity for a thousand times as many.
const BUILT: i64 = 100;

/// What a builder reserves room for, in rows or bytes.
const ROOM: usize = 100_000;

/// A column of each layout Arrow's builders make, each of [`BUILT`] rows from a builder sized for
/// [`ROOM`], by name.
#[expect(
    clippy::too_many_lines,
    reason = "one builder a layout, each a few lines"
)]
pub(crate) fn built() -> Vec<(&'static str, ArrayRef)> {
    let mut built: Vec<(&'static str, ArrayRef)> = Vec::new();
    let mut ints = Int64Builder::with_capacity(ROOM);
    for row in 0..BUILT {
        if row % 3 == 0 {
            ints.append_null();
        } else {
            ints.append_value(row);
        }
    }
    built.push(("int64 with nulls", Arc::new(ints.finish())));
    let mut flags = BooleanBuilder::with_capacity(ROOM);
    for row in 0..BUILT {
        flags.append_value(row % 2 == 0);
    }
    built.push(("boolean", Arc::new(flags.finish())));
    let mut texts = StringBuilder::with_capacity(ROOM, ROOM * 8);
    for row in 0..BUILT {
        texts.append_value(format!("v{row}"));
    }
    built.push(("utf8", Arc::new(texts.finish())));
    let mut bytes = LargeBinaryBuilder::with_capacity(ROOM, ROOM * 8);
    for row in 0..BUILT {
        bytes.append_value(format!("v{row}"));
    }
    built.push(("large binary", Arc::new(bytes.finish())));
    let mut fixed = FixedSizeBinaryBuilder::with_capacity(ROOM, 16);
    for _ in 0..BUILT {
        fixed.append_value([7_u8; 16]).unwrap();
    }
    built.push(("fixed size binary", Arc::new(fixed.finish())));
    let mut views = StringViewBuilder::with_capacity(ROOM).with_fixed_block_size(1 << 20);
    for row in 0..BUILT {
        views.append_value(format!("a value longer than twelve bytes {row}"));
    }
    built.push(("utf8 view", Arc::new(views.finish())));
    let mut decimals = Decimal128Builder::with_capacity(ROOM);
    for row in 0..BUILT {
        decimals.append_value(i128::from(row));
    }
    built.push(("decimal128", Arc::new(decimals.finish())));
    let mut lists = ListBuilder::with_capacity(Int64Builder::with_capacity(ROOM), ROOM);
    for row in 0..BUILT {
        lists.values().append_value(row);
        lists.append(true);
    }
    built.push(("list of int64", Arc::new(lists.finish())));
    let mut large = LargeListBuilder::with_capacity(StringBuilder::with_capacity(ROOM, ROOM), ROOM);
    for row in 0..BUILT {
        large.values().append_value(format!("v{row}"));
        large.append(true);
    }
    built.push(("large list of utf8", Arc::new(large.finish())));
    let mut pairs =
        FixedSizeListBuilder::with_capacity(Int32Builder::with_capacity(ROOM * 2), 2, ROOM);
    for row in 0..BUILT {
        let row = i32::try_from(row).unwrap();
        pairs.values().append_slice(&[row, row]);
        pairs.append(true);
    }
    built.push(("fixed size list of int32", Arc::new(pairs.finish())));
    let mut viewed = ListViewBuilder::with_capacity(Int64Builder::with_capacity(ROOM), ROOM);
    for row in 0..BUILT {
        viewed.values().append_value(row);
        viewed.append(true);
    }
    built.push(("list view of int64", Arc::new(viewed.finish())));
    let mut map = MapBuilder::with_capacity(
        None,
        StringBuilder::with_capacity(ROOM, ROOM),
        Int64Builder::with_capacity(ROOM),
        ROOM,
    );
    for row in 0..BUILT {
        map.keys().append_value(format!("k{row}"));
        map.values().append_value(row);
        map.append(true).unwrap();
    }
    built.push(("map of utf8 to int64", Arc::new(map.finish())));
    let fields = Fields::from(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let mut structs = StructBuilder::from_fields(fields.clone(), ROOM);
    for row in 0..BUILT {
        structs
            .field_builder::<Int64Builder>(0)
            .unwrap()
            .append_value(row);
        let texts = structs.field_builder::<StringBuilder>(1).unwrap();
        texts.append_value(format!("v{row}"));
        structs.append(true);
    }
    built.push(("struct", Arc::new(structs.finish())));
    let mut listed = ListBuilder::with_capacity(StructBuilder::from_fields(fields, ROOM), ROOM);
    for row in 0..BUILT {
        let structs = listed.values();
        structs
            .field_builder::<Int64Builder>(0)
            .unwrap()
            .append_value(row);
        let texts = structs.field_builder::<StringBuilder>(1).unwrap();
        texts.append_value(format!("v{row}"));
        structs.append(true);
        listed.append(true);
    }
    built.push(("list of struct", Arc::new(listed.finish())));
    let mut keyed = StringDictionaryBuilder::<Int32Type>::with_capacity(ROOM, ROOM, ROOM * 8);
    for row in 0..BUILT {
        keyed.append_value(format!("v{}", row % 10));
    }
    built.push(("dictionary of utf8", Arc::new(keyed.finish())));
    let mut runs = PrimitiveRunBuilder::<Int32Type, Int64Type>::with_capacity(ROOM);
    for row in 0..BUILT {
        runs.append_value(row / 10);
    }
    built.push(("run-end encoded", Arc::new(runs.finish())));
    for (name, mut union) in [
        ("dense union", UnionBuilder::with_capacity_dense(ROOM)),
        ("sparse union", UnionBuilder::with_capacity_sparse(ROOM)),
    ] {
        for row in 0..BUILT {
            if row % 2 == 0 {
                union.append::<Int64Type>("i", row).unwrap();
            } else {
                union.append::<Int32Type>("j", 1).unwrap();
            }
        }
        built.push((name, Arc::new(union.build().unwrap())));
    }
    built
}
