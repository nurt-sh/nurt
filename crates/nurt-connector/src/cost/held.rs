//! The allocations a batch keeps alive, each counted once however many arrays share it, and the
//! data buffers its views hold.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_schema::DataType;
use nurt_wire::limits::count;
use nurt_wire::{Weigher, schema_held_bytes};

/// A set of allocations and the bytes they take.
///
/// An allocation is told from another by where it starts, so a slice counts the whole buffer it
/// was cut from, and a dictionary or a body shared by many columns counts once. A batch's schema
/// counts too, once for the batches that share it.
///
/// A set is kept only while what it names is alive: the allocator hands a freed address out
/// again, and an allocation made there would count as one the set holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Allocations {
    /// Where each allocation starts.
    seen: BTreeSet<usize>,
    bytes: u64,
}

impl Allocations {
    /// The allocations `batch` keeps alive.
    pub fn of(batch: &RecordBatch) -> Self {
        let mut allocations = Self::default();
        allocations.add(batch);
        allocations
    }

    /// Bytes: every allocation in the set.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Adds the allocations `batch` keeps alive, and returns the bytes of those the set did not
    /// hold yet.
    pub fn add(&mut self, batch: &RecordBatch) -> u64 {
        self.batch(batch, None)
    }

    /// Adds the allocations `array` keeps alive, and returns the bytes of those the set did not
    /// hold yet.
    pub fn add_array(&mut self, array: &dyn Array) -> u64 {
        self.array(array, None)
    }

    /// Adds the allocations `batch` keeps alive beyond those `held` holds, and returns the bytes
    /// of those the set did not hold yet; `held` is left as it is.
    pub fn add_beyond(&mut self, batch: &RecordBatch, held: &Self) -> u64 {
        self.batch(batch, Some(held))
    }

    /// Adds the allocations `array` keeps alive beyond those `held` holds, and returns the bytes
    /// of those the set did not hold yet; `held` is left as it is.
    pub fn add_array_beyond(&mut self, array: &dyn Array, held: &Self) -> u64 {
        self.array(array, Some(held))
    }

    fn batch(&mut self, batch: &RecordBatch, beyond: Option<&Self>) -> u64 {
        let before = self.bytes;
        for column in batch.columns() {
            self.data(column.as_ref(), beyond);
        }
        // A batch keeps its schema alive too, which batches of one stream share.
        let schema = batch.schema_ref();
        let start = Arc::as_ptr(schema).addr();
        if !held_by(beyond, start) && self.seen.insert(start) {
            self.bytes = self.bytes.saturating_add(schema_held_bytes(schema));
        }
        self.bytes - before
    }

    fn array(&mut self, array: &dyn Array, beyond: Option<&Self>) -> u64 {
        let before = self.bytes;
        self.data(array, beyond);
        self.bytes - before
    }

    fn data(&mut self, array: &dyn Array, beyond: Option<&Self>) {
        let data = array.to_data();
        // A stack of the nodes still to visit, so a deep type costs no call stack.
        let mut pending = vec![&data];
        while let Some(data) = pending.pop() {
            for buffer in data.buffers() {
                self.buffer(buffer, beyond);
            }
            pending.extend(data.child_data());
        }
        // An array's data leaves out a validity holding no null, which the array keeps alive.
        each_array(array, |array| {
            if let Some(nulls) = array.nulls() {
                self.buffer(nulls.buffer(), beyond);
            }
        });
    }

    fn buffer(&mut self, buffer: &Buffer, beyond: Option<&Self>) {
        let bytes = count(buffer.capacity());
        let start = buffer.data_ptr().as_ptr().addr();
        if bytes > 0 && !held_by(beyond, start) && self.seen.insert(start) {
            self.bytes = self.bytes.saturating_add(bytes);
        }
    }
}

impl<'a> FromIterator<&'a RecordBatch> for Allocations {
    /// The allocations the batches keep alive together.
    fn from_iter<I: IntoIterator<Item = &'a RecordBatch>>(batches: I) -> Self {
        let mut allocations = Self::default();
        for batch in batches {
            allocations.add(batch);
        }
        allocations
    }
}

/// Bytes: what the allocations of the buffers `batch` alone holds hold past the end of the last
/// bytes a buffer names in each, which giving back their spare capacity frees.
///
/// A column the source still shares gives back nothing, so none of it is looked at, and a batch
/// whose every column the source keeps, as one it replays, costs no walk of its buffers. A
/// buffer the source keeps, though the column is the batch's alone, gives back nothing either,
/// so a batch sharing its buffers is not made again for nothing.
pub(crate) fn spare(batch: &RecordBatch) -> u64 {
    // A buffer the batch alone holds has two handles while it is walked: its array's, and the
    // copy of its array's data the walk reads it through.
    const ALONE: usize = 2;
    // Each allocation by where it starts: its capacity, and how far into it a buffer reaches.
    let mut reached: BTreeMap<usize, (usize, usize)> = BTreeMap::new();
    let mut reach = |buffer: &Buffer| {
        if buffer.strong_count() > ALONE {
            return;
        }
        let start = buffer.data_ptr().as_ptr().addr();
        let end = buffer.ptr_offset().saturating_add(buffer.len());
        let (_, furthest) = reached.entry(start).or_insert((buffer.capacity(), 0));
        *furthest = (*furthest).max(end);
    };
    let alone = batch
        .columns()
        .iter()
        .filter(|column| Arc::strong_count(column) == 1);
    for column in alone {
        let data = column.to_data();
        let mut pending = vec![&data];
        while let Some(data) = pending.pop() {
            for buffer in data.buffers() {
                reach(buffer);
            }
            pending.extend(data.child_data());
        }
        each_array(column.as_ref(), |array| {
            if let Some(nulls) = array.nulls() {
                reach(nulls.buffer());
            }
        });
    }
    let spare = reached
        .values()
        .map(|(capacity, end)| capacity.saturating_sub(*end));
    spare.map(count).fold(0, u64::saturating_add)
}

/// Bytes: what the copies of `batch`'s dictionaries a piece cut from it holds keep alive at
/// most: one for every dictionary field, one among another's values too, as the wire gives each
/// field a dictionary of its own however many share their values, each as the frame of its own
/// it is sent in takes it: its values as they weigh, beside a frame's padding and header, not
/// the capacity the source's allocations hold.
pub(crate) fn dictionary_copies(batch: &RecordBatch) -> u64 {
    let mut bytes = 0_u64;
    for column in batch.columns() {
        each_array(column.as_ref(), |array| {
            if let Some(dictionary) = array.as_any_dictionary_opt() {
                bytes = bytes.saturating_add(framed(dictionary.values()));
            }
        });
    }
    bytes
}

/// Bytes: the most a frame of `values` alone takes, as a dictionary's values go: what they weigh
/// beside the frame's padding and header.
fn framed(values: &ArrayRef) -> u64 {
    let Ok(alone) = RecordBatch::try_from_iter([("values", Arc::clone(values))]) else {
        return u64::MAX;
    };
    let mut weigher = Weigher::new(&alone);
    let weight = weigher.weigh_rows(0..alone.num_rows());
    weight.frame_bytes().saturating_add(weigher.overhead())
}

/// How many data buffers the view arrays of a batch hold, at any depth.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViewBuffers {
    /// Every one.
    pub all: u64,
    /// Those beyond the first of each array.
    pub beyond_first: u64,
}

impl ViewBuffers {
    /// The data buffers the view arrays of `batch` hold.
    pub fn of(batch: &RecordBatch) -> Self {
        let mut counted = Self::default();
        for column in batch.columns() {
            each_array(column.as_ref(), |array| {
                let buffers = match array.data_type() {
                    DataType::Utf8View => array.as_string_view().data_buffers().len(),
                    DataType::BinaryView => array.as_binary_view().data_buffers().len(),
                    _ => 0,
                };
                let buffers = count(buffers);
                counted.all = counted.all.saturating_add(buffers);
                counted.beyond_first = counted
                    .beyond_first
                    .saturating_add(buffers.saturating_sub(1));
            });
        }
        counted
    }
}

/// Visits `array` and every array below it, at any depth.
fn each_array<'a>(array: &'a dyn Array, mut visit: impl FnMut(&'a dyn Array)) {
    // A stack of the arrays still to visit, which a flat array never fills.
    let (mut next, mut below) = (Some(array), Vec::new());
    while let Some(array) = next.take().or_else(|| below.pop()) {
        visit(array);
        children(array, &mut below);
    }
}

/// Pushes onto `below` the arrays one level below `array`: a struct's fields, a list's or a map's
/// items, a union's members, a dictionary's keys and values, and a run-end encoding's values.
fn children<'a>(array: &'a dyn Array, below: &mut Vec<&'a dyn Array>) {
    use DataType as T;
    match array.data_type() {
        T::Struct(_) => below.extend(array.as_struct().columns().iter().map(AsRef::as_ref)),
        T::List(_) => below.push(array.as_list::<i32>().values().as_ref()),
        T::LargeList(_) => below.push(array.as_list::<i64>().values().as_ref()),
        T::ListView(_) => below.push(array.as_list_view::<i32>().values().as_ref()),
        T::LargeListView(_) => below.push(array.as_list_view::<i64>().values().as_ref()),
        T::FixedSizeList(..) => below.push(array.as_fixed_size_list().values().as_ref()),
        T::Map(..) => below.push(array.as_map().entries()),
        T::Union(fields, _) => {
            let union = array.as_union();
            below.extend(fields.iter().map(|(id, _)| union.child(id).as_ref()));
        }
        T::Dictionary(..) => {
            let dictionary = array.as_any_dictionary();
            below.extend([dictionary.keys(), dictionary.values().as_ref()]);
        }
        T::RunEndEncoded(ends, _) => below.push(match ends.data_type() {
            T::Int16 => array.as_run::<Int16Type>().values().as_ref(),
            T::Int32 => array.as_run::<Int32Type>().values().as_ref(),
            _ => array.as_run::<Int64Type>().values().as_ref(),
        }),
        _ => {}
    }
}

/// Whether `held`, where there is one, holds the allocation that starts at `start`.
fn held_by(held: Option<&Allocations>, start: usize) -> bool {
    held.is_some_and(|held| held.seen.contains(&start))
}
