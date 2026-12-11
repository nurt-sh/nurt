use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use bytes::Bytes;

use super::{Read, Tally};
use crate::sink::Push;
use crate::testing::limits::{RENDERED_BYTES, YIELD_BYTES};
use crate::testing::render::Rendering;

/// The output of `future`, and how many times it yielded before it.
fn polled<F: Future>(future: F) -> (F::Output, usize) {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    let mut yields = 0;
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return (output, yields),
            Poll::Pending => yields += 1,
        }
    }
}

/// The rows `whole` holds, counted against those `again` holds, each as many times as each holds
/// it.
fn tallied(whole: &[Push], again: &[Push]) -> Tally {
    let mut tally = Tally::default();
    let mut rendering = Rendering::new(RENDERED_BYTES);
    polled(tally.add(&mut rendering, whole.iter(), Read::Whole))
        .0
        .unwrap();
    polled(tally.add(&mut rendering, again.iter(), Read::Again))
        .0
        .unwrap();
    tally
}

fn arrow(ids: &[i64]) -> Push {
    let ids: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
    Push::Arrow(RecordBatch::try_from_iter([("id", ids)]).unwrap())
}

fn json(text: &'static str) -> Push {
    Push::Json(Bytes::from_static(text.as_bytes()))
}

#[test]
fn rows_differ_by_each_row_pushed_more_or_fewer_times() {
    let cases = [
        (arrow(&[1, 2]), arrow(&[1, 2, 2, 3])),
        (json("[1, 2]"), json("[1, 2, 2, 3]")),
    ];
    for (once, more) in cases {
        let none: [Push; 0] = [];
        let (once, more) = (&[once], &[more]);
        assert_eq!(tallied(once, &none).difference(), Some((2, 0)));
        assert_eq!(tallied(once, more).difference(), Some((0, 2)));
        assert_eq!(tallied(more, once).difference(), Some((2, 0)));
    }
    // However the rows were split into pushes, and in whichever order either read them.
    let split = [arrow(&[2]), arrow(&[3]), arrow(&[1, 2])];
    assert_eq!(tallied(&[arrow(&[1, 2, 2, 3])], &split).difference(), None);
}

#[test]
fn rows_both_reads_read_alike_are_dropped_and_their_text_given_back() {
    // `id=1` and `id=2`, four bytes each, the second read twice.
    let read = [
        (arrow(&[1, 2, 2]), Read::Whole, 2),
        (arrow(&[2]), Read::Again, 2),
        (arrow(&[2, 1]), Read::Again, 0),
    ];
    let (mut tally, mut rendering) = (Tally::default(), Rendering::new(RENDERED_BYTES));
    for (push, side, kept) in read {
        let added = tally.add(&mut rendering, std::iter::once(&push), side);
        polled(added).0.unwrap();
        assert_eq!(tally.counts.len(), kept, "{side:?}");
    }
    // Two rows of four bytes rendered at a time within room for four: what each read renders is
    // held only until the other has read it alike, so the rows are read again and again.
    let (mut tally, mut rendering) = (Tally::default(), Rendering::new(16));
    let rows = arrow(&[1, 2]);
    for side in [Read::Whole, Read::Again, Read::Whole, Read::Again] {
        let added = tally.add(&mut rendering, std::iter::once(&rows), side);
        assert!(polled(added).0.is_ok(), "{side:?}");
    }
    assert!(tally.counts.is_empty());
}

#[test]
fn a_json_push_is_counted_in_pieces_between_which_it_yields() {
    for (pieces, yields) in [(0, 0), (1, 1), (2, 2)] {
        // Rows of two bytes each, a piece of them and one row more.
        let pushed = pieces * YIELD_BYTES / 2 + 1;
        let text = format!("[{}]", vec!["0"; pushed].join(","));
        let (mut counted, mut rendering) = (Tally::default(), Rendering::new(RENDERED_BYTES));
        let (read, yielded) = polled(counted.json(&mut rendering, text.as_bytes(), Read::Whole));
        assert!(read.is_ok(), "{pieces}");
        assert_eq!(yielded, yields, "{pieces}");
        let times = isize::try_from(pushed).unwrap();
        assert_eq!(counted.counts.get("0"), Some(&times), "{pieces}");
    }
}
