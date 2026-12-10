use std::ops::Range;

use super::{bytes, carried, condense, condensed, expected, pieces, value};
use crate::rng::SplitMix64;
use crate::workload::Row;

fn row(id: i64, offset: i64) -> Row {
    Row {
        id,
        partition: 0,
        offset,
        value: 0,
        key: None,
        tag: None,
        extras: Vec::new(),
        delivered: 0,
    }
}

#[test]
fn a_heavy_value_condenses_to_the_short_form_the_model_expects() {
    let row = row(13, 32);
    assert!(carried(&row));
    let heavy = value(&row, 1 << 20);
    assert_eq!(heavy.len(), 1 << 20);
    assert_eq!(condense(&heavy), Some(expected(&row)));
    assert_eq!(expected(&row), condensed(3));
}

#[test]
fn text_that_differs_from_a_heavy_value_anywhere_is_kept_as_it_is() {
    let heavy = value(&row(13, 0), 100);
    let changed = [
        heavy[..99].to_owned(),
        format!("{heavy}4"),
        heavy.replacen("100:", "101:", 1),
        heavy.replacen("100:3456", "100:3457", 1),
        format!("{}x", &heavy[..99]),
        heavy.replacen(':', ";", 1),
        "4:3x".to_owned(),
        "1".to_owned(),
    ];
    for text in changed {
        assert_eq!(condense(&text), None, "{text:.40}");
    }
}

#[test]
fn two_heavy_values_pass_the_frame_each_world_draws_and_one_keeps_an_eighth_of_it() {
    for frame in [4 << 20, (6 << 20) + 7, 9 << 20] {
        let mut rng = SplitMix64::new(frame);
        for _ in 0..1_000 {
            let drawn = u64::try_from(bytes(frame, &mut rng)).unwrap();
            assert!(2 * drawn > frame, "{drawn} of {frame}");
            assert!(drawn <= frame - frame / 8, "{drawn} of {frame}");
        }
    }
}

#[test]
fn two_consecutive_rows_of_every_thirty_two_carry_a_heavy_value() {
    let carrying: Vec<i64> = (0..96).filter(|offset| carried(&row(0, *offset))).collect();
    assert_eq!(carrying, [0, 1, 32, 33, 64, 65]);
}

#[test]
fn a_batch_of_two_heavy_values_is_cut_before_the_second_and_any_other_is_one_piece() {
    let cut = |offsets: Range<i64>| {
        let rows: Vec<Row> = offsets.map(|offset| row(offset, offset)).collect();
        pieces(&rows)
    };
    assert_eq!(cut(30..36), [30..33, 33..36]);
    assert_eq!(cut(0..2), [0..1, 1..2]);
    assert_eq!(cut(32..34), [32..33, 33..34]);
    let whole = |offsets: Range<usize>| vec![offsets];
    assert_eq!(cut(33..40), whole(33..40), "one heavy value");
    assert_eq!(cut(2..8), whole(2..8), "none");
    assert_eq!(cut(31..32), whole(31..32));
    assert!(cut(0..0).is_empty());
}
