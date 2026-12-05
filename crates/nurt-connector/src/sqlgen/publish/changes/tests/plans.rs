//! Every way of reading flagged columns merges alike: by number with `NTH_VALUE` and with
//! `FIRST_VALUE`, and column by column in passes of one column and of several, the same commits
//! leave the same rows and tombstones.
//!
//! The SQLite destination's differential holds the reading by number with `NTH_VALUE` to the
//! Arrow merge; this holds the others to it.

use std::fmt::Write as _;

use proptest::prelude::*;
use rusqlite::types::Value;

use super::super::super::super::tests::{digits, pipeline, query, run_all, segments};
use super::super::super::super::{SqlDialect, Sqlite, Statement, ValueAt};
use super::super::width::{Reading, Shape};
use super::width::{Limited, Orders};
use crate::id::Epoch;

/// The integer columns of `orders` beside its key, sequence and deletion time: enough that, where
/// deletes mark, reading them by number is wider than column by column.
const WIDTH: usize = 8;

/// One change: its op, key, the columns it flags unchanged (bit 0 the deletion time, bit `i + 1`
/// the column `c<i>`, none with bit 15), its values and its deletion time.
#[derive(Clone, Debug)]
struct Change {
    op: u8,
    key: i64,
    flags: u16,
    values: [Option<i64>; WIDTH],
    at: Option<i64>,
}

fn change() -> impl Strategy<Value = Change> {
    let value = proptest::option::of(0_i64..9);
    (
        prop_oneof![4 => Just(0_u8), 4 => Just(1_u8), 2 => Just(2_u8), 1 => Just(3_u8)],
        0_i64..6,
        any::<u16>(),
        proptest::array::uniform8(value.clone()),
        value,
    )
        .prop_map(|(op, key, flags, values, at)| Change {
            op,
            key,
            flags,
            values,
            at,
        })
}

fn commits() -> impl Strategy<Value = Vec<Vec<Change>>> {
    proptest::collection::vec(proptest::collection::vec(change(), 0..8), 1..5)
}

/// Stages `changes` in `segment` of `orders`, each at the next of `sequence`.
fn stage<D: SqlDialect>(orders: &Orders<D>, segment: u64, changes: &[Change], sequence: &mut u32) {
    let staging = orders.planner.staging_table("orders");
    let listed: Vec<String> = (0..WIDTH).map(|column| format!("c{column}")).collect();
    let text = |value: Option<i64>| value.map_or("NULL".to_owned(), |value| value.to_string());
    let mut sql = String::new();
    for change in changes {
        *sequence += 1;
        let truncate = change.op == 3;
        let key = if truncate {
            "NULL".to_owned()
        } else {
            change.key.to_string()
        };
        // The flags of a row over the table's columns: the key's and the sequence's never set.
        let flags: String = (0..=WIDTH)
            .map(|bit| {
                if change.flags & (1 << bit) == 0 {
                    "00"
                } else {
                    "01"
                }
            })
            .collect();
        let flags = if truncate || change.flags & 0x8000 != 0 {
            "NULL".to_owned()
        } else {
            format!("X'0000{flags}'")
        };
        let values: Vec<String> = change.values.iter().copied().map(text).collect();
        write!(
            sql,
            "INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, \
             deleted_at, op, unchanged, {}) VALUES ('mine', 1, {segment}, {key}, {}, {}, {}, \
             {flags}, {});",
            listed.join(", "),
            digits(&sequence.to_string()),
            text(change.at),
            change.op,
            values.join(", "),
        )
        .unwrap();
    }
    orders.connection.execute_batch(&sql).unwrap();
}

/// The rows of `orders` and of its tombstones.
fn held<D: SqlDialect>(orders: &Orders<D>) -> Vec<Vec<Value>> {
    let tombstones = orders.planner.tombstone_table("orders");
    let read = |sql: String| {
        query(
            &orders.connection,
            &Statement {
                sql,
                params: Vec::new(),
            },
        )
    };
    let mut rows = read("SELECT * FROM orders ORDER BY id, seq".to_owned());
    rows.extend(read(format!(
        "SELECT * FROM \"{tombstones}\" ORDER BY id, seq"
    )));
    rows
}

/// Commits `commits` in turn to `orders`; its rows and tombstones after each.
fn committed<D: SqlDialect>(orders: &Orders<D>, commits: &[Vec<Change>]) -> Vec<Vec<Vec<Value>>> {
    let mut sequence = 0;
    let mut after = Vec::new();
    for (segment, changes) in (1..).zip(commits) {
        stage(orders, segment, changes, &mut sequence);
        let plan = orders
            .planner
            .publish_as(
                &orders.staged,
                &orders.columns(),
                &pipeline("mine"),
                Epoch(1),
                &segments(&[segment]),
            )
            .unwrap();
        run_all(&orders.connection, &plan);
        after.push(held(orders));
    }
    after
}

/// The table `orders` of `WIDTH` columns, deleting hard or soft, read every way: by number as
/// SQLite reads it, by number in standard SQL, column by column in passes of one column, and in
/// passes of three (four where deletes mark, the fewest a pass reads there).
struct EveryWay {
    nth: Orders<Sqlite>,
    first: Orders<Limited>,
    column: Orders<Limited>,
    passes: Orders<Limited>,
}

impl EveryWay {
    fn new(hard: bool) -> Self {
        let shape = Shape {
            columns: WIDTH + 3,
            keys: 1,
            unchanged: true,
            soft: !hard,
        };
        let ordered = shape.widest(Some(Reading::Ordered), ValueAt::NthValue);
        let numbered = shape.widest(Some(Reading::Numbered), ValueAt::NthValue);
        let several = (ordered..numbered)
            .find(|limit| shape.pass(*limit) >= 3)
            .unwrap();
        assert_eq!(
            shape.pass(several),
            if hard { 3 } else { 4 },
            "hard: {hard}"
        );
        let every = Self {
            nth: Orders::new(Sqlite, WIDTH, hard, true),
            first: Orders::new(Limited::new(2_000, ValueAt::FirstValue), WIDTH, hard, true),
            column: Orders::new(Limited::new(ordered, ValueAt::NthValue), WIDTH, hard, true),
            passes: Orders::new(Limited::new(several, ValueAt::NthValue), WIDTH, hard, true),
        };
        let plans = [
            every.nth.plan(),
            every.first.plan(),
            every.column.plan(),
            every.passes.plan(),
        ];
        let readings = [
            Reading::Numbered,
            Reading::Numbered,
            Reading::Ordered,
            Reading::Ordered,
        ];
        for (plan, reading) in plans.iter().zip(readings) {
            let plan = plan.as_ref().unwrap();
            assert_eq!(
                super::width::reading_of(plan),
                Some(reading),
                "hard: {hard}"
            );
        }
        every
    }

    /// What `commits` leave in each way's table, after each commit.
    fn committed(&self, commits: &[Vec<Change>]) -> [Vec<Vec<Vec<Value>>>; 4] {
        [
            committed(&self.nth, commits),
            committed(&self.first, commits),
            committed(&self.column, commits),
            committed(&self.passes, commits),
        ]
    }
}

/// What `commits` leave in `orders` read every way, deleting hard or soft.
fn every_way(commits: &[Vec<Change>], hard: bool) -> [Vec<Vec<Vec<Value>>>; 4] {
    EveryWay::new(hard).committed(commits)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(nurt_testkit::cases(32)))]

    #[test]
    fn hard_changes_merge_alike_read_any_way(commits in commits()) {
        let [nth, first, column, passes] = every_way(&commits, true);
        prop_assert_eq!(&first, &nth);
        prop_assert_eq!(&column, &nth);
        prop_assert_eq!(&passes, &nth);
    }

    #[test]
    fn soft_changes_merge_alike_read_any_way(commits in commits()) {
        let [nth, first, column, passes] = every_way(&commits, false);
        prop_assert_eq!(&first, &nth);
        prop_assert_eq!(&column, &nth);
        prop_assert_eq!(&passes, &nth);
    }
}

/// An update of `key` setting `c0` to `c0` and flagging `c1` unchanged.
fn flagging(key: i64, c0: i64) -> Change {
    let mut values = [None; WIDTH];
    values[0] = Some(c0);
    Change {
        op: 1,
        key,
        flags: 1 << 2,
        values,
        at: None,
    }
}

/// An insert of `key` setting `c0` and `c1`.
fn inserting(key: i64, c0: i64, c1: i64) -> Change {
    let mut values = [None; WIDTH];
    values[0] = Some(c0);
    values[1] = Some(c1);
    Change {
        op: 0,
        key,
        flags: 0,
        values,
        at: None,
    }
}

/// A delete of `key` that says it deleted at `at`.
fn deleting(key: i64, at: i64) -> Change {
    Change {
        op: 2,
        key,
        flags: 0x8000,
        values: [None; WIDTH],
        at: Some(at),
    }
}

/// A truncate that says it deleted at `at`.
fn truncating(at: i64) -> Change {
    Change {
        op: 3,
        key: 0,
        flags: 0x8000,
        values: [None; WIDTH],
        at: Some(at),
    }
}

/// Each row of `orders`: its id, deletion time, `c0` and `c1`.
fn rows<D: SqlDialect>(orders: &Orders<D>) -> Vec<[Option<i64>; 4]> {
    let sql = "SELECT id, deleted_at, c0, c1 FROM orders ORDER BY id".to_owned();
    let integer = |value: &Value| match value {
        Value::Integer(value) => Some(*value),
        Value::Null => None,
        other => panic!("{other:?}"),
    };
    query(
        &orders.connection,
        &Statement {
            sql,
            params: Vec::new(),
        },
    )
    .iter()
    .map(|row| [&row[0], &row[1], &row[2], &row[3]].map(integer))
    .collect()
}

#[test]
fn flagged_columns_past_a_delete_and_a_truncate_merge_alike_read_any_way() {
    // Rows 1 and 2; then a delete of 1 and an update of it setting `c0` and flagging `c1`; then a
    // truncate and such an update of 2. Removed, a row leaves the update nothing to keep; marked,
    // it keeps its `c1`, and the update clears its mark.
    let commits = [
        vec![inserting(1, 1, 11), inserting(2, 2, 22)],
        vec![deleting(1, 5), flagging(1, 5)],
        vec![truncating(6), flagging(2, 7)],
    ];
    for hard in [true, false] {
        let kept = |c1: i64| (!hard).then_some(c1);
        let past_the_delete = vec![
            [Some(1), None, Some(5), kept(11)],
            [Some(2), None, Some(2), Some(22)],
        ];
        let mut past_the_truncate = vec![[Some(2), None, Some(7), kept(22)]];
        if !hard {
            past_the_truncate.insert(0, [Some(1), Some(6), Some(5), Some(11)]);
        }
        for (count, wanted) in [(2, past_the_delete), (3, past_the_truncate)] {
            let every = EveryWay::new(hard);
            let [nth, first, column, passes] = every.committed(&commits[..count]);
            let case = format!("hard: {hard}, commits: {count}");
            assert_eq!(first, nth, "{case}");
            assert_eq!(column, nth, "{case}");
            assert_eq!(passes, nth, "{case}");
            assert_eq!(rows(&every.nth), wanted, "{case}");
            assert_eq!(rows(&every.first), wanted, "{case}");
            assert_eq!(rows(&every.column), wanted, "{case}");
            assert_eq!(rows(&every.passes), wanted, "{case}");
        }
    }
}
