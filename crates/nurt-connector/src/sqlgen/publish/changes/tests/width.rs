//! A change stream's merge at the dialect's limit of a select list's columns: planned by number
//! where that fits, column by column where only that does, refused where neither does, and as wide
//! as it says.

use std::fmt::Write as _;

use rusqlite::Connection;
use rusqlite::limits::Limit;

use super::super::super::super::tests::{
    apply, columns, connection, create, digits, pipeline, run_all, segments, table,
};
use super::super::super::super::{
    Column, POSTGRESQL_MAX_COLUMNS, SqlDialect, SqlPlanner, Sqlite, Statement, Upserts, ValueAt,
};
use super::super::super::Staged;
use super::super::width::{Reading, Shape};
use crate::destination::{ChangeColumns, Deletion, MergeKey, TableRef};
use crate::error::{ConnectorErrorKind, Result};
use crate::id::Epoch;
use crate::types::LogicalType;

/// SQLite, its select lists said to hold at most `columns` and a select to read at most
/// `windows` windows of their own, reading a value at a number as `value_at` says.
#[derive(Debug)]
pub(super) struct Limited {
    pub(super) columns: usize,
    pub(super) windows: Option<usize>,
    pub(super) value_at: ValueAt,
}

impl Limited {
    /// SQLite, its select lists said to hold at most `columns`, reading values as `value_at` says.
    pub(super) fn new(columns: usize, value_at: ValueAt) -> Self {
        Self {
            columns,
            windows: None,
            value_at,
        }
    }
}

impl SqlDialect for Limited {
    fn placeholder(&self, index: usize) -> String {
        Sqlite.placeholder(index)
    }

    fn column_type(&self, logical: &LogicalType) -> Option<String> {
        Sqlite.column_type(logical)
    }

    fn columns(&self, table: &str) -> Statement {
        Sqlite.columns(table)
    }

    fn resolves(&self, name: &str) -> Statement {
        Sqlite.resolves(name)
    }

    fn folds(&self, name: &str) -> String {
        Sqlite.folds(name)
    }

    fn byte_at(&self, bytes: &str, position: usize) -> String {
        Sqlite.byte_at(bytes, position)
    }

    fn transactional_ddl(&self) -> bool {
        Sqlite.transactional_ddl()
    }

    fn lock_clause(&self) -> &'static str {
        Sqlite.lock_clause()
    }

    fn upserts(&self) -> Upserts {
        Sqlite.upserts()
    }

    fn value_at(&self) -> ValueAt {
        self.value_at
    }

    fn max_params(&self) -> usize {
        Sqlite.max_params()
    }

    fn max_columns(&self) -> usize {
        self.columns
    }

    fn max_windows(&self) -> Option<usize> {
        self.windows
    }
}

/// `Limited` but for its windows, which it reads as many of as `SqlDialect` gives a dialect that
/// declares none.
#[derive(Debug)]
pub(super) struct Defaulted(pub(super) Limited);

impl SqlDialect for Defaulted {
    fn placeholder(&self, index: usize) -> String {
        self.0.placeholder(index)
    }

    fn column_type(&self, logical: &LogicalType) -> Option<String> {
        self.0.column_type(logical)
    }

    fn columns(&self, table: &str) -> Statement {
        self.0.columns(table)
    }

    fn resolves(&self, name: &str) -> Statement {
        self.0.resolves(name)
    }

    fn folds(&self, name: &str) -> String {
        self.0.folds(name)
    }

    fn byte_at(&self, bytes: &str, position: usize) -> String {
        self.0.byte_at(bytes, position)
    }

    fn transactional_ddl(&self) -> bool {
        self.0.transactional_ddl()
    }

    fn lock_clause(&self) -> &'static str {
        self.0.lock_clause()
    }

    fn upserts(&self) -> Upserts {
        self.0.upserts()
    }

    fn value_at(&self) -> ValueAt {
        self.0.value_at()
    }

    fn max_params(&self) -> usize {
        self.0.max_params()
    }

    fn max_columns(&self) -> usize {
        self.0.max_columns()
    }
}

/// The merge key of `orders`, by `id` in `seq` order, deleting hard or soft, its rows flagging
/// columns where `flags` says.
fn key(hard: bool, flags: bool) -> MergeKey {
    MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: Some(ChangeColumns {
            op: "op".into(),
            unchanged: flags.then(|| "unchanged".into()),
            deletion: if hard {
                Deletion::Hard
            } else {
                Deletion::Soft {
                    at: "deleted_at".into(),
                }
            },
        }),
        history: None,
    }
}

/// A change stream's table `orders`, of an id, a sequence, a deletion time and `width` integer
/// columns `c0`, `c1`, …, created in a database of its own for `dialect`.
pub(super) struct Orders<D: SqlDialect> {
    pub(super) connection: Connection,
    pub(super) planner: SqlPlanner<D>,
    pub(super) table: TableRef,
    pub(super) staged: Staged,
    pub(super) width: usize,
}

impl<D: SqlDialect> Orders<D> {
    pub(super) fn new(dialect: D, width: usize, hard: bool, flags: bool) -> Self {
        let connection = connection();
        let planner = SqlPlanner::try_new(dialect).unwrap();
        run_all(&connection, &planner.bootstrap(&[]));
        let orders = TableRef {
            merge: Some(key(hard, flags)),
            ..table("orders")
        };
        let names: Vec<String> = (0..width).map(|column| format!("c{column}")).collect();
        let mut fields = vec![
            ("id", LogicalType::Int64, false),
            ("seq", LogicalType::Binary, false),
            ("deleted_at", LogicalType::Int64, true),
        ];
        fields.extend(
            names
                .iter()
                .map(|name| (name.as_str(), LogicalType::Int64, true)),
        );
        apply(&connection, &planner, &create(&orders, &fields)).unwrap();
        let tables = [
            "orders".to_owned(),
            planner.staging_table("orders"),
            planner.tombstone_table("orders"),
        ]
        .map(|name| columns(&connection, &planner, &name));
        let ready = planner.change_tables_of(&orders, [&tables[0], &tables[1], &tables[2]]);
        run_all(&connection, &ready.unwrap());
        run_all(&connection, &planner.key_indexes_of(&orders));
        let staged = Staged {
            name: "orders".to_owned(),
            generation: None,
            merge: orders.merge.clone(),
            rows: 1,
        };
        Self {
            connection,
            planner,
            table: orders,
            staged,
            width,
        }
    }

    /// The table's columns.
    pub(super) fn columns(&self) -> Vec<Column> {
        columns(&self.connection, &self.planner, "orders")
    }

    /// Fills the table with rows 1 to 4, and stages in segment 1 an update of each, a delete of
    /// 3, an insert of 9, and where it truncates, a truncate past every row; an update of 2 flags
    /// every column, where rows flag columns.
    pub(super) fn fill(&self, truncate: bool) {
        let staging = self.planner.staging_table("orders");
        let listed: Vec<String> = (0..self.width).map(|column| format!("c{column}")).collect();
        let listed = listed.join(", ");
        let values = |value: i64| vec![value.to_string(); self.width].join(", ");
        let changes = self
            .staged
            .merge
            .as_ref()
            .unwrap()
            .changes
            .as_ref()
            .unwrap();
        let flagging = changes.unchanged.is_some();
        let (flagged, unchanged) = if flagging {
            (
                format!("X'0000{}'", "01".repeat(self.width + 1)),
                ", unchanged",
            )
        } else {
            (String::new(), "")
        };
        let flag = |on: bool| match (flagging, on) {
            (false, _) => String::new(),
            (true, true) => format!(", {flagged}"),
            (true, false) => ", NULL".to_owned(),
        };
        let mut sql = String::new();
        for id in 1..=4 {
            write!(
                sql,
                "INSERT INTO orders (id, seq, {listed}) VALUES ({id}, {}, {});",
                digits(&id.to_string()),
                values(id)
            )
            .unwrap();
        }
        let mut change =
            |id: Option<i64>, seq: i64, op: i64, flagged: bool, at: Option<i64>| {
                let id = id.map_or("NULL".to_owned(), |id| id.to_string());
                let at = at.map_or("NULL".to_owned(), |at| at.to_string());
                write!(sql,
                "INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, \
                 deleted_at, op{unchanged}, {listed}) VALUES ('mine', 1, 1, {id}, {}, {at}, \
                 {op}{}, {});",
                digits(&seq.to_string()),
                flag(flagged),
                values(seq)
            ).unwrap();
            };
        for id in 1..=4 {
            change(Some(id), 100 + id, 1, id == 2, None);
        }
        change(Some(3), 110, 2, false, Some(7));
        change(Some(9), 111, 0, false, None);
        if truncate {
            change(None, 120, 3, false, Some(8));
        }
        self.connection.execute_batch(&sql).unwrap();
    }

    /// The plan publishing segment 1.
    pub(super) fn plan(&self) -> Result<Vec<Statement>> {
        self.planner.publish_as(
            &self.staged,
            &self.columns(),
            &pipeline("mine"),
            Epoch(1),
            &segments(&[1]),
        )
    }

    /// Runs `plan` on a connection whose select lists hold at most `limit` columns, then rolls
    /// it back; the database's message where it refuses a statement.
    pub(super) fn run(&self, plan: &[Statement], limit: usize) -> std::result::Result<(), String> {
        let limit = i32::try_from(limit).unwrap();
        let before = self
            .connection
            .set_limit(Limit::SQLITE_LIMIT_COLUMN, limit)
            .unwrap();
        self.connection.execute_batch("BEGIN").unwrap();
        let ran = plan.iter().try_for_each(|statement| {
            let params = statement
                .params
                .iter()
                .map(super::super::super::super::tests::value);
            self.connection
                .prepare(&statement.sql)
                .and_then(|mut prepared| prepared.execute(rusqlite::params_from_iter(params)))
                .map(drop)
                .map_err(|error| {
                    format!(
                        "{error}: {}",
                        &statement.sql[..statement.sql.len().min(300)]
                    )
                })
        });
        self.connection.execute_batch("ROLLBACK").unwrap();
        self.connection
            .set_limit(Limit::SQLITE_LIMIT_COLUMN, before)
            .unwrap();
        ran
    }
}

/// The shape of `orders` of `width` integer columns.
pub(super) fn shape(width: usize, hard: bool, flags: bool) -> Shape {
    Shape {
        columns: width + 3,
        keys: 1,
        unchanged: flags,
        soft: !hard,
    }
}

/// How `plan`, a change stream's, reads flagged columns.
pub(super) fn reading_of(plan: &[Statement]) -> Option<Reading> {
    let computed = &plan[0].sql;
    if computed.contains("_nurt_setting AS") {
        Some(Reading::Numbered)
    } else if computed.contains("_nurt_merged AS") {
        Some(Reading::Ordered)
    } else {
        None
    }
}

#[test]
fn a_merge_holds_as_many_columns_in_a_select_list_as_its_width_says() {
    // SQLite refuses a statement whose select list holds more columns than its limit: at the
    // width the plan's widest list is said to hold it runs, one column below it does not. It
    // does not count the rows it sorts, which reading column by column holds the widest.
    for (hard, flags, width) in [
        (true, true, 4),
        (true, true, 12),
        (false, true, 4),
        (false, true, 12),
        (true, false, 4),
        (false, false, 4),
    ] {
        let shape = shape(width, hard, flags);
        let readings: &[Option<Reading>] = if flags {
            &[Some(Reading::Numbered), Some(Reading::Ordered)]
        } else {
            &[None]
        };
        for reading in readings {
            let (listed, widest) = (
                shape.listed(*reading),
                shape.widest(*reading, ValueAt::NthValue),
            );
            let numbered = shape.widest(Some(Reading::Numbered), ValueAt::NthValue);
            if *reading == Some(Reading::Ordered) && widest >= numbered {
                // As narrow by number, which is planned where both fit.
                continue;
            }
            // A dialect whose select lists hold exactly that many plans this reading.
            let orders = Orders::new(Limited::new(widest, ValueAt::NthValue), width, hard, flags);
            orders.fill(true);
            let plan = orders.plan().unwrap();
            let case = format!("hard: {hard}, flags: {flags}, width: {width}, {reading:?}");
            assert_eq!(reading_of(&plan), *reading, "{case}");
            assert_eq!(orders.run(&plan, listed), Ok(()), "{case}");
            let refused = orders.run(&plan, listed - 1).unwrap_err();
            assert!(refused.contains("too many columns"), "{case}: {refused}");
        }
    }
}

#[test]
fn a_merge_reads_flags_by_number_where_that_fits_then_column_by_column_then_is_refused() {
    for hard in [true, false] {
        let (width, flags) = (12, true);
        let numbered =
            shape(width, hard, flags).widest(Some(Reading::Numbered), ValueAt::FirstValue);
        let ordered = shape(width, hard, flags).widest(Some(Reading::Ordered), ValueAt::FirstValue);
        assert!(ordered < numbered, "hard: {hard}");
        for (limit, reading) in [
            (numbered + 1, Some(Reading::Numbered)),
            (numbered, Some(Reading::Numbered)),
            (numbered - 1, Some(Reading::Ordered)),
            (ordered, Some(Reading::Ordered)),
        ] {
            let orders = Orders::new(Limited::new(limit, ValueAt::FirstValue), width, hard, flags);
            let plan = orders.plan().unwrap();
            assert_eq!(reading_of(&plan), reading, "hard: {hard}, limit {limit}");
            orders
                .planner
                .merges(&orders.table, &orders.columns())
                .unwrap();
        }
        // Past the narrower reading too, a commit is refused, and a table writer before it, as
        // wider than a table one column narrower, which merges.
        let narrower = |width| {
            Orders::new(
                Limited::new(ordered - 1, ValueAt::FirstValue),
                width,
                hard,
                flags,
            )
        };
        refused_as(&narrower(width), width + 2, hard);
        assert_eq!(
            reading_of(&narrower(width - 1).plan().unwrap()),
            Some(Reading::Ordered)
        );
    }
    // A table whose rows flag nothing has one reading, refused one column short.
    let unflagged = shape(6, true, false).widest(None, ValueAt::NthValue);
    for (limit, refused) in [(unflagged, false), (unflagged - 1, true)] {
        let orders = Orders::new(Limited::new(limit, ValueAt::NthValue), 6, true, false);
        assert_eq!(orders.plan().is_err(), refused, "limit {limit}");
        let merges = orders.planner.merges(&orders.table, &orders.columns());
        assert_eq!(merges.is_err(), refused, "limit {limit}");
    }
}

/// A limit and the value seen, as a refusal holds them.
fn counts(limit: usize, actual: usize) -> (u64, u64) {
    (
        u64::try_from(limit).unwrap(),
        u64::try_from(actual).unwrap(),
    )
}

/// The name a refusal of a change stream's table too wide to merge gives its limit.
const COLUMNS: &str = "columns of a change stream's table";

/// Checks that the commit of `orders` is refused, and a table writer of it before, as a table of
/// more columns than the widest its dialect merges, `widest`.
fn refused_as<D: SqlDialect>(orders: &Orders<D>, widest: usize, hard: bool) {
    let refusals = [
        orders.plan().map(drop).unwrap_err(),
        orders
            .planner
            .merges(&orders.table, &orders.columns())
            .unwrap_err(),
    ];
    for refused in refusals {
        assert_eq!(refused.kind(), ConnectorErrorKind::Data, "hard: {hard}");
        assert_eq!(refused.code(), Some("limit_exceeded"), "hard: {hard}");
        let limit = refused.limit().unwrap();
        assert_eq!(limit.name, COLUMNS, "hard: {hard}");
        let wanted = counts(widest, orders.columns().len());
        assert_eq!((limit.limit, limit.actual), wanted, "hard: {hard}");
    }
}

#[test]
fn a_merge_reads_column_by_column_only_within_the_dialect_s_windows() {
    for hard in [true, false] {
        // Of 12 integer columns and the deletion time a row may flag, where deletes mark the time
        // is read apart.
        let (width, windows) = (12, if hard { 13 } else { 12 });
        let ordered = shape(width, hard, true).widest(Some(Reading::Ordered), ValueAt::NthValue);
        let at = |windows: usize, value_at: ValueAt| Limited {
            columns: ordered,
            windows: Some(windows),
            value_at,
        };
        let orders = Orders::new(at(windows, ValueAt::NthValue), width, hard, true);
        assert_eq!(reading_of(&orders.plan().unwrap()), Some(Reading::Ordered));
        // A window fewer merges a table a column narrower, and refuses this one as wider.
        let orders = Orders::new(at(windows - 1, ValueAt::NthValue), width, hard, true);
        refused_as(&orders, width + 2, hard);
        let narrower = Orders::new(at(windows - 1, ValueAt::NthValue), width - 1, hard, true);
        assert_eq!(
            reading_of(&narrower.plan().unwrap()),
            Some(Reading::Ordered)
        );
        // Read by number in standard SQL, each column is a window of its own too: of 13 where
        // deletes mark too, past 12, which reading one by one keeps within where the time is read
        // apart.
        let wide = Limited {
            columns: 2_000,
            windows: Some(12),
            value_at: ValueAt::FirstValue,
        };
        let orders = Orders::new(wide, width, hard, true);
        if hard {
            refused_as(&orders, width + 2, hard);
        } else {
            assert_eq!(reading_of(&orders.plan().unwrap()), Some(Reading::Ordered));
        }
    }
}

#[test]
fn sqlite_reads_as_many_columns_one_by_one_as_it_says() {
    assert_eq!(Sqlite.max_windows(), Some(64));
    for hard in [true, false] {
        // 64 windows of their own in one pass: 63 integer columns and the deletion time a row may
        // flag, and where deletes mark, 64 integer columns, the time read apart. SQLite nests
        // each pass in the next, and takes fewer windows in several.
        let width = if hard { 63 } else { 64 };
        let shape = shape(width, hard, true);
        let columns = (1..2_000)
            .find(|columns| shape.pass(*columns) >= 64)
            .unwrap();
        // Read by number in standard SQL, each column's value is sorted with a key of its own.
        let numbered = shape.widest(Some(Reading::Numbered), ValueAt::FirstValue);
        assert!(columns < numbered, "hard: {hard}");
        let dialect = Limited {
            columns,
            windows: Sqlite.max_windows(),
            value_at: ValueAt::FirstValue,
        };
        let orders = Orders::new(dialect, width, hard, true);
        orders.fill(true);
        let plan = orders.plan().unwrap();
        assert_eq!(reading_of(&plan), Some(Reading::Ordered), "hard: {hard}");
        let passes = plan
            .iter()
            .filter(|statement| statement.sql.contains("_nurt_merged_"));
        assert_eq!(passes.count(), 0, "hard: {hard}");
        assert_eq!(orders.run(&plan, 2_000), Ok(()), "hard: {hard}");
    }
}

#[test]
fn sqlite_merges_the_widest_table_read_by_number_and_refuses_one_wider() {
    assert_eq!(Sqlite.max_columns(), 2_000);
    for hard in [true, false] {
        // The widest table read by number within the columns SQLite takes.
        let fits = (1..2_000)
            .rev()
            .find(|width| {
                shape(*width, hard, true).widest(Some(Reading::Numbered), ValueAt::NthValue)
                    <= 2_000
            })
            .unwrap();
        let orders = Orders::new(Sqlite, fits, hard, true);
        orders.fill(true);
        let plan = orders.plan().unwrap();
        assert_eq!(reading_of(&plan), Some(Reading::Numbered), "hard: {hard}");
        assert_eq!(orders.run(&plan, 2_000), Ok(()), "hard: {hard}");
        // One column wider, SQLite would read it column by column, more windows than it takes:
        // it is refused as wider than the widest table SQLite merges.
        let orders = Orders::new(Sqlite, fits + 1, hard, true);
        let windows =
            shape(fits + 1, hard, true).windows(Some(Reading::Ordered), ValueAt::NthValue);
        assert!(windows > 64, "hard: {hard}");
        refused_as(&orders, fits + 3, hard);
    }
}

#[test]
fn a_merge_reads_columns_one_by_one_in_passes_as_wide_as_the_limit_leaves_room_for() {
    // Each pass sorts the row it reads with the byte of a set flag, and a key and a value for each
    // column it reads, and leaves a column to spare: a limit of that row and eleven more columns
    // leaves room for five.
    for hard in [true, false] {
        let (width, windows): (usize, usize) = (12, if hard { 13 } else { 12 });
        let shape = shape(width, hard, true);
        let limit = shape
            .listed(Some(Reading::Ordered))
            .max(shape.sorted(Some(Reading::Ordered), ValueAt::NthValue) + 8);
        assert_eq!(shape.pass(limit), 5, "hard: {hard}");
        // One column fewer leaves no room for the fifth beside the spare one.
        assert_eq!(shape.pass(limit - 1), 4, "hard: {hard}");
        let orders = Orders::new(Limited::new(limit, ValueAt::NthValue), width, hard, true);
        orders.fill(true);
        let plan = orders.plan().unwrap();
        assert_eq!(reading_of(&plan), Some(Reading::Ordered), "hard: {hard}");
        let passes = plan
            .iter()
            .map(|statement| statement.sql.matches("_nurt_merged_").count() / 2)
            .max()
            .unwrap();
        assert_eq!(passes, windows.div_ceil(5) - 1, "hard: {hard}");
        assert_eq!(orders.run(&plan, 2_000), Ok(()), "hard: {hard}");
    }
}

#[test]
fn each_database_s_limit_reads_up_to_its_figures() {
    // ADR 0027's figures, with a one-column key, in PostgreSQL's limits, the default's, read by
    // `FIRST_VALUE`, and SQLite's, each of 64 windows: the widest table read by number, then column
    // by column where one is, deletes removing or marking, past which a merge is refused.
    let postgresql = Defaulted(Limited::new(POSTGRESQL_MAX_COLUMNS, ValueAt::NthValue));
    let default = Defaulted(Limited::new(1_000, ValueAt::FirstValue));
    assert_eq!(postgresql.max_windows(), Some(64));
    figures(&postgresql, true, 829, None);
    figures(&postgresql, false, 826, None);
    figures(&default, true, 66, None);
    figures(&default, false, 66, Some(67));
    figures(&Sqlite, true, 997, None);
    figures(&Sqlite, false, 994, None);
    // A dialect lifting the windows' bound reads by `FIRST_VALUE` as wide as its sorted rows hold,
    // then column by column as wide as its select lists do.
    let lifted = Limited::new(1_000, ValueAt::FirstValue);
    figures(&lifted, true, 250, Some(992));
    figures(&lifted, false, 248, Some(979));
}

/// Checks that `dialect` reads by number a table of up to `numbered` columns, then column by
/// column one of up to `ordered`, where there is one, and refuses one wider.
fn figures<D: SqlDialect>(dialect: &D, hard: bool, numbered: usize, ordered: Option<usize>) {
    let of = |columns| Shape {
        columns,
        keys: 1,
        unchanged: true,
        soft: !hard,
    };
    let case = format!("{} columns, hard: {hard}", dialect.max_columns());
    let reading = |columns| of(columns).reading(dialect).ok().flatten();
    assert_eq!(reading(numbered), Some(Reading::Numbered), "{case}");
    let widest = match ordered {
        Some(ordered) => {
            assert_eq!(reading(numbered + 1), Some(Reading::Ordered), "{case}");
            assert_eq!(reading(ordered), Some(Reading::Ordered), "{case}");
            ordered
        }
        None => numbered,
    };
    // One column wider is refused as wider than the widest table the dialect merges.
    let refused = of(widest + 1).reading(dialect).unwrap_err();
    let limit = refused.limit().unwrap();
    assert_eq!(limit.name, COLUMNS, "{case}");
    let wanted = counts(widest, widest + 1);
    assert_eq!((limit.limit, limit.actual), wanted, "{case}");
}

#[test]
fn the_default_dialect_reads_at_most_64_windows() {
    // By default a dialect reads 64 windows (ADR 0027). By `FIRST_VALUE`, a table of 63 integer
    // columns needs 64 by number; where deletes mark, one of 64 needs 64 column by column.
    for hard in [true, false] {
        let width = if hard { 63 } else { 64 };
        let at = |width| {
            Orders::new(
                Defaulted(Limited::new(1_000, ValueAt::FirstValue)),
                width,
                hard,
                true,
            )
        };
        let reading = if hard {
            Reading::Numbered
        } else {
            Reading::Ordered
        };
        let orders = at(width);
        assert_eq!(
            reading_of(&orders.plan().unwrap()),
            Some(reading),
            "hard: {hard}"
        );
        orders
            .planner
            .merges(&orders.table, &orders.columns())
            .unwrap();
        refused_as(&at(width + 1), width + 3, hard);
    }
}
