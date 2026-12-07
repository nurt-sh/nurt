use rusqlite::Connection;
use rusqlite::limits::Limit;

use super::super::tests::{apply, columns, connection, create, run_all, table, value};
use super::super::{SqlDialect, SqlPlanner, Sqlite, Statement, Upserts};
use super::base32;
use crate::destination::{ChangeColumns, Deletion, MergeKey, TableChange, TableRef};
use crate::error::{ConnectorError, ConnectorErrorKind};
use crate::types::{Field, LogicalType};

#[test]
fn bytes_in_base_32_are_rfc_4648_s_lower_case_without_padding() {
    for (bytes, text) in [
        ("", ""),
        ("f", "my"),
        ("foo", "mzxw6"),
        ("foob", "mzxw6yq"),
        ("fooba", "mzxw6ytb"),
        ("foobar", "mzxw6ytboi"),
    ] {
        assert_eq!(base32(bytes.as_bytes()), text, "{bytes}");
    }
}

/// SQLite, its tables said to hold at most as many columns as it holds, or any number where it
/// holds none.
#[derive(Debug)]
struct Holding(Option<usize>);

impl SqlDialect for Holding {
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

    fn transactional_ddl(&self) -> bool {
        Sqlite.transactional_ddl()
    }

    fn upserts(&self) -> Upserts {
        Sqlite.upserts()
    }

    fn max_table_columns(&self) -> Option<usize> {
        self.0
    }
}

/// The columns the tables of the database [`held`] makes hold at most.
const MAX: usize = 12;

/// A database whose tables hold at most [`MAX`] columns, with the catalog, and a planner for it
/// whose dialect holds `columns`.
fn held(columns: Option<usize>) -> (Connection, SqlPlanner<Holding>) {
    let connection = connection();
    connection
        .set_limit(Limit::SQLITE_LIMIT_COLUMN, i32::try_from(MAX).unwrap())
        .unwrap();
    let planner = SqlPlanner::try_new(Holding(columns)).unwrap();
    run_all(&connection, &planner.bootstrap(&[]));
    (connection, planner)
}

/// The table `orders`, merging a change stream by `id` whose rows flag columns unchanged.
fn changed() -> TableRef {
    TableRef {
        merge: Some(MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: None,
            changes: Some(ChangeColumns {
                op: "op".into(),
                unchanged: Some("unchanged".into()),
                deletion: Deletion::Hard,
            }),
            history: None,
        }),
        ..table("orders")
    }
}

/// The creation of `table` with an `id`, a `seq` and more integer columns, `width` in all.
fn of_width(table: &TableRef, width: usize) -> TableChange {
    let names: Vec<String> = (2..width).map(|column| format!("c{column}")).collect();
    let mut fields = vec![
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
    ];
    fields.extend(
        names
            .iter()
            .map(|name| (name.as_str(), LogicalType::Int64, true)),
    );
    create(table, &fields)
}

/// The database's refusal of `plan` in `connection`, where it refuses one of its statements.
fn refused(connection: &Connection, plan: &[Statement]) -> Option<String> {
    plan.iter().find_map(|statement| {
        let params = rusqlite::params_from_iter(statement.params.iter().map(value));
        connection
            .execute(&statement.sql, params)
            .err()
            .map(|error| error.to_string())
    })
}

/// Checks that `refusal` is the limit of a table's columns, at `limit`, a table of `actual`.
fn exceeds(refusal: &ConnectorError, limit: usize, actual: usize) {
    assert_eq!(refusal.kind(), ConnectorErrorKind::Data, "{refusal}");
    assert_eq!(refusal.code(), Some("limit_exceeded"), "{refusal}");
    let exceeded = refusal.limit().unwrap();
    assert_eq!(exceeded.name, "columns of a table");
    let counts = [limit, actual].map(|count| u64::try_from(count).unwrap());
    assert_eq!([exceeded.limit, exceeded.actual], counts, "{refusal}");
}

#[test]
fn sqlite_stages_a_table_as_wide_as_its_staging_holds_and_refuses_one_column_more() {
    // SQLite's tables hold two thousand columns, and a staging four of them.
    let planner = SqlPlanner::try_new(Sqlite).unwrap();
    let connection = connection();
    run_all(&connection, &planner.bootstrap(&[]));
    apply(&connection, &planner, &of_width(&table("wide"), 1_996)).unwrap();
    let wider = of_width(&table("wider"), 1_997);
    let refusal = planner.change_of(&wider, [&[], &[], &[]]).unwrap_err();
    exceeds(&refusal, 1_996, 1_997);
    // SQLite refuses what a dialect that says nothing plans for it.
    let unheld = SqlPlanner::try_new(Holding(None)).unwrap();
    let plan = unheld.change_of(&wider, [&[], &[], &[]]).unwrap();
    let refusal = refused(&connection, &plan).unwrap();
    assert!(refusal.contains("too many columns"), "{refusal}");
}

#[test]
fn a_table_whose_staging_would_hold_more_columns_than_the_database_s_tables_is_refused() {
    // A staging holds four columns of its own beside the table's.
    let (connection, planner) = held(Some(MAX));
    apply(&connection, &planner, &of_width(&table("orders"), MAX - 4)).unwrap();
    let staging = columns(&connection, &planner, "_nurt_staging__orders");
    assert_eq!(staging.len(), MAX);
    let (connection, planner) = held(Some(MAX));
    let wider = of_width(&table("orders"), MAX - 3);
    let refusal = apply(&connection, &planner, &wider).unwrap_err();
    exceeds(&refusal, MAX - 4, MAX - 3);
    // The database refuses what a dialect that says nothing plans for it.
    let (connection, planner) = held(None);
    let plan = planner.change_of(&wider, [&[], &[], &[]]).unwrap();
    let refusal = refused(&connection, &plan).unwrap();
    assert!(refusal.contains("too many columns"), "{refusal}");
}

#[test]
fn a_column_its_staging_has_no_room_for_is_refused() {
    let (connection, planner) = held(Some(MAX));
    let orders = table("orders");
    apply(&connection, &planner, &of_width(&orders, MAX - 4)).unwrap();
    let added = TableChange::AddColumn {
        table: orders.clone(),
        field: Field::new("more", LogicalType::Int64, true),
    };
    let refusal = apply(&connection, &planner, &added).unwrap_err();
    exceeds(&refusal, MAX - 4, MAX - 3);
    let names = [
        "orders",
        "_nurt_staging__orders",
        "_nurt_tombstones__orders",
    ];
    let [target, staging, tombstones] = names.map(|name| columns(&connection, &planner, name));
    let (_, unheld) = held(None);
    let plan = unheld
        .change_of(&added, [&target, &staging, &tombstones])
        .unwrap();
    let refusal = refused(&connection, &plan).unwrap();
    assert!(refusal.contains("too many columns"), "{refusal}");
}

#[test]
fn a_staging_made_again_counts_the_columns_it_copies_from_its_table() {
    // A table whose staging was lost, and that gained a column outside the pipeline, makes its
    // staging again with that column too.
    let (connection, planner) = held(Some(MAX));
    let orders = table("orders");
    let created = of_width(&orders, MAX - 4);
    apply(&connection, &planner, &created).unwrap();
    connection
        .execute_batch(
            "ALTER TABLE orders ADD COLUMN extra INTEGER; DROP TABLE _nurt_staging__orders",
        )
        .unwrap();
    let target = columns(&connection, &planner, "orders");
    let refusal = planner
        .change_of(&created, [&target, &[], &[]])
        .unwrap_err();
    exceeds(&refusal, MAX - 4, MAX - 3);
    let (_, unheld) = held(None);
    let plan = unheld.change_of(&created, [&target, &[], &[]]).unwrap();
    let refusal = refused(&connection, &plan).unwrap();
    assert!(refusal.contains("too many columns"), "{refusal}");
}

#[test]
fn a_table_wider_than_its_staging_is_held_to_the_limit_itself() {
    // A table that gained columns outside the pipeline, which its staging lacks, may be wider than
    // its staging; a column added to it is counted against the limit in the table.
    let connection = connection();
    let planner = SqlPlanner::try_new(Holding(Some(MAX))).unwrap();
    run_all(&connection, &planner.bootstrap(&[]));
    let orders = table("orders");
    apply(&connection, &planner, &of_width(&orders, 4)).unwrap();
    for column in 0..MAX - 4 {
        let gained = format!("ALTER TABLE orders ADD COLUMN x{column} INTEGER");
        connection.execute_batch(&gained).unwrap();
    }
    let more = TableChange::AddColumn {
        table: orders,
        field: Field::new("more", LogicalType::Int64, true),
    };
    let refusal = apply(&connection, &planner, &more).unwrap_err();
    exceeds(&refusal, MAX, MAX + 1);
}

#[test]
fn a_change_stream_s_staging_counts_its_op_and_its_flags() {
    let orders = changed();
    let names = [
        "orders",
        "_nurt_staging__orders",
        "_nurt_tombstones__orders",
    ];
    // Its staging holds the op and the flags beside its own four columns and the table's.
    let (connection, planner) = held(Some(MAX));
    apply(&connection, &planner, &of_width(&orders, MAX - 6)).unwrap();
    let [target, staging, tombstones] = names.map(|name| columns(&connection, &planner, name));
    let ready = planner.change_tables_of(&orders, [&target, &staging, &tombstones]);
    run_all(&connection, &ready.unwrap());
    let staging = columns(&connection, &planner, "_nurt_staging__orders");
    assert_eq!(staging.len(), MAX);
    let (connection, planner) = held(Some(MAX));
    let refusal = apply(&connection, &planner, &of_width(&orders, MAX - 5)).unwrap_err();
    exceeds(&refusal, MAX - 6, MAX - 5);
    // Where its staging was made without room for them, it is refused them where they are
    // added, as the database would refuse them.
    let (connection, unheld) = held(None);
    apply(&connection, &unheld, &of_width(&orders, MAX - 5)).unwrap();
    let [target, staging, tombstones] = names.map(|name| columns(&connection, &planner, name));
    let tables = [target.as_slice(), &staging, &tombstones];
    let refusal = planner.change_tables_of(&orders, tables).unwrap_err();
    exceeds(&refusal, MAX - 6, MAX - 5);
    let plan = unheld.change_tables_of(&orders, tables).unwrap();
    let refusal = refused(&connection, &plan).unwrap();
    assert!(refusal.contains("too many columns"), "{refusal}");
}

#[test]
fn a_dialect_that_says_nothing_holds_a_table_to_no_width() {
    let planner = SqlPlanner::try_new(Holding(None)).unwrap();
    let wide = of_width(&changed(), 10_000);
    assert!(planner.change_of(&wide, [&[], &[], &[]]).is_ok());
    assert_eq!(Sqlite.max_table_columns(), Some(2_000));
}
