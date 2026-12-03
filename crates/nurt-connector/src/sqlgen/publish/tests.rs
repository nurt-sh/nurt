use rusqlite::types::Value;

use super::super::tests::{
    apply, create, database, pipeline, query, run_all, segments, table, value,
};
use super::super::{BulkStage, Column, STAGING_COLUMNS, SqlPlanner, Sqlite, Staged, Statement};
use crate::commit::ChildTable;
use crate::destination::{ChangeColumns, Deletion, HistoryColumns, MergeKey, RootKey};
use crate::error::{COLUMN_MISSING, ConnectorErrorKind, Result};
use crate::id::{Epoch, GenerationId, SegmentId};
use crate::types::LogicalType;

fn columns(names: &[&str]) -> Vec<Column> {
    names
        .iter()
        .map(|name| Column {
            name: (*name).to_owned(),
            declared: "INTEGER".to_owned(),
        })
        .collect()
}

/// How `orders` is written, by each way a table publishes: appended, merged plainly, by a change
/// stream with hard or soft deletes, as a history, plain or of a change stream, and as a child.
fn ways() -> Vec<(&'static str, Option<MergeKey>)> {
    let plain = MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    };
    let changes = |deletion, unchanged: Option<&str>| {
        Some(ChangeColumns {
            op: "op".into(),
            unchanged: unchanged.map(Into::into),
            deletion,
        })
    };
    let soft = || Deletion::Soft {
        at: "deleted_at".into(),
    };
    let history = || {
        Some(HistoryColumns {
            valid_from: "valid_from".into(),
            valid_to: "valid_to".into(),
            is_current: "is_current".into(),
            row_hash: "row_hash".into(),
        })
    };
    let root = Some(RootKey {
        table: "roots".into(),
        id: "id".into(),
        seq: "seq".into(),
    });
    let keyed = |changes, history, root| {
        Some(MergeKey {
            root,
            changes,
            history,
            ..plain.clone()
        })
    };
    vec![
        ("append", None),
        ("plain merge", Some(plain.clone())),
        (
            "hard changes",
            keyed(changes(Deletion::Hard, Some("unchanged")), None, None),
        ),
        (
            "soft changes",
            keyed(changes(soft(), Some("unchanged")), None, None),
        ),
        ("history", keyed(None, history(), None)),
        (
            "changes' history",
            keyed(changes(soft(), None), history(), None),
        ),
        ("child", keyed(None, None, root)),
    ]
}

/// Every column `orders` has: those any way of writing it names, and its data.
const HELD: [&str; 9] = [
    "id",
    "seq",
    "deleted_at",
    "valid_from",
    "valid_to",
    "is_current",
    "row_hash",
    "nickname",
    "price",
];

/// The columns `orders`' rows are written with where its columns are `held` and `merge` merges
/// them: `held`, and a change stream's op and unchanged flags.
fn written<'a>(held: &[&'a str], merge: Option<&'a MergeKey>) -> Vec<&'a str> {
    let changes = merge.and_then(|key| key.changes.as_ref());
    let directing = changes
        .into_iter()
        .flat_map(|changes| std::iter::once(&*changes.op).chain(changes.unchanged.as_deref()));
    held.iter().copied().chain(directing).collect()
}

/// The plan publishing the rows of `orders`, or of its `generation`, written by `merge` with the
/// columns `written`, into a target whose columns are `target`, each of which its staging holds.
fn published(
    merge: Option<&MergeKey>,
    generation: Option<GenerationId>,
    target: &[Column],
    written: &[&str],
) -> Result<Vec<Statement>> {
    let planner = SqlPlanner::try_new(Sqlite).unwrap();
    let owned = planner.own(&pipeline("mine"), "orders");
    let orders = Staged {
        name: "orders".to_owned(),
        generation,
        merge: merge.cloned(),
        rows: 1,
    };
    planner.publish(
        &owned,
        &orders,
        [target, target],
        written,
        Epoch(1),
        &segments(&[1]),
    )
}

/// Checks that `outcome` is a refusal as `column_missing` naming `nickname` and `price`.
fn refused(outcome: Result<Vec<Statement>>, context: &str) {
    let error = outcome.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Data, Some(COLUMN_MISSING)),
        "{context}: {error}"
    );
    assert!(!error.is_retryable(), "{context}");
    for missing in ["nickname", "price"] {
        assert!(error.to_string().contains(missing), "{context}: {error}");
    }
}

#[test]
fn a_publish_into_a_table_lacking_columns_its_rows_were_written_with_is_refused() {
    let lacking: Vec<&str> = HELD[..7].to_vec();
    for (way, merge) in ways() {
        let written = written(&HELD, merge.as_ref());
        // Every column the table holds, and a change stream's flags beside them.
        let whole = published(merge.as_ref(), None, &columns(&HELD), &written);
        whole.unwrap_or_else(|error| panic!("{way}: {error}"));
        refused(
            published(merge.as_ref(), None, &columns(&lacking), &written),
            way,
        );
        // A column of the staging the rows were not written with holds none of their values.
        let fewer = written
            .iter()
            .filter(|name| !["nickname", "price"].contains(name));
        let fewer: Vec<&str> = fewer.copied().collect();
        let held = published(merge.as_ref(), None, &columns(&lacking), &fewer);
        held.unwrap_or_else(|error| panic!("{way}: {error}"));
    }
}

#[test]
fn a_generation_lacking_columns_its_rows_were_written_with_is_refused() {
    let generation = Some(GenerationId(3));
    let target = columns(&["id"]);
    refused(
        published(None, generation, &target, &["id", "nickname", "price"]),
        "generation",
    );
    // The staging it shares with its table may hold other columns, which its rows hold no value
    // in.
    published(None, generation, &target, &["id"]).unwrap();
}

#[test]
fn a_publish_of_staged_rows_told_none_of_their_columns_is_refused() {
    for (way, merge) in ways() {
        let error = published(merge.as_ref(), None, &columns(&HELD), &[]).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{way}: {error}");
    }
}

#[test]
fn a_child_table_that_follows_its_root_publishes_told_no_columns() {
    let planner = SqlPlanner::try_new(Sqlite).unwrap();
    let (_, child) = ways().pop().expect("the last way is a child's");
    let child = child.expect("a child table merges");
    let root = child.root.clone().expect("a child table has a root");
    let roots = Staged {
        name: root.table.to_string(),
        generation: None,
        merge: Some(MergeKey {
            root: None,
            ..child.clone()
        }),
        rows: 1,
    };
    let listed = ChildTable {
        table: "orders".into(),
        merge: child,
    };
    let publishing = planner.publishing(vec![roots], &[listed]);
    let follows = publishing.iter().find(|staged| staged.name == "orders");
    let follows = follows.expect("the child table follows its root");
    let owned = planner.own(&pipeline("mine"), "orders");
    let held = columns(&HELD);
    let plan = planner.publish(
        &owned,
        follows,
        [&held, &held],
        &[],
        Epoch(1),
        &segments(&[1]),
    );
    plan.unwrap();
}

#[test]
fn written_columns_are_compared_with_the_table_s_as_the_database_compares_names() {
    let target = columns(&["id", "Nickname"]);
    published(None, None, &target, &["ID", "nickname"]).unwrap();
}

const FIELDS: [(&str, LogicalType, bool); 2] = [
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
];

/// The rows of `table`'s staging table, whole, in a fixed order.
fn staging_rows(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<Sqlite>,
    table: &str,
) -> Vec<Vec<Value>> {
    let sql = format!(
        "SELECT * FROM \"{}\" ORDER BY id",
        planner.staging_table(table)
    );
    query(
        connection,
        &Statement {
            sql,
            params: Vec::new(),
        },
    )
}

/// The rows of `table`, in a fixed order.
fn rows_in(connection: &rusqlite::Connection, table: &str) -> Vec<Vec<Value>> {
    let sql = format!("SELECT id, name FROM \"{table}\" ORDER BY id");
    query(
        connection,
        &Statement {
            sql,
            params: Vec::new(),
        },
    )
}

/// One `INSERT` of every row of `rows` into the table `bulk` names, as a database's bulk copy
/// writes them.
fn copied_in(bulk: &BulkStage, rows: &[[Value; 2]]) -> (String, Vec<Value>) {
    let names: Vec<String> = bulk
        .columns
        .iter()
        .map(|name| format!("\"{name}\""))
        .collect();
    let mut params = Vec::new();
    let mut tuples = Vec::new();
    for row in rows {
        params.extend(bulk.leading.iter().map(value));
        params.extend(row.iter().cloned());
        let first = params.len() - bulk.columns.len();
        let marks: Vec<String> = (1..=bulk.columns.len())
            .map(|offset| format!("?{}", first + offset))
            .collect();
        tuples.push(format!("({})", marks.join(", ")));
    }
    let sql = format!(
        "INSERT INTO \"{}\" ({}) VALUES {}",
        bulk.table,
        names.join(", "),
        tuples.join(", ")
    );
    (sql, params)
}

/// Publishes the three rows staged for `table` as `mine` at `epoch` in `segment`.
fn published_as(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<Sqlite>,
    table: &str,
    [epoch, segment]: [u64; 2],
) {
    let staged = Staged {
        name: table.to_owned(),
        generation: None,
        merge: None,
        rows: 3,
    };
    let held = [("id", "INTEGER"), ("name", "TEXT")].map(|(name, declared)| Column {
        name: name.to_owned(),
        declared: declared.to_owned(),
    });
    let plan = planner
        .publish_as(
            &staged,
            &held,
            &pipeline("mine"),
            Epoch(epoch),
            &segments(&[segment]),
        )
        .unwrap();
    run_all(connection, &plan);
}

#[test]
fn a_bulk_stage_names_what_a_row_stage_writes() {
    let (connection, planner) = database();
    let mine = pipeline("mine");
    let (rowwise, bulkwise) = (table("rowwise"), table("bulkwise"));
    for table in [&rowwise, &bulkwise] {
        apply(&connection, &planner, &create(table, &FIELDS)).unwrap();
    }
    let (epoch, segment, columns) = (Epoch(4), SegmentId(7), ["id", "name"]);
    let rows = [
        [Value::Integer(1), Value::Text("a".into())],
        [Value::Integer(2), Value::Null],
        [Value::Integer(3), Value::Text("c".into())],
    ];

    let statement = planner.stage_as(&rowwise, &mine, epoch, segment, &columns);
    let bulk = planner
        .stage_bulk(
            &planner.own(&mine, "bulkwise"),
            &bulkwise,
            epoch,
            segment,
            &columns,
        )
        .unwrap();
    assert_eq!(bulk.table, planner.staging_table("bulkwise"));
    assert_eq!(
        bulk.columns,
        [STAGING_COLUMNS.as_slice(), columns.as_slice()].concat()
    );
    assert_eq!(bulk.leading.as_slice(), &statement.params[..4]);

    for row in &rows {
        let params = statement
            .params
            .iter()
            .map(value)
            .chain(row.iter().cloned());
        connection
            .execute(&statement.sql, rusqlite::params_from_iter(params))
            .unwrap();
    }
    let (sql, params) = copied_in(&bulk, &rows);
    connection
        .execute(&sql, rusqlite::params_from_iter(params))
        .unwrap();

    let [by_row, by_copy] =
        ["rowwise", "bulkwise"].map(|name| staging_rows(&connection, &planner, name));
    assert_eq!(by_row.len(), 3);
    assert_eq!(by_row, by_copy);
    for name in ["rowwise", "bulkwise"] {
        published_as(&connection, &planner, name, [epoch.0, segment.0]);
    }
    let published = rows_in(&connection, "bulkwise");
    assert_eq!(published.len(), 3);
    assert_eq!(published, rows_in(&connection, "rowwise"));
}

#[test]
fn a_bulk_stage_refuses_a_reserved_column() {
    let (_, planner) = database();
    let owned = planner.own(&pipeline("mine"), "orders");
    for reserved in STAGING_COLUMNS {
        let error = planner
            .stage_bulk(
                &owned,
                &table("orders"),
                Epoch(1),
                SegmentId(1),
                &["id", reserved],
            )
            .unwrap_err();
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Config, Some("column_name_reserved")),
            "{reserved}"
        );
    }
}

#[test]
fn a_bulk_stage_refuses_another_tables_witness() {
    let (_, planner) = database();
    let owned = planner.own(&pipeline("mine"), "a");
    let (epoch, segment) = (Epoch(1), SegmentId(1));
    let refused = planner
        .stage_bulk(&owned, &table("b"), epoch, segment, &["id"])
        .unwrap_err();
    let as_stage = planner
        .stage(&owned, &table("b"), epoch, segment, &["id"])
        .unwrap_err();
    assert_eq!(refused.kind(), ConnectorErrorKind::Internal);
    assert_eq!(
        (refused.kind(), refused.code(), refused.to_string()),
        (as_stage.kind(), as_stage.code(), as_stage.to_string())
    );
}
