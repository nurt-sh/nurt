use rusqlite::types::Value;

use super::super::tests::{Short, apply, columns, connection, create, pipeline, query, run, table};
use super::super::{SqlDialect, SqlPlanner, SqlValue, Statement};
use crate::error::ConnectorErrorKind;
use crate::types::LogicalType;

/// A table name past PostgreSQL's 63 bytes once its staging's index is named for it.
const LONG: &str = "orders_by_region_and_by_customer_segment_north_of_the_river";

/// The index `name` of `table`, made as the index by pipeline, epoch and segment was.
fn by_pipeline(name: &str, table: &str) -> Statement {
    Statement {
        sql: format!(
            "CREATE INDEX \"{name}\" ON \"{table}\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
             \"_nurt_segment\")"
        ),
        params: Vec::new(),
    }
}

/// The names of the indexes `unretired` answers with.
fn listed<D: SqlDialect>(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<D>,
) -> Vec<String> {
    let unretired = planner.unretired().expect("SQLite lists indexes by column");
    query(connection, &unretired)
        .into_iter()
        .map(|row| match &row[..] {
            [Value::Text(name), Value::Text(_)] => name.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// A database of identifiers of 63 bytes whose tables `LONG`, `events` and `theirs` have their
/// staging indexed both by pipeline and by epoch and segment, beside a user's table, which no
/// pipeline owns, indexed by a column named as the staging's pipeline column.
fn both_indexed() -> (rusqlite::Connection, SqlPlanner<Short<63>>) {
    let connection = connection();
    let planner = SqlPlanner::try_new(Short::<63>).unwrap();
    for statement in planner.bootstrap(&[]) {
        run(&connection, &statement);
    }
    let fields = [("id", LogicalType::Int64, false)];
    for name in [LONG, "events", "theirs"] {
        apply(&connection, &planner, &create(&table(name), &fields)).unwrap();
        let staging = planner.staging_table(name);
        run(
            &connection,
            &by_pipeline(&planner.retired_index_name(&staging), &staging),
        );
        run(&connection, &planner.staged_index_of(&table(name)));
    }
    connection
        .execute_batch(
            "CREATE TABLE audit (\"_nurt_pipeline\" TEXT); \
             CREATE INDEX audit_by_pipeline ON audit (\"_nurt_pipeline\")",
        )
        .unwrap();
    (connection, planner)
}

#[test]
fn retirements_drop_the_index_by_pipeline_of_each_owned_staging_alone_cut_or_not() {
    let (connection, planner) = both_indexed();
    let long = planner.retired_index_name(&planner.staging_table(LONG));
    assert!(long.starts_with("_nurt_fit_"), "{long}: cut to 63 bytes");
    let theirs = planner.retired_index_name(&planner.staging_table("theirs"));
    let mut before = listed(&connection, &planner);
    before.sort();
    let mut expected = vec![
        long.clone(),
        planner.retired_index_name(&planner.staging_table("events")),
        theirs.clone(),
        "audit_by_pipeline".to_owned(),
    ];
    expected.sort();
    assert_eq!(before, expected);
    let mine = pipeline("mine");
    let owned = [planner.own(&mine, LONG), planner.own(&mine, "events")];
    let answered = unretired_rows(&connection, &planner);
    // Only the owned tables whose index the read lists are checked: not one listed for none.
    let retiring = planner
        .retiring([LONG, "events", "orders"], &answered)
        .unwrap();
    assert_eq!(retiring, [LONG, "events"]);
    let retirements = planner.retirements(&owned, &answered).unwrap();
    let tables: Vec<&str> = retirements.iter().map(|plan| plan.table.as_str()).collect();
    assert_eq!(
        tables,
        [planner.staging_table(LONG), planner.staging_table("events")]
    );
    for retirement in &retirements {
        assert_eq!(retirement.lock, None, "SQLite takes no lock");
        run(&connection, &retirement.statement);
    }
    let mut after = listed(&connection, &planner);
    after.sort();
    assert_eq!(after, [theirs, "audit_by_pipeline".to_owned()]);
    // The index a commit reads by stands, and the target's columns are untouched.
    let staging = planner.staging_table("events");
    let indexes = Statement {
        sql: format!(
            "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = '{staging}'"
        ),
        params: Vec::new(),
    };
    let kept = [[Value::Text(planner.staged_index_name(&staging))]];
    assert_eq!(query(&connection, &indexes), kept);
    assert_eq!(columns(&connection, &planner, "events").len(), 1);
    // Once dropped, the read finds nothing of the pipeline's, so nothing is planned.
    let answered = unretired_rows(&connection, &planner);
    assert_eq!(answered.len(), 2, "{answered:?}");
    assert!(planner.retirements(&owned, &answered).unwrap().is_empty());
}

/// The rows `unretired` answers with.
fn unretired_rows<D: SqlDialect>(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<D>,
) -> Vec<Vec<SqlValue>> {
    let unretired = planner.unretired().expect("SQLite lists indexes by column");
    query(connection, &unretired)
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match value {
                    Value::Text(text) => SqlValue::Text(text),
                    other => panic!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

#[test]
fn an_index_of_the_retired_name_on_a_renamed_copy_of_a_staging_is_kept() {
    let (connection, planner) = both_indexed();
    // A user keeps a copy of the staging of `events` under another name, the index by pipeline
    // with it, and the table's staging is made again without it.
    let staging = planner.staging_table("events");
    let index = planner.retired_index_name(&staging);
    connection
        .execute_batch(&format!("ALTER TABLE \"{staging}\" RENAME TO events_copy"))
        .unwrap();
    let fields = [("id", LogicalType::Int64, false)];
    apply(&connection, &planner, &create(&table("events"), &fields)).unwrap();
    let answered = unretired_rows(&connection, &planner);
    let owned = [planner.own(&pipeline("mine"), "events")];
    assert_eq!(planner.retiring(["events"], &answered).unwrap(), [""; 0]);
    let retirements = planner.retirements(&owned, &answered).unwrap();
    assert!(retirements.is_empty(), "{retirements:#?}");
    let on_copy = Statement {
        sql: "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'events_copy' \
              AND name = ?1"
            .to_owned(),
        params: vec![SqlValue::Text(index.clone())],
    };
    assert_eq!(query(&connection, &on_copy), [[Value::Text(index)]]);
}

#[test]
fn a_retirement_locks_its_staging_where_the_dialect_locks_without_waiting() {
    let planner = SqlPlanner::try_new(super::super::tests::staging::Locking::<false>).unwrap();
    let staging = planner.staging_table("events");
    let answered = [vec![
        SqlValue::Text(planner.retired_index_name(&staging)),
        SqlValue::Text(staging.clone()),
    ]];
    let owned = [planner.own(&pipeline("mine"), "events")];
    let retirements = planner.retirements(&owned, &answered).unwrap();
    let locks: Vec<Option<String>> = retirements
        .iter()
        .map(|plan| plan.lock.as_ref().map(|lock| lock.sql.clone()))
        .collect();
    assert_eq!(locks, [Some(format!("LOCK \"{staging}\""))]);
}

#[test]
fn a_retirement_read_answering_no_name_or_a_table_yet_to_be_created_is_a_bug() {
    let planner = SqlPlanner::try_new(Short::<63>).unwrap();
    let owned = [planner.own(&pipeline("mine"), "events")];
    let index = planner.retired_index_name(&planner.staging_table("events"));
    // No name, or the name of an index alone, as a read that does not say its table answers.
    for nameless in [
        vec![SqlValue::Integer(1)],
        vec![SqlValue::Text(index.clone())],
        vec![SqlValue::Text(index), SqlValue::Integer(1)],
    ] {
        let nameless = [nameless];
        let error = planner.retirements(&owned, &nameless).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{nameless:?}");
        let error = planner.retiring(["events"], &nameless).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{nameless:?}");
    }
    let claiming = [planner.claiming(&pipeline("mine"), "events")];
    let error = planner.retirements(&claiming, &[]).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    // A dialect that does not say lists nothing to retire.
    let silent = SqlPlanner::try_new(super::super::tests::staging::Locking::<false>).unwrap();
    assert_eq!(silent.unretired(), None);
}
