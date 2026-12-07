//! What a commit reads of staging, by SQLite's plans: only what it publishes.

use rusqlite::Connection;
use rusqlite::types::Value;

use super::super::{Clear, SqlDialect, SqlPlanner, Sqlite, Staged, Statement};
use super::{
    apply, columns, create, database, keyed, pipeline, query, rows_of, run, run_all, segments,
    stage, staged, staged_orders, table,
};
use crate::commit::SegmentSet;
use crate::destination::{ChangeColumns, Deletion, HistoryColumns, MergeKey, TableRef};
use crate::error::ConnectorErrorKind;
use crate::id::{Epoch, GenerationId};
use crate::types::LogicalType;

/// SQLite's plan for `statement`, a step a line.
fn explained(connection: &Connection, statement: &Statement) -> Vec<String> {
    let explain = Statement {
        sql: format!("EXPLAIN QUERY PLAN {}", statement.sql),
        params: statement.params.clone(),
    };
    query(connection, &explain)
        .into_iter()
        .map(|row| match &row[3] {
            Value::Text(step) => step.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// Checks that no statement of `plan` scans a staging table.
fn reads_staging_by_index(connection: &Connection, plan: &[Statement]) {
    for statement in plan {
        let steps = explained(connection, statement);
        assert!(
            !steps
                .iter()
                .any(|step| step.starts_with("SCAN _nurt_staging__")),
            "{}\n{steps:#?}",
            statement.sql
        );
    }
}

/// A commit of segments 1, 2, 4 and 5, with 3 another commit's.
fn gapped() -> SegmentSet {
    segments(&[1, 2, 4, 5])
}

/// The indexes of the table `name`.
fn indexes_of(connection: &Connection, name: &str) -> Vec<Vec<Value>> {
    let statement = Statement {
        sql: format!("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = '{name}'"),
        params: Vec::new(),
    };
    query(connection, &statement)
}

/// Readies `table` for a table writer as a session does: indexes its staging by when its rows were
/// staged or drops that index, and indexes what a commit finds by key.
fn ready(connection: &Connection, planner: &SqlPlanner<Sqlite>, table: &TableRef) {
    run_all(connection, &[planner.staged_index_of(table)]);
    run_all(connection, &planner.key_indexes_of(table));
    run_all(connection, planner.root_index_of(table).unwrap().as_slice());
}

/// The table `orders` of an `id` and a sequence, created as `created` and readied for a table
/// writer of `written`.
fn orders(created: &TableRef, written: &TableRef) -> (Connection, SqlPlanner<Sqlite>) {
    let (connection, planner) = database();
    let fields = [
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
    ];
    apply(&connection, &planner, &create(created, &fields)).unwrap();
    let staging = planner.staging_table("orders");
    assert_eq!(indexes_of(&connection, &staging), Vec::<Vec<Value>>::new());
    ready(&connection, &planner, written);
    (connection, planner)
}

#[test]
fn an_append_publishes_through_the_staging_index_and_its_clear_deletes_through_it() {
    let (connection, planner) = orders(&table("orders"), &table("orders"));
    let columns = columns(&connection, &planner, "orders");
    let (mine, orders) = (pipeline("mine"), staged("orders", None, None));
    let publish = planner
        .publish_of(&orders, &columns, &mine, Epoch(2), &gapped())
        .unwrap();
    reads_staging_by_index(&connection, &publish.statements);
    // The commit's segments and those it abandons alike.
    for sets in [[&gapped(), &segments(&[])], [&segments(&[1]), &gapped()]] {
        let clear = planner.clear_of(&[&orders], &mine, Epoch(2), sets);
        reads_staging_by_index(&connection, &statements(&clear));
    }
}

#[test]
fn a_staging_index_stands_while_its_table_s_writer_appends() {
    let staging_index = |planner: &SqlPlanner<Sqlite>| {
        Value::Text(planner.staged_index_name(&planner.staging_table("orders")))
    };
    // Created keyed, then written by an append table writer.
    let (connection, planner) = orders(&keyed("orders"), &table("orders"));
    let staging = planner.staging_table("orders");
    assert_eq!(
        indexes_of(&connection, &staging),
        [[staging_index(&planner)]]
    );
    // Created to append, then written by a keyed table writer, whose merge reads no such index.
    let (connection, planner) = orders(&table("orders"), &table("orders"));
    ready(&connection, &planner, &keyed("orders"));
    let key = Value::Text(planner.key_index_name(&staging));
    assert_eq!(indexes_of(&connection, &staging), [[key]]);
    let columns = columns(&connection, &planner, "orders");
    let merge = staged("orders", None, keyed("orders").merge);
    let plan = planner
        .publish_as(&merge, &columns, &pipeline("mine"), Epoch(2), &gapped())
        .unwrap();
    for statement in &plan {
        let steps = explained(&connection, statement);
        assert!(
            !steps.iter().any(|step| step.contains("_nurt_segment__")),
            "{}\n{steps:#?}",
            statement.sql
        );
    }
}

/// The ids `table` holds, in order.
fn ids(connection: &Connection, table: &str) -> Vec<i64> {
    rows_of(connection, table).iter().map(|row| row.0).collect()
}

/// What `others` answers.
fn others(connection: &Connection, clear: &Clear) -> Vec<Vec<Value>> {
    query(connection, &clear.others)
}

/// What `deciding` answers.
fn deciding(connection: &Connection, clear: &Clear) -> Vec<Vec<Value>> {
    query(connection, &clear.deciding)
}

/// The statements of `clear`'s `delete`.
fn statements(clear: &Clear) -> Vec<Statement> {
    clear
        .delete
        .iter()
        .map(|removal| removal.statement.clone())
        .collect()
}

#[test]
fn a_publish_plans_no_delete_and_its_clear_holds_it() {
    let (connection, planner) = database();
    let mine = staged_orders(&connection, &planner);
    let columns = columns(&connection, &planner, "orders");
    let orders = staged("orders", None, None);
    let committed = segments(&[1, 2, 5]);
    let publish = planner
        .publish_of(&orders, &columns, &mine, Epoch(2), &committed)
        .unwrap();
    for statement in &publish.statements {
        assert!(!statement.sql.starts_with("DELETE"), "{}", statement.sql);
    }
    run_all(&connection, &publish.statements);
    let staging = planner.staging_table("orders");
    assert_eq!(ids(&connection, &staging), [1, 2, 4, 5, 10, 20, 30]);
    let clear = planner.clear_of(&[&orders], &mine, Epoch(2), [&committed, &segments(&[])]);
    run_all(&connection, &statements(&clear));
    assert_eq!(ids(&connection, &staging), [4, 10, 20, 30]);
}

/// The table `orders` of an `id` and a `name`, with rows `mine` staged at epoch 2 in segments 1
/// to 3, recorded as staged, and the commit of those segments.
fn committing() -> (Connection, SqlPlanner<Sqlite>, SegmentSet) {
    let (connection, planner) = database();
    let fields = [
        ("id", LogicalType::Int64, false),
        ("name", LogicalType::Utf8, true),
    ];
    apply(&connection, &planner, &create(&table("orders"), &fields)).unwrap();
    for segment in 1..=3 {
        let id = i64::try_from(segment).unwrap();
        stage(
            &connection,
            &planner,
            &table("orders"),
            (&pipeline("mine"), 2, segment),
            &[(id, "mine")],
        );
    }
    (connection, planner, segments(&[1, 2, 3]))
}

#[test]
fn clear_empties_a_staging_holding_only_the_commit_s_rows() {
    let fields = [
        ("id", LogicalType::Int64, false),
        ("name", LogicalType::Utf8, true),
    ];
    // Alone; beside another table's segment staged ahead; beside an abandoned segment.
    for case in ["alone", "another table", "abandoned"] {
        let (connection, planner, committed) = committing();
        let mut abandoned = segments(&[]);
        match case {
            "another table" => {
                apply(&connection, &planner, &create(&table("audit"), &fields)).unwrap();
                let audit = (&pipeline("mine"), 2, 4);
                stage(
                    &connection,
                    &planner,
                    &table("audit"),
                    audit,
                    &[(4, "audit")],
                );
            }
            "abandoned" => {
                let orders = (&pipeline("mine"), 2, 4);
                stage(
                    &connection,
                    &planner,
                    &table("orders"),
                    orders,
                    &[(4, "dropped")],
                );
                abandoned = segments(&[4]);
            }
            _ => {}
        }
        let orders = staged("orders", None, None);
        let mine = pipeline("mine");
        let clear = planner.clear_of(&[&orders], &mine, Epoch(2), [&committed, &abandoned]);
        assert_eq!(others(&connection, &clear), [[Value::Integer(0)]], "{case}");
        assert_eq!(clear.lock, None, "{case}");
        let empty = clear.empty.expect("SQLite empties within a transaction");
        run_all(&connection, &[empty]);
        let staging = planner.staging_table("orders");
        assert_eq!(ids(&connection, &staging), Vec::<i64>::new(), "{case}");
    }
}

#[test]
fn clear_keeps_what_a_later_commit_publishes() {
    let generation = TableRef {
        generation: Some(GenerationId(3)),
        ..table("orders")
    };
    let (mine, theirs) = (pipeline("mine"), pipeline("theirs"));
    // A segment staged ahead; another generation's segment; an older epoch's record, as a
    // fenced session's late flush leaves; another pipeline's record.
    let cases = [
        ("ahead", table("orders"), (&mine, 2, 4)),
        ("generation", generation, (&mine, 2, 4)),
        ("older epoch", table("orders"), (&mine, 1, 1)),
        ("another pipeline", table("orders"), (&theirs, 2, 1)),
    ];
    for (case, written, stager) in cases {
        let (connection, planner, committed) = committing();
        if written.generation.is_some() {
            let fields = [
                ("id", LogicalType::Int64, false),
                ("name", LogicalType::Utf8, true),
            ];
            apply(&connection, &planner, &create(&written, &fields)).unwrap();
        }
        stage(&connection, &planner, &written, stager, &[(4, "later")]);
        let orders = staged("orders", None, None);
        let clear = planner.clear_of(&[&orders], &mine, Epoch(2), [&committed, &segments(&[])]);
        assert_eq!(others(&connection, &clear), [[Value::Integer(1)]], "{case}");
        // Under the lock too: the staging holds a later commit's rows, so it is not emptied.
        assert_eq!(
            deciding(&connection, &clear),
            [[Value::Integer(1)]],
            "{case}"
        );
        run_all(&connection, &statements(&clear));
        let staging = planner.staging_table("orders");
        assert_eq!(ids(&connection, &staging), [4], "{case}");
    }
}

#[test]
fn alone_reads_what_a_clear_reads_first_and_needs_no_witness() {
    let mine = pipeline("mine");
    // Alone; beside an abandoned segment; beside a segment staged ahead.
    for (case, abandoned, ahead, answer) in [
        ("alone", segments(&[]), false, 0),
        ("abandoned", segments(&[4]), false, 0),
        ("ahead", segments(&[]), true, 1),
    ] {
        let (connection, planner, committed) = committing();
        if !abandoned.is_empty() || ahead {
            let orders = table("orders");
            stage(
                &connection,
                &planner,
                &orders,
                (&mine, 2, 4),
                &[(4, "later")],
            );
        }
        let sets = [&committed, &abandoned];
        let alone = planner.alone(&mine, "orders", Epoch(2), sets).unwrap();
        let orders = staged("orders", None, None);
        let clear = planner.clear_of(&[&orders], &mine, Epoch(2), sets);
        assert_eq!(alone, clear.others, "{case}");
        assert_eq!(
            query(&connection, &alone),
            [[Value::Integer(answer)]],
            "{case}"
        );
    }
}

/// The rows of `orders` the commit [`committing`] makes recorded, as a table merging by `merge`
/// stages them.
fn of_orders(merge: Option<MergeKey>) -> Staged {
    Staged {
        rows: 3,
        ..staged("orders", None, merge)
    }
}

#[test]
fn a_keyed_staging_is_counted_under_the_lock_and_its_deletes_against_its_records() {
    let unrecorded = "INSERT INTO _nurt_staging__orders (_nurt_pipeline, _nurt_epoch, \
                      _nurt_segment, id, name) VALUES ('mine', 2, 9, 9, 'unrecorded');";
    let missing = "DELETE FROM _nurt_staging__orders WHERE id = 2;";
    let both = format!("{unrecorded} {missing}");
    // Each case: what changed behind the destination, what `deciding` answers, and whether the
    // deletion that follows a 1 passes its check.
    for (case, changed, answer, deleted) in [
        ("as recorded", "", 0, true),
        ("a row no record names", unrecorded, 1, true),
        ("a recorded row missing", missing, 2, false),
        (
            "a recorded row missing beside a row no record names",
            &both,
            1,
            false,
        ),
    ] {
        let (connection, planner, committed) = committing();
        connection.execute_batch(changed).unwrap();
        let orders = of_orders(keyed("orders").merge);
        let mine = pipeline("mine");
        let clear = planner.clear_of(&[&orders], &mine, Epoch(2), [&committed, &segments(&[])]);
        // The early read stays the catalog's: the count is read under the lock alone.
        assert_eq!(others(&connection, &clear), [[Value::Integer(0)]], "{case}");
        assert_eq!(
            deciding(&connection, &clear),
            [[Value::Integer(answer)]],
            "{case}"
        );
        let empties = clear.empties(answer);
        match answer {
            2 => assert_eq!(empties.unwrap_err().kind(), ConnectorErrorKind::Internal),
            _ => assert_eq!(empties.unwrap(), answer == 0, "{case}"),
        }
        let [removal] = &clear.delete[..] else {
            panic!("{case}: {:?}", clear.delete)
        };
        assert_eq!(removal.rows, Some(3), "{case}");
        let removed = u64::try_from(run(&connection, &removal.statement)).unwrap();
        match clear.removed(removal, removed) {
            Ok(()) => assert!(deleted, "{case}"),
            Err(error) => {
                assert!(!deleted, "{case}");
                assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{case}");
            }
        }
    }
}

#[test]
fn an_appending_staging_is_decided_by_the_catalog_alone() {
    let (connection, planner, committed) = committing();
    connection
        .execute_batch("DELETE FROM _nurt_staging__orders WHERE id = 2")
        .unwrap();
    let orders = of_orders(None);
    let clear = planner.clear_of(
        &[&orders],
        &pipeline("mine"),
        Epoch(2),
        [&committed, &segments(&[])],
    );
    // The append's own count refuses its commit, so its staging is not read, nor counted.
    let staging = planner.staging_table("orders");
    assert!(
        !clear.deciding.sql.contains(&staging),
        "{}",
        clear.deciding.sql
    );
    assert_eq!(deciding(&connection, &clear), [[Value::Integer(0)]]);
    // It binds the commit's segments once, as the early read does, and the rows it read.
    let bound = [&clear.others, &clear.deciding].map(|read| read.params.len());
    assert_eq!(bound[1], bound[0] + 1, "{bound:?}");
}

#[test]
fn an_append_whose_segments_recorded_more_since_its_commit_read_them_deletes_and_is_refused() {
    let mine = pipeline("mine");
    let orders = table("orders");
    // Each case: the segments the commit abandons, the segment a flush stages in after the commit
    // read what its segments staged, and what `deciding` answers.
    for (case, abandoned, late, answer) in [
        ("as read", segments(&[]), None, 0),
        (
            "as read, beside an abandoned segment",
            segments(&[4]),
            None,
            0,
        ),
        ("a flush of one of its segments", segments(&[]), Some(2), 1),
        (
            "a flush of a segment it abandons",
            segments(&[4]),
            Some(4),
            1,
        ),
    ] {
        let (connection, planner, committed) = committing();
        let mut read = vec![of_orders(None)];
        if !abandoned.is_empty() {
            stage(
                &connection,
                &planner,
                &orders,
                (&mine, 2, 4),
                &[(4, "dropped")],
            );
            read.push(staged("orders", None, None));
        }
        if let Some(segment) = late {
            stage(
                &connection,
                &planner,
                &orders,
                (&mine, 2, segment),
                &[(9, "late")],
            );
        }
        let read: Vec<&Staged> = read.iter().collect();
        let clear = planner.clear_of(&read, &mine, Epoch(2), [&committed, &abandoned]);
        // The early read cannot tell: the late record is of one of the commit's own segments.
        assert_eq!(others(&connection, &clear), [[Value::Integer(0)]], "{case}");
        assert_eq!(
            deciding(&connection, &clear),
            [[Value::Integer(answer)]],
            "{case}"
        );
        assert_eq!(clear.empties(answer).unwrap(), answer == 0, "{case}");
        // Deleting instead removes the late row too, which its check refuses.
        let [removal] = &clear.delete[..] else {
            panic!("{case}: {:?}", clear.delete)
        };
        let removed = u64::try_from(run(&connection, &removal.statement)).unwrap();
        let checked = clear
            .removed(removal, removed)
            .map_err(|error| error.kind());
        let refused = late.map_or(Ok(()), |_| Err(ConnectorErrorKind::Internal));
        assert_eq!(checked, refused, "{case}");
    }
}

#[test]
fn a_clear_of_two_generations_deletes_each_against_its_own_records() {
    let (connection, planner, committed) = committing();
    let generation = TableRef {
        generation: Some(GenerationId(3)),
        ..table("orders")
    };
    let fields = [
        ("id", LogicalType::Int64, false),
        ("name", LogicalType::Utf8, true),
    ];
    apply(&connection, &planner, &create(&generation, &fields)).unwrap();
    stage(
        &connection,
        &planner,
        &generation,
        (&pipeline("mine"), 2, 1),
        &[(30, "new")],
    );
    let filled = Staged {
        rows: 1,
        ..staged("orders", Some(GenerationId(3)), None)
    };
    let orders = of_orders(None);
    let sets = [&committed, &segments(&[])];
    let clear = planner.clear_of(&[&orders, &filled], &pipeline("mine"), Epoch(2), sets);
    let rows: Vec<Option<u64>> = clear.delete.iter().map(|removal| removal.rows).collect();
    assert_eq!(rows, [Some(3), Some(1)]);
    for removal in &clear.delete {
        let removed = u64::try_from(run(&connection, &removal.statement)).unwrap();
        clear.removed(removal, removed).unwrap();
    }
    assert_eq!(
        ids(&connection, &planner.staging_table("orders")),
        Vec::<i64>::new()
    );
}

#[test]
fn a_clear_of_two_keyed_generations_counts_their_staging_as_one() {
    let (connection, planner, committed) = committing();
    let generation = TableRef {
        generation: Some(GenerationId(3)),
        ..table("orders")
    };
    let fields = [
        ("id", LogicalType::Int64, false),
        ("name", LogicalType::Utf8, true),
    ];
    apply(&connection, &planner, &create(&generation, &fields)).unwrap();
    stage(
        &connection,
        &planner,
        &generation,
        (&pipeline("mine"), 2, 1),
        &[(30, "new")],
    );
    connection
        .execute_batch("DELETE FROM _nurt_staging__orders WHERE id = 2")
        .unwrap();
    let merge = keyed("orders").merge;
    let filled = Staged {
        rows: 1,
        ..staged("orders", Some(GenerationId(3)), merge.clone())
    };
    let orders = of_orders(merge);
    let sets = [&committed, &segments(&[])];
    let clear = planner.clear_of(&[&orders, &filled], &pipeline("mine"), Epoch(2), sets);
    // Both keyed, the staging is counted, and a row of either missing refuses the commit.
    assert_eq!(deciding(&connection, &clear), [[Value::Integer(2)]]);
}

/// SQLite, selecting bound values from the table `dual`, as Oracle does.
#[derive(Debug)]
struct Dual;

impl SqlDialect for Dual {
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

    fn transactional_ddl(&self) -> bool {
        Sqlite.transactional_ddl()
    }

    fn values_table(&self) -> Option<&str> {
        Some("dual")
    }
}

#[test]
fn a_dialect_that_selects_from_a_table_reads_a_clear_from_it() {
    let (connection, _, committed) = committing();
    connection
        .execute_batch("CREATE TABLE dual (x INTEGER); INSERT INTO dual VALUES (1)")
        .unwrap();
    let planner = SqlPlanner::try_new(Dual).unwrap();
    let orders = of_orders(keyed("orders").merge);
    let clear = planner.clear_of(
        &[&orders],
        &pipeline("mine"),
        Epoch(2),
        [&committed, &segments(&[])],
    );
    for read in [&clear.others, &clear.deciding] {
        assert!(read.sql.ends_with(" FROM dual"), "{}", read.sql);
        assert_eq!(
            query(&connection, read),
            [[Value::Integer(0)]],
            "{}",
            read.sql
        );
    }
}

#[test]
fn a_change_stream_s_delete_counts_what_its_writers_staged_and_not_what_its_commit_computed() {
    let (_, planner) = database();
    let changes = |history: Option<HistoryColumns>| MergeKey {
        changes: Some(ChangeColumns {
            op: "op".into(),
            unchanged: None,
            deletion: Deletion::Hard,
        }),
        history,
        ..keyed("orders").merge.unwrap()
    };
    let history = HistoryColumns {
        valid_from: "valid_from".into(),
        valid_to: "valid_to".into(),
        is_current: "is_current".into(),
        row_hash: "row_hash".into(),
    };
    let sets = [&segments(&[1, 2, 3]), &segments(&[])];
    let mine = pipeline("mine");
    let stream = of_orders(Some(changes(None)));
    let clear = planner.clear_of(&[&stream], &mine, Epoch(2), sets);
    let rows: Vec<Option<u64>> = clear.delete.iter().map(|removal| removal.rows).collect();
    assert_eq!(rows, [Some(3), None]);
    assert!(
        clear.delete[1]
            .statement
            .sql
            .ends_with("\"op\" IN (4, 5, 6, 7)")
    );
    // A history's publish removes the rows it computes itself, as a plain merge computes none.
    for merge in [changes(Some(history)), keyed("orders").merge.unwrap()] {
        let orders = of_orders(Some(merge));
        let clear = planner.clear_of(&[&orders], &mine, Epoch(2), sets);
        let rows: Vec<Option<u64>> = clear.delete.iter().map(|removal| removal.rows).collect();
        assert_eq!(rows, [Some(3)]);
    }
}

/// SQLite, with a lock that fails rather than waits, emptying a table as SQLite does where
/// `EMPTIES`.
#[derive(Debug)]
pub(in crate::sqlgen) struct Locking<const EMPTIES: bool>;

impl<const EMPTIES: bool> SqlDialect for Locking<EMPTIES> {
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

    fn transactional_ddl(&self) -> bool {
        Sqlite.transactional_ddl()
    }

    fn empty_table(&self, table: &str) -> Option<String> {
        if EMPTIES {
            Sqlite.empty_table(table)
        } else {
            None
        }
    }

    fn lock_alone(&self, table: &str) -> Option<String> {
        Some(format!("LOCK {table}"))
    }
}

#[test]
fn the_default_dialect_neither_empties_nor_locks() {
    let defaults = SqlPlanner::try_new(Locking::<false>).unwrap();
    let orders = staged("orders", None, None);
    let sets = [&segments(&[1]), &segments(&[])];
    let clear = defaults.clear_of(&[&orders], &pipeline("mine"), Epoch(1), sets);
    // A lock comes only with an empty: nothing is emptied under it.
    assert_eq!((&clear.lock, &clear.empty), (&None, &None));
    assert_eq!(clear.delete.len(), 1);
    let emptying = SqlPlanner::try_new(Locking::<true>).unwrap();
    let clear = emptying.clear_of(&[&orders], &pipeline("mine"), Epoch(1), sets);
    let [lock, empty] = [clear.lock, clear.empty].map(|statement| statement.unwrap().sql);
    let staging = "\"_nurt_staging__orders\"";
    assert_eq!(
        [lock, empty],
        [format!("LOCK {staging}"), format!("DELETE FROM {staging}")]
    );
    // The hooks' defaults.
    let plain = super::Short::<63>;
    assert_eq!(plain.empty_table(staging), None);
    assert_eq!(plain.lock_alone(staging), None);
    assert_eq!(Sqlite.lock_alone(staging), None);
}

#[test]
fn two_staged_of_one_table_and_generation_are_refused_rather_than_published_twice() {
    let (_, planner) = database();
    let appended = staged("orders", None, None);
    let merged = staged("orders", None, keyed("orders").merge);
    // One predicate reads both's rows, so each publish would publish the other's too.
    let error = planner
        .publishing(vec![appended.clone(), merged], &[])
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    // A generation of the table is staged apart from it.
    let generation = staged("orders", Some(GenerationId(3)), None);
    let publishing = planner.publishing(vec![appended, generation], &[]);
    assert_eq!(publishing.unwrap().len(), 2);
}

#[test]
fn an_appending_staging_is_indexed_by_epoch_and_segment_under_a_name_of_its_own() {
    let (connection, planner) = orders(&table("orders"), &table("orders"));
    let staging = planner.staging_table("orders");
    let name = planner.staged_index_name(&staging);
    assert_eq!(name, format!("_nurt_segment__{staging}"));
    let columns = Statement {
        sql: format!("SELECT name FROM pragma_index_info('{name}') ORDER BY seqno"),
        params: Vec::new(),
    };
    let columns: Vec<Vec<Value>> = query(&connection, &columns);
    let named = |name: &str| vec![Value::Text(name.to_owned())];
    assert_eq!(columns, [named("_nurt_epoch"), named("_nurt_segment")]);
}
