mod plans;
mod width;

use super::super::super::tests::{
    apply, columns, connection, counting, create, database, digits, pipeline, planned, query,
    run_all, segments, table,
};
use rusqlite::Connection;
use rusqlite::types::Value;

use super::super::super::{SqlDialect, SqlPlanner, Sqlite, Statement, Upserts, ValueAt};
use super::super::Staged;
use super::width::Reading;
use crate::destination::{ChangeColumns, Deletion, MergeKey};
use crate::error::ConnectorErrorKind;
use crate::id::{Epoch, GenerationId};
use crate::types::LogicalType;

fn key(deletion: Deletion) -> MergeKey {
    MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: Some(ChangeColumns {
            op: "op".into(),
            unchanged: None,
            deletion,
        }),
        history: None,
    }
}

#[test]
fn a_change_stream_merges_into_its_table_never_a_generation() {
    let (connection, planner) = database();
    let fields = [
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
    ];
    apply(&connection, &planner, &create(&table("orders"), &fields)).unwrap();
    let columns = columns(&connection, &planner, "orders");
    let staged = Staged {
        name: "orders".to_owned(),
        generation: Some(GenerationId(3)),
        merge: Some(key(Deletion::Hard)),
        rows: 1,
    };
    let error = planner
        .publish_as(
            &staged,
            &columns,
            &pipeline("mine"),
            Epoch(1),
            &segments(&[1]),
        )
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}

#[test]
fn soft_deletes_into_a_table_without_their_column_are_refused() {
    let (connection, planner) = database();
    let fields = [
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
    ];
    apply(&connection, &planner, &create(&table("orders"), &fields)).unwrap();
    let columns = columns(&connection, &planner, "orders");
    let staged = Staged {
        name: "orders".to_owned(),
        generation: None,
        merge: Some(key(Deletion::Soft {
            at: "deleted_at".into(),
        })),
        rows: 1,
    };
    let error = planner
        .publish_as(
            &staged,
            &columns,
            &pipeline("mine"),
            Epoch(1),
            &segments(&[1]),
        )
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
}

/// A database holding `orders`, keyed by `id` and deleting as `deletion` says, ready for changes.
fn orders(deletion: Deletion) -> (Connection, SqlPlanner<Sqlite>, Staged) {
    let (connection, planner) = database();
    let orders = crate::destination::TableRef {
        merge: Some(key(deletion)),
        ..table("orders")
    };
    let fields = [
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
        ("deleted_at", LogicalType::Int64, true),
    ];
    apply(&connection, &planner, &create(&orders, &fields)).unwrap();
    let tables = [
        "orders".to_owned(),
        planner.staging_table("orders"),
        planner.tombstone_table("orders"),
    ]
    .map(|name| columns(&connection, &planner, &name));
    let ready = planner
        .change_tables_of(&orders, [&tables[0], &tables[1], &tables[2]])
        .unwrap();
    run_all(&connection, &ready);
    run_all(&connection, &planner.key_indexes_of(&orders));
    let staged = Staged {
        name: "orders".to_owned(),
        generation: None,
        merge: orders.merge,
        rows: 1,
    };
    (connection, planner, staged)
}

/// The plan publishing one staged segment of `orders`.
fn committing<D: SqlDialect>(
    connection: &Connection,
    planner: &SqlPlanner<D>,
    staged: &Staged,
    segment: u64,
) -> Vec<Statement> {
    let columns = columns(connection, planner, "orders");
    planner
        .publish_as(
            staged,
            &columns,
            &pipeline("mine"),
            Epoch(1),
            &segments(&[segment]),
        )
        .unwrap()
}

#[test]
fn soft_truncates_cost_their_count_and_the_rows_not_their_product() {
    const ROWS: u32 = 4_000;
    const TRUNCATES: u32 = 400;
    let (connection, planner, staged) = orders(Deletion::Soft {
        at: "deleted_at".into(),
    });
    let staging = planner.staging_table("orders");
    let filled = format!(
        "{} INSERT INTO orders SELECT i, {}, NULL FROM _n",
        counting(ROWS),
        digits("1000000 + i")
    );
    connection.execute_batch(&filled).unwrap();
    // One truncate in segments 1 and 3, many in segments 2 and 4; the first two before every row,
    // which they leave, the last two past every row, each of which they mark.
    let segments_of = [
        (1, 1, 0),
        (2, TRUNCATES, 0),
        (3, 1, 2_000_000),
        (4, TRUNCATES, 2_000_000),
    ];
    for (segment, count, first) in segments_of {
        let staged = format!(
            "{} INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, seq, \
             deleted_at, op) SELECT 'mine', 1, {segment}, {}, i, 3 FROM _n",
            counting(count),
            digits(&format!("{first} + i"))
        );
        connection.execute_batch(&staged).unwrap();
    }
    let timed = |segment| {
        planned(
            &connection,
            &committing(&connection, &planner, &staged, segment),
        )
    };
    for (one, many) in [(1, 2), (3, 4)] {
        let (one, many) = (timed(one), timed(many));
        assert!(
            many < one * 6,
            "one truncate took {one} steps, {TRUNCATES} took {many}"
        );
    }
    // The many past every row marked each, at the last one's sequence and the first one's time.
    run_all(&connection, &committing(&connection, &planner, &staged, 4));
    let marked: (i64, i64, i64) = connection
        .query_row(
            &format!(
                "SELECT count(*), min(deleted_at), max(deleted_at) FROM orders WHERE seq = {}",
                digits(&format!("2000000 + {TRUNCATES}"))
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(marked, (i64::from(ROWS), 1, 1));
}

#[test]
fn a_commit_without_a_truncate_reads_only_the_rows_of_its_keys() {
    let soft = Deletion::Soft {
        at: "deleted_at".into(),
    };
    for deletion in [Deletion::Hard, soft] {
        let hard = deletion == Deletion::Hard;
        let (connection, planner, staged) = orders(deletion);
        let staging = planner.staging_table("orders");
        let tombstones = planner.tombstone_table("orders");
        // Five hundred rows, and as many tombstones of other keys under an old bound.
        let filled = format!(
            "{count} INSERT INTO orders SELECT i, {seq}, NULL FROM _n; \
             {count} INSERT INTO \"{tombstones}\" SELECT 10000 + i, {seq} FROM _n; \
             INSERT INTO \"{tombstones}\" VALUES (NULL, {bound})",
            count = counting(500),
            seq = digits("i"),
            bound = digits("0"),
        );
        connection.execute_batch(&filled).unwrap();
        // An update, a delete of a row and a delete of none.
        let changes = format!(
            "INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, \
             deleted_at, op) VALUES ('mine', 1, 1, 7, {seq}, NULL, 1), ('mine', 1, 1, 8, {seq}, \
             5, 2), ('mine', 1, 1, 900, {seq}, 5, 2)",
            seq = digits("1000")
        );
        connection.execute_batch(&changes).unwrap();
        for statement in committing(&connection, &planner, &staged, 1) {
            let mut prepared = connection.prepare(&statement.sql).unwrap();
            let params = statement
                .params
                .iter()
                .map(super::super::super::tests::value);
            prepared
                .execute(rusqlite::params_from_iter(params))
                .unwrap();
            let steps = prepared.get_status(rusqlite::StatementStatus::FullscanStep);
            assert!(steps < 50, "hard: {hard}: {steps} steps: {}", statement.sql);
        }
        let count = |sql: &str| -> i64 { connection.query_row(sql, [], |row| row.get(0)).unwrap() };
        let rows = count("SELECT count(*) FROM orders");
        let buried = count(&format!("SELECT count(*) FROM \"{tombstones}\""));
        // The hard delete removed its row and buried both its keys; the soft one marked its row.
        let expected = if hard { (499, 503) } else { (500, 501) };
        assert_eq!((rows, buried), expected, "hard: {hard}");
    }
}

/// A database holding `orders` with `width` columns beside its key, sequence and deletion
/// time, whose changes may flag columns unchanged and whose deletes are `hard` or soft.
fn wide_orders(width: usize, hard: bool) -> (Connection, SqlPlanner<Sqlite>, Staged) {
    let names: Vec<String> = (0..width).map(|column| format!("c{column}")).collect();
    let fields: Vec<(&str, LogicalType)> = names
        .iter()
        .map(|name| (name.as_str(), LogicalType::Int64))
        .collect();
    flagging_orders(Sqlite, &fields, hard)
}

/// A database holding `orders` with the nullable columns `data` beside its key, sequence and
/// deletion time, whose changes may flag columns unchanged and whose deletes are `hard` or soft,
/// planned for `dialect`.
fn flagging_orders<D: SqlDialect>(
    dialect: D,
    data: &[(&str, LogicalType)],
    hard: bool,
) -> (Connection, SqlPlanner<D>, Staged) {
    let connection = connection();
    let planner = SqlPlanner::try_new(dialect).unwrap();
    run_all(&connection, &planner.bootstrap(&[]));
    let mut merge = key(if hard {
        Deletion::Hard
    } else {
        Deletion::Soft {
            at: "deleted_at".into(),
        }
    });
    merge.changes.as_mut().unwrap().unchanged = Some("unchanged".into());
    let orders = crate::destination::TableRef {
        merge: Some(merge),
        ..table("orders")
    };
    let mut fields = vec![
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
        ("deleted_at", LogicalType::Int64, true),
    ];
    fields.extend(
        data.iter()
            .map(|(name, logical)| (*name, logical.clone(), true)),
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
        merge: orders.merge,
        rows: 1,
    };
    (connection, planner, staged)
}

/// The flags of a staged update that flags every column of `orders` past its key and its
/// sequence, as a literal.
fn every_column_flagged(width: usize) -> String {
    format!("X'0000{}'", "01".repeat(width + 1))
}

/// The steps a commit of `rows` updates takes, each flagging every column of a table of `width`
/// columns beside its key and sequence, in a table holding their rows.
fn flagged_commit(rows: u32, width: usize, hard: bool) -> u64 {
    let (connection, planner, staged) = wide_orders(width, hard);
    let staging = planner.staging_table("orders");
    let names: Vec<String> = (0..width).map(|column| format!("c{column}")).collect();
    let sevens = vec!["7"; width].join(", ");
    let listed = names.join(", ");
    let flags = every_column_flagged(width);
    let filled = format!(
        "{count} INSERT INTO orders (id, seq, {listed}) SELECT i, {old}, {sevens} FROM _n; \
         {count} INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, \
         op, unchanged) SELECT 'mine', 1, 1, i, {new}, 1, {flags} FROM _n",
        count = counting(rows),
        old = digits("i"),
        new = digits("1000000 + i"),
    );
    connection.execute_batch(&filled).unwrap();
    let plan = committing(&connection, &planner, &staged, 1);
    let steps = planned(&connection, &plan);
    // The commit kept every flagged value and moved each row to its change's sequence.
    run_all(&connection, &plan);
    let kept: (i64, i64) = connection
        .query_row(
            &format!(
                "SELECT count(*), sum(c{}) FROM orders WHERE seq > {}",
                width - 1,
                digits("1000000")
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        kept,
        (i64::from(rows), 7 * i64::from(rows)),
        "width {width}"
    );
    steps
}

#[test]
fn flagged_updates_cost_their_rows_and_columns_not_the_columns_squared() {
    for hard in [true, false] {
        let steps = |rows, width| flagged_commit(rows, width, hard);
        // Four times the columns: fewer than four times the steps, since a row costs some apart
        // from its columns. A plan whose rows each cost the square of the columns took eight
        // times as many.
        let (narrow, wide) = (steps(40, 30), steps(40, 120));
        assert!(
            wide < narrow * 4,
            "hard: {hard}: 30 columns took {narrow} steps, 120 took {wide}"
        );
        // Four times the rows: about four times the steps.
        let (few, many) = (steps(40, 60), steps(160, 60));
        assert!(
            many < few * 5,
            "hard: {hard}: 40 rows took {few} steps, 160 took {many}"
        );
    }
}

/// SQLite reading a flagged column's value in standard SQL, and selecting bound values from the
/// table `dual`, as Oracle does.
#[derive(Debug)]
struct Standard;

impl SqlDialect for Standard {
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

    fn values_table(&self) -> Option<&str> {
        Some("dual")
    }

    fn upserts(&self) -> Upserts {
        Sqlite.upserts()
    }
}

#[test]
fn a_flagged_column_of_bytes_keeps_what_was_last_set_in_it() {
    for hard in [true, false] {
        // SQLite reads the value with `NTH_VALUE`, standard SQL with `FIRST_VALUE`, selecting the
        // byte of a set flag from its values table.
        let sqlite = flagged_bytes(Sqlite, hard);
        assert!(sqlite.sql.contains("NTH_VALUE("), "{}", sqlite.sql);
        let standard = flagged_bytes(Standard, hard);
        let forms = ["FIRST_VALUE(", "FROM dual)"];
        for form in forms {
            assert!(standard.sql.contains(form), "{form}: {}", standard.sql);
        }
        assert!(!standard.sql.contains("NTH_VALUE("), "{}", standard.sql);
        // The row the table held keeps its photo; a key whose insert set one keeps that.
        let kept = [(1, vec![0xaa], 2), (2, vec![0xbb], 4)];
        for (dialect, rows) in [("sqlite", sqlite.rows), ("standard", standard.rows)] {
            assert_eq!(rows, kept, "{dialect}, hard: {hard}");
        }
    }
}

/// The compute statement of a commit of `orders` and its rows after it.
struct Flagged {
    sql: String,
    rows: Vec<(i64, Vec<u8>, i64)>,
}

/// A commit, planned for `dialect`, of changes to `orders`, with a column of bytes, `photo`,
/// that two of them flag unchanged: of a key the table holds, and of a key an earlier change of
/// the commit inserted.
fn flagged_bytes<D: SqlDialect>(dialect: D, hard: bool) -> Flagged {
    let data = [("photo", LogicalType::Binary), ("qty", LogicalType::Int64)];
    let (connection, planner, staged) = flagging_orders(dialect, &data, hard);
    connection
        .execute_batch("CREATE TABLE dual (x INTEGER); INSERT INTO dual VALUES (1)")
        .unwrap();
    let staging = planner.staging_table("orders");
    // The flags of a change leaving `photo`, the fourth column, unchanged.
    let unchanged = "X'00000001'";
    let filled = format!(
        "INSERT INTO orders (id, seq, photo, qty) VALUES (1, {one}, X'aa', 1); \
         INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, op, \
         unchanged, photo, qty) VALUES ('mine', 1, 1, 1, {two}, 1, {unchanged}, NULL, 2), \
         ('mine', 1, 1, 2, {three}, 0, NULL, X'bb', 3), \
         ('mine', 1, 1, 2, {four}, 1, {unchanged}, NULL, 4)",
        one = digits("1"),
        two = digits("2"),
        three = digits("3"),
        four = digits("4"),
    );
    connection.execute_batch(&filled).unwrap();
    let plan = committing(&connection, &planner, &staged, 1);
    run_all(&connection, &plan);
    let mut read = connection
        .prepare("SELECT id, photo, qty FROM orders ORDER BY id")
        .unwrap();
    let rows: Vec<(i64, Vec<u8>, i64)> = read
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    Flagged {
        sql: plan[0].sql.clone(),
        rows,
    }
}

#[test]
fn only_a_stream_that_flags_columns_merges_through_passes_over_its_flags() {
    let joined = |plan: &[Statement]| -> String {
        let sql: Vec<&str> = plan
            .iter()
            .map(|statement| statement.sql.as_str())
            .collect();
        sql.join("\n")
    };
    for hard in [true, false] {
        let deletion = if hard {
            Deletion::Hard
        } else {
            Deletion::Soft {
                at: "deleted_at".into(),
            }
        };
        let (connection, planner, staged) = orders(deletion);
        let plain = joined(&committing(&connection, &planner, &staged, 1));
        assert!(!plain.contains("_nurt_numbered"), "hard: {hard}: {plain}");
        // Where rows flag columns, each column but the key and the sequence is passed over: the
        // number of the last upsert setting it is taken under its ordinal.
        let (connection, planner, staged) = wide_orders(2, hard);
        let flagged = joined(&committing(&connection, &planner, &staged, 1));
        for (ordinal, column) in columns(&connection, &planner, "orders").iter().enumerate() {
            let set = flagged.contains(&format!("AS \"_nurt_set_{ordinal}\""));
            let passed = !["id", "seq"].contains(&column.name.as_str());
            assert_eq!(set, passed, "{}: {flagged}", column.name);
        }
    }
}

/// The steps a commit of `rows` changes to `orders` of `width` columns, planned for `dialect`,
/// takes on a database that builds no index of its own, as PostgreSQL builds none on a common table
/// expression: of every four, an update setting every column of a key the table holds, an update
/// of one flagging each column unchanged, a delete of one, and an insert of a key it does not
/// hold; and a truncate past every row the table holds, before the changes.
fn unindexed_commit<D: SqlDialect>(dialect: D, rows: u32, width: usize, hard: bool) -> u64 {
    let names: Vec<String> = (0..width).map(|column| format!("c{column}")).collect();
    let fields: Vec<(&str, LogicalType)> = names
        .iter()
        .map(|name| (name.as_str(), LogicalType::Int64))
        .collect();
    let (connection, planner, staged) = flagging_orders(dialect, &fields, hard);
    connection
        .execute_batch("PRAGMA automatic_index = OFF")
        .unwrap();
    let staging = planner.staging_table("orders");
    let listed = names.join(", ");
    let (sevens, eights) = (vec!["7"; width].join(", "), vec!["8"; width].join(", "));
    let filled = format!(
        "{count} INSERT INTO orders (id, seq, {listed}) SELECT i, {old}, {sevens} FROM _n; \
         {count} INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, \
         deleted_at, op, unchanged, {listed}) SELECT 'mine', 1, 1, \
         CASE WHEN i % 4 = 3 THEN 1000000 + i ELSE i END, {new}, CASE WHEN i % 4 = 2 THEN i END, \
         CASE i % 4 WHEN 2 THEN 2 WHEN 3 THEN 0 ELSE 1 END, \
         CASE WHEN i % 4 = 1 THEN {flags} END, {eights} FROM _n; \
         INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, seq, deleted_at, \
         op) VALUES ('mine', 1, 1, {truncate}, 5, 3)",
        count = counting(rows),
        old = digits("i"),
        new = digits("1000000 + i"),
        truncate = digits("999999"),
        flags = every_column_flagged(width),
    );
    connection.execute_batch(&filled).unwrap();
    planned(&connection, &committing(&connection, &planner, &staged, 1))
}

#[test]
fn a_commit_costs_its_changes_where_the_database_indexes_nothing_it_computes() {
    // Of deletes hard and soft, the steps of 25 changes and of 100, flagged columns read by
    // number, and column by column where a dialect's select lists hold fewer columns.
    let width = 8;
    let ordered = |hard: bool| {
        let shape = width::shape(width, hard, true);
        width::Limited::new(
            shape.widest(Some(Reading::Ordered), ValueAt::NthValue),
            ValueAt::NthValue,
        )
    };
    let mut costs = Vec::new();
    for hard in [true, false] {
        let steps = |rows| unindexed_commit(Sqlite, rows, width, hard);
        costs.push((hard, Reading::Numbered, steps(25), steps(100)));
        let steps = |rows| unindexed_commit(ordered(hard), rows, width, hard);
        costs.push((hard, Reading::Ordered, steps(25), steps(100)));
    }
    // Four times the changes, about four times the steps. A plan matching what it computes of
    // each key against what it computes of every other took sixteen times as many, or more.
    assert!(
        costs.iter().all(|(_, _, few, many)| *many < few * 6),
        "(hard, reading, steps of 25, steps of 100): {costs:?}"
    );
}

/// The steps each statement of a commit of 20 changes takes, into a table of `held` rows of
/// `orders` of 8 columns planned for `dialect`, on a database that builds no index of its own: of
/// every four, an update setting every column of a key the table holds, an update of one flagging
/// each column unchanged, a delete of one, and an insert of a key it does not hold.
fn few_changes<D: SqlDialect>(dialect: D, held: u32, hard: bool) -> Vec<u64> {
    let width = 8;
    let names: Vec<String> = (0..width).map(|column| format!("c{column}")).collect();
    let fields: Vec<(&str, LogicalType)> = names
        .iter()
        .map(|name| (name.as_str(), LogicalType::Int64))
        .collect();
    let (connection, planner, staged) = flagging_orders(dialect, &fields, hard);
    connection
        .execute_batch("PRAGMA automatic_index = OFF")
        .unwrap();
    let staging = planner.staging_table("orders");
    let listed = names.join(", ");
    let (sevens, eights) = (vec!["7"; width].join(", "), vec!["8"; width].join(", "));
    let filled = format!(
        "{table} INSERT INTO orders (id, seq, {listed}) SELECT i, {old}, {sevens} FROM _n; \
         {changes} INSERT INTO \"{staging}\" (_nurt_pipeline, _nurt_epoch, _nurt_segment, id, seq, \
         deleted_at, op, unchanged, {listed}) SELECT 'mine', 1, 1, \
         CASE WHEN i % 4 = 3 THEN 1000000 + i ELSE i * 37 END, {new}, \
         CASE WHEN i % 4 = 2 THEN i END, CASE i % 4 WHEN 2 THEN 2 WHEN 3 THEN 0 ELSE 1 END, \
         CASE WHEN i % 4 = 1 THEN {flags} END, {eights} FROM _n",
        table = counting(held),
        changes = counting(20),
        old = digits("i"),
        new = digits("1000000 + i"),
        flags = every_column_flagged(width),
    );
    connection.execute_batch(&filled).unwrap();
    let plan = committing(&connection, &planner, &staged, 1);
    plan.iter()
        .map(|statement| planned(&connection, std::slice::from_ref(statement)))
        .collect()
}

#[test]
fn a_commit_of_few_changes_costs_them_not_the_table() {
    // Twenty changes into a table of a thousand rows and of ten thousand: a commit reaching the
    // table's rows by key takes about the same steps, one reading it whole ten times as many.
    let width = 8;
    let ordered = |hard: bool| {
        let shape = width::shape(width, hard, true);
        width::Limited::new(
            shape.widest(Some(Reading::Ordered), ValueAt::NthValue),
            ValueAt::NthValue,
        )
    };
    let mut costs = Vec::new();
    for hard in [true, false] {
        let steps = |held| few_changes(Sqlite, held, hard);
        costs.push((hard, Reading::Numbered, steps(1_000), steps(10_000)));
        let steps = |held| few_changes(ordered(hard), held, hard);
        costs.push((hard, Reading::Ordered, steps(1_000), steps(10_000)));
    }
    let total = |steps: &[u64]| steps.iter().sum::<u64>();
    assert!(
        costs
            .iter()
            .all(|(_, _, small, large)| total(large) < total(small) * 2),
        "(hard, reading, steps of each statement into 1,000 rows, into 10,000): {costs:?}"
    );
}

#[test]
fn a_commit_computes_its_rows_reading_the_table_only_by_key() {
    // The statement computing each key's row reads the table, `_nurt_p`, only by its key's index,
    // deletes hard or soft, flagged columns read either way (ADR 0027).
    let width = 8;
    let names: Vec<String> = (0..width).map(|column| format!("c{column}")).collect();
    let fields: Vec<(&str, LogicalType)> = names
        .iter()
        .map(|name| (name.as_str(), LogicalType::Int64))
        .collect();
    for hard in [true, false] {
        let shape = width::shape(width, hard, true);
        let ordered = shape.widest(Some(Reading::Ordered), ValueAt::NthValue);
        let plans = [
            {
                let (connection, planner, staged) = flagging_orders(Sqlite, &fields, hard);
                (committing(&connection, &planner, &staged, 1), connection)
            },
            {
                let dialect = width::Limited::new(ordered, ValueAt::NthValue);
                let (connection, planner, staged) = flagging_orders(dialect, &fields, hard);
                (committing(&connection, &planner, &staged, 1), connection)
            },
        ];
        for (plan, connection) in plans {
            let computed = &plan[0];
            let explained = query(
                &connection,
                &Statement {
                    sql: format!("EXPLAIN QUERY PLAN {}", computed.sql),
                    params: computed.params.clone(),
                },
            );
            let reads: Vec<String> = explained
                .iter()
                .filter_map(|row| match row.last() {
                    Some(Value::Text(detail))
                        if detail.contains(" _nurt_p ") || detail.ends_with(" _nurt_p") =>
                    {
                        Some(detail.clone())
                    }
                    _ => None,
                })
                .collect();
            assert!(!reads.is_empty(), "hard: {hard}: {explained:?}");
            assert!(
                reads
                    .iter()
                    .all(|read| read.starts_with("SEARCH _nurt_p USING")
                        && read.contains("INDEX _nurt_key__orders (id=?)")),
                "hard: {hard}: {reads:?}"
            );
        }
    }
}
