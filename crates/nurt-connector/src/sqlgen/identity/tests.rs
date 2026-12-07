use rusqlite::Connection;
use rusqlite::types::Value;

use super::super::tests::{
    apply, columns, connection, create, pipeline, query, run, run_all, table,
};
use super::super::{
    Column, Identity, Owned, SqlDialect, SqlPlanner, SqlValue, Sqlite, Statement, Upserts,
};
use crate::destination::{
    ChangeColumns, Deletion, HistoryColumns, MergeKey, RootKey, TableChange, TableRef,
};
use crate::error::ConnectorErrorKind;
use crate::id::GenerationId;
use crate::types::{Field, LogicalType};

/// SQLite that identifies a table by recording its name in `identified`, where the table stands
/// as the statement runs, and reads the table by the name it is given, as the statement says;
/// it says how it would lock a table, which no test runs.
#[derive(Debug)]
struct Identifying;

impl SqlDialect for Identifying {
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

    fn lock_alone(&self, table: &str) -> Option<String> {
        Some(format!("LOCK {table}"))
    }

    fn identify(&self, table: &str) -> Option<String> {
        Some(format!(
            "INSERT INTO identified (name) SELECT name FROM sqlite_schema \
             WHERE type = 'table' AND name = '{}' AND (SELECT count(*) FROM {table}) >= 0",
            unquoted(table)
        ))
    }

    fn unidentified(&self) -> Option<Statement> {
        Some(Statement {
            sql: "SELECT name FROM sqlite_schema WHERE type = 'table' \
                  AND name NOT IN (SELECT name FROM identified) ORDER BY name"
                .to_owned(),
            params: Vec::new(),
        })
    }
}

/// `table`, named as a statement names it, as the database holds it.
fn unquoted(table: &str) -> String {
    match table
        .strip_prefix('"')
        .and_then(|name| name.strip_suffix('"'))
    {
        Some(name) => name.replace("\"\"", "\""),
        None => table.to_owned(),
    }
}

/// A database beside the table the identifying dialect records identities in, and its planner.
fn identifying() -> (Connection, SqlPlanner<Identifying>) {
    let connection = connection();
    connection
        .execute_batch("CREATE TABLE identified (name TEXT NOT NULL)")
        .unwrap();
    (connection, SqlPlanner::try_new(Identifying).unwrap())
}

/// The tables the identifying dialect's statements found standing, in the order they ran.
fn identified(connection: &Connection) -> Vec<String> {
    let names = Statement {
        sql: "SELECT name FROM identified ORDER BY rowid".to_owned(),
        params: Vec::new(),
    };
    query(connection, &names)
        .into_iter()
        .map(|row| match &row[..] {
            [Value::Text(name)] => name.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// Whether `statement` is one of the identifying dialect's.
fn identifies(statement: &Statement) -> bool {
    statement.sql.starts_with("INSERT INTO identified ")
}

/// The tables `plan` creates, each of which the statement right after its creation identifies;
/// a panic where `plan` identifies a table anywhere else.
fn created_and_identified(plan: &[Statement]) -> Vec<String> {
    let mut created = Vec::new();
    for (index, statement) in plan.iter().enumerate() {
        let Some(rest) = statement.sql.strip_prefix("CREATE TABLE IF NOT EXISTS ") else {
            continue;
        };
        let name = rest.split(" (").next().unwrap();
        let next = plan.get(index + 1).map(|next| next.sql.clone());
        assert_eq!(next, Identifying.identify(name), "{plan:#?}");
        created.push(unquoted(name));
    }
    let identifying = plan
        .iter()
        .filter(|statement| identifies(statement))
        .count();
    assert_eq!(identifying, created.len(), "{plan:#?}");
    created
}

/// `plan` without the statements that identify a table.
fn unidentified(plan: &[Statement]) -> Vec<Statement> {
    plan.iter()
        .filter(|statement| !identifies(statement))
        .cloned()
        .collect()
}

/// A table of one write mode, and the create that makes it.
struct Mode {
    table: TableRef,
    change: TableChange,
}

/// The table `name`, merged by `key` where it merges, created with an id, a sequence, a name and
/// `more`.
fn mode(name: &str, key: Option<MergeKey>, more: &[(&str, LogicalType, bool)]) -> Mode {
    let table = TableRef {
        merge: key,
        ..table(name)
    };
    let mut fields = vec![
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
        ("name", LogicalType::Utf8, true),
    ];
    fields.extend_from_slice(more);
    let change = create(&table, &fields);
    Mode { table, change }
}

fn key() -> MergeKey {
    MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    }
}

/// The generation of the table `name`, which a replace fills, created where the table is yet to
/// be.
fn replacing(name: &str) -> Mode {
    let table = TableRef {
        generation: Some(GenerationId(7)),
        ..table(name)
    };
    let change = create(&table, &[("id", LogicalType::Int64, false)]);
    Mode { table, change }
}

/// A table of each write mode: appended, merged, a history, a change stream's, a child table of
/// a merge table, and the generation a replace fills.
fn of_every_mode() -> [Mode; 6] {
    let history = HistoryColumns {
        valid_from: "valid_from".into(),
        valid_to: "valid_to".into(),
        is_current: "is_current".into(),
        row_hash: "row_hash".into(),
    };
    let versioned = [
        ("valid_from", LogicalType::Int64, false),
        ("valid_to", LogicalType::Int64, true),
        ("is_current", LogicalType::Bool, false),
        ("row_hash", LogicalType::Binary, true),
    ];
    let changes = ChangeColumns {
        op: "op".into(),
        unchanged: None,
        deletion: Deletion::Hard,
    };
    let root = RootKey {
        table: "orders".into(),
        id: "id".into(),
        seq: "seq".into(),
    };
    let child = MergeKey {
        columns: vec!["order_id".into()],
        root: Some(root),
        ..key()
    };
    [
        mode("events", None, &[]),
        mode("orders", Some(key()), &[]),
        mode(
            "versions",
            Some(MergeKey {
                history: Some(history),
                ..key()
            }),
            &versioned,
        ),
        mode(
            "changed",
            Some(MergeKey {
                changes: Some(changes),
                ..key()
            }),
            &[("op", LogicalType::Int8, false)],
        ),
        mode(
            "lines",
            Some(child),
            &[("order_id", LogicalType::Int64, false)],
        ),
        replacing("replaced"),
    ]
}

#[test]
fn the_default_dialect_identifies_no_table() {
    assert_eq!(Sqlite.identify("\"orders\""), None);
    let (default, identifying) = (
        SqlPlanner::try_new(Sqlite).unwrap(),
        SqlPlanner::try_new(Identifying).unwrap(),
    );
    assert_eq!(
        default.bootstrap(&[]),
        unidentified(&identifying.bootstrap(&[]))
    );
    for Mode { table, change } in of_every_mode() {
        let none: &[Column] = &[];
        assert_eq!(
            default.change_of(&change, [none; 3]).unwrap(),
            unidentified(&identifying.change_of(&change, [none; 3]).unwrap()),
            "{}",
            table.name
        );
    }
    let target = [Column {
        name: "id".to_owned(),
        declared: "INTEGER".to_owned(),
    }];
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..table("events")
    };
    assert_eq!(
        default.generation_of(&generation, &target),
        unidentified(&identifying.generation_of(&generation, &target)),
    );
    let changed = of_every_mode()
        .into_iter()
        .find(|mode| *mode.table.name == *"changed")
        .unwrap()
        .table;
    let declared = [("id", "INTEGER"), ("seq", "BLOB"), ("op", "INTEGER")];
    let columns: Vec<Column> = declared
        .into_iter()
        .map(|(name, declared)| Column {
            name: name.to_owned(),
            declared: declared.to_owned(),
        })
        .collect();
    let readied = default
        .change_tables_of(&changed, [&columns, &columns, &[]])
        .unwrap();
    assert!(
        readied
            .iter()
            .any(|statement| statement.sql.starts_with("CREATE TABLE"))
    );
    assert_eq!(
        readied,
        unidentified(
            &identifying
                .change_tables_of(&changed, [&columns, &columns, &[]])
                .unwrap()
        ),
    );
}

#[test]
fn bootstrap_identifies_the_segments_table_where_it_creates_it_and_nowhere_else() {
    let (connection, planner) = identifying();
    let created = planner.bootstrap(&[]);
    let at = created
        .iter()
        .position(|statement| {
            statement
                .sql
                .starts_with("CREATE TABLE IF NOT EXISTS _nurt_segments ")
        })
        .unwrap();
    assert_eq!(
        Some(created[at + 1].sql.clone()),
        Identifying.identify("_nurt_segments")
    );
    assert_eq!(
        created
            .iter()
            .filter(|statement| identifies(statement))
            .count(),
        1
    );
    run_all(&connection, &created);
    assert_eq!(identified(&connection), ["_nurt_segments"]);

    let catalog = planner.catalog();
    let others: Vec<&str> = catalog
        .iter()
        .copied()
        .filter(|name| *name != "_nurt_segments")
        .collect();
    let missing = planner.bootstrap(&others);
    assert_eq!(
        missing
            .iter()
            .filter(|statement| identifies(statement))
            .count(),
        1
    );

    let again = planner.bootstrap(&catalog);
    assert!(!again.iter().any(identifies), "{again:#?}");
    run_all(&connection, &again);
    assert_eq!(identified(&connection), ["_nurt_segments"]);
}

#[test]
fn every_table_a_create_makes_is_identified_whatever_its_write_mode() {
    let (connection, planner) = identifying();
    run_all(&connection, &planner.bootstrap(&[]));
    for Mode { table, change } in of_every_mode() {
        let plan = apply(&connection, &planner, &change).unwrap();
        let made = [planner.target(&table), planner.staging_table(&table.name)];
        assert_eq!(created_and_identified(&plan), made, "{}", table.name);
        let again = apply(&connection, &planner, &change).unwrap();
        assert!(created_and_identified(&again).is_empty(), "{again:#?}");
    }
    let mut made: Vec<String> = vec!["_nurt_segments".to_owned()];
    for Mode { table, .. } in of_every_mode() {
        made.extend([planner.target(&table), planner.staging_table(&table.name)]);
    }
    assert_eq!(identified(&connection), made);
}

#[test]
fn a_change_streams_tombstones_are_identified_where_they_are_created() {
    let (connection, planner) = identifying();
    run_all(&connection, &planner.bootstrap(&[]));
    let Mode { table, change } = of_every_mode()
        .into_iter()
        .find(|mode| *mode.table.name == *"changed")
        .unwrap();
    apply(&connection, &planner, &change).unwrap();
    let tables = || {
        [
            planner.target(&table),
            planner.staging_table(&table.name),
            planner.tombstone_table(&table.name),
        ]
        .map(|name| columns(&connection, &planner, &name))
    };
    let [target, staging, tombstones] = tables();
    let plan = planner
        .change_tables_of(&table, [&target, &staging, &tombstones])
        .unwrap();
    let tombstones_table = planner.tombstone_table(&table.name);
    assert_eq!(
        created_and_identified(&plan),
        std::slice::from_ref(&tombstones_table)
    );
    run_all(&connection, &plan);
    assert_eq!(identified(&connection).last(), Some(&tombstones_table));

    let [target, staging, tombstones] = tables();
    let again = planner
        .change_tables_of(&table, [&target, &staging, &tombstones])
        .unwrap();
    assert!(created_and_identified(&again).is_empty(), "{again:#?}");
}

#[test]
fn a_generation_table_is_identified_where_it_is_created_and_not_where_it_stands() {
    let (connection, planner) = identifying();
    run_all(&connection, &planner.bootstrap(&[]));
    let events = table("events");
    let fields = [("id", LogicalType::Int64, false)];
    apply(&connection, &planner, &create(&events, &fields)).unwrap();
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..events.clone()
    };
    let generation_table = planner.target(&generation);
    let base = columns(&connection, &planner, "events");
    let owned = planner.own(&pipeline("mine"), "events");
    let plan = planner
        .generation(&owned, &generation, [&[], &base])
        .unwrap();
    assert_eq!(
        created_and_identified(&plan),
        std::slice::from_ref(&generation_table)
    );
    run_all(&connection, &plan);
    assert_eq!(identified(&connection).last(), Some(&generation_table));

    let standing = columns(&connection, &planner, &generation_table);
    let again = planner
        .generation(&owned, &generation, [&standing, &base])
        .unwrap();
    assert!(again.is_empty(), "{again:#?}");
}

#[test]
fn a_staging_table_an_added_column_makes_is_identified_and_the_standing_table_is_not() {
    let (connection, planner) = identifying();
    run_all(&connection, &planner.bootstrap(&[]));
    connection
        .execute_batch("CREATE TABLE events (id INTEGER NOT NULL)")
        .unwrap();
    let added = TableChange::AddColumn {
        table: table("events"),
        field: Field::new("name", LogicalType::Utf8, true),
    };
    let plan = apply(&connection, &planner, &added).unwrap();
    let staging = planner.staging_table("events");
    assert_eq!(
        created_and_identified(&plan),
        std::slice::from_ref(&staging)
    );
    assert_eq!(
        identified(&connection),
        ["_nurt_segments".to_owned(), staging]
    );
}

/// `rows`, as a destination hands the planner what a query returned.
fn answered(rows: Vec<Vec<Value>>) -> Vec<Vec<SqlValue>> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match value {
                    Value::Text(text) => SqlValue::Text(text),
                    Value::Integer(integer) => SqlValue::Integer(integer),
                    other => panic!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn names(rows: &[&str]) -> Vec<Vec<SqlValue>> {
    rows.iter()
        .map(|name| vec![SqlValue::Text((*name).to_owned())])
        .collect()
}

/// A row of the catalog's generation tables: the table `name` holding `generation` of `base`.
fn generation_row(name: &str, base: &str, generation: i64) -> Vec<SqlValue> {
    vec![
        SqlValue::Text(name.to_owned()),
        SqlValue::Text(base.to_owned()),
        SqlValue::Integer(generation),
    ]
}

/// The tables `identities` gives an identity, each by the identifying dialect's statement.
fn tables_of(identities: &[Identity]) -> Vec<&str> {
    for identity in identities {
        let named = if identity.table == "_nurt_segments" {
            identity.table.clone()
        } else {
            format!("\"{}\"", identity.table)
        };
        assert_eq!(
            Some(&identity.statement.sql),
            Identifying.identify(&named).as_ref()
        );
    }
    identities
        .iter()
        .map(|identity| identity.table.as_str())
        .collect()
}

/// A database the default dialect made, which gives no table an identity: a table of each write
/// mode, a change stream's tombstones, a generation of the appended table, a table another
/// pipeline owns and a table of the user's.
fn made_before() -> (Connection, [Mode; 6]) {
    let (connection, made) = (connection(), SqlPlanner::try_new(Sqlite).unwrap());
    run_all(&connection, &made.bootstrap(&[]));
    let modes = of_every_mode();
    for mode in &modes {
        apply(&connection, &made, &mode.change).unwrap();
    }
    let changed = &modes[3].table;
    let tables = [
        made.target(changed),
        made.staging_table(&changed.name),
        made.tombstone_table(&changed.name),
    ]
    .map(|name| columns(&connection, &made, &name));
    let [target, staging, tombstones] = tables.each_ref().map(Vec::as_slice);
    let readied = made.change_tables_of(changed, [target, staging, tombstones]);
    run_all(&connection, &readied.unwrap());
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..modes[0].table.clone()
    };
    let base = columns(&connection, &made, &modes[0].table.name);
    run_all(&connection, &made.generation_of(&generation, &base));
    let theirs = create(&table("theirs"), &[("id", LogicalType::Int64, false)]);
    apply(&connection, &made, &theirs).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE users (id INTEGER); CREATE TABLE identified (name TEXT NOT NULL)",
        )
        .unwrap();
    (connection, modes)
}

#[test]
fn a_dialect_that_gives_no_identity_plans_none_for_the_tables_it_keeps() {
    let planner = SqlPlanner::try_new(Sqlite).unwrap();
    assert_eq!(planner.unidentified(), None);
    let events = planner.own(&pipeline("mine"), "events");
    let rows = names(&["_nurt_segments", "events", "_nurt_staging__events"]);
    assert_eq!(planner.identities(&[events], &[], &rows).unwrap(), []);
}

#[test]
fn a_table_s_identity_is_what_identities_plans_for_it_named_as_its_statements_name_it() {
    let planner = SqlPlanner::try_new(Identifying).unwrap();
    let events = planner.own(&pipeline("mine"), "events");
    let kept = [
        "_nurt_segments".to_owned(),
        "events".to_owned(),
        planner.staging_table("events"),
        planner.tombstone_table("events"),
    ];
    let kept = kept.each_ref().map(String::as_str);
    let identities = planner.identities(&[events], &[], &names(&kept)).unwrap();
    assert_eq!(tables_of(&identities), kept);
    for identity in identities {
        assert_eq!(planner.identity(&identity.table), Some(identity));
    }
    // The catalog's tables are named as `bootstrap` creates them, and the others quoted.
    let statement = |table: &str| {
        planner
            .identity(table)
            .map(|identity| identity.statement.sql)
    };
    assert_eq!(
        statement("_nurt_segments"),
        Identifying.identify("_nurt_segments")
    );
    assert_eq!(statement("events"), Identifying.identify("\"events\""));
    // A dialect that gives no identity gives none to any table.
    assert_eq!(
        SqlPlanner::try_new(Sqlite).unwrap().identity("events"),
        None
    );
}

#[test]
fn an_identity_locks_its_table_without_waiting_as_its_statement_names_it() {
    let planner = SqlPlanner::try_new(Identifying).unwrap();
    let events = planner.own(&pipeline("mine"), "events");
    let rows = names(&["_nurt_segments", "events"]);
    let identities = planner.identities(&[events], &[], &rows).unwrap();
    let locks: Vec<Option<String>> = identities
        .iter()
        .map(|identity| identity.lock.as_ref().map(|lock| lock.sql.clone()))
        .collect();
    let expected = [
        Identifying.lock_alone("_nurt_segments"),
        Identifying.lock_alone("\"events\""),
    ];
    assert_eq!(locks, expected);
    for identity in &identities {
        let lock = identity.lock.as_ref().unwrap();
        assert!(lock.params.is_empty(), "{lock:?}");
    }
}

#[test]
fn the_tables_a_database_made_before_holds_without_an_identity_take_it_once() {
    let (connection, modes) = made_before();
    let planner = SqlPlanner::try_new(Identifying).unwrap();
    let mine = pipeline("mine");
    let owned: Vec<Owned<'_>> = modes
        .iter()
        .map(|mode| planner.own(&mine, &mode.table.name))
        .collect();
    let generations = answered(query(&connection, &planner.generation_tables()));
    let unidentified = planner.unidentified().unwrap();
    let rows = answered(query(&connection, &unidentified));
    let identities = planner.identities(&owned, &generations, &rows).unwrap();
    let staging = |name: &str| planner.staging_table(name);
    let generation = |name: &str| planner.generation_table(name, GenerationId(7));
    // The replaced table is yet to be: its generation holds its rows.
    let kept = [
        "_nurt_segments".to_owned(),
        "events".to_owned(),
        staging("events"),
        generation("events"),
        "orders".to_owned(),
        staging("orders"),
        "versions".to_owned(),
        staging("versions"),
        "changed".to_owned(),
        staging("changed"),
        planner.tombstone_table("changed"),
        "lines".to_owned(),
        staging("lines"),
        staging("replaced"),
        generation("replaced"),
    ];
    assert_eq!(tables_of(&identities), kept);
    for identity in &identities {
        run(&connection, &identity.statement);
    }
    assert_eq!(identified(&connection), kept);

    let rows = answered(query(&connection, &unidentified));
    let again = planner.identities(&owned, &generations, &rows).unwrap();
    assert_eq!(again, []);
}

#[test]
fn only_the_tables_the_planner_keeps_for_the_pipeline_take_an_identity() {
    let planner = SqlPlanner::try_new(Identifying).unwrap();
    let events = planner.own(&pipeline("mine"), "events");
    let others = [
        "users",
        "identified",
        "_nurt_epochs",
        "_nurt_staging__theirs",
        "_nurt_generation_7__theirs",
        "_nurt_generation_8__events",
    ];
    // Rows of the catalog that name a generation of the pipeline's table, but a table the planner
    // derives for no generation of it, or a generation of another pipeline's table.
    let generations = [
        generation_row("_nurt_staging__theirs", "events", 7),
        generation_row("users", "events", 7),
        generation_row("_nurt_generation_7__events", "events", 8),
        generation_row("_nurt_generation_7__theirs", "theirs", 7),
    ];
    let none = planner
        .identities(std::slice::from_ref(&events), &generations, &names(&others))
        .unwrap();
    assert_eq!(none, []);

    let rows = names(&[
        "Events",
        "_NURT_STAGING__EVENTS",
        "_nurt_segments",
        "events",
        "_nurt_generation_8__events",
    ]);
    let listed = [generation_row("_nurt_generation_8__events", "events", 8)];
    let own = planner.identities(&[events], &listed, &rows).unwrap();
    assert_eq!(
        tables_of(&own),
        [
            "_nurt_segments",
            "events",
            "_nurt_staging__events",
            "_nurt_generation_8__events"
        ]
    );
}

#[test]
fn a_row_that_is_no_name_or_no_generation_or_a_table_yet_to_be_created_plans_no_identity() {
    let planner = SqlPlanner::try_new(Identifying).unwrap();
    let mine = pipeline("mine");
    let numbered = [vec![SqlValue::Integer(1)]];
    let events = planner.own(&mine, "events");
    let refused = planner
        .identities(std::slice::from_ref(&events), &[], &numbered)
        .unwrap_err();
    assert_eq!(refused.kind(), ConnectorErrorKind::Internal);
    let unnumbered = [names(&["_nurt_generation_7__events", "events"]).concat()];
    let refused = planner
        .identities(&[events], &unnumbered, &names(&["events"]))
        .unwrap_err();
    assert_eq!(refused.kind(), ConnectorErrorKind::Internal);
    let claimed = planner.claiming(&mine, "events");
    let refused = planner
        .identities(&[claimed], &[], &names(&["events"]))
        .unwrap_err();
    assert_eq!(refused.kind(), ConnectorErrorKind::Internal);
}
