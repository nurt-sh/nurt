//! A session's table writers index what a commit finds rows in, so a commit changes no table or
//! index: an appending table writer the staging by when its rows were staged, which a keyed table
//! writer drops, and a keyed table writer its tables by key.
//!
//! A commit runs a fixed count of statements for each table it publishes.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Int8Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field as ArrowField, Schema};
use nurt_connector::sqlgen::{SqlPlanner, Sqlite};
use nurt_connector::codes::COLUMN_MISSING;
use nurt_connector::{
    ChangeColumns, ChangeOp, ChildTable, CommitKey, CommitMeta, ConnectContext, ConnectorErrorKind,
    DELETED_AT_COLUMN, Deletion, Destination, Epoch, Field, GenerationId, HistoryColumns,
    LogicalType, MergeKey, OP_COLUMN, OpenContext, OpenedSession, PipelineId, RootKey, SEQ_COLUMN,
    SchemaVersion, SegmentId, Session as _, TableChange, TablePath, TableRef, TableSchema,
    TableWriter as _, UNCHANGED_COLUMN, destination_factory,
};
use parking_lot::Mutex;
use rusqlite::trace::TraceEvent;
use serde_json::json;

use super::super::database::Database;
use super::super::{SqliteDestination, database};
use super::{Columns, SqliteSession};

fn table(name: &str, merge: Option<MergeKey>) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a valid table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge,
    }
}

/// The table `roots`, merging by `id`, and its child table `items`, whose rows name their root
/// in `root`.
fn roots_and_items() -> (TableRef, TableRef) {
    let roots = MergeKey {
        columns: vec!["id".into()],
        seq: SEQ_COLUMN.into(),
        root: None,
        changes: None,
        history: None,
    };
    let items = MergeKey {
        columns: vec!["root".into()],
        seq: SEQ_COLUMN.into(),
        root: Some(RootKey {
            table: "roots".into(),
            id: "id".into(),
            seq: SEQ_COLUMN.into(),
        }),
        changes: None,
        history: None,
    };
    (table("roots", Some(roots)), table("items", Some(items)))
}

/// A batch of one row whose `key` column holds 1.
fn batch(key: &str) -> RecordBatch {
    let schema = Schema::new(vec![
        ArrowField::new(key, DataType::Int64, false),
        ArrowField::new(SEQ_COLUMN, DataType::Binary, false),
    ]);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1])),
        Arc::new(BinaryArray::from_iter_values([[0_u8; 16]])),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).expect("a valid batch")
}

/// The name and table of every table and index in the database at `path`, in order.
fn schema_objects(path: &std::path::Path) -> Vec<(String, String)> {
    let connection = database::connect(path).expect("the database opens");
    let mut statement = connection
        .prepare("SELECT name, tbl_name FROM sqlite_master ORDER BY name")
        .expect("the listing prepares");
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("the listing runs")
        .collect::<Result<_, _>>()
        .expect("the listing reads")
}

/// The creation of `table`, keyed by `key`.
fn create(table: &TableRef, key: &str) -> TableChange {
    let fields = vec![
        Field::new(key, LogicalType::Int64, false),
        Field::new(SEQ_COLUMN, LogicalType::Binary, false),
    ];
    TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("the schema is valid"),
    }
}

/// Checks that `staged`, the tables and indexes once `events`, `roots` and `items` are staged,
/// index the append table's staging by when its rows were staged, and the keyed tables by key
/// alone.
fn indexed_as_a_commit_finds_rows(staged: &[(String, String)]) {
    for (index, table) in [
        by_stager("events"),
        ("_nurt_key__roots".to_owned(), "roots".to_owned()),
        ("_nurt_root__items".to_owned(), "items".to_owned()),
    ] {
        assert!(
            staged.contains(&(index.clone(), table.clone())),
            "{index} on {table}: {staged:?}"
        );
    }
    for name in ["roots", "items"] {
        assert!(!staged.contains(&by_stager(name)), "{name}: {staged:?}");
    }
}

/// The index of the staging of the table `name` by when its rows were staged, and that staging.
fn by_stager(name: &str) -> (String, String) {
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table(name);
    (planner.staged_index_name(&staging), staging)
}

/// The first commit of a session at `epoch` of a pipeline nothing landed in: segment 1, whose
/// rows `children`, child tables, follow.
fn first_commit(epoch: Epoch, children: &[&TableRef]) -> CommitMeta {
    CommitMeta {
        key: CommitKey { epoch, seq: 1 },
        after: None,
        segments: [SegmentId(1)].into_iter().collect(),
        abandoned: nurt_connector::SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: children
            .iter()
            .map(|child| ChildTable {
                table: child.name.clone(),
                merge: child.merge.clone().expect("a merge key"),
            })
            .collect(),
        drop_tables: Vec::new(),
    }
}

/// A session of the pipeline `indexes` on the database at `path`.
async fn open_session(path: &std::path::Path) -> OpenedSession {
    let destination: Box<dyn Destination> = destination_factory::<SqliteDestination>()
        .connect(json!({ "path": path }), ConnectContext::new())
        .await
        .expect("the destination connects");
    let context = OpenContext {
        pipeline: PipelineId::parse("indexes").expect("a valid pipeline id"),
    };
    destination.open(&context).await.expect("a session opens")
}

#[tokio::test]
async fn a_staging_index_stands_while_its_table_s_writer_appends() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("appends.db");
    let mut opened = open_session(&path).await;
    let events = table("events", None);
    opened
        .session
        .apply_schema(&create(&events, "id"))
        .await
        .expect("the table is created");
    let key = MergeKey {
        columns: vec!["id".into()],
        seq: SEQ_COLUMN.into(),
        root: None,
        changes: None,
        history: None,
    };
    let keyed = table("events", Some(key));
    for (written, indexed) in [(&events, true), (&keyed, false), (&events, true)] {
        drop(
            opened
                .session
                .writer(written)
                .await
                .expect("a table writer opens"),
        );
        let objects = schema_objects(&path);
        assert_eq!(
            objects.contains(&by_stager("events")),
            indexed,
            "{objects:?}"
        );
    }
}

#[tokio::test]
async fn writers_index_what_a_commit_finds_and_the_commit_changes_no_schema() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("indexes.db");
    let mut opened = open_session(&path).await;
    let (roots, items) = roots_and_items();
    let events = table("events", None);
    for (table, key) in [(&events, "id"), (&roots, "id"), (&items, "root")] {
        let create = create(table, key);
        opened
            .session
            .apply_schema(&create)
            .await
            .expect("the table is created");
        let mut writer = opened
            .session
            .writer(table)
            .await
            .expect("a table writer opens");
        writer
            .write(SegmentId(1), batch(key))
            .await
            .expect("the write buffers");
        writer.flush().await.expect("the flush stages");
    }
    let staged = schema_objects(&path);
    indexed_as_a_commit_finds_rows(&staged);
    let meta = first_commit(opened.epoch, &[&items]);
    let receipt = opened
        .session
        .commit(&meta)
        .await
        .expect("the commit lands");
    assert_eq!(receipt.rows, 3);
    assert_eq!(schema_objects(&path), staged);
}

#[test]
fn a_catalog_that_cannot_be_read_is_an_error_where_a_table_is_read_back() {
    use nurt_connector::sqlgen::SqlDialect as _;
    let directory = crate::scratch::tempdir().expect("a temporary directory");
    let path = directory.path().join("orders.db");
    let connection = database::connect(&path).expect("the database opens");
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    database::run_all(&connection, &planner.bootstrap(&[])).expect("the catalog is made");
    // Statements as long as the query of a table's columns fail to prepare; that of what the
    // database takes a name for is shorter, and runs.
    let listing = Sqlite.columns("_nurt_owners").sql.len();
    assert!(Sqlite.resolves("orders").sql.len() < listing - 1);
    let limit = i32::try_from(listing - 1).expect("a length");
    let length = rusqlite::limits::Limit::SQLITE_LIMIT_SQL_LENGTH;
    connection.set_limit(length, limit).expect("a limit");
    let read = super::owners::published(&connection, &planner, "orders");
    let failed = read.expect_err("the catalog cannot be read");
    assert_eq!(failed.code(), None, "{failed}");
    // Without the limit, a table no pipeline owns reads as none.
    connection.set_limit(length, 1_000_000).expect("a limit");
    let read = super::owners::published(&connection, &planner, "orders");
    assert_eq!(read.expect("the catalog reads"), None);
}

#[test]
fn what_of_the_catalog_stands_is_told_to_the_bootstrap() {
    let directory = crate::scratch::tempdir().expect("a temporary directory");
    let path = directory.path().join("orders.db");
    let mut connection = database::connect(&path).expect("the database opens");
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let transaction = connection.transaction().expect("a transaction");
    let standing = super::owners::catalog(&transaction, &planner).expect("the catalog is checked");
    assert!(standing.is_empty(), "{standing:?}");
    let made = planner.bootstrap(&standing);
    database::run_all(&transaction, &made).expect("the catalog is made");
    let standing = super::owners::catalog(&transaction, &planner).expect("the catalog is checked");
    assert_eq!(standing, planner.catalog_objects());
    assert_eq!(planner.bootstrap(&standing), []);
    // The segments table's index goes with it.
    transaction
        .execute_batch("DROP TABLE _nurt_segments")
        .expect("a table is dropped");
    let standing = super::owners::catalog(&transaction, &planner).expect("the catalog is checked");
    assert_eq!(standing, planner.catalog()[..5]);
}

#[tokio::test]
async fn an_open_of_a_database_whose_catalog_stands_creates_nothing() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let database = Database::open(directory.path().join("again.db"))
        .await
        .expect("the database opens");
    let planner = Arc::new(SqlPlanner::try_new(Sqlite).expect("a planner"));
    let pipeline = PipelineId::parse("again").expect("a valid pipeline id");
    let first = SqliteSession::open(database.clone(), Arc::clone(&planner), pipeline.clone())
        .await
        .expect("a session opens");
    drop(first);
    STARTED.lock().clear();
    database.trace(Some(started));
    let second = SqliteSession::open(database.clone(), planner, pipeline)
        .await
        .expect("a session opens again");
    database.trace(None);
    drop(second);
    // Creating an index that stands locks its table on PostgreSQL, and a table that stands needs
    // no statement either.
    let started = STARTED.lock().clone();
    let created: Vec<&String> = started
        .iter()
        .filter(|sql| sql.starts_with("CREATE"))
        .collect();
    assert!(created.is_empty(), "{created:#?}");
}

/// The text of each statement started on a connection whose trace is [`started`].
static STARTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[expect(
    clippy::needless_pass_by_value,
    reason = "a trace is a function of this signature"
)]
fn started(event: TraceEvent<'_>) {
    if let TraceEvent::Stmt(_, sql) = event {
        STARTED.lock().push(sql.to_owned());
    }
}

#[tokio::test]
async fn a_commit_of_an_append_a_merge_and_a_child_table_runs_29_statements_two_of_its_fence() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let database = Database::open(directory.path().join("counted.db"))
        .await
        .expect("the database opens");
    let planner = Arc::new(SqlPlanner::try_new(Sqlite).expect("a planner"));
    let pipeline = PipelineId::parse("counted").expect("a valid pipeline id");
    let opened = SqliteSession::open(database.clone(), planner, pipeline)
        .await
        .expect("a session opens");
    let mut session = opened.session;
    let (roots, items) = roots_and_items();
    let events = table("events", None);
    for (table, key) in [(&events, "id"), (&roots, "id"), (&items, "root")] {
        session
            .apply_schema(&create(table, key))
            .await
            .expect("the table is created");
        let mut writer = session.writer(table).await.expect("a table writer opens");
        writer
            .write(SegmentId(1), batch(key))
            .await
            .expect("the write buffers");
        writer.flush().await.expect("the flush stages");
    }
    let meta = first_commit(opened.epoch, &[&items]);
    let noted = session.written.of(&meta.segments);
    let tables: Vec<&str> = noted.keys().map(|(table, _)| table.as_str()).collect();
    assert_eq!(tables, ["events", "items", "roots"]);
    database.trace(Some(started));
    let receipt = session.commit(&meta).await.expect("the commit lands");
    database.trace(None);
    assert_eq!(receipt.rows, 3);
    // Nothing is kept of the columns of what the commit published.
    assert_eq!(session.written.of(&meta.segments), Columns::new());
    // SQLite shows a program it runs within a statement, as a table-valued pragma's, as a
    // comment; the statements the destination runs are the rest.
    let started = STARTED.lock().clone();
    let run: Vec<&String> = started
        .iter()
        .filter(|sql| !sql.starts_with("--"))
        .collect();
    assert_eq!(run.len(), 29, "{run:#?}");
    // Each staging holds the commit's rows alone, so the commit empties it.
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    for table in ["events", "items", "roots"] {
        let emptied = format!("DELETE FROM \"{}\"", planner.staging_table(table));
        assert!(
            run.iter().any(|sql| **sql == emptied),
            "{emptied}: {run:#?}"
        );
    }
    // The fence row is read under the write lock, then given the commit's key: no other statement
    // of the commit reads or writes it.
    let fenced: Vec<&&String> = run
        .iter()
        .filter(|sql| sql.contains("_nurt_epochs"))
        .collect();
    assert_eq!(fenced.len(), 2, "{fenced:#?}");
    assert!(fenced[0].starts_with("SELECT") && fenced[1].starts_with("UPDATE"));
}

/// Creates `table` of an `id` and a `name` in `opened`'s session and stages two rows of it in
/// each of `segments`.
async fn staged_names(opened: &mut OpenedSession, table: &TableRef, segments: &[u64]) {
    let fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("name", LogicalType::Utf8, true),
    ];
    let create = TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("the schema is valid"),
    };
    opened
        .session
        .apply_schema(&create)
        .await
        .expect("the table is created");
    let written = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("name", Arc::new(StringArray::from(vec!["a", "b"])) as _),
    ])
    .expect("a valid batch");
    let mut writer = opened
        .session
        .writer(table)
        .await
        .expect("a table writer opens");
    for segment in segments {
        writer
            .write(SegmentId(*segment), written.clone())
            .await
            .expect("the write buffers");
    }
    writer.flush().await.expect("the flush stages");
}

#[tokio::test]
async fn a_commit_whose_table_lost_a_column_it_staged_fails_and_publishes_nothing() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("dropped.db");
    let mut opened = open_session(&path).await;
    // The commit publishes `audit` before `events`, the table that loses a column.
    for name in ["audit", "events"] {
        staged_names(&mut opened, &table(name, None), &[1]).await;
    }
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute("ALTER TABLE \"events\" DROP COLUMN \"name\"", [])
        .expect("the column is dropped");
    let meta = first_commit(opened.epoch, &[]);
    let error = opened
        .session
        .commit(&meta)
        .await
        .expect_err("the commit is refused");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Data, Some(COLUMN_MISSING)),
        "{error}"
    );
    let count = |table: &str| -> i64 {
        outside
            .query_row(&format!("SELECT COUNT(*) FROM \"{table}\""), [], |row| {
                row.get(0)
            })
            .expect("the table counts")
    };
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    for table in ["audit", "events"] {
        assert_eq!(count(table), 0, "{table} published");
        assert_eq!(count(&planner.staging_table(table)), 2, "{table} staged");
    }
}

#[tokio::test]
async fn a_commit_whose_append_inserted_more_rows_than_staged_lands_nothing() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("long.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1]).await;
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table("events");
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    let epoch = i64::try_from(opened.epoch.0).expect("an epoch");
    outside
        .execute(
            &format!(
                "INSERT INTO \"{staging}\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
                 \"_nurt_segment\", \"id\", \"name\") VALUES ('indexes', ?1, 1, 3, 'c')"
            ),
            [epoch],
        )
        .expect("a row is staged behind the destination");
    let meta = first_commit(opened.epoch, &[]);
    let error = opened
        .session
        .commit(&meta)
        .await
        .expect_err("the commit is refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(published(&path, "events"), 0);
}

#[tokio::test]
async fn a_commit_whose_generation_inserted_fewer_rows_than_staged_lands_nothing() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("generation-short.db");
    let mut opened = open_session(&path).await;
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..table("events", None)
    };
    staged_names(&mut opened, &generation, &[1]).await;
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table("events");
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute(&format!("DELETE FROM \"{staging}\" WHERE \"id\" = 1"), [])
        .expect("a staged row is deleted behind the destination");
    let meta = first_commit(opened.epoch, &[]);
    let error = opened
        .session
        .commit(&meta)
        .await
        .expect_err("the commit is refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(published(&path, &planner.target(&generation)), 0);
}

#[tokio::test]
async fn a_column_added_to_an_appended_table_outside_the_pipeline_keeps_its_default() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("added.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1]).await;
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute(
            "ALTER TABLE \"events\" ADD COLUMN \"note\" TEXT DEFAULT 'none'",
            [],
        )
        .expect("the column is added");
    let meta = first_commit(opened.epoch, &[]);
    let receipt = opened
        .session
        .commit(&meta)
        .await
        .expect("the commit lands");
    assert_eq!(receipt.rows, 2);
    let notes: Vec<String> = outside
        .prepare("SELECT \"note\" FROM \"events\" ORDER BY \"id\"")
        .expect("the query prepares")
        .query_map([], |row| row.get(0))
        .expect("the query runs")
        .collect::<Result<_, _>>()
        .expect("the notes read");
    assert_eq!(notes, ["none", "none"]);
}

#[tokio::test]
async fn a_column_added_to_a_merged_table_outside_the_pipeline_fails_the_commit_naming_it() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("added.db");
    let mut opened = open_session(&path).await;
    let (roots, _) = roots_and_items();
    opened
        .session
        .apply_schema(&create(&roots, "id"))
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&roots)
        .await
        .expect("a table writer opens");
    writer
        .write(SegmentId(1), batch("id"))
        .await
        .expect("the write buffers");
    writer.flush().await.expect("the flush stages");
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute("ALTER TABLE \"roots\" ADD COLUMN \"note\" TEXT", [])
        .expect("the column is added");
    let meta = first_commit(opened.epoch, &[]);
    let error = opened
        .session
        .commit(&meta)
        .await
        .expect_err("the commit is refused");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Data, Some("column_unstaged")),
        "{error}"
    );
    assert!(error.to_string().contains("note"), "{error}");
    assert_eq!(published(&path, "roots"), 0);
}

/// The rows `table` publishes in the database at `path`.
fn published(path: &std::path::Path, table: &str) -> i64 {
    let connection = rusqlite::Connection::open(path).expect("the database opens");
    connection
        .query_row(&format!("SELECT COUNT(*) FROM \"{table}\""), [], |row| {
            row.get(0)
        })
        .expect("the table counts")
}

/// Commit `seq` of a session at `epoch`, of segment `segment` alone, after the session's commit
/// before it.
fn commit_of(epoch: Epoch, seq: u64, segment: u64) -> CommitMeta {
    CommitMeta {
        key: CommitKey { epoch, seq },
        after: (seq > 1).then_some(CommitKey {
            epoch,
            seq: seq - 1,
        }),
        segments: [SegmentId(segment)].into_iter().collect(),
        ..first_commit(epoch, &[])
    }
}

/// The table `events` merging a change stream by `id`, and a change inserting a row of it.
fn changed_events() -> (TableRef, RecordBatch) {
    let key = MergeKey {
        columns: vec!["id".into()],
        seq: SEQ_COLUMN.into(),
        root: None,
        changes: Some(ChangeColumns {
            op: OP_COLUMN.into(),
            unchanged: Some(UNCHANGED_COLUMN.into()),
            deletion: Deletion::Hard,
        }),
        history: None,
    };
    let change = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        (
            SEQ_COLUMN,
            Arc::new(BinaryArray::from_iter_values([[0_u8; 16]])) as _,
        ),
        (
            OP_COLUMN,
            Arc::new(Int8Array::from(vec![ChangeOp::Insert.code()])) as _,
        ),
        (
            UNCHANGED_COLUMN,
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as _,
        ),
    ])
    .expect("a valid batch");
    (table("events", Some(key)), change)
}

#[tokio::test]
async fn an_append_after_a_change_merge_publishes_though_its_staging_keeps_the_merge_s_flags() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("switched.db");
    let mut opened = open_session(&path).await;
    let (merged, change) = changed_events();
    opened
        .session
        .apply_schema(&create(&merged, "id"))
        .await
        .expect("the table is created");
    let appended = table("events", None);
    for (segment, (written, batch)) in [(&merged, change), (&appended, batch("id"))]
        .into_iter()
        .enumerate()
    {
        let segment = u64::try_from(segment).expect("a segment") + 1;
        let mut writer = opened
            .session
            .writer(written)
            .await
            .expect("a table writer opens");
        writer
            .write(SegmentId(segment), batch)
            .await
            .expect("the write buffers");
        writer.flush().await.expect("the flush stages");
        // Each segment is its own commit, its place among the session's.
        let meta = commit_of(opened.epoch, segment, segment);
        opened
            .session
            .commit(&meta)
            .await
            .expect("the commit lands");
    }
    assert_eq!(published(&path, "events"), 2);
}

#[tokio::test]
async fn an_append_after_an_abandoned_generation_publishes_though_its_staging_keeps_a_column() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("abandoned.db");
    let mut opened = open_session(&path).await;
    let events = table("events", None);
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..events.clone()
    };
    opened
        .session
        .apply_schema(&create(&events, "id"))
        .await
        .expect("the table is created");
    // The generation gains a column, which its table's staging gains with it, and is never
    // committed.
    drop(
        opened
            .session
            .writer(&generation)
            .await
            .expect("a table writer opens"),
    );
    let add = TableChange::AddColumn {
        table: generation,
        field: Field::new("extra", LogicalType::Int64, true),
    };
    opened
        .session
        .apply_schema(&add)
        .await
        .expect("the column is added");
    drop(opened);
    let mut opened = open_session(&path).await;
    let mut writer = opened
        .session
        .writer(&events)
        .await
        .expect("a table writer opens");
    writer
        .write(SegmentId(1), batch("id"))
        .await
        .expect("the write buffers");
    writer.flush().await.expect("the flush stages");
    let meta = first_commit(opened.epoch, &[]);
    opened
        .session
        .commit(&meta)
        .await
        .expect("the commit lands");
    assert_eq!(published(&path, "events"), 1);
}

#[tokio::test]
async fn a_commit_into_a_generation_that_lost_a_column_it_staged_fails_and_publishes_nothing() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("generation.db");
    let mut opened = open_session(&path).await;
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..table("events", None)
    };
    opened
        .session
        .apply_schema(&create(&table("events", None), "id"))
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&generation)
        .await
        .expect("a table writer opens");
    writer
        .write(SegmentId(1), batch("id"))
        .await
        .expect("the write buffers");
    writer.flush().await.expect("the flush stages");
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let target = planner.target(&generation);
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    let drop = format!("ALTER TABLE \"{target}\" DROP COLUMN \"{SEQ_COLUMN}\"");
    outside.execute(&drop, []).expect("the column is dropped");
    let meta = first_commit(opened.epoch, &[]);
    let error = opened
        .session
        .commit(&meta)
        .await
        .expect_err("the commit is refused");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Data, Some(COLUMN_MISSING)),
        "{error}"
    );
    assert_eq!(published(&path, &target), 0);
}

#[tokio::test]
async fn a_column_dropped_between_two_commits_of_a_session_fails_the_second() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("between.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1, 2]).await;
    let first = commit_of(opened.epoch, 1, 1);
    opened
        .session
        .commit(&first)
        .await
        .expect("the commit lands");
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute("ALTER TABLE \"events\" DROP COLUMN \"name\"", [])
        .expect("the column is dropped");
    let second = commit_of(opened.epoch, 2, 2);
    let error = opened
        .session
        .commit(&second)
        .await
        .expect_err("the commit is refused");
    assert_eq!(error.code(), Some(COLUMN_MISSING), "{error}");
    assert_eq!(published(&path, "events"), 2);
}

#[tokio::test]
async fn a_column_dropped_after_a_commit_is_answered_as_landed_fails_the_next_commit() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("answered.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1, 2]).await;
    let first = commit_of(opened.epoch, 1, 1);
    let receipt = opened
        .session
        .commit(&first)
        .await
        .expect("the commit lands");
    // Sent again naming segment 2, it is answered as landed and publishes nothing.
    let again = CommitMeta {
        segments: [SegmentId(2)].into_iter().collect(),
        ..first
    };
    let answered = opened.session.commit(&again).await;
    assert_eq!(answered.expect("answered as landed"), receipt);
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute("ALTER TABLE \"events\" DROP COLUMN \"name\"", [])
        .expect("the column is dropped");
    let second = commit_of(opened.epoch, 2, 2);
    let error = opened
        .session
        .commit(&second)
        .await
        .expect_err("the commit is refused");
    assert_eq!(error.code(), Some(COLUMN_MISSING), "{error}");
    assert_eq!(published(&path, "events"), 2);
}

#[tokio::test]
async fn a_commit_removes_what_its_abandoned_segments_staged_and_publishes_none_of_it() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("abandoning.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1, 2]).await;
    let meta = CommitMeta {
        abandoned: [SegmentId(2)].into_iter().collect(),
        ..commit_of(opened.epoch, 1, 1)
    };
    opened
        .session
        .commit(&meta)
        .await
        .expect("the commit lands");
    assert_eq!(published(&path, "events"), 2);
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    assert_eq!(published(&path, &planner.staging_table("events")), 0);
}

#[tokio::test]
async fn a_commit_whose_append_inserted_fewer_rows_than_staged_lands_nothing() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("short.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1]).await;
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table("events");
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute(&format!("DELETE FROM \"{staging}\" WHERE \"id\" = 1"), [])
        .expect("a staged row is deleted behind the destination");
    let meta = first_commit(opened.epoch, &[]);
    let error = opened
        .session
        .commit(&meta)
        .await
        .expect_err("the commit is refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(published(&path, "events"), 0);
    assert_eq!(published(&path, &staging), 1);
    let landed: Option<i64> = outside
        .query_row("SELECT landed_seq FROM _nurt_epochs", [], |row| row.get(0))
        .expect("the fence row reads");
    assert_eq!(landed, None, "the fence row records no landed commit");
}

/// The table `events` merging a change stream by `id`, whose deletes are `deletion`.
fn change_stream(deletion: Deletion) -> TableRef {
    let key = MergeKey {
        columns: vec!["id".into()],
        seq: SEQ_COLUMN.into(),
        root: None,
        changes: Some(ChangeColumns {
            op: OP_COLUMN.into(),
            unchanged: Some(UNCHANGED_COLUMN.into()),
            deletion,
        }),
        history: None,
    };
    table("events", Some(key))
}

/// The table `versions`, a history by `id` of rows that are all upserts.
fn history() -> TableRef {
    let key = MergeKey {
        columns: vec!["id".into()],
        seq: SEQ_COLUMN.into(),
        root: None,
        changes: None,
        history: Some(HistoryColumns {
            valid_from: "valid_from".into(),
            valid_to: "valid_to".into(),
            is_current: "is_current".into(),
            row_hash: "row_hash".into(),
        }),
    };
    table("versions", Some(key))
}

/// The tables of each keyed kind a commit may empty: a merge, a change stream whose deletes
/// remove and one whose deletes mark, and a history.
fn keyed_kinds() -> [TableRef; 4] {
    let (roots, _) = roots_and_items();
    [
        roots,
        change_stream(Deletion::Hard),
        change_stream(Deletion::Soft {
            at: DELETED_AT_COLUMN.into(),
        }),
        history(),
    ]
}

/// A row of `table`, a keyed table, whose `id` is `id`: for a change stream, an insert.
fn keyed_row(table: &TableRef, id: i64) -> RecordBatch {
    let mut columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(vec![id]))),
        (
            SEQ_COLUMN,
            Arc::new(BinaryArray::from_iter_values([[0_u8; 16]])),
        ),
    ];
    if table
        .merge
        .as_ref()
        .is_some_and(|key| key.history.is_some())
    {
        columns.extend([
            (
                "valid_from",
                Arc::new(Int64Array::from(vec![id])) as ArrayRef,
            ),
            ("valid_to", Arc::new(Int64Array::from(vec![None]))),
            ("is_current", Arc::new(BooleanArray::from(vec![true]))),
            (
                "row_hash",
                Arc::new(BinaryArray::from_iter_values([[1_u8]])),
            ),
        ]);
    }
    let changes = table.merge.as_ref().and_then(|key| key.changes.as_ref());
    if let Some(changes) = changes {
        if matches!(changes.deletion, Deletion::Soft { .. }) {
            columns.push((DELETED_AT_COLUMN, Arc::new(Int64Array::from(vec![None]))));
        }
        let op = Int8Array::from(vec![ChangeOp::Insert.code()]);
        columns.push((OP_COLUMN, Arc::new(op)));
        let unchanged = BinaryArray::from(vec![None::<&[u8]>]);
        columns.push((UNCHANGED_COLUMN, Arc::new(unchanged)));
    }
    RecordBatch::try_from_iter(columns).expect("a valid batch")
}

/// A session of the pipeline `keyed` on a database of its own in `directory`, and the database.
async fn keyed_session(directory: &std::path::Path) -> (Database, SqliteSession, Epoch) {
    let database = Database::open(directory.join("keyed.db"))
        .await
        .expect("the database opens");
    let planner = Arc::new(SqlPlanner::try_new(Sqlite).expect("a planner"));
    let pipeline = PipelineId::parse("keyed").expect("a valid pipeline id");
    let opened = SqliteSession::open(database.clone(), planner, pipeline)
        .await
        .expect("a session opens");
    (database, opened.session, opened.epoch)
}

/// Creates `table`, a keyed table, and stages in each of `segments` the row whose id is the
/// segment's.
async fn staged_keyed(session: &mut SqliteSession, table: &TableRef, segments: &[u64]) {
    let mut fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new(SEQ_COLUMN, LogicalType::Binary, false),
    ];
    let changes = table.merge.as_ref().and_then(|key| key.changes.as_ref());
    if changes.is_some_and(|changes| matches!(changes.deletion, Deletion::Soft { .. })) {
        fields.push(Field::new(DELETED_AT_COLUMN, LogicalType::Int64, true));
    }
    if table
        .merge
        .as_ref()
        .is_some_and(|key| key.history.is_some())
    {
        fields.extend([
            Field::new("valid_from", LogicalType::Int64, false),
            Field::new("valid_to", LogicalType::Int64, true),
            Field::new("is_current", LogicalType::Bool, false),
            Field::new("row_hash", LogicalType::Binary, true),
        ]);
    }
    let create = TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("the schema is valid"),
    };
    session
        .apply_schema(&create)
        .await
        .expect("the table is created");
    let mut writer = session.writer(table).await.expect("a table writer opens");
    for segment in segments {
        let id = i64::try_from(*segment).expect("an id");
        writer
            .write(SegmentId(*segment), keyed_row(table, id))
            .await
            .expect("the write buffers");
    }
    writer.flush().await.expect("the flush stages");
}

#[tokio::test]
async fn a_keyed_table_keeps_the_rows_staged_for_the_next_commit_which_publishes_them_once() {
    for (kind, keyed) in keyed_kinds().iter().enumerate() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let (database, mut session, epoch) = keyed_session(directory.path()).await;
        let path = directory.path().join("keyed.db");
        staged_keyed(&mut session, keyed, &[1, 2]).await;
        let staging = SqlPlanner::try_new(Sqlite)
            .expect("a planner")
            .staging_table(&keyed.name);
        // The first commit deletes its rows, the second, alone, empties the staging.
        for (seq, published_then, staged_then) in [(1, 1, 1), (2, 2, 0)] {
            STARTED.lock().clear();
            database.trace(Some(started));
            let landed = session.commit(&commit_of(epoch, seq, seq)).await;
            database.trace(None);
            landed.expect("the commit lands");
            let name = &keyed.name;
            assert_eq!(
                published(&path, name),
                published_then,
                "{kind}: commit {seq}"
            );
            assert_eq!(
                published(&path, &staging),
                staged_then,
                "{kind}: commit {seq}"
            );
            let emptied = format!("DELETE FROM \"{staging}\"");
            let ran = STARTED.lock().contains(&emptied);
            assert_eq!(ran, seq == 2, "{kind}: commit {seq} emptied");
        }
    }
}

#[tokio::test]
async fn a_keyed_commit_missing_a_staged_row_lands_nothing_whether_it_empties_or_deletes() {
    // Alone, the commit empties; with a segment staged ahead, it deletes.
    for (kind, keyed) in keyed_kinds().iter().enumerate() {
        for staged in [&[1][..], &[1, 2]] {
            let directory = tempfile::tempdir().expect("a temporary directory");
            let (_, mut session, epoch) = keyed_session(directory.path()).await;
            let path = directory.path().join("keyed.db");
            staged_keyed(&mut session, keyed, staged).await;
            let staging = SqlPlanner::try_new(Sqlite)
                .expect("a planner")
                .staging_table(&keyed.name);
            let outside = rusqlite::Connection::open(&path).expect("the database opens");
            outside
                .execute(&format!("DELETE FROM \"{staging}\" WHERE \"id\" = 1"), [])
                .expect("a staged row is deleted behind the destination");
            let error = session
                .commit(&commit_of(epoch, 1, 1))
                .await
                .expect_err("the commit is refused");
            assert_eq!(
                error.kind(),
                ConnectorErrorKind::Internal,
                "{kind} {staged:?}: {error}"
            );
            assert_eq!(published(&path, &keyed.name), 0, "{kind} {staged:?}");
        }
    }
}

/// Commit `seq` of a session at `epoch`, of `segments`, abandoning `abandoned`.
fn abandoning(epoch: Epoch, seq: u64, segments: &[u64], abandoned: &[u64]) -> CommitMeta {
    CommitMeta {
        segments: segments.iter().copied().map(SegmentId).collect(),
        abandoned: abandoned.iter().copied().map(SegmentId).collect(),
        ..commit_of(epoch, seq, 1)
    }
}

/// Whether the statements traced while `committing` ran emptied `staging` whole; panics where
/// the commit does not land.
async fn emptied(
    database: &Database,
    staging: &str,
    committing: impl Future<Output = nurt_connector::Result<nurt_connector::Receipt>>,
) -> bool {
    STARTED.lock().clear();
    database.trace(Some(started));
    let landed = committing.await;
    database.trace(None);
    landed.expect("the commit lands");
    STARTED
        .lock()
        .contains(&format!("DELETE FROM \"{staging}\""))
}

#[tokio::test]
async fn a_keyed_commit_clears_the_rows_of_the_segments_it_abandons_with_its_own() {
    // Alone, the commit empties; with a segment staged ahead, it deletes, the abandoned rows
    // with its own.
    for (kind, keyed) in keyed_kinds().iter().enumerate() {
        for staged in [&[1, 2][..], &[1, 2, 3]] {
            let directory = tempfile::tempdir().expect("a temporary directory");
            let (database, mut session, epoch) = keyed_session(directory.path()).await;
            let path = directory.path().join("keyed.db");
            staged_keyed(&mut session, keyed, staged).await;
            let staging = SqlPlanner::try_new(Sqlite)
                .expect("a planner")
                .staging_table(&keyed.name);
            let meta = abandoning(epoch, 1, &[1], &[2]);
            let alone = staged.len() == 2;
            assert_eq!(
                emptied(&database, &staging, session.commit(&meta)).await,
                alone,
                "{kind} {staged:?}"
            );
            assert_eq!(published(&path, &keyed.name), 1, "{kind} {staged:?}");
            let left = i64::from(!alone);
            assert_eq!(published(&path, &staging), left, "{kind} {staged:?}");
        }
    }
}

#[tokio::test]
async fn a_change_stream_s_clear_counts_an_append_s_rows_beside_its_own() {
    // The append's rows, in an abandoned segment of the same staging, hold no op.
    let (stream, appended) = (change_stream(Deletion::Hard), table("events", None));
    for staged in [&[1][..], &[1, 3]] {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let (database, mut session, epoch) = keyed_session(directory.path()).await;
        let path = directory.path().join("keyed.db");
        staged_keyed(&mut session, &stream, staged).await;
        staged_keyed(&mut session, &appended, &[2]).await;
        let staging = SqlPlanner::try_new(Sqlite)
            .expect("a planner")
            .staging_table("events");
        let meta = abandoning(epoch, 1, &[1], &[2]);
        let alone = staged.len() == 1;
        let ran = emptied(&database, &staging, session.commit(&meta)).await;
        assert_eq!(ran, alone, "{staged:?}");
        assert_eq!(published(&path, "events"), 1, "{staged:?}");
        let left = i64::from(!alone);
        assert_eq!(published(&path, &staging), left, "{staged:?}");
    }
}

#[tokio::test]
async fn a_child_table_and_its_root_keep_the_rows_staged_for_the_next_commit() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let (database, mut session, epoch) = keyed_session(directory.path()).await;
    let path = directory.path().join("keyed.db");
    let (roots, items) = roots_and_items();
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    for (table, key) in [(&roots, "id"), (&items, "root")] {
        session
            .apply_schema(&create(table, key))
            .await
            .expect("the table is created");
        let mut writer = session.writer(table).await.expect("a table writer opens");
        for segment in [1, 2] {
            let row = RecordBatch::try_from_iter([
                (key, Arc::new(Int64Array::from(vec![segment])) as ArrayRef),
                (
                    SEQ_COLUMN,
                    Arc::new(BinaryArray::from_iter_values([[0_u8; 16]])) as _,
                ),
            ])
            .expect("a valid batch");
            let segment = u64::try_from(segment).expect("a segment");
            writer
                .write(SegmentId(segment), row)
                .await
                .expect("the write buffers");
        }
        writer.flush().await.expect("the flush stages");
    }
    let staging = planner.staging_table("items");
    // The first commit deletes the child's rows, the second, alone, empties its staging.
    for seq in [1, 2] {
        let meta = commit_of(epoch, seq, seq);
        let ran = emptied(&database, &staging, session.commit(&meta)).await;
        assert_eq!(ran, seq == 2, "commit {seq}");
        let published_then = i64::try_from(seq).expect("a count");
        assert_eq!(published(&path, "items"), published_then, "commit {seq}");
        assert_eq!(published(&path, "roots"), published_then, "commit {seq}");
        assert_eq!(
            published(&path, &staging),
            2 - published_then,
            "commit {seq}"
        );
    }
}

#[tokio::test]
async fn a_keyed_staging_holding_a_row_no_record_names_is_deleted_from_rather_than_emptied() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let (database, mut session, epoch) = keyed_session(directory.path()).await;
    let (roots, _) = roots_and_items();
    staged_keyed(&mut session, &roots, &[1]).await;
    let staging = SqlPlanner::try_new(Sqlite)
        .expect("a planner")
        .staging_table(&roots.name);
    let path = directory.path().join("keyed.db");
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    let unrecorded = format!(
        "INSERT INTO \"{staging}\" (\"_nurt_pipeline\", \"_nurt_epoch\", \"_nurt_segment\", \
         \"id\", \"{SEQ_COLUMN}\") VALUES ('keyed', ?1, 9, 9, X'00')"
    );
    let at = i64::try_from(epoch.0).expect("an epoch");
    outside
        .execute(&unrecorded, [at])
        .expect("a row is staged without its record");
    STARTED.lock().clear();
    database.trace(Some(started));
    let landed = session.commit(&commit_of(epoch, 1, 1)).await;
    database.trace(None);
    landed.expect("the commit lands");
    let emptied = format!("DELETE FROM \"{staging}\"");
    assert!(!STARTED.lock().contains(&emptied));
    assert_eq!(published(&path, &roots.name), 1);
    assert_eq!(published(&path, &staging), 1, "the unrecorded row stays");
}

#[tokio::test]
async fn a_commit_keeps_the_rows_staged_for_the_next_which_publishes_them_once() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("ahead.db");
    let mut opened = open_session(&path).await;
    staged_names(&mut opened, &table("events", None), &[1, 2]).await;
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table("events");
    for (seq, published_then, staged_then) in [(1, 2, 2), (2, 4, 0)] {
        let meta = commit_of(opened.epoch, seq, seq);
        opened
            .session
            .commit(&meta)
            .await
            .expect("the commit lands");
        assert_eq!(published(&path, "events"), published_then, "commit {seq}");
        assert_eq!(published(&path, &staging), staged_then, "commit {seq}");
    }
}

/// The indexes the planner retires that the database at `path` holds, each with its table.
fn unretired(path: &std::path::Path) -> Vec<Vec<rusqlite::types::Value>> {
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let connection = database::connect(path).expect("the database opens");
    let read = planner.unretired().expect("SQLite lists indexes by column");
    database::query(&connection, &read).expect("the indexes are listed")
}

#[tokio::test]
async fn an_open_keeps_an_index_of_the_retired_name_on_a_copy_of_a_staging() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("copied.db");
    let events = table("events", None);
    let mut opened = open_session(&path).await;
    opened
        .session
        .apply_schema(&create(&events, "id"))
        .await
        .expect("the table is created");
    drop(opened);
    // A user's copy of the staging holds an index under the name the staging's index by pipeline
    // took, as a copy of a staging made with it does once the staging is made again.
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table("events");
    let retired = planner.retired_index_name(&staging);
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    outside
        .execute_batch(&format!(
            "CREATE TABLE events_copy AS SELECT * FROM \"{staging}\"; CREATE INDEX \"{retired}\" \
             ON events_copy (\"_nurt_pipeline\", \"_nurt_epoch\", \"_nurt_segment\")"
        ))
        .expect("the staging is copied");
    drop(outside);
    let made = schema_objects(&path);
    assert!(
        made.contains(&(retired, "events_copy".to_owned())),
        "{made:#?}"
    );
    drop(open_session(&path).await);
    assert_eq!(schema_objects(&path), made);
}

#[tokio::test]
async fn an_open_drops_the_staging_index_by_pipeline_then_finds_none_to_drop() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("retired.db");
    let mut opened = open_session(&path).await;
    // A table of each kind the planner indexes: an append, under a name PostgreSQL would cut; a
    // merge and its child; a change stream, with its tombstones; a generation of the merge.
    let long = "orders_by_region_and_by_customer_segment_north_of_the_river";
    let appended = table(long, None);
    let (roots, items) = roots_and_items();
    let (changes, _) = changed_events();
    for (written, key) in [
        (&appended, "id"),
        (&roots, "id"),
        (&items, "root"),
        (&changes, "id"),
    ] {
        opened
            .session
            .apply_schema(&create(written, key))
            .await
            .expect("the table is created");
        drop(
            opened
                .session
                .writer(written)
                .await
                .expect("a table writer opens"),
        );
    }
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..roots.clone()
    };
    drop(
        opened
            .session
            .writer(&generation)
            .await
            .expect("a table writer opens"),
    );
    drop(opened);
    let made = schema_objects(&path);
    assert!(unretired(&path).is_empty(), "{made:?}");
    // The append's staging, as a database made with the index by pipeline holds it.
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let staging = planner.staging_table(long);
    let retired = planner.retired_index_name(&staging);
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    let by_pipeline = format!(
        "CREATE INDEX \"{retired}\" ON \"{staging}\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
         \"_nurt_segment\")"
    );
    outside
        .execute(&by_pipeline, [])
        .expect("the index is made");
    drop(outside);
    let listed = [retired, staging].map(rusqlite::types::Value::Text);
    assert_eq!(unretired(&path), [listed]);
    for _ in 0..2 {
        drop(open_session(&path).await);
        assert!(unretired(&path).is_empty());
        assert_eq!(schema_objects(&path), made);
    }
}

#[tokio::test]
async fn an_open_retires_around_a_table_held_under_another_name_and_past_no_other_refusal() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("renamed.db");
    let mut opened = open_session(&path).await;
    for name in ["audit", "events"] {
        let written = table(name, None);
        opened
            .session
            .apply_schema(&create(&written, "id"))
            .await
            .expect("the table is created");
        drop(
            opened
                .session
                .writer(&written)
                .await
                .expect("a table writer opens"),
        );
    }
    drop(opened);
    let planner = SqlPlanner::try_new(Sqlite).expect("a planner");
    let retired = |name: &str| planner.retired_index_name(&planner.staging_table(name));
    let by_pipeline = |name: &str| {
        format!(
            "CREATE INDEX \"{}\" ON \"{}\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
             \"_nurt_segment\")",
            retired(name),
            planner.staging_table(name)
        )
    };
    let outside = rusqlite::Connection::open(&path).expect("the database opens");
    // The database takes `events`, which the pipeline owns, for a table named otherwise.
    outside
        .execute_batch("DROP TABLE \"events\"; CREATE TABLE \"EVENTS\" (\"id\" INTEGER)")
        .expect("the table is made again in another case");
    for name in ["audit", "events"] {
        outside
            .execute(&by_pipeline(name), [])
            .expect("the index is made");
    }
    drop(open_session(&path).await);
    let left = [retired("events"), planner.staging_table("events")];
    assert_eq!(unretired(&path), [left.map(rusqlite::types::Value::Text)]);
    // An owner record the planner refuses, whose staging holds the index, fails the session's
    // open, before the discard that would refuse it too.
    let staging = planner.staging_table("Reserved");
    outside
        .execute_batch(&format!(
            "INSERT INTO _nurt_owners (name, pipeline) VALUES ('Reserved', 'indexes'); \
             CREATE TABLE \"{staging}\" (\"_nurt_pipeline\" TEXT, \"_nurt_epoch\" INTEGER, \
             \"_nurt_segment\" INTEGER)"
        ))
        .expect("an owner record and its staging are written by hand");
    outside
        .execute(&by_pipeline("Reserved"), [])
        .expect("the index is made");
    let database = Database::open(path).await.expect("the database opens");
    let pipeline = PipelineId::parse("indexes").expect("a valid pipeline id");
    let opening = SqliteSession::open(database, Arc::new(planner), pipeline).await;
    let refused = opening.map(drop).expect_err("the open is refused");
    assert_eq!(refused.code(), Some("table_name_reserved"), "{refused}");
}

#[tokio::test]
async fn an_open_beside_another_pipeline_s_index_to_retire_checks_none_of_its_own_tables() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let database = Database::open(directory.path().join("shared.db"))
        .await
        .expect("the database opens");
    let planner = Arc::new(SqlPlanner::try_new(Sqlite).expect("a planner"));
    let [mine, theirs] = ["mine", "theirs"].map(|name| PipelineId::parse(name).expect("an id"));
    for (pipeline, name) in [(&mine, "events"), (&theirs, "orders")] {
        let opened = SqliteSession::open(database.clone(), Arc::clone(&planner), pipeline.clone())
            .await
            .expect("a session opens");
        let mut session = opened.session;
        let written = table(name, None);
        session
            .apply_schema(&create(&written, "id"))
            .await
            .expect("the table is created");
        drop(
            session
                .writer(&written)
                .await
                .expect("a table writer opens"),
        );
    }
    // The other pipeline's staging, as a database made with the index by pipeline holds it.
    let staging = planner.staging_table("orders");
    let retired = planner.retired_index_name(&staging);
    let by_pipeline = format!(
        "CREATE INDEX \"{retired}\" ON \"{staging}\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
         \"_nurt_segment\")"
    );
    let outside =
        rusqlite::Connection::open(directory.path().join("shared.db")).expect("the database opens");
    outside
        .execute(&by_pipeline, [])
        .expect("the index is made");
    database.trace(Some(started));
    let opened = SqliteSession::open(database.clone(), Arc::clone(&planner), mine).await;
    database.trace(None);
    drop(opened.expect("a session opens"));
    let checked: Vec<String> = STARTED
        .lock()
        .iter()
        .filter(|sql| sql.contains("FROM _nurt_owners WHERE name"))
        .cloned()
        .collect();
    assert_eq!(checked, Vec::<String>::new());
}
