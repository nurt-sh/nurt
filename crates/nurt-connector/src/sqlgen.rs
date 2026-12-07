//! The statements a SQL destination runs: pipeline state, staging, publishing and schema changes,
//! planned once for every SQL database.
//!
//! A destination implements [`SqlDialect`] for its database, or uses [`Sqlite`], and runs what
//! [`SqlPlanner`] plans inside its own transactions.
//!
//! ```
//! use nurt_connector::PipelineId;
//! use nurt_connector::sqlgen::{SqlPlanner, Sqlite};
//!
//! let planner = SqlPlanner::try_new(Sqlite)?;
//! let pipeline = PipelineId::parse("orders").expect("valid pipeline id");
//! let fence = planner.fence(&pipeline);
//! assert!(fence.sql.starts_with("SELECT"));
//! # Ok::<(), nurt_connector::ConnectorError>(())
//! ```

mod catalog;
mod changes;
mod identity;
mod owned;
mod publish;
mod retired;
mod sqlite;
mod tables;
#[cfg(test)]
mod tests;
mod upsert;

use bytes::Bytes;

use crate::commit::SegmentSet;
use crate::error::{ConnectorError, ConnectorErrorKind, LimitExceeded, Result};
use crate::id::{Epoch, PipelineId};
use crate::types::LogicalType;

pub use catalog::{
    CATALOG_EPOCHS, CATALOG_GENERATIONS, CATALOG_OWNERS, CATALOG_SEGMENTS, CATALOG_STATE,
    CATALOG_TABLES, micros, receipt,
};
pub use changes::staged_batch;
pub use identity::Identity;
pub use owned::{Check, Owned, Standing};
pub use publish::{BulkStage, Clear, Publish, Removal, Staged, merge_key};
pub use retired::Retirement;
pub use sqlite::Sqlite;
pub use tables::{STAGING_COLUMNS, TABLE_PREFIX};
pub use upsert::Upserts;

/// A value a statement binds to one of its placeholders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SqlValue {
    /// `NULL`.
    Null,
    /// A 64-bit integer.
    Integer(i64),
    /// Text.
    Text(String),
    /// Bytes.
    Blob(Bytes),
}

/// One statement and the values of its placeholders, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement {
    /// The SQL text.
    pub sql: String,
    /// The value of each placeholder, the first placeholder's first.
    pub params: Vec<SqlValue>,
}

/// The most columns one PostgreSQL select list, or row a select sorts, holds, which a PostgreSQL
/// dialect declares as its [`SqlDialect::max_columns`].
pub const POSTGRESQL_MAX_COLUMNS: usize = 1_664;

/// A column of an existing table, as the database declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    /// The column's identifier.
    pub name: String,
    /// The type the column is declared with.
    pub declared: String,
}

/// How a dialect reads, of each key's rows numbered in order, the value a column holds in the row
/// at a number its key's rows state, a number that differs from column to column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueAt {
    /// Standard SQL: `FIRST_VALUE` over the key's rows ordered with that row first, a sort for
    /// each column.
    FirstValue,
    /// `NTH_VALUE` at the number, which the database reads from each row, as SQLite and
    /// PostgreSQL do and standard SQL, which takes a constant there, does not: one pass for every
    /// column.
    NthValue,
}

/// What differs between SQL databases: quoting, placeholders, column types and catalog queries.
pub trait SqlDialect: Send + Sync {
    /// `name` quoted as an identifier.
    fn quote(&self, name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    /// The placeholder of the parameter at `index`, counting from 1.
    fn placeholder(&self, index: usize) -> String;

    /// The type a column storing `logical` is declared with, if the database stores it.
    fn column_type(&self, logical: &LogicalType) -> Option<String>;

    /// Whether a column declared `declared` holds every value of `logical`.
    fn holds(&self, declared: &str, logical: &LogicalType) -> bool {
        self.column_type(logical)
            .is_some_and(|wanted| wanted.eq_ignore_ascii_case(declared))
    }

    /// The dialect's own rendering of the type an existing column is declared with as `declared`,
    /// if it is a type the dialect declares columns with; by default, a match without case among
    /// what [`SqlDialect::column_type`] renders for the types that take no parameter.
    ///
    /// The planner copies a column's type into the tables it derives only as this renders it,
    /// never as the database reports it, so a dialect whose types take parameters reads them here.
    fn declares(&self, declared: &str) -> Option<String> {
        use crate::types::TimeUnit as Unit;
        let units = [
            Unit::Second,
            Unit::Millisecond,
            Unit::Microsecond,
            Unit::Nanosecond,
        ];
        let plain = [
            LogicalType::Bool,
            LogicalType::Int8,
            LogicalType::Int16,
            LogicalType::Int32,
            LogicalType::Int64,
            LogicalType::Float32,
            LogicalType::Float64,
            LogicalType::Utf8,
            LogicalType::Binary,
            LogicalType::Date,
            LogicalType::Uuid,
            LogicalType::Json,
        ];
        let timed = units.into_iter().flat_map(|unit| {
            [
                LogicalType::Time(unit),
                LogicalType::Duration(unit),
                LogicalType::Timestamp(unit, None),
                LogicalType::Timestamp(unit, Some("UTC".into())),
            ]
        });
        plain
            .into_iter()
            .chain(timed)
            .filter_map(|logical| self.column_type(&logical))
            .find(|rendered| rendered.eq_ignore_ascii_case(declared))
    }

    /// The statement declaring `column` of `table`, both quoted, as `declared`, if the database
    /// changes a column in place; `None` makes a widen the column does not hold a conflict.
    fn widen(&self, _table: &str, _column: &str, _declared: &str) -> Option<String> {
        None
    }

    /// The query listing `table`'s columns as rows of identifier and declared type, in order; it
    /// returns no rows when the table does not exist.
    fn columns(&self, table: &str) -> Statement;

    /// The query returning the name, as the database holds it, of every table, view or index it
    /// takes `name` for: what a statement naming `name` would reach, or creating it collide with.
    ///
    /// A database that matches names without case answers with a table whose name differs from
    /// `name` in case alone; the planner refuses to take that table for the table it was asked for.
    fn resolves(&self, name: &str) -> Statement;

    /// `name` as the database compares names: itself by default, and folded where the database
    /// matches names without case.
    fn folds(&self, name: &str) -> String {
        name.to_owned()
    }

    /// The expression of the byte at `position`, counted from 1, of `bytes`, an expression of
    /// bytes: one byte, or none past their end, in standard SQL by default.
    fn byte_at(&self, bytes: &str, position: usize) -> String {
        format!("SUBSTRING({bytes} FROM {position} FOR 1)")
    }

    /// Whether schema changes a transaction makes commit or roll back with it, as SQLite's and
    /// PostgreSQL's do.
    ///
    /// Swapping a replace generation in renames tables, so the planner refuses the swap where a
    /// failed commit would leave them half renamed.
    fn transactional_ddl(&self) -> bool;

    /// The statement emptying `table`, quoted, which commits and rolls back with the transaction
    /// it runs in, as PostgreSQL's `TRUNCATE` does; none by default.
    ///
    /// A dialect offers it only where emptying is transactional: a commit empties a staging table
    /// with it, and a commit that fails after must leave the staging as it was, for the commit
    /// sent again to publish it. A commit empties only a staging that holds nothing a later
    /// commit publishes ([`SqlPlanner::clear`]); where the database refuses it, as for a role
    /// without the privilege, the destination rolls back to the savepoint it took the lock in and
    /// deletes.
    fn empty_table(&self, table: &str) -> Option<String> {
        let _ = table;
        None
    }

    /// The statement locking `table`, quoted, against every other session's reads and writes,
    /// which fails at once rather than wait for a lock another session holds, as PostgreSQL's
    /// `LOCK TABLE … IN ACCESS EXCLUSIVE MODE NOWAIT`; none by default.
    ///
    /// A destination takes it before the read that decides whether the staging holds only the
    /// commit's rows ([`SqlPlanner::clear`]), where its refusal is recoverable: where a failed
    /// statement ends the transaction, in a savepoint opened before it. A refused lock, a read
    /// that does not allow emptying, or a refused emptying rolls back to that savepoint, then
    /// deletes the commit's rows. The deciding read comes after the grant, in a statement of its
    /// own whose snapshot sees every transaction committed before it; a destination whose
    /// transaction reads one snapshot does not empty. Where a dialect empties without a lock,
    /// the destination's transaction holds off every session that stages, as SQLite's immediate
    /// transaction holds the database.
    ///
    /// An open takes the same lock before it gives a table its replica identity
    /// ([`Identity`]'s `lock`) and before it drops a retired index ([`Retirement`]'s), each in
    /// a savepoint of its own, where a refusal leaves that table to a later open.
    fn lock_alone(&self, table: &str) -> Option<String> {
        let _ = table;
        None
    }

    /// The statement creating the index `name` of `table` on `columns`, a list, all quoted,
    /// unless it exists.
    fn create_index(&self, name: &str, table: &str, columns: &str) -> String {
        format!("CREATE INDEX IF NOT EXISTS {name} ON {table} ({columns})")
    }

    /// The statement dropping the index `name` of `table`, both quoted, where it exists.
    fn drop_index(&self, name: &str, table: &str) -> String {
        let _ = table;
        format!("DROP INDEX IF EXISTS {name}")
    }

    /// What a `SELECT` ends with to hold the rows it reads under the transaction's write lock
    /// until the transaction ends: ` FOR UPDATE` in standard SQL by default.
    fn lock_clause(&self) -> &'static str {
        " FOR UPDATE"
    }

    /// The table a `SELECT` of bound values alone reads, as Oracle's `DUAL`, where the database
    /// needs one; none by default.
    fn values_table(&self) -> Option<&str> {
        None
    }

    /// How the dialect writes a row whose key a row may already hold: in standard SQL unless it
    /// says otherwise.
    fn upserts(&self) -> Upserts {
        Upserts::Guarded
    }

    /// How the dialect reads the value a column holds in one of a key's rows, which a change
    /// stream's partial updates read each flagged column's value with: in standard SQL unless
    /// it says otherwise.
    fn value_at(&self) -> ValueAt {
        ValueAt::FirstValue
    }

    /// The most bytes an identifier may have, where the database limits them, at least
    /// [`MIN_IDENTIFIER`]; the tables and indexes the planner derives from a table's name keep
    /// within it.
    fn max_identifier(&self) -> Option<usize> {
        None
    }

    /// The most values one statement may bind, where the database's limit is lower than what a
    /// statement the planner writes binds: by default 999, the fewest a supported database takes.
    fn max_params(&self) -> usize {
        999
    }

    /// The most columns one select list, or a row a select sorts, may hold: by default a
    /// thousand, the fewest a supported database takes, Oracle's; PostgreSQL takes
    /// [`POSTGRESQL_MAX_COLUMNS`] and SQLite 2,000.
    ///
    /// PostgreSQL forms the rows of a select's windows with the key of each of its sorts and the
    /// value of each window beside the row it reads. A change stream's merge is planned to fit
    /// it, and a table whose merge fits it no way is refused where its rows are staged, as wider
    /// than the widest table of its key and deletes the dialect merges.
    fn max_columns(&self) -> usize {
        1_000
    }

    /// The most windows of their own, each over its rows in an order of its own, one statement
    /// may read: by default 64, or none where the dialect lifts the bound.
    ///
    /// A change stream's merge reading flagged columns one by one, or by number with
    /// `FIRST_VALUE`, reads a window for each, each sorting the rows apart, and a database holds
    /// those sorts at once, so its cost grows as the columns times the rows. It is planned
    /// another way, or refused where its rows are staged, where it would read more, as wider
    /// than the widest table of its key and deletes the dialect merges (ADR 0027).
    fn max_windows(&self) -> Option<usize> {
        Some(64)
    }

    /// The most columns one table may hold, where the database limits them, as PostgreSQL's
    /// 1,600 and SQLite's 2,000 do; none by default.
    ///
    /// A staging holds a table's columns and four of its own, and a change stream's its op and
    /// its flags too, so the planner refuses a table whose staging would hold more, where it is
    /// created or a column is added and where a change stream's tables are readied, before
    /// anything is written: a `Data` error coded `limit_exceeded`, the limit of the columns of
    /// a table, at the most the table may hold beside its staging's own.
    fn max_table_columns(&self) -> Option<usize> {
        None
    }

    /// Whether no destination table may take the name `name`: the database keeps it for itself,
    /// or would take it for another table's, as one matching names without case takes another
    /// case of a name; no name by default.
    fn reserves_table(&self, name: &str) -> bool {
        let _ = name;
        false
    }

    /// The statement giving `table`, a table the planner creates with no key, named as a
    /// statement names it, the identity the database needs to update or delete its rows while a
    /// publication of those changes covers it, none by default:
    /// `ALTER TABLE … REPLICA IDENTITY FULL` in PostgreSQL.
    ///
    /// The planner plans it right after the statement creating the table, in the same plan, and
    /// for no other table that stands but those [`SqlPlanner::identities`] finds without it, as
    /// a database made before the dialect gave one holds: PostgreSQL locks the table out of every
    /// other session for it, even where it changes nothing (ADR 0028).
    ///
    /// The plan that creates a table reads whether it stands in the plan's own transaction,
    /// while no other session can create it, as the PostgreSQL destination's lock of its schema
    /// holds them off; otherwise a session that finds a table missing may run this against the
    /// table another session just created.
    fn identify(&self, table: &str) -> Option<String> {
        let _ = table;
        None
    }

    /// The query returning, as rows of one identifier, every table where the destination keeps
    /// its tables that has neither a key nor the identity [`SqlDialect::identify`] gives, none by
    /// default: in PostgreSQL, those whose replica identity is the default and that have no
    /// primary key.
    ///
    /// It reads the database's catalog alone, so it waits for no lock a load holds, and returns
    /// none of the destination's tables once each has its identity.
    fn unidentified(&self) -> Option<Statement> {
        None
    }

    /// The query returning, as rows of an index's identifier and its table's, every index where
    /// the destination keeps its tables whose first column is named `column`, unquoted; none by
    /// default.
    ///
    /// It reads the database's catalog alone, so it waits for no lock a load holds. The planner
    /// asks it for the indexes it retires ([`SqlPlanner::unretired`]), which a cut name would
    /// hide from a read by name: those led by `_nurt_pipeline`, each on the staging the planner
    /// names, which its table's identifier tells from an index of that name on a user's copy of
    /// a staging. So none of the indexes the planner makes may lead with `_nurt_pipeline`, and the
    /// read answers no rows once no index where the destination keeps its tables does, a user's
    /// or another pipeline's included:
    /// - a staging's index by when its rows were staged, `_nurt_segment__{staging}`, leads with
    ///   `_nurt_epoch`;
    /// - the key indexes of a merge table, its generation table, its staging and its tombstones,
    ///   `_nurt_key__{table}`, and a child table's root index, `_nurt_root__{target}`, lead with
    ///   a column of the table, which no staging column's name may take (`column_name_reserved`);
    /// - the catalog's `_nurt_segments_staged` and its keys lead with `pipeline` or `name`.
    ///
    /// The retired index, a staging's by pipeline, epoch and segment, `_nurt_staged__{staging}`,
    /// leads with `_nurt_pipeline`.
    fn indexes_and_tables_led_by(&self, column: &str) -> Option<Statement> {
        let _ = column;
        None
    }
}

/// Plans the statements of a SQL destination for dialect `D`.
#[derive(Clone, Debug)]
pub struct SqlPlanner<D> {
    dialect: D,
    text: String,
    integer: String,
    blob: String,
}

/// Bytes: the fewest a dialect's identifiers may hold, PostgreSQL's limit, which fits the name a
/// derived table too long for the dialect takes: a reserved prefix and the hash of the whole.
pub const MIN_IDENTIFIER: usize = 63;

impl<D: SqlDialect> SqlPlanner<D> {
    /// A planner for `dialect`, which must store text, 64-bit integers and bytes, and whose
    /// identifiers, where it limits them, hold at least [`MIN_IDENTIFIER`] bytes.
    pub fn try_new(dialect: D) -> Result<Self> {
        if let Some(max) = dialect.max_identifier().filter(|max| *max < MIN_IDENTIFIER) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!(
                    "the SQL dialect's identifiers hold {max} bytes; derived names need \
                     {MIN_IDENTIFIER}"
                ),
            ));
        }
        let declared = |logical: LogicalType| {
            dialect.column_type(&logical).ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    format!("the SQL dialect does not store {logical:?}, which the catalog needs"),
                )
            })
        };
        Ok(Self {
            text: declared(LogicalType::Utf8)?,
            integer: declared(LogicalType::Int64)?,
            blob: declared(LogicalType::Binary)?,
            dialect,
        })
    }

    /// The dialect the planner writes.
    pub fn dialect(&self) -> &D {
        &self.dialect
    }

    fn quote(&self, name: &str) -> String {
        self.dialect.quote(name)
    }

    fn sql(&self) -> Sql<'_, D> {
        Sql {
            dialect: &self.dialect,
            text: String::new(),
            params: Vec::new(),
        }
    }

    /// `plan`, refused where one of its statements binds more values than the dialect takes:
    /// a commit's segments in more ranges than one statement can name.
    ///
    /// A clear's reads and deletions bind the commit's ranges and its abandoned segments'
    /// together, so the two sets together must fit one statement ([`SqlPlanner::clear`]).
    pub(super) fn bounded(&self, plan: Vec<Statement>) -> Result<Vec<Statement>> {
        let limit = self.dialect.max_params();
        match plan.iter().map(|statement| statement.params.len()).max() {
            Some(actual) if actual > limit => Err(ConnectorError::exceeds(LimitExceeded {
                name: "statement parameters",
                limit: u64::try_from(limit).unwrap_or(u64::MAX),
                actual: u64::try_from(actual).unwrap_or(u64::MAX),
            })),
            _ => Ok(plan),
        }
    }

    /// A condition on the staging columns: rows `pipeline` staged at `epoch` in `segments`.
    fn staged_by(
        &self,
        sql: &mut Sql<'_, D>,
        pipeline: &PipelineId,
        epoch: Epoch,
        segments: &SegmentSet,
        columns: [&str; 3],
    ) {
        self.staged_in(sql, (pipeline, epoch), &[segments], columns);
    }

    /// A condition on the staging columns: rows `pipeline` staged at `epoch` in any of `sets`.
    fn staged_in(
        &self,
        sql: &mut Sql<'_, D>,
        (pipeline, epoch): (&PipelineId, Epoch),
        sets: &[&SegmentSet],
        [pipeline_column, epoch_column, segment_column]: [&str; 3],
    ) {
        let pipeline = sql.bind(SqlValue::Text(pipeline.to_string()));
        let epoch = sql.bind(integer(epoch.0));
        sql.push(&format!(
            "{} = {pipeline} AND {} = {epoch} AND (",
            self.quote(pipeline_column),
            self.quote(epoch_column)
        ));
        let ranges = sets.iter().flat_map(|set| set.ranges());
        if sets.iter().all(|set| set.is_empty()) {
            sql.push("1 = 0");
        }
        for (index, range) in ranges.enumerate() {
            if index > 0 {
                sql.push(" OR ");
            }
            let first = sql.bind(integer(range.first.0));
            let last = sql.bind(integer(range.last.0));
            sql.push(&format!(
                "{} BETWEEN {first} AND {last}",
                self.quote(segment_column)
            ));
        }
        sql.push(")");
    }
}

/// A statement being written, numbering its placeholders as values are bound.
struct Sql<'a, D> {
    dialect: &'a D,
    text: String,
    params: Vec<SqlValue>,
}

impl<D: SqlDialect> Sql<'_, D> {
    fn push(&mut self, text: &str) {
        self.text.push_str(text);
    }

    /// Binds `value` and returns its placeholder.
    fn bind(&mut self, value: SqlValue) -> String {
        self.params.push(value);
        self.dialect.placeholder(self.params.len())
    }

    fn finish(self) -> Statement {
        Statement {
            sql: self.text,
            params: self.params,
        }
    }
}

/// `value` as a SQL integer with the same bits, so every id survives.
///
/// Read it back with [`unsigned`]. Segment ranges compare correctly below 2⁶³, which counters
/// never reach.
fn integer(value: u64) -> SqlValue {
    SqlValue::Integer(i64::from_ne_bytes(value.to_ne_bytes()))
}

/// The unsigned value a planner stored as the integer `stored`.
pub fn unsigned(stored: i64) -> u64 {
    u64::from_ne_bytes(stored.to_ne_bytes())
}
