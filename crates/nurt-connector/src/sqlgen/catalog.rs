//! The catalog tables: each pipeline's fence row, its state records, and the tables and
//! generations written.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use super::upsert::Row;
use super::{Owned, SqlDialect, SqlPlanner, SqlValue, Statement, integer};
use crate::commit::{CommitKey, Receipt};
use crate::destination::TableRef;
use crate::error::{ConnectorError, ConnectorErrorKind, Result};
use crate::id::{Epoch, PipelineId, TablePath};
use crate::state::StateChange;

/// The catalog table of each pipeline's fence row: its epoch, and the receipt of its last commit
/// that landed.
pub const CATALOG_EPOCHS: &str = "_nurt_epochs";

/// The catalog table of each pipeline's state records.
pub const CATALOG_STATE: &str = "_nurt_state";

/// The catalog table of the table each pipeline registered at each path.
pub const CATALOG_TABLES: &str = "_nurt_tables";

/// The catalog table of the pipeline that owns each table.
pub const CATALOG_OWNERS: &str = "_nurt_owners";

/// The catalog table of each replace generation's table, with its base table and its generation,
/// until it is swapped in.
pub const CATALOG_GENERATIONS: &str = "_nurt_generations";

/// The catalog table of the rows and bytes each segment staged for each table, until a commit
/// publishes or abandons it.
pub const CATALOG_SEGMENTS: &str = "_nurt_segments";

/// The index a commit finds the segments it publishes or forgets by, and a discard the
/// segments older sessions staged.
const SEGMENTS_STAGED: &str = "_nurt_segments_staged";

/// Every table of the catalog.
pub(super) const CATALOG: [&str; 6] = [
    CATALOG_EPOCHS,
    CATALOG_STATE,
    CATALOG_TABLES,
    CATALOG_OWNERS,
    CATALOG_GENERATIONS,
    CATALOG_SEGMENTS,
];

/// Every table of the catalog, then its index: what [`SqlPlanner::bootstrap`] creates.
pub(super) const CATALOG_OBJECTS: [&str; 7] = [
    CATALOG_EPOCHS,
    CATALOG_STATE,
    CATALOG_TABLES,
    CATALOG_OWNERS,
    CATALOG_GENERATIONS,
    CATALOG_SEGMENTS,
    SEGMENTS_STAGED,
];

impl<D: SqlDialect> SqlPlanner<D> {
    /// Creates each of the catalog's tables, and the index commits find their segments by, that
    /// `standing`, those of [`SqlPlanner::catalog_objects`] the database holds, leaves out; it
    /// plans nothing for what `standing` names.
    ///
    /// Creating what stands is not free: PostgreSQL's `CREATE INDEX IF NOT EXISTS` locks the
    /// segments table against every flush and commit before it finds the index, and the
    /// identity the dialect gives the tables the planner creates, which the segments table alone
    /// of the catalog's tables without a key takes where this creates it, may lock the table even
    /// where it changes nothing. So `standing` is read in the plan's own transaction, while no
    /// other session can create the catalog, as the PostgreSQL destination's lock of its schema
    /// holds them off: a `standing` that leaves out what stands, as `&[]` at every open would,
    /// plans those statements against it, and one that names what is missing leaves it missing.
    pub fn bootstrap(&self, standing: &[&str]) -> Vec<Statement> {
        let mut plan = Vec::new();
        for (table, columns) in self.catalog_columns() {
            if standing.contains(&table) {
                continue;
            }
            plan.push(Statement {
                sql: format!("CREATE TABLE IF NOT EXISTS {table} ({columns})"),
                params: Vec::new(),
            });
            if table == CATALOG_SEGMENTS {
                plan.extend(self.identifying(CATALOG_SEGMENTS));
            }
        }
        if !standing.contains(&SEGMENTS_STAGED) {
            plan.push(Statement {
                sql: self.dialect.create_index(
                    SEGMENTS_STAGED,
                    CATALOG_SEGMENTS,
                    "pipeline, epoch, segment",
                ),
                params: Vec::new(),
            });
        }
        plan
    }

    /// Each table of the catalog, with the columns it is created with.
    fn catalog_columns(&self) -> [(&'static str, String); 6] {
        let (text, integer, blob) = (&self.text, &self.integer, &self.blob);
        [
            (
                CATALOG_EPOCHS,
                format!(
                    "pipeline {text} PRIMARY KEY, epoch {integer} NOT NULL, \
                     landed_epoch {integer}, landed_seq {integer}, landed_at {integer}, \
                     landed_rows {integer}, landed_bytes {integer}"
                ),
            ),
            (
                CATALOG_STATE,
                format!(
                    "pipeline {text} NOT NULL, key {text} NOT NULL, value {blob} NOT NULL, \
                     PRIMARY KEY (pipeline, key)"
                ),
            ),
            (
                CATALOG_TABLES,
                format!(
                    "pipeline {text} NOT NULL, path {text} NOT NULL, name {text} NOT NULL, \
                     PRIMARY KEY (pipeline, path)"
                ),
            ),
            (
                CATALOG_OWNERS,
                format!("name {text} PRIMARY KEY, pipeline {text} NOT NULL"),
            ),
            (
                CATALOG_GENERATIONS,
                format!(
                    "name {text} PRIMARY KEY, base {text} NOT NULL, generation {integer} NOT NULL"
                ),
            ),
            (
                CATALOG_SEGMENTS,
                format!(
                    "pipeline {text} NOT NULL, epoch {integer} NOT NULL, \
                     segment {integer} NOT NULL, name {text} NOT NULL, generation {integer}, \
                     merge_key {text}, merge_seq {text}, rows {integer} NOT NULL, \
                     bytes {integer} NOT NULL"
                ),
            ),
        ]
    }

    /// Increments `pipeline`'s epoch, starting it at 1; read it back with [`SqlPlanner::fence`].
    pub fn open(&self, pipeline: &PipelineId) -> Vec<Statement> {
        let key = [("pipeline", SqlValue::Text(pipeline.to_string()))];
        let values = [("epoch", integer(0))];
        let row = Row {
            table: CATALOG_EPOCHS,
            key: &key,
            values: &values,
        };
        let mut plan = self.upsert(&row, false);
        let mut bump = self.sql();
        let name = bump.bind(SqlValue::Text(pipeline.to_string()));
        bump.push(&format!(
            "UPDATE {CATALOG_EPOCHS} SET epoch = epoch + 1 WHERE pipeline = {name}"
        ));
        plan.push(bump.finish());
        plan
    }

    /// The query reading `pipeline`'s fence row, whatever its epoch, under the transaction's
    /// write lock until the transaction ends.
    ///
    /// Its row holds the epoch, then the landed key's epoch, place, commit time, rows and bytes,
    /// null before the first commit lands; read it with [`receipt`] into a
    /// [`Fence`](crate::Fence), which answers a commit.
    pub fn fence(&self, pipeline: &PipelineId) -> Statement {
        let mut sql = self.sql();
        let name = sql.bind(SqlValue::Text(pipeline.to_string()));
        sql.push(&format!(
            "SELECT epoch, landed_epoch, landed_seq, landed_at, landed_rows, landed_bytes \
             FROM {CATALOG_EPOCHS} WHERE pipeline = {name}{}",
            self.dialect.lock_clause()
        ));
        sql.finish()
    }

    /// The statement writing `landed`, the receipt of the commit that applies, into
    /// `pipeline`'s fence row, in the commit's own transaction; commit times are kept to the
    /// microsecond, so build the receipt with [`receipt`] to answer the commit sent again with
    /// the same one.
    pub fn land(&self, pipeline: &PipelineId, landed: &Receipt) -> Statement {
        let mut sql = self.sql();
        let values = [
            integer(landed.key.epoch.0),
            integer(landed.key.seq),
            integer(micros(landed.committed_at)),
            integer(landed.rows),
            integer(landed.bytes),
        ]
        .map(|value| sql.bind(value));
        let name = sql.bind(SqlValue::Text(pipeline.to_string()));
        let [epoch, seq, at, rows, bytes] = values;
        sql.push(&format!(
            "UPDATE {CATALOG_EPOCHS} SET landed_epoch = {epoch}, landed_seq = {seq}, \
             landed_at = {at}, landed_rows = {rows}, landed_bytes = {bytes} \
             WHERE pipeline = {name}"
        ));
        sql.finish()
    }

    /// The query returning `pipeline`'s state records as rows of key and value.
    pub fn state(&self, pipeline: &PipelineId) -> Statement {
        let mut sql = self.sql();
        let name = sql.bind(SqlValue::Text(pipeline.to_string()));
        sql.push(&format!(
            "SELECT key, value FROM {CATALOG_STATE} WHERE pipeline = {name} ORDER BY key"
        ));
        sql.finish()
    }

    /// The statements applying `changes` to `pipeline`'s state records: every key a change
    /// names deleted, then the keys whose last change puts a record inserted, each in as few
    /// statements as the dialect's bound on values allows.
    ///
    /// The commit is fenced and the state table keyed by pipeline and key, so this writes what
    /// the changes in order would.
    pub fn state_changes(&self, pipeline: &PipelineId, changes: &[StateChange]) -> Vec<Statement> {
        let mut last: BTreeMap<&str, Option<&Bytes>> = BTreeMap::new();
        for change in changes {
            match change {
                StateChange::Put(record) => last.insert(&record.key, Some(&record.value)),
                StateChange::Delete(key) => last.insert(key, None),
            };
        }
        let most = self.dialect.max_params();
        let keys: Vec<&str> = last.keys().copied().collect();
        let mut plan = Vec::new();
        for chunk in keys.chunks(most.saturating_sub(1).max(1)) {
            let mut sql = self.sql();
            let name = sql.bind(SqlValue::Text(pipeline.to_string()));
            let listed: Vec<String> = chunk
                .iter()
                .map(|key| sql.bind(SqlValue::Text((*key).to_owned())))
                .collect();
            sql.push(&format!(
                "DELETE FROM {CATALOG_STATE} WHERE pipeline = {name} AND key IN ({})",
                listed.join(", ")
            ));
            plan.push(sql.finish());
        }
        let puts: Vec<(&str, &Bytes)> = last
            .iter()
            .filter_map(|(key, value)| value.map(|value| (*key, value)))
            .collect();
        for chunk in puts.chunks((most / 3).max(1)) {
            let mut sql = self.sql();
            let rows: Vec<String> = chunk
                .iter()
                .map(|(key, value)| {
                    let name = sql.bind(SqlValue::Text(pipeline.to_string()));
                    let key = sql.bind(SqlValue::Text((*key).to_owned()));
                    let value = sql.bind(SqlValue::Blob((*value).clone()));
                    format!("({name}, {key}, {value})")
                })
                .collect();
            sql.push(&format!(
                "INSERT INTO {CATALOG_STATE} (pipeline, key, value) VALUES {}",
                rows.join(", ")
            ));
            plan.push(sql.finish());
        }
        plan
    }

    /// The statements recording that `table`, which `owned` names, exists at its path for its
    /// pipeline, and for a generation the base table it replaces.
    ///
    /// Each pipeline keeps its own paths, so no pipeline's table answers for another's path.
    pub(super) fn register(&self, owned: &Owned<'_>, table: &TableRef) -> Result<Vec<Statement>> {
        owned.names(&table.name)?;
        let key = [
            ("pipeline", SqlValue::Text(owned.pipeline().to_string())),
            ("path", SqlValue::Text(path_key(&table.path))),
        ];
        let values = [("name", SqlValue::Text(table.name.to_string()))];
        let row = Row {
            table: CATALOG_TABLES,
            key: &key,
            values: &values,
        };
        let mut statements = self.upsert(&row, true);
        if let Some(generation) = table.generation {
            let key = [("name", SqlValue::Text(self.target(table)))];
            let values = [
                ("base", SqlValue::Text(table.name.to_string())),
                ("generation", integer(generation.0)),
            ];
            let row = Row {
                table: CATALOG_GENERATIONS,
                key: &key,
                values: &values,
            };
            statements.extend(self.upsert(&row, false));
        }
        Ok(statements)
    }

    /// The statements dropping the table `owned` names with its generation tables `generations`,
    /// its staging and its tombstones, and forgetting its registration, generations, staged
    /// segments and owner, so any pipeline may create a table of that name again.
    ///
    /// Where the dialect's schema changes do not commit with its transactions the drop could not
    /// land with its commit, so it is `Unsupported`.
    pub fn drop_table(&self, owned: &Owned<'_>, generations: &[String]) -> Result<Vec<Statement>> {
        owned.is(owned.name())?;
        if !self.swaps_atomically() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "the dialect's schema changes do not commit with its transactions, so a table \
                 cannot be dropped with a commit",
            ));
        }
        let name = owned.name();
        let data = std::iter::once(name.to_owned()).chain(generations.iter().cloned());
        let kept = [self.staging_table(name), self.tombstone_table(name)];
        let mut plan: Vec<Statement> = data
            .clone()
            .chain(kept)
            .map(|table| Statement {
                sql: format!("DROP TABLE IF EXISTS {}", self.quote(&table)),
                params: Vec::new(),
            })
            .collect();
        let forgotten = [
            (CATALOG_GENERATIONS, "base"),
            (CATALOG_TABLES, "name"),
            (CATALOG_OWNERS, "name"),
        ]
        .into_iter()
        .map(|(catalog, column)| (catalog, column, name.to_owned()))
        .chain(data.map(|table| (CATALOG_SEGMENTS, "name", table)));
        for (catalog, column, value) in forgotten {
            let mut forget = self.sql();
            let bound = forget.bind(SqlValue::Text(value));
            forget.push(&format!("DELETE FROM {catalog} WHERE {column} = {bound}"));
            plan.push(forget.finish());
        }
        Ok(plan)
    }

    /// The statements forgetting the owner record of the table `owned` names, with its
    /// registration and generations, where the database holds no table for it: nothing is
    /// dropped, and any pipeline may create a table of that name again.
    pub fn release(&self, owned: &Owned<'_>) -> Vec<Statement> {
        [
            (CATALOG_GENERATIONS, "base"),
            (CATALOG_TABLES, "name"),
            (CATALOG_OWNERS, "name"),
        ]
        .into_iter()
        .map(|(catalog, column)| {
            let mut forget = self.sql();
            let bound = forget.bind(SqlValue::Text(owned.name().to_owned()));
            forget.push(&format!("DELETE FROM {catalog} WHERE {column} = {bound}"));
            forget.finish()
        })
        .collect()
    }

    /// The query returning the identifier of the table `pipeline` registered for `path`.
    pub fn table_name(&self, pipeline: &PipelineId, path: &TablePath) -> Statement {
        let mut sql = self.sql();
        let pipeline = sql.bind(SqlValue::Text(pipeline.to_string()));
        let path = sql.bind(SqlValue::Text(path_key(path)));
        sql.push(&format!(
            "SELECT name FROM {CATALOG_TABLES} WHERE pipeline = {pipeline} AND path = {path}"
        ));
        sql.finish()
    }

    /// The query returning the generation tables of `base` as rows of identifier and generation.
    pub fn generations(&self, base: &str) -> Statement {
        let mut sql = self.sql();
        let base = sql.bind(SqlValue::Text(base.to_owned()));
        sql.push(&format!(
            "SELECT name, generation FROM {CATALOG_GENERATIONS} WHERE base = {base} ORDER BY name"
        ));
        sql.finish()
    }

    /// The query returning every generation table as a row of its identifier, its base table's
    /// and its generation, which [`unsigned`](super::unsigned) reads.
    pub fn generation_tables(&self) -> Statement {
        Statement {
            sql: format!("SELECT name, base, generation FROM {CATALOG_GENERATIONS} ORDER BY name"),
            params: Vec::new(),
        }
    }
}

/// `at` as microseconds since the Unix epoch, the precision receipts keep.
pub fn micros(at: SystemTime) -> u64 {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_micros()).unwrap_or(u64::MAX)
}

/// The receipt of the commit keyed `epoch` and `seq` that a [`SqlPlanner::fence`] row, or the
/// time of a commit and the rows and bytes it published, describe: values as the planner stores
/// them.
pub fn receipt(epoch: i64, seq: i64, committed_at: i64, rows: i64, bytes: i64) -> Receipt {
    let count = |value: i64| u64::try_from(value).unwrap_or_default();
    Receipt {
        key: CommitKey {
            epoch: Epoch(super::unsigned(epoch)),
            seq: super::unsigned(seq),
        },
        committed_at: UNIX_EPOCH + Duration::from_micros(count(committed_at)),
        rows: count(rows),
        bytes: count(bytes),
    }
}

/// How the catalog stores a table path: its JSON, as [`TablePath`] serializes it.
fn path_key(path: &TablePath) -> String {
    serde_json::to_string(path).expect("table paths serialize")
}
