//! Merging a change stream's staged rows into its table, as the Arrow merge does: each row
//! applies in sequence order, only past the row its key holds and the table's tombstones, as an
//! insert, update, delete or truncate.
//!
//! One statement reads the table, its tombstones and the commit's staged rows, and computes into
//! staging each changed key's row, each key a hard delete removed, and the bound a hard truncate
//! raised; the statements after it only move those rows, so none reads what another changed.

mod hard;
mod soft;
#[cfg(test)]
mod tests;

use bytes::Bytes;

use super::super::tables::STAGING_COLUMNS;
use super::super::{Column, Sql, SqlDialect, SqlPlanner, SqlValue, Statement, ValueAt};
use super::keyed::{Nulls, Of, unused};
use crate::destination::{ChangeColumns, Deletion, MergeKey};
use crate::error::{ConnectorError, Result};
use crate::types::LogicalType;

/// A key's row once the commit's changes apply, with an applied insert or update among them.
const MERGED: i8 = 4;
/// A key's row once the commit's changes apply, only soft deletes and truncates among them.
const MARKED: i8 = 5;
/// A key a hard delete removed: its tombstone.
const BURIED: i8 = 6;
/// The bound a hard truncate raised, naming no key.
const BOUND: i8 = 7;

/// The alias a row stands under in [`Changed::flag_bytes`], until a statement names the row.
const FLAGGING: &str = "_nurt_flagging";

/// The table of one row whose one column holds the byte of a flag that is set, bound once in a
/// statement that reads flags: standard SQL writes bytes as `X'01'`, which PostgreSQL reads as
/// bits.
const FLAG: &str = "_nurt_flag";

/// The alias [`FLAG`]'s row is joined under where flags are read: a column, since not every
/// database aggregates an expression holding a subquery.
const SET: &str = "_nurt_f";

/// The names one change table's commit shares across its statements, quoted.
pub(super) struct Changed<'a> {
    of: &'a Of<'a>,
    /// The table's columns, in order.
    columns: Vec<String>,
    /// Each column's null, of its type.
    nulls: Nulls,
    target: String,
    staging: String,
    tombstones: String,
    keys: Vec<String>,
    seq: String,
    op: String,
    unchanged: Option<String>,
    /// Where rows may flag columns unchanged, the byte of a row's flags at each column's ordinal,
    /// as the dialect reads it, the row named [`FLAGGING`].
    flag_bytes: Vec<String>,
    /// The alias of a computed sequence, of a staged row's rank, and of a row's place in an
    /// order, which no column is named.
    q: String,
    rank: String,
    pos: String,
    /// The aliases of what the ordered pass over keys and truncates computes of each key.
    pass: Pass,
    /// How the dialect reads a flagged column's value in one of a key's upserts.
    value_at: ValueAt,
    /// The dialect's type of 32-bit integers, which `NTH_VALUE` reads a number of.
    int32: Option<String>,
}

/// Names no column of the table has, for what a commit computes of each key it meets truncates
/// with.
pub(super) struct Pass {
    /// The least sequence the key has a row at.
    pub(super) low: String,
    /// The sequence past which a truncate may give the key its deletion time.
    pub(super) past: String,
    /// Whether a row of the pass is a key's, or a truncate's.
    pub(super) kind: String,
    /// The first truncate past a key that says when it deleted.
    pub(super) next: String,
    /// The count of truncates the pass meets up to a row.
    pub(super) passed: String,
}

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statements merging the change stream's rows `of` names into `target`, whose columns
    /// are `columns`, by `key`, then removing what the commit computed from staging; the staged
    /// rows themselves are removed after.
    pub(super) fn changed(
        &self,
        target: &str,
        key: &MergeKey,
        changes: &ChangeColumns,
        columns: &[Column],
        of: &Of<'_>,
    ) -> Result<Vec<Statement>> {
        if of.staged.generation.is_some() {
            return Err(ConnectorError::internal(
                "a change stream merges into its table, never a generation",
            ));
        }
        let merging = Changed::new(self, target, (key, changes), columns, of)?;
        let computed = match &changes.deletion {
            Deletion::Hard => self.hard(&merging),
            Deletion::Soft { at } => self.soft(&merging, at)?,
        };
        let mut plan = vec![
            computed.finish(),
            self.keyed(&merging, &merging.target, &[MERGED, MARKED, BURIED]),
        ];
        plan.extend(self.below_bound(&merging, &merging.target, false));
        plan.extend([
            self.moved(
                &merging,
                &merging.target,
                &merging.names(""),
                &[MERGED, MARKED],
            ),
            self.keyed(&merging, &merging.tombstones, &[MERGED, BURIED]),
        ]);
        plan.extend(self.below_bound(&merging, &merging.tombstones, true));
        plan.push(self.moved(
            &merging,
            &merging.tombstones,
            &merging.tombstone_names(),
            &[BURIED, BOUND],
        ));
        Ok(plan)
    }

    /// The start of the statement computing rows into staging: the insert, then where rows may
    /// flag columns the byte of a set flag, then the common table expressions
    /// [`SqlPlanner::admitting`] writes.
    fn computing<'a>(&'a self, changed: &Changed<'_>) -> Sql<'a, D> {
        let mut sql = self.sql();
        let staging_columns: Vec<String> = STAGING_COLUMNS.iter().map(|c| self.quote(c)).collect();
        sql.push(&format!(
            "INSERT INTO {} ({}, {}, {}) WITH ",
            changed.staging,
            staging_columns.join(", "),
            changed.names(""),
            changed.op,
        ));
        if changed.unchanged.is_some() {
            let set = sql.bind(SqlValue::Blob(Bytes::from_static(&[1])));
            let from = self
                .dialect
                .values_table()
                .map_or_else(String::new, |values| format!(" FROM {values}"));
            sql.push(&format!(
                "{FLAG} AS (SELECT CAST({set} AS {}) AS {}{from}), ",
                self.blob, changed.q
            ));
        }
        self.admitting(&mut sql, changed);
        sql
    }

    /// Writes into `sql` the common table expressions every change stream's commit reads: the
    /// commit's staged rows once each, the tombstones' bound, and as `_nurt_admitted` the rows
    /// past the bound, their key's tombstone and every row the table holds with their key.
    pub(super) fn admitting(&self, sql: &mut Sql<'_, D>, changed: &Changed<'_>) {
        let Changed {
            staging,
            op,
            seq,
            rank,
            q,
            tombstones,
            target,
            ..
        } = changed;
        let staged = changed.staged_names();
        sql.push(&format!(
            "_nurt_staged AS (SELECT {staged} FROM (SELECT {staged}, ROW_NUMBER() OVER (PARTITION \
             BY {}, {seq} ORDER BY {op}) AS {rank} FROM {staging} WHERE ",
            changed.keys.join(", "),
        ));
        self.rows_of(
            sql,
            changed.of.staged,
            changed.of.pipeline,
            changed.of.epoch,
            changed.of.segments,
        );
        let first = &changed.keys[0];
        sql.push(&format!(
            " AND {op} IN (0, 1, 2, 3)) _nurt_ranked WHERE {rank} = 1), \
             _nurt_bound AS (SELECT {seq} AS {q} FROM {tombstones} WHERE {first} IS NULL), \
             _nurt_admitted AS (SELECT _nurt_s.* FROM _nurt_staged _nurt_s WHERE NOT EXISTS \
             (SELECT 1 FROM _nurt_bound _nurt_b WHERE _nurt_s.{seq} < _nurt_b.{q}) AND \
             (_nurt_s.{op} = 3 OR (NOT EXISTS (SELECT 1 FROM {tombstones} _nurt_t WHERE {} AND \
             _nurt_t.{seq} >= _nurt_s.{seq}) AND NOT EXISTS (SELECT 1 FROM {target} _nurt_p WHERE \
             {} AND _nurt_p.{seq} >= _nurt_s.{seq}))))",
            changed.on("_nurt_t", "_nurt_s"),
            changed.on("_nurt_p", "_nurt_s"),
        ));
    }

    /// The statement deleting from `table` the rows of each key the commit computed a row coded
    /// `codes` for: found by their first key column among the computed rows', through the key's
    /// index, then matched on every key column.
    fn keyed(&self, changed: &Changed<'_>, table: &str, codes: &[i8]) -> Statement {
        let op = &changed.op;
        let codes: Vec<String> = codes.iter().map(ToString::to_string).collect();
        let codes = codes.join(", ");
        let first = &changed.keys[0];
        let mut sql = self.sql();
        sql.push(&format!(
            "DELETE FROM {table} WHERE {table}.{first} IN (SELECT _nurt_s.{first} FROM {} _nurt_s \
             WHERE ",
            changed.staging
        ));
        self.computed_rows(&mut sql, changed);
        sql.push(&format!(
            " AND _nurt_s.{op} IN ({codes})) AND EXISTS (SELECT 1 FROM {} _nurt_s WHERE ",
            changed.staging
        ));
        self.computed_rows(&mut sql, changed);
        sql.push(&format!(
            " AND _nurt_s.{op} IN ({codes}) AND {})",
            changed.on("_nurt_s", table)
        ));
        sql.finish()
    }

    /// The statements deleting from `table`, where the commit raised the bound, its rows
    /// sequenced before it, and with `bound_too`, the rows naming no key: the old bound, never
    /// above a new one.
    ///
    /// Without a new bound, the table is not read: its rows before the bound are listed by a
    /// join from the bound, which then has no row, and found by their first key column through
    /// the key's index, as the rows without one are.
    fn below_bound(&self, changed: &Changed<'_>, table: &str, bound_too: bool) -> [Statement; 2] {
        let Changed {
            op,
            seq,
            q,
            staging,
            ..
        } = changed;
        let first = &changed.keys[0];
        // The bound the commit computed, which it computes one of at most, as a query.
        let bound = |sql: &mut Sql<'_, D>, column: &str| {
            sql.push(&format!("(SELECT {column} FROM {staging} _nurt_s WHERE "));
            self.computed_rows(sql, changed);
            sql.push(&format!(" AND _nurt_s.{op} = {BOUND})"));
        };
        let newest = format!("_nurt_s.{seq}");
        let mut keyed = self.sql();
        // The derived table keeps the delete from reading the table it changes, which some
        // databases refuse.
        keyed.push(&format!(
            "DELETE FROM {table} WHERE {table}.{first} IN (SELECT {first} FROM (SELECT \
             _nurt_p.{first} FROM "
        ));
        bound(&mut keyed, &format!("{newest} AS {q}"));
        keyed.push(&format!(
            " _nurt_c CROSS JOIN {table} _nurt_p WHERE _nurt_p.{seq} < _nurt_c.{q}) _nurt_d) AND \
             {table}.{seq} < "
        ));
        bound(&mut keyed, &newest);
        let mut keyless = self.sql();
        keyless.push(&format!(
            "DELETE FROM {table} WHERE {table}.{first} IS NULL AND EXISTS "
        ));
        bound(&mut keyless, "1");
        if !bound_too {
            keyless.push(&format!(" AND {table}.{seq} < "));
            bound(&mut keyless, &newest);
        }
        [keyed.finish(), keyless.finish()]
    }

    /// The statement inserting into `into` the `names` of the rows the commit computed as `codes`.
    fn moved(&self, changed: &Changed<'_>, into: &str, names: &str, codes: &[i8]) -> Statement {
        let codes: Vec<String> = codes.iter().map(ToString::to_string).collect();
        let mut sql = self.sql();
        sql.push(&format!(
            "INSERT INTO {into} ({names}) SELECT {names} FROM {} WHERE ",
            changed.staging
        ));
        self.computed_rows(&mut sql, changed);
        sql.push(&format!(" AND {} IN ({})", changed.op, codes.join(", ")));
        sql.finish()
    }

    /// A condition on staging rows: those of the commit's segments, staged or computed.
    fn computed_rows(&self, sql: &mut Sql<'_, D>, changed: &Changed<'_>) {
        let of = changed.of;
        self.rows_of(sql, of.staged, of.pipeline, of.epoch, of.segments);
    }
}

impl<'a> Changed<'a> {
    /// The names `of`'s commit into the change stream's table `target`, whose columns are
    /// `columns`, shares, quoted by `planner`; a column of a type the dialect does not declare is
    /// a `Data` error coded `schema_conflict`.
    pub(super) fn new<D: SqlDialect>(
        planner: &SqlPlanner<D>,
        target: &str,
        (key, changes): (&MergeKey, &ChangeColumns),
        columns: &[Column],
        of: &'a Of<'a>,
    ) -> Result<Self> {
        let quote = |name: &str| planner.quote(name);
        Ok(Self {
            of,
            columns: columns.iter().map(|column| quote(&column.name)).collect(),
            nulls: planner.nulls(target, columns)?,
            target: quote(target),
            staging: quote(&planner.staging_table(&of.staged.name)),
            tombstones: quote(&planner.tombstone_table(&of.staged.name)),
            keys: key.columns.iter().map(|column| quote(column)).collect(),
            seq: quote(&key.seq),
            op: quote(&changes.op),
            unchanged: changes.unchanged.as_deref().map(quote),
            flag_bytes: match changes.unchanged.as_deref().map(quote) {
                Some(unchanged) => (1..=columns.len())
                    .map(|position| {
                        let flags = format!("{FLAGGING}.{unchanged}");
                        planner.dialect.byte_at(&flags, position)
                    })
                    .collect(),
                None => Vec::new(),
            },
            q: quote(&unused("_nurt_q", columns)),
            rank: quote(&unused("_nurt_rank", columns)),
            pos: quote(&unused("_nurt_pos", columns)),
            value_at: planner.dialect.value_at(),
            int32: planner.dialect.column_type(&LogicalType::Int32),
            pass: Pass {
                low: quote(&unused("_nurt_low", columns)),
                past: quote(&unused("_nurt_past", columns)),
                kind: quote(&unused("_nurt_kind", columns)),
                next: quote(&unused("_nurt_next", columns)),
                passed: quote(&unused("_nurt_passed", columns)),
            },
        })
    }
}

impl Changed<'_> {
    /// The table's columns, each qualified by `alias` where there is one.
    fn names(&self, alias: &str) -> String {
        let prefix = if alias.is_empty() {
            String::new()
        } else {
            format!("{alias}.")
        };
        let names: Vec<String> = self
            .columns
            .iter()
            .map(|column| format!("{prefix}{column}"))
            .collect();
        names.join(", ")
    }

    /// The columns a staged row has: the table's, its op and its unchanged flags.
    fn staged_names(&self) -> String {
        let mut names = format!("{}, {}", self.names(""), self.op);
        if let Some(unchanged) = &self.unchanged {
            names = format!("{names}, {unchanged}");
        }
        names
    }

    /// The columns of a tombstone: the key's and the sequence.
    fn tombstone_names(&self) -> String {
        format!("{}, {}", self.keys.join(", "), self.seq)
    }

    /// The condition that the rows `left` and `right` name hold the same key.
    fn on(&self, left: &str, right: &str) -> String {
        let pairs: Vec<String> = self
            .keys
            .iter()
            .map(|key| format!("{left}.{key} = {right}.{key}"))
            .collect();
        pairs.join(" AND ")
    }

    /// The key's columns, each qualified by `alias`.
    fn keyed(&self, alias: &str) -> String {
        let keys: Vec<String> = self
            .keys
            .iter()
            .map(|key| format!("{alias}.{key}"))
            .collect();
        keys.join(", ")
    }

    /// The condition that the row `alias` flags the column at `ordinal` unchanged: the byte of
    /// its flags at the ordinal is a set flag's, read at its position, whatever the table's width.
    ///
    /// The rows it tests are read [`Changed::flagging`].
    fn flagged(&self, alias: &str, ordinal: usize) -> String {
        match (&self.unchanged, self.flag_bytes.get(ordinal)) {
            (Some(unchanged), Some(byte)) => format!(
                "({alias}.{unchanged} IS NOT NULL AND {} = {SET}.{})",
                byte.replace(FLAGGING, alias),
                self.q,
            ),
            _ => "1 = 0".to_owned(),
        }
    }

    /// `from`, a table and its alias, joined with the byte of a set flag where rows may flag
    /// columns, so that [`Changed::flagged`] reads it.
    fn flagging(&self, from: &str) -> String {
        match self.unchanged {
            Some(_) => format!("{from} CROSS JOIN {FLAG} {SET}"),
            None => from.to_owned(),
        }
    }

    /// Whether rows may flag any column unchanged: the table has one beside its key and its
    /// sequence, and its stream carries flags.
    fn flags(&self) -> bool {
        self.columns.iter().any(|column| self.flaggable(column))
    }

    /// Whether a row may flag `column` unchanged: every column but the key's and the sequence.
    fn flaggable(&self, column: &str) -> bool {
        self.unchanged.is_some()
            && *column != self.seq
            && !self.keys.iter().any(|key| key == column)
    }

    /// The common table expressions of what a key's upserts leave in each column a row may flag:
    /// `_nurt_numbered`, each key's upserts numbered in sequence order, `_nurt_set`, the number
    /// of its last upsert not flagging the column, under the column's name, and `_nurt_vals`, the
    /// value that upsert sets, under it too.
    ///
    /// A pass over the upserts finds each column's number, and a window over each key's upserts
    /// takes each column's value at its number, as the dialect reads it (`SqlDialect::value_at`):
    /// no search through a key's upserts for each of its columns, and no aggregate of the values,
    /// which not every database has for every type, as PostgreSQL has no `MAX` of a boolean.
    fn settings(&self) -> String {
        let (seq, pos) = (&self.seq, &self.pos);
        let flaggable = || {
            self.columns
                .iter()
                .enumerate()
                .filter(|(_, column)| self.flaggable(column))
        };
        let set: Vec<String> = flaggable()
            .map(|(ordinal, column)| {
                let flag = self.flagged("_nurt_v", ordinal);
                format!("MAX(CASE WHEN NOT {flag} THEN _nurt_v.{pos} END) AS {column}")
            })
            .collect();
        let keyed = self.keyed("_nurt_v");
        let values: Vec<String> = flaggable()
            .map(|(_, column)| format!("{} AS {column}", self.value_of(column)))
            .collect();
        let names: Vec<&str> = flaggable().map(|(_, column)| column.as_str()).collect();
        let keys = self.keys.join(", ");
        format!(
            "_nurt_numbered AS (SELECT _nurt_u.*, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY \
             {seq}) AS {pos} FROM _nurt_upserts _nurt_u), \
             _nurt_set AS (SELECT {keyed}, {} FROM {} GROUP BY {keyed}), \
             _nurt_vals AS (SELECT {keys}, {} FROM (SELECT {keyed}, _nurt_v.{pos}, {} FROM \
             _nurt_numbered _nurt_v JOIN _nurt_set _nurt_s ON {}) _nurt_w WHERE {pos} = 1)",
            set.join(", "),
            self.flagging("_nurt_numbered _nurt_v"),
            names.join(", "),
            values.join(", "),
            self.on("_nurt_s", "_nurt_v"),
        )
    }

    /// The value `column` holds in the upsert of each key, `_nurt_v`'s, whose number `_nurt_s`
    /// sets the column at, read over the key's upserts as the dialect reads it.
    fn value_of(&self, column: &str) -> String {
        let (keyed, pos) = (self.keyed("_nurt_v"), &self.pos);
        let whole = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
        match self.value_at {
            ValueAt::FirstValue => format!(
                "FIRST_VALUE(_nurt_v.{column}) OVER (PARTITION BY {keyed} ORDER BY CASE WHEN \
                 _nurt_v.{pos} = _nurt_s.{column} THEN 0 ELSE 1 END {whole})"
            ),
            ValueAt::NthValue => {
                // A key whose upserts all flag the column reads its first, which is not used.
                let number = format!("COALESCE(_nurt_s.{column}, 1)");
                let number = match &self.int32 {
                    Some(int32) => format!("CAST({number} AS {int32})"),
                    None => number,
                };
                format!(
                    "NTH_VALUE(_nurt_v.{column}, {number}) OVER (PARTITION BY {keyed} ORDER BY \
                     _nurt_v.{pos} {whole})"
                )
            }
        }
    }
}
