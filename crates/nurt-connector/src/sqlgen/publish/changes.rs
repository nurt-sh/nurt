//! Merging a change stream's staged rows into its table, as the Arrow merge does: each row
//! applies in sequence order, only past the row its key holds and the table's tombstones, as an
//! insert, update, delete or truncate.
//!
//! One statement reads the table by key, its tombstones and the commit's staged rows, and
//! computes into staging each changed key's row, each key a hard delete removed, and the bound a
//! hard truncate raised. Where deletes mark, a second ([`SqlPlanner::truncated`]) computes the
//! rows of the table the last truncate marks whose key the first computed no row of, finding the
//! first's rows by key. The statements after them only move those rows.
//!
//! The first joins nothing it computes with anything else it computes: what it computes of
//! each key, windows over the key's rows compute, and the table is joined to each key's row by its
//! key. A database plans a join by the rows it expects of each side, and nothing describes the
//! rows of a common table expression: PostgreSQL, taking them for few, plans such a join as a
//! nested loop reading one side whole for each row of the other.
//!
//! Where rows flag columns, a flagged column's value is read by number, one pass for every column,
//! or, where that holds more columns in one row than the dialect takes in a select list or a row
//! it sorts ([`SqlDialect::max_columns`]), column by column, in passes as wide as that leaves room
//! for, where the dialect's windows allow one a column ([`SqlDialect::max_windows`]); a table
//! whose merge fits neither way is refused where its rows are staged, as wider than the widest
//! table of its key and deletes the dialect merges.

mod flags;
mod hard;
mod soft;
#[cfg(test)]
mod tests;
mod width;

use bytes::Bytes;

use super::super::tables::STAGING_COLUMNS;
use super::super::{Column, Sql, SqlDialect, SqlPlanner, SqlValue, Statement, ValueAt};
use super::keyed::{Nulls, Of, unused};
use crate::destination::{ChangeColumns, Deletion, MergeKey};
use crate::error::{ConnectorError, Result};
use crate::types::LogicalType;
use width::Reading;
pub(in crate::sqlgen) use width::Shape;

/// A key's row once the commit's changes apply, with an applied insert or update among them.
const MERGED: i8 = 4;
/// A key's row once the commit's changes apply, only soft deletes and truncates among them.
const MARKED: i8 = 5;
/// A key a hard delete removed: its tombstone.
const BURIED: i8 = 6;
/// The bound a hard truncate raised, naming no key.
const BOUND: i8 = 7;

/// The codes of the rows a commit computes into a change stream's staging, which its clear
/// deletes apart from what writers staged, the codes of a change's op.
pub(super) const COMPUTED: [i8; 4] = [MERGED, MARKED, BURIED, BOUND];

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
    /// The alias of a computed sequence, of a row's rank among its key's, and of a row's place in
    /// an order, which no column is named.
    q: String,
    rank: String,
    pos: String,
    /// The alias of whether a row is one of its key's upserts that set columns.
    upserting: String,
    /// The alias of the sequence of the commit's last truncate, beside each row of a key.
    cut: String,
    /// By each column's ordinal, the alias of the number of the key's last upsert not flagging the
    /// column, and of the value that upsert sets, which no column is named.
    set: Vec<String>,
    value: Vec<String>,
    /// The aliases of what the passes over keys and truncates compute of each key.
    pass: Pass,
    /// How the commit reads flagged columns, so its statement fits the dialect's select lists;
    /// none where rows flag no column.
    reading: Option<Reading>,
    /// The columns each pass reading flagged columns column by column reads.
    per_pass: usize,
    /// How the dialect reads a flagged column's value in one of a key's upserts.
    value_at: ValueAt,
    /// The dialect's type of 32-bit integers, which `NTH_VALUE` reads a number of.
    int32: Option<String>,
}

/// Names no column of the table has, for what a commit computes of each key, beside its rows.
pub(super) struct Pass {
    /// The least sequence of the key's upserts.
    pub(super) first: String,
    /// The greatest sequence of the key's upserts.
    pub(super) last: String,
    /// The greatest sequence of the key's upserts that set its deletion time, and the time it
    /// sets.
    pub(super) assigned: String,
    pub(super) assigned_at: String,
    /// The greatest sequence of the key's deletes.
    pub(super) deleted: String,
    /// The first of the key's deletes that says when it deleted, past its last upsert setting
    /// that: of all of them, and of those past its first upsert.
    pub(super) timed: Timed,
    pub(super) later: Timed,
    /// When a truncate says it deleted.
    pub(super) said: String,
    /// Whether the table holds a row of the key.
    pub(super) held: String,
    /// The least sequence the key has a row at.
    pub(super) low: String,
    /// Whether a row of the pass is a key's, or a truncate's.
    pub(super) kind: String,
    /// The count of truncates the pass meets up to a row.
    pub(super) passed: String,
    /// The first truncate past a key that says when it deleted, and the time it says.
    pub(super) next: String,
    pub(super) next_at: String,
    /// The sequence a delete or a truncate marks the key's row at, where one does.
    pub(super) marking: String,
    pub(super) truncated: String,
    /// The first deletion past the key's last upsert setting its deletion time that says when.
    pub(super) timing: Timed,
}

impl Pass {
    /// The aliases, each a name no column has as `named` gives it.
    fn new(named: impl Fn(&str) -> String) -> Self {
        let timed = |name: &str| Timed {
            seq: named(name),
            at: named(&format!("{name}_at")),
        };
        Self {
            first: named("_nurt_first"),
            last: named("_nurt_last"),
            assigned: named("_nurt_assigned"),
            assigned_at: named("_nurt_assigned_at"),
            deleted: named("_nurt_deleted"),
            timed: timed("_nurt_timed"),
            later: timed("_nurt_later"),
            said: named("_nurt_said"),
            held: named("_nurt_held"),
            low: named("_nurt_low"),
            kind: named("_nurt_kind"),
            passed: named("_nurt_passed"),
            next: named("_nurt_next"),
            next_at: named("_nurt_next_at"),
            marking: named("_nurt_marking"),
            truncated: named("_nurt_truncated"),
            timing: timed("_nurt_timing"),
        }
    }
}

/// The aliases of a deletion that says when it deleted: of its sequence and of its time.
pub(super) struct Timed {
    pub(super) seq: String,
    pub(super) at: String,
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
        let mut plan = vec![computed.finish()];
        if let Deletion::Soft { at } = &changes.deletion {
            plan.push(self.truncated(&merging, at));
        }
        plan.push(self.keyed(&merging, &merging.target, &[MERGED, MARKED, BURIED]));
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
        let named = |name: &str| quote(&unused(name, columns));
        let by_ordinal = |name: &str| -> Vec<String> {
            (0..columns.len())
                .map(|ordinal| named(&format!("{name}_{ordinal}")))
                .collect()
        };
        let shape = Shape::of(columns.len(), key, changes);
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
            upserting: named("_nurt_upserting"),
            cut: named("_nurt_cut_seq"),
            reading: Shape::merging(&planner.dialect, columns.len(), key, changes)?,
            per_pass: shape.pass(planner.dialect.max_columns()),
            set: by_ordinal("_nurt_set"),
            value: by_ordinal("_nurt_value"),
            value_at: planner.dialect.value_at(),
            int32: planner.dialect.column_type(&LogicalType::Int32),
            pass: Pass::new(named),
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

    /// Whether a row may flag `column` unchanged: every column but the key's and the sequence.
    fn flaggable(&self, column: &str) -> bool {
        self.unchanged.is_some()
            && *column != self.seq
            && !self.keys.iter().any(|key| key == column)
    }

    /// The later of the sequences `one` and `other`, either of which may be null.
    fn later(one: &str, other: &str) -> String {
        format!(
            "CASE WHEN {one} IS NULL OR ({other} IS NOT NULL AND {one} < {other}) THEN {other} \
             ELSE {one} END"
        )
    }
}
