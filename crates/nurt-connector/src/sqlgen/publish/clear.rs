//! Removing from a staging table what a commit published and what its abandoned segments staged,
//! once every table is published: emptying the staging where it holds nothing else, deleting
//! those rows otherwise.

use std::collections::BTreeMap;

use super::super::catalog::CATALOG_SEGMENTS;
use super::super::tables::STAGING_COLUMNS;
use super::super::{Owned, Sql, SqlDialect, SqlPlanner, SqlValue, Statement, integer};
use super::changes::COMPUTED;
use super::{SEGMENT_COLUMNS, Staged};
use crate::commit::SegmentSet;
use crate::error::{ConnectorError, Result};
use crate::id::{Epoch, GenerationId, PipelineId};

/// How a commit removes the rows of one staging table that it published or whose segments it
/// abandoned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Clear {
    /// The table's identifier.
    pub table: String,
    /// The query answering 1 where the catalog records a segment of the table outside the
    /// commit's and its abandoned segments, whatever its pipeline, epoch or generation, and 0
    /// where it records none: a read of the catalog alone, which spares the lock where it
    /// answers 1, and which [`SqlPlanner::alone`] plans without the table's owner check.
    pub others: Statement,
    /// The lock of the staging table, failing rather than waiting, under which a destination reads
    /// `deciding` before it empties the table; none where the dialect has none, or offers no
    /// `empty`.
    pub lock: Option<Statement>,
    /// The query deciding, under `lock`, whether `empty` runs, read with [`Clear::empties`]: 0
    /// where it may, 1 where the catalog records another segment of the table, or, for an
    /// appending table, records other rows of the commit's and abandoned segments than the commit
    /// read, or, for a staging holding a keyed table's rows, the staging holds a row outside those
    /// segments or more of theirs than the records name, and 2 where it holds fewer of theirs.
    pub deciding: Statement,
    /// The statement emptying the staging table, run only where `deciding` answered 0, under
    /// `lock` where there is one; none where the dialect empties no table within a transaction.
    pub empty: Option<Statement>,
    /// The statements deleting the rows the commit's and its abandoned segments staged, and those
    /// the commit computed, a generation each, run where `empty` does not; check each with
    /// [`Clear::removed`].
    pub delete: Vec<Removal>,
}

/// A statement of a [`Clear`] deleting staged rows, and the rows it deletes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Removal {
    /// The statement.
    pub statement: Statement,
    /// The rows it deletes, those the records of the commit's and its abandoned segments name;
    /// none where it deletes the rows the commit computed, which no record names.
    pub rows: Option<u64>,
}

impl Clear {
    /// Whether `answer`, what [`Clear::others`] or [`Clear::deciding`] answered, lets the
    /// destination run [`Clear::empty`].
    ///
    /// # Errors
    ///
    /// `Internal` where the staging holds fewer rows than the records name, as where staged rows
    /// were deleted outside the destination, or for an answer no query gives: the commit lands
    /// nothing.
    pub fn empties(&self, answer: i64) -> Result<bool> {
        match answer {
            0 => Ok(true),
            1 => Ok(false),
            2 => Err(ConnectorError::internal(format!(
                "table {}: its staging holds fewer rows than the commit's segments recorded, as \
                 where staged rows were deleted outside the destination",
                self.table
            ))),
            other => Err(ConnectorError::internal(format!(
                "table {}: the query deciding its staging's clear answered {other}",
                self.table
            ))),
        }
    }

    /// Refuses `removed`, the rows the database says `removal`, one of [`Clear::delete`], deleted,
    /// where it is not the rows its records name.
    ///
    /// # Errors
    ///
    /// `Internal`, the commit landing nothing.
    pub fn removed(&self, removal: &Removal, removed: u64) -> Result<()> {
        match removal.rows {
            Some(recorded) if recorded != removed => Err(ConnectorError::internal(format!(
                "table {}: the commit deleted {removed} staged rows where its segments recorded \
                 {recorded}, as where staged rows were changed outside the destination",
                self.table
            ))),
            _ => Ok(()),
        }
    }
}

impl<D: SqlDialect> SqlPlanner<D> {
    /// How a commit at `epoch` clears the staging of the table `owned` names, once it has
    /// published every table: `staged` are the rows of [`SqlPlanner::staged`] for the table in
    /// `segments`, the commit's, and in `abandoned`, those it abandons.
    ///
    /// The destination may read `others` first, which spares the lock where it answers 1. To
    /// empty, it opens a savepoint where a failed statement ends the transaction, takes `lock`,
    /// reads `deciding` and, where [`Clear::empties`] allows, runs `empty`. A refused lock, a
    /// `deciding` that does not allow, or a refused `empty` rolls back to the savepoint; then it
    /// runs `delete`, checking each statement with [`Clear::removed`]. Without a lock, as on
    /// SQLite, `deciding` alone decides. `deciding` must see every transaction committed before
    /// the lock was granted: a statement of its own after the grant, where each statement reads
    /// a snapshot of its own, as at PostgreSQL's `READ COMMITTED`. A destination whose commit
    /// reads one snapshot for the whole transaction does not empty.
    ///
    /// Emptying rests on a duty every destination keeps: each staged row is recorded
    /// ([`SqlPlanner::record_segment`]) in the transaction that stages it. With no other record,
    /// under a lock no flush stages past, the staging holds only rows the commit publishes or
    /// computes and rows nothing publishes, a fenced session's late rows or an older epoch's.
    ///
    /// The checks count the rows a writer staged, which its records name, never the rows a
    /// commit's publish computes into its staging, a change stream's ops 4 to 7; a history's
    /// publish removes what it computes before the clear. Each `delete` is checked against its
    /// records. `deciding` counts a staging holding a keyed table's rows, under the lock, as a
    /// whole and in the commit's segments: fewer of the commit's rows than recorded refuse the
    /// commit, more, or any row outside them, delete instead. An appending table's staging is
    /// not counted: its publish's count ([`Publish::appends`](super::Publish::appends)) covers
    /// the rows the commit read, and a destination that does not check that count deletes.
    /// Under the lock, `deciding` reads the records of the commit's and abandoned segments again,
    /// from the catalog alone, and deletes where they name other rows than `staged`, as where a
    /// flush of one of those segments landed after the commit read them; the deletion, checked
    /// against `staged`, then refuses the commit. In a keyed staging, a row staged unrecorded is
    /// caught by `deciding`, on the snapshot it empties; in an appending one it is emptied, and
    /// nothing is lost, since no record names it for a commit to publish.
    /// A stale snapshot, or a destination that empties despite `others`, removes a later
    /// commit's rows, whose records survive, so that commit's own checks refuse it before it
    /// lands, as they refuse a commit whose row's record came after the row was emptied.
    ///
    /// `delete` runs in the commit's transaction, after every table is published: a child table
    /// reads its root's staged rows. Run anywhere else, it would only be after the commit is
    /// known to have landed, since a commit sent again publishes from staging. The catalog keeps
    /// the commit's records until [`SqlPlanner::forget`], which runs after.
    ///
    /// # Errors
    ///
    /// `Internal`, for a row of `staged` of another table than `owned`'s, or a witness of a table
    /// yet to be created; a plan binding more values than the dialect takes is refused as the
    /// `statement parameters` limit.
    pub fn clear<'a>(
        &self,
        owned: &Owned<'_>,
        staged: impl IntoIterator<Item = &'a Staged>,
        epoch: Epoch,
        [segments, abandoned]: [&SegmentSet; 2],
    ) -> Result<Clear> {
        let name = owned.name();
        owned.is(name)?;
        // The rows each generation's records name, and the op column of a change stream's.
        let mut generations: BTreeMap<Option<GenerationId>, (u64, Option<&str>)> = BTreeMap::new();
        let mut keyed = false;
        for staged in staged {
            owned.is(&staged.name)?;
            keyed |= staged.merge.is_some();
            let (rows, op) = generations.entry(staged.generation).or_default();
            *rows = rows.saturating_add(staged.rows);
            *op = op.or(computing(staged));
        }
        let of = Of {
            who: (owned.pipeline(), epoch),
            sets: [segments, abandoned],
            staging: self.quote(&self.staging_table(name)),
        };
        let mut delete = Vec::new();
        for (generation, (rows, op)) in &generations {
            delete.extend(self.removals(&of, *generation, *rows, op.map(|op| self.quote(op))));
        }
        let statements = delete.iter().map(|removal| removal.statement.clone());
        self.bounded(statements.collect())?;
        let others = self.alone(owned.pipeline(), name, epoch, of.sets)?;
        let recorded = generations.values().map(|(rows, _)| *rows).sum();
        let counted = if keyed {
            Counted::Staging {
                staging: &of.staging,
                recorded,
                op: generations
                    .get(&None)
                    .and_then(|(_, op)| *op)
                    .map(|op| self.quote(op)),
            }
        } else {
            Counted::Records(recorded)
        };
        let deciding = self.single(self.others(name, of.who, of.sets, Some(counted)))?;
        let statement = |sql| Statement {
            sql,
            params: Vec::new(),
        };
        let empty = self.dialect.empty_table(&of.staging).map(statement);
        let lock = empty
            .as_ref()
            .and(self.dialect.lock_alone(&of.staging))
            .map(statement);
        Ok(Clear {
            table: name.to_owned(),
            others,
            lock,
            deciding,
            empty,
            delete,
        })
    }

    /// The statements deleting what `of`'s commit and its abandoned segments staged of
    /// `generation`, `rows` rows; where `op` names a change stream's op column, the rows it
    /// computed apart, which no record names.
    fn removals(
        &self,
        of: &Of<'_>,
        generation: Option<GenerationId>,
        rows: u64,
        op: Option<String>,
    ) -> Vec<Removal> {
        let deleting = |computed: Option<&str>| {
            let mut sql = self.sql();
            sql.push(&format!("DELETE FROM {} WHERE ", of.staging));
            self.rows_in(&mut sql, generation, of.who, &of.sets);
            if let Some(computed) = computed {
                sql.push(computed);
            }
            sql.finish()
        };
        let Some(op) = op else {
            return vec![Removal {
                statement: deleting(None),
                rows: Some(rows),
            }];
        };
        let codes = COMPUTED.map(|code| code.to_string()).join(", ");
        // A row with no op, as an append into the same staging leaves, is a writer's too.
        let staged = format!(" AND ({op} IS NULL OR {op} NOT IN ({codes}))");
        let computed = format!(" AND {op} IN ({codes})");
        vec![
            Removal {
                statement: deleting(Some(&staged)),
                rows: Some(rows),
            },
            Removal {
                statement: deleting(Some(&computed)),
                rows: None,
            },
        ]
    }

    /// The query answering 1 where the catalog records a segment of the table `name` outside the
    /// segments `pipeline`'s commit at `epoch` publishes and abandons, `[segments, abandoned]`,
    /// whatever the segment's pipeline, epoch or generation, and 0 where it records none: what
    /// [`Clear::others`] reads.
    ///
    /// It reads the catalog alone, so a destination may read it before it has the owner check of
    /// the table, and a read needs none.
    ///
    /// # Errors
    ///
    /// A query binding more values than the dialect takes is refused as the `statement
    /// parameters` limit.
    pub fn alone(
        &self,
        pipeline: &PipelineId,
        name: &str,
        epoch: Epoch,
        sets: [&SegmentSet; 2],
    ) -> Result<Statement> {
        self.single(self.others(name, (pipeline, epoch), sets, None))
    }

    /// The query answering 1 where the catalog records a segment of the table `name` outside
    /// `sets`, which `who` staged, else 0, or else what `counted` answers ([`Counted`]).
    fn others(
        &self,
        name: &str,
        who: (&PipelineId, Epoch),
        sets: [&SegmentSet; 2],
        counted: Option<Counted<'_>>,
    ) -> Statement {
        let mut sql = self.sql();
        let table = sql.bind(SqlValue::Text(name.to_owned()));
        sql.push(&format!(
            "SELECT CASE WHEN EXISTS (SELECT 1 FROM {CATALOG_SEGMENTS} WHERE name = {table} AND NOT ("
        ));
        self.staged_in(&mut sql, who, &sets, SEGMENT_COLUMNS);
        sql.push(")) THEN 1 ELSE ");
        match counted {
            None => sql.push("0"),
            Some(counted) => self.counted(&mut sql, name, (who, sets), counted),
        }
        let from = self
            .dialect
            .values_table()
            .map_or_else(String::new, |values| format!(" FROM {values}"));
        sql.push(&format!(" END{from}"));
        sql.finish()
    }

    /// The expression of what `counted` answers of the rows of the table `name` that `who` staged
    /// in `sets`, a scalar subquery.
    fn counted(
        &self,
        sql: &mut Sql<'_, D>,
        name: &str,
        (who, sets): ((&PipelineId, Epoch), [&SegmentSet; 2]),
        counted: Counted<'_>,
    ) {
        match counted {
            Counted::Records(recorded) => {
                let recorded = sql.bind(integer(recorded));
                let table = sql.bind(SqlValue::Text(name.to_owned()));
                sql.push(&format!(
                    "(SELECT CASE WHEN COALESCE(SUM(rows), 0) = {recorded} THEN 0 ELSE 1 END \
                     FROM {CATALOG_SEGMENTS} WHERE name = {table} AND "
                ));
                self.staged_in(sql, who, &sets, SEGMENT_COLUMNS);
                sql.push(")");
            }
            Counted::Staging {
                staging,
                recorded,
                op,
            } => self.staging_counted(sql, (who, sets), (staging, recorded, op)),
        }
    }

    /// The expression of what [`Counted::Staging`] answers of `staging`, holding a keyed table's
    /// rows, `recorded` of them recorded in `sets`, which `who` staged, leaving out what a change
    /// stream whose op column is `op` computed.
    fn staging_counted(
        &self,
        sql: &mut Sql<'_, D>,
        (who, sets): ((&PipelineId, Epoch), [&SegmentSet; 2]),
        (staging, recorded, op): (&str, u64, Option<String>),
    ) {
        let [more, fewer] = [(); 2].map(|()| sql.bind(integer(recorded)));
        // The whole staging and the commit's rows in it, in one scan: a row outside the commit's
        // segments deletes, so a missing row cannot hide behind a stray one.
        sql.push(&format!(
            "(SELECT CASE WHEN _nurt_n._nurt_all > _nurt_n._nurt_ours OR \
             _nurt_n._nurt_ours > {more} THEN 1 WHEN _nurt_n._nurt_ours < {fewer} THEN 2 \
             ELSE 0 END FROM (SELECT COUNT(*) AS _nurt_all, COUNT(CASE WHEN "
        ));
        self.staged_in(
            sql,
            who,
            &sets,
            [STAGING_COLUMNS[0], STAGING_COLUMNS[1], STAGING_COLUMNS[2]],
        );
        sql.push(&format!(" THEN 1 END) AS _nurt_ours FROM {staging}"));
        if let Some(op) = op {
            let codes = COMPUTED.map(|code| code.to_string()).join(", ");
            sql.push(" WHERE NOT (");
            self.rows_in(sql, None, who, &sets);
            sql.push(&format!(" AND {op} IS NOT NULL AND {op} IN ({codes}))"));
        }
        sql.push(") _nurt_n)");
    }
}

/// Whose rows a clear removes, from which segments, of which staging, quoted.
struct Of<'a> {
    who: (&'a PipelineId, Epoch),
    sets: [&'a SegmentSet; 2],
    staging: String,
}

/// What a clear's deciding read counts under the lock, once the catalog records no other segment
/// of the table.
enum Counted<'a> {
    /// An appending table's: the rows the records of the commit's and its abandoned segments name
    /// now, read again from the catalog, against those the commit read; 0 where they are as many,
    /// else 1.
    Records(u64),
    /// A keyed table's staging, quoted, against the rows the commit read its records name, not
    /// counting the rows a change stream computed, whose op column, quoted, it names: 1 where the
    /// staging holds a row outside the commit's and abandoned segments or more of theirs, 2 where
    /// it holds fewer, else 0, in one scan.
    Staging {
        staging: &'a str,
        recorded: u64,
        op: Option<String>,
    },
}

/// The op column of `staged`'s change stream, where its commit computes rows into its staging
/// that it leaves there; none for any other table, a history's included, whose publish removes
/// what it computes.
fn computing(staged: &Staged) -> Option<&str> {
    let key = staged.merge.as_ref()?;
    if key.history.is_some() {
        return None;
    }
    key.changes.as_ref().map(|changes| &*changes.op)
}
