//! Merging staged rows into a table by key: the published rows of the staged keys replaced by the
//! staged row of each key with the greatest sequence.

#[cfg(test)]
mod tests;

use super::super::{Column, Sql, SqlDialect, SqlPlanner, SqlValue, integer};
use super::Staged;
use super::changes::Shape;
use crate::codes;
use crate::commit::SegmentSet;
use crate::destination::{Deletion, MergeKey, TableRef};
use crate::error::{ConnectorError, Result};
use crate::id::{Epoch, PipelineId};

/// The rows one commit publishes for one table: what `pipeline` staged at `epoch` in `segments`.
pub(super) struct Of<'a> {
    pub(super) staged: &'a Staged,
    pub(super) pipeline: &'a PipelineId,
    pub(super) epoch: Epoch,
    pub(super) segments: &'a SegmentSet,
}

/// Each column of a table as a null of the type the dialect declares it with: what a row a commit
/// computes holds where it has no value, so that each branch of a union states its columns' types.
pub(super) struct Nulls {
    /// Each column, quoted, and its null.
    of: Vec<(String, String)>,
}

impl Nulls {
    /// The null of the column `quoted` names.
    ///
    /// # Panics
    ///
    /// `quoted` names no column of the table, which no merge key checked against the table does.
    pub(super) fn of(&self, quoted: &str) -> &str {
        let (_, null) = self
            .of
            .iter()
            .find(|(column, _)| column == quoted)
            .expect("a merge key names columns its table holds");
        null
    }

    /// The nulls of the columns `quoted` names, listed.
    ///
    /// # Panics
    ///
    /// One of `quoted` names no column of the table, as [`Nulls::of`] says.
    pub(super) fn listed(&self, quoted: &[String]) -> String {
        let nulls: Vec<&str> = quoted.iter().map(|column| self.of(column)).collect();
        nulls.join(", ")
    }
}

impl<D: SqlDialect> SqlPlanner<D> {
    /// The values of the staging columns of a row the commit `of` names computes, each of its
    /// column's type: who staged the commit's rows, in one of its segments, bound to `sql`, and
    /// `code`, the expression of its last, or none.
    ///
    /// A database typing a union's columns from its branches, as PostgreSQL does, reads a bare
    /// placeholder or null as text, which no staging column but the pipeline's holds.
    pub(super) fn computed_by(
        &self,
        sql: &mut Sql<'_, D>,
        of: &Of<'_>,
        code: Option<&str>,
    ) -> String {
        let segment = of
            .segments
            .ranges()
            .first()
            .map_or(0, |range| range.first.0);
        let values = [
            (SqlValue::Text(of.pipeline.to_string()), &self.text),
            (integer(of.epoch.0), &self.integer),
            (integer(segment), &self.integer),
        ]
        .map(|(value, declared)| format!("CAST({} AS {declared})", sql.bind(value)));
        let code = code.map_or_else(|| format!("CAST(NULL AS {})", self.integer), str::to_owned);
        format!("{}, {code}", values.join(", "))
    }

    /// The null of each of `columns`, the columns of the table `table`, of the type the dialect
    /// declares it with; a type it does not declare is a `Data` error coded `schema_conflict`.
    pub(super) fn nulls(&self, table: &str, columns: &[Column]) -> Result<Nulls> {
        let of = columns
            .iter()
            .map(|column| {
                let declared = self.rendered(table, column)?;
                Ok((
                    self.quote(&column.name),
                    format!("CAST(NULL AS {declared})"),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Nulls { of })
    }
}

/// The error for a merge key naming no column: a `Data` error coded `merge_key_invalid`.
pub(in crate::sqlgen) fn keyless(table: &str) -> ConnectorError {
    ConnectorError::data(format!("table {table} is merged by a key of no column"))
        .with_code(codes::MERGE_KEY_INVALID)
}

/// Refuses `key` unless `columns`, the columns of the table `table`, hold every column it names
/// there: its key columns, of which it has at least one, its sequence, where deletes are soft
/// their deletion time, and a history table's history columns.
///
/// Every merge is planned from a key checked so, since a name that is no column is, to some
/// databases, a text: a `Data` error coded `merge_key_invalid`.
pub(in crate::sqlgen) fn holds_key(table: &str, key: &MergeKey, columns: &[Column]) -> Result<()> {
    if key.columns.is_empty() {
        return Err(keyless(table));
    }
    // A child table is keyed by its root id alone, its first key column.
    let keys = match &key.root {
        Some(_) => &key.columns[..1],
        None => &key.columns[..],
    };
    let at = key
        .changes
        .as_ref()
        .and_then(|changes| match &changes.deletion {
            Deletion::Soft { at } => Some(at),
            Deletion::Hard => None,
        });
    let history = key.history.iter().flat_map(|history| {
        [
            &history.valid_from,
            &history.valid_to,
            &history.is_current,
            &history.row_hash,
        ]
    });
    let named = keys.iter().chain([&key.seq]).chain(at).chain(history);
    for name in named {
        if !columns.iter().any(|column| *column.name == **name) {
            return Err(ConnectorError::data(format!(
                "table {table} has no column {name}, which its merge key names"
            ))
            .with_code(codes::MERGE_KEY_INVALID));
        }
    }
    Ok(())
}

impl<D: SqlDialect> SqlPlanner<D> {
    /// Refuses a table writer of `table` unless `columns`, the columns the table has, hold every
    /// column its merge key names there, as [`SqlPlanner::publish`] refuses its commit: a `Data`
    /// error coded `merge_key_invalid`; a table that does not merge has no key to hold.
    ///
    /// A change stream's table whose merge no statement fits the dialect's limits of columns
    /// ([`SqlDialect::max_columns`]) and of windows ([`SqlDialect::max_windows`]) is refused too,
    /// as its commit would be, before any of its rows is staged: a `Data` error coded
    /// `limit_exceeded`, the limit of the columns of a change stream's table, at the widest
    /// table of its key and deletes the dialect merges. A history or a child table of changes
    /// plans no change merge.
    pub fn merges(&self, table: &TableRef, columns: &[Column]) -> Result<()> {
        let Some(key) = &table.merge else {
            return Ok(());
        };
        holds_key(&table.name, key, columns)?;
        match &key.changes {
            Some(changes) => Shape::merging(&self.dialect, columns.len(), key, changes).map(drop),
            None => Ok(()),
        }
    }

    /// The statements merging the rows `of` names into `target` by `key`, from `staging`, both of
    /// the `columns` named `names`: the published rows of their keys deleted, then the row of
    /// each key with the greatest sequence inserted.
    ///
    /// Keys are compared a column at a time, as every database does, rather than as row values,
    /// and the rows a merge replaces are found through [`SqlPlanner::key_indexes`].
    pub(super) fn merged<'a>(
        &'a self,
        [target, staging, names]: [&str; 3],
        key: &MergeKey,
        columns: &[Column],
        of: &Of<'_>,
    ) -> [Sql<'a, D>; 2] {
        let keys: Vec<String> = key.columns.iter().map(|c| self.quote(c)).collect();
        let same: Vec<String> = keys
            .iter()
            .map(|key| format!("_nurt_s.{key} = {target}.{key}"))
            .collect();
        // The staged keys' first column finds the rows through the key's index, then every
        // column is matched.
        let first = &keys[0];
        let keys = keys.join(", ");
        let mut replaced = self.sql();
        replaced.push(&format!(
            "DELETE FROM {target} WHERE {target}.{first} IN (SELECT _nurt_s.{first} FROM {staging} \
             _nurt_s WHERE "
        ));
        self.rows_of(&mut replaced, of.staged, of.pipeline, of.epoch, of.segments);
        replaced.push(&format!(
            ") AND EXISTS (SELECT 1 FROM {staging} _nurt_s WHERE "
        ));
        self.rows_of(&mut replaced, of.staged, of.pipeline, of.epoch, of.segments);
        replaced.push(&format!(" AND {})", same.join(" AND ")));
        let rank = self.quote(&unused("_nurt_rank", columns));
        let mut insert = self.sql();
        insert.push(&format!(
            "INSERT INTO {target} ({names}) SELECT {names} FROM (SELECT {names}, \
             ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY {} DESC) AS {rank} \
             FROM {staging} WHERE ",
            self.quote(&key.seq)
        ));
        self.rows_of(&mut insert, of.staged, of.pipeline, of.epoch, of.segments);
        insert.push(&format!(") _nurt_ranked WHERE {rank} = 1"));
        [replaced, insert]
    }
}

/// `name`, or `name` followed by underscores, whichever no column of `columns` is named, compared
/// without case as databases may compare identifiers.
pub(super) fn unused(name: &str, columns: &[Column]) -> String {
    let mut candidate = name.to_owned();
    while columns
        .iter()
        .any(|column| column.name.eq_ignore_ascii_case(&candidate))
    {
        candidate.push('_');
    }
    candidate
}
