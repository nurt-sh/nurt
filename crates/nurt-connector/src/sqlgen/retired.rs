//! The index of a staging table by pipeline, epoch and segment, which the planner does not make,
//! and dropping it where a database holds it.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use super::tables::STAGING_COLUMNS;
use super::{Owned, SqlDialect, SqlPlanner, SqlValue, Statement};
use crate::RESERVED_PREFIX;
use crate::error::{ConnectorError, Result};

/// An index the planner does not make that a database holds on a table the destination keeps,
/// and the statements dropping it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retirement {
    /// The identifier of the table the index is on, a staging table.
    pub table: String,
    /// The lock of the table, failing rather than waiting, which the destination takes first,
    /// where the dialect has one ([`SqlDialect::lock_alone`]).
    pub lock: Option<Statement>,
    /// The statement dropping the index.
    pub statement: Statement,
}

impl<D: SqlDialect> SqlPlanner<D> {
    /// The name of the index of the staging table `staging` by pipeline, epoch and segment, which
    /// [`SqlPlanner::retirements`] drops: cut to the dialect's longest identifier as every name
    /// the planner derives is.
    pub fn retired_index_name(&self, staging: &str) -> String {
        self.fitted(format!("{RESERVED_PREFIX}staged__{staging}"))
    }

    /// The query returning the indexes [`SqlPlanner::retirements`] reads: every index led by a
    /// staging table's pipeline column, with its table ([`SqlDialect::indexes_and_tables_led_by`]);
    /// none where the dialect does not say.
    pub fn unretired(&self) -> Option<Statement> {
        self.dialect.indexes_and_tables_led_by(STAGING_COLUMNS[0])
    }

    /// Those of `names`, tables a pipeline owns, whose staging `unretired`, the rows
    /// [`SqlPlanner::unretired`] returned, lists its index by pipeline, epoch and segment on: the
    /// tables a destination takes the owner check of for [`SqlPlanner::retirements`], and no
    /// other.
    ///
    /// The read lists such an index of any pipeline's staging, and an index a user made that
    /// leads with a column of that name, so it may answer rows while none is this pipeline's.
    ///
    /// # Errors
    ///
    /// `Internal`, for a row of `unretired` that is not an index's name and its table's.
    pub fn retiring<'n>(
        &self,
        names: impl IntoIterator<Item = &'n str>,
        unretired: &[Vec<SqlValue>],
    ) -> Result<Vec<&'n str>> {
        let listed = self.listed(unretired)?;
        Ok(names
            .into_iter()
            .filter(|name| listed.contains(&self.retired_on(&self.staging_table(name))))
            .collect())
    }

    /// The indexes `unretired` lists, each with its table, as the database compares names.
    fn listed(&self, unretired: &[Vec<SqlValue>]) -> Result<BTreeSet<(String, String)>> {
        unretired
            .iter()
            .map(|row| match &row[..] {
                [SqlValue::Text(index), SqlValue::Text(table)] => {
                    Ok((self.dialect.folds(index), self.dialect.folds(table)))
                }
                _ => Err(ConnectorError::internal(
                    "the query of the indexes to retire answered with a row that is not an \
                     index's name and its table's",
                )),
            })
            .collect()
    }

    /// The index the planner retires on `staging`, with the staging, as the database compares
    /// names: what [`SqlPlanner::retirements`] finds among the rows `unretired` lists.
    fn retired_on(&self, staging: &str) -> (String, String) {
        let index = self.retired_index_name(staging);
        (self.dialect.folds(&index), self.dialect.folds(staging))
    }

    /// The statements dropping the index of the staging of each of `tables`, tables a pipeline
    /// owns, by pipeline, epoch and segment, where `unretired`, the rows
    /// [`SqlPlanner::unretired`] returned, lists it; take the owner checks of the tables
    /// [`SqlPlanner::retiring`] names alone.
    ///
    /// The planner indexes a staging by epoch and segment ([`SqlPlanner::staged_index`]); a
    /// database may hold the index by pipeline, epoch and segment beside it, made under its own
    /// name, which `IF NOT EXISTS` keeps. Each row staged pays for it, and no statement needs it.
    /// The rows only select among the names the planner derives, cut where the dialect cuts
    /// them, each on the staging the planner names, so no index a user made is dropped, on a
    /// copy of a staging under another name either.
    ///
    /// Each statement takes a lock a running load may hold. The destination runs them where a
    /// pipeline opens, as it gives tables their identity ([`SqlPlanner::identities`]), and may
    /// read both queries at once and run both plans in one transaction: one that does nothing
    /// else and commits at once, each table in a savepoint opened before its `lock`, rolling back
    /// to it and leaving the table to a later open where the lock is refused. Both indexes stand
    /// meanwhile, which slows staging and changes no row a commit reads. Where the dialect has no
    /// lock, `lock` is none and the transaction must hold off every session that stages, as
    /// SQLite's immediate transaction holds the database; otherwise the drop waits behind a
    /// flush. No commit runs them, since no commit changes a table's indexes (ADR 0028), and no
    /// table writer's open, which would wait behind a flush.
    ///
    /// # Errors
    ///
    /// `Internal`, for a witness of a table yet to be created, or a row of `unretired` that is
    /// not an index's name and its table's.
    pub fn retirements(
        &self,
        tables: &[Owned<'_>],
        unretired: &[Vec<SqlValue>],
    ) -> Result<Vec<Retirement>> {
        let listed = self.listed(unretired)?;
        let mut plan = Vec::new();
        for table in tables {
            table.is(table.name())?;
            let staging = self.staging_table(table.name());
            if !listed.contains(&self.retired_on(&staging)) {
                continue;
            }
            let index = self.retired_index_name(&staging);
            let quoted = self.quote(&staging);
            let statement = |sql| Statement {
                sql,
                params: Vec::new(),
            };
            plan.push(Retirement {
                lock: self.dialect.lock_alone(&quoted).map(statement),
                statement: statement(self.dialect.drop_index(&self.quote(&index), &quoted)),
                table: staging,
            });
        }
        Ok(plan)
    }
}
