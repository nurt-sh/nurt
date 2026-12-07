//! The identity a dialect gives every table the planner creates with no key, which a database
//! needs to update or delete the table's rows while a publication of those changes covers it,
//! and giving it to the tables a database holds without one.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use super::catalog::{CATALOG, CATALOG_SEGMENTS};
use super::{Owned, SqlDialect, SqlPlanner, SqlValue, Statement, unsigned};
use crate::error::{ConnectorError, Result};
use crate::id::GenerationId;

/// A table the destination keeps that its database holds without the identity the dialect gives
/// the tables the planner creates, and the statement giving it that identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    /// The table's identifier.
    pub table: String,
    /// The lock of the table, failing rather than waiting, which the destination takes first,
    /// where the dialect has one ([`SqlDialect::lock_alone`]).
    pub lock: Option<Statement>,
    /// The statement giving the table its identity, which may wait for a lock a load holds.
    pub statement: Statement,
}

impl<D: SqlDialect> SqlPlanner<D> {
    /// The identity the dialect gives the tables the planner creates, for `table`, unquoted, as
    /// [`SqlPlanner::identities`] plans it; none where the dialect gives none.
    ///
    /// A statement names a table of the catalog as [`SqlPlanner::bootstrap`] creates it, and
    /// quotes any other.
    pub fn identity(&self, table: &str) -> Option<Identity> {
        let named = if CATALOG.contains(&table) {
            table.to_owned()
        } else {
            self.quote(table)
        };
        let statement = self.identifying(&named)?;
        let lock = self.dialect.lock_alone(&named).map(|sql| Statement {
            sql,
            params: Vec::new(),
        });
        Some(Identity {
            table: table.to_owned(),
            lock,
            statement,
        })
    }

    /// The statement giving `table`, named as a statement names it, the identity the dialect
    /// gives the tables the planner creates, where it gives one.
    pub(super) fn identifying(&self, table: &str) -> Option<Statement> {
        self.dialect.identify(table).map(|sql| Statement {
            sql,
            params: Vec::new(),
        })
    }

    /// The query returning the tables without a key or the identity the dialect gives the tables
    /// the planner creates, which [`SqlPlanner::identities`] reads; none where the dialect does
    /// not say.
    pub fn unidentified(&self) -> Option<Statement> {
        self.dialect.unidentified()
    }

    /// The statements giving the identity the dialect gives the tables the planner creates to
    /// each table the destination keeps for `tables`, tables a pipeline owns, that `unidentified`,
    /// the rows [`SqlPlanner::unidentified`] returned, says lacks one: `_nurt_segments`, then each
    /// table with its staging, its tombstones and its generation tables among `generations`, the
    /// rows of [`SqlPlanner::generation_tables`].
    ///
    /// A database holds such a table where its dialect gave no identity as the table was
    /// created. The rows only select among the tables the planner keeps, and every statement
    /// names a table as the planner derives it, never as a row names it: a generation table is
    /// taken where the catalog lists, for the table, the name the planner derives for that
    /// generation of it.
    ///
    /// Each statement takes a lock a running load may hold. The destination runs them in a
    /// transaction that does nothing else and commits at once, each in a savepoint after taking
    /// the identity's `lock`, which fails rather than waits, as PostgreSQL's
    /// `LOCK TABLE … NOWAIT`, and leaves a table it could not lock to a later open. Where the
    /// dialect has no lock, `lock` is none and the transaction must hold off every session that
    /// writes the table. A lock a savepoint took is held until that transaction
    /// commits, so it is never the open's, which discards staged rows. Under a publication of a
    /// skipped table's deletes, the destination refuses the open as retryable before it deletes
    /// from the table, rather than meet the database's refusal (ADR 0028).
    ///
    /// # Errors
    ///
    /// `Internal`, for a witness of a table yet to be created, a row of `unidentified` that is no
    /// name, or a row of `generations` that is not a generation table's.
    pub fn identities(
        &self,
        tables: &[Owned<'_>],
        generations: &[Vec<SqlValue>],
        unidentified: &[Vec<SqlValue>],
    ) -> Result<Vec<Identity>> {
        let lacking = unidentified
            .iter()
            .map(|row| match &row[..] {
                [SqlValue::Text(name)] => Ok(self.dialect.folds(name)),
                _ => Err(ConnectorError::internal(
                    "the query of the tables without an identity answered with a row that is no \
                     name",
                )),
            })
            .collect::<Result<BTreeSet<String>>>()?;
        let mut kept = vec![CATALOG_SEGMENTS.to_owned()];
        for table in tables {
            let name = table.name();
            table.is(name)?;
            kept.extend([
                name.to_owned(),
                self.staging_table(name),
                self.tombstone_table(name),
            ]);
            for row in generations {
                let [
                    SqlValue::Text(listed),
                    SqlValue::Text(base),
                    SqlValue::Integer(generation),
                ] = &row[..]
                else {
                    return Err(ConnectorError::internal(
                        "a generation table's row is not its name, its base and its generation",
                    ));
                };
                let derived = self.generation_table(name, GenerationId(unsigned(*generation)));
                if base == name && *listed == derived {
                    kept.push(derived);
                }
            }
        }
        Ok(kept
            .iter()
            .filter(|table| lacking.contains(&self.dialect.folds(table)))
            .filter_map(|table| self.identity(table))
            .collect())
    }
}
