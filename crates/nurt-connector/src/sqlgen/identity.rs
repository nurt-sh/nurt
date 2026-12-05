//! The identity a dialect gives every table the planner creates with no key, which a database
//! needs to update or delete the table's rows while a publication of those changes covers it.

#[cfg(test)]
mod tests;

use super::{SqlDialect, SqlPlanner, Statement};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement giving `table`, named as a statement names it, the identity the dialect
    /// gives the tables the planner creates, where it gives one.
    pub(super) fn identity(&self, table: &str) -> Option<Statement> {
        self.dialect.identify(table).map(|sql| Statement {
            sql,
            params: Vec::new(),
        })
    }
}
