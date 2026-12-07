//! How many columns a table and its staging hold, against the most the dialect's tables hold.

use super::super::{Column, SqlDialect, SqlPlanner};
use super::STAGING_COLUMNS;
use crate::destination::TableRef;
use crate::error::{ConnectorError, LimitExceeded, Result};
use crate::types::Field;

/// The name of the limit of the columns a table may hold beside its staging's own.
const TABLE_COLUMNS: &str = "columns of a table";

impl<D: SqlDialect> SqlPlanner<D> {
    /// Refuses `fields`, the columns a change adds to `table`, given the columns its target and
    /// staging have now, empty where a table is missing, where its staging would then hold more
    /// columns than the dialect's tables ([`SqlDialect::max_table_columns`]), or its target would:
    /// a `Data` error coded `limit_exceeded`, at the most columns the table may hold beside its
    /// staging's own, and as many as it would hold.
    ///
    /// The staging's width is counted from what the plan adds, as `fields` adds it: the staging
    /// columns and those of the target where the staging is created, and a change stream's op
    /// and flags where its tables are readied ([`SqlPlanner::change_tables`]).
    pub(in crate::sqlgen) fn fits(
        &self,
        table: &TableRef,
        [target, staging]: [&[Column]; 2],
        fields: &[&Field],
    ) -> Result<()> {
        let Some(max) = self.dialect.max_table_columns() else {
            return Ok(());
        };
        let lacking = |columns: &[Column]| {
            let held = |field: &&&Field| columns.iter().any(|column| column.name == field.name());
            fields.iter().filter(|field| !held(field)).count()
        };
        let width = if target.is_empty() {
            fields.len()
        } else {
            target.len() + lacking(target)
        };
        let mut staged = if staging.is_empty() {
            let declared =
                |column: &&Column| fields.iter().any(|field| field.name() == column.name);
            let copied = target.iter().filter(|column| !declared(column)).count();
            STAGING_COLUMNS.len() + copied + fields.len()
        } else {
            staging.len() + lacking(staging)
        };
        if let Some(changes) = table.merge.as_ref().and_then(|key| key.changes.as_ref()) {
            let directing = [Some(&*changes.op), changes.unchanged.as_deref()];
            let missing = |name: &&str| staging.iter().all(|column| column.name != *name);
            staged += directing.into_iter().flatten().filter(missing).count();
        }
        if staged.max(width) <= max {
            return Ok(());
        }
        let own = staged.saturating_sub(width);
        Err(ConnectorError::exceeds(LimitExceeded {
            name: TABLE_COLUMNS,
            limit: u64::try_from(max.saturating_sub(own)).unwrap_or(u64::MAX),
            actual: u64::try_from(width).unwrap_or(u64::MAX),
        }))
    }
}
