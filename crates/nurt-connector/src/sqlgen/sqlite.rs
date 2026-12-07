//! The SQLite dialect.

use super::{SqlDialect, SqlValue, Statement, Upserts, ValueAt};
use crate::types::LogicalType;

/// SQLite: numbered `?` placeholders and one declared type per storage class.
///
/// Every integer width is stored as `INTEGER` and both float widths as `REAL`, so widening
/// within those families changes nothing; SQLite cannot change a column's type otherwise.
///
/// SQLite keeps the names under `sqlite_` for itself and reads those under `pragma_` as its
/// table-valued functions, and it matches table names without ASCII case, so a destination table
/// takes none of those, and only a name that is its own lower case.
///
/// SQLite locks no row a read reads: a destination begins each transaction `IMMEDIATE`, which
/// holds the database's write lock from its start, so the fence row it reads stays as read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sqlite;

impl SqlDialect for Sqlite {
    fn placeholder(&self, index: usize) -> String {
        format!("?{index}")
    }

    fn column_type(&self, logical: &LogicalType) -> Option<String> {
        let declared = match logical {
            LogicalType::Bool => "BOOLEAN",
            LogicalType::Int8 | LogicalType::Int16 | LogicalType::Int32 | LogicalType::Int64 => {
                "INTEGER"
            }
            LogicalType::Float32 | LogicalType::Float64 => "REAL",
            LogicalType::Utf8 => "TEXT",
            LogicalType::Binary => "BLOB",
            _ => return None,
        };
        Some(declared.to_owned())
    }

    fn transactional_ddl(&self) -> bool {
        true
    }

    fn empty_table(&self, table: &str) -> Option<String> {
        // SQLite's delete of every row, which it runs as a truncate, within the transaction.
        Some(format!("DELETE FROM {table}"))
    }

    fn lock_clause(&self) -> &'static str {
        ""
    }

    fn max_params(&self) -> usize {
        // SQLite's default since 3.32; the reference destination holds its connections to it.
        32_766
    }

    fn max_columns(&self) -> usize {
        // SQLite's default limit of a result set's columns, `SQLITE_MAX_COLUMN`.
        2_000
    }

    fn max_table_columns(&self) -> Option<usize> {
        // SQLite's default limit of a table's columns, `SQLITE_MAX_COLUMN`, as of a select list's.
        Some(2_000)
    }

    fn max_windows(&self) -> Option<usize> {
        // The default, which SQLite needs too: it nests a select's windows of their own, and
        // refuses one with about 85 of them, a change stream merge's other windows among them, as
        // deeper than its thousand levels of an expression; and fewer in several selects.
        Some(64)
    }

    fn upserts(&self) -> Upserts {
        Upserts::OnConflict
    }

    fn value_at(&self) -> ValueAt {
        // SQLite reads `NTH_VALUE`'s number from each row.
        ValueAt::NthValue
    }

    fn reserves_table(&self, name: &str) -> bool {
        let under = |prefix: &str| {
            name.get(..prefix.len())
                .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
        };
        under("sqlite_") || under("pragma_") || name.bytes().any(|byte| byte.is_ascii_uppercase())
    }

    fn resolves(&self, name: &str) -> Statement {
        // SQLite keeps tables, views and indexes under one set of names, matched without ASCII
        // case.
        Statement {
            sql: "SELECT name FROM sqlite_schema WHERE name = ?1 COLLATE NOCASE AND type IN \
                  ('table', 'view', 'index') ORDER BY name"
                .to_owned(),
            params: vec![SqlValue::Text(name.to_owned())],
        }
    }

    fn byte_at(&self, bytes: &str, position: usize) -> String {
        // SQLite finds a byte of a blob by its position, whatever the blob's length.
        format!("SUBSTR({bytes}, {position}, 1)")
    }

    fn folds(&self, name: &str) -> String {
        name.to_ascii_lowercase()
    }

    fn indexes_and_tables_led_by(&self, column: &str) -> Option<Statement> {
        // An index's columns, in order, as the schema holds the index: what `columns` reads of a
        // table, for an index.
        Some(Statement {
            sql: "SELECT _nurt_i.name, _nurt_i.tbl_name FROM sqlite_schema _nurt_i, \
                  pragma_index_info(_nurt_i.name) _nurt_c WHERE _nurt_i.type = 'index' AND \
                  _nurt_c.seqno = 0 AND _nurt_c.name = ?1 ORDER BY _nurt_i.name"
                .to_owned(),
            params: vec![SqlValue::Text(column.to_owned())],
        })
    }

    fn columns(&self, table: &str) -> Statement {
        // Only a table the schema holds has columns: the pragma alone would also answer for the
        // virtual tables SQLite has without anyone creating them.
        Statement {
            sql: "SELECT _nurt_c.name, _nurt_c.type FROM sqlite_schema _nurt_t, \
                  pragma_table_info(_nurt_t.name) _nurt_c WHERE _nurt_t.type = 'table' AND \
                  _nurt_t.name = ?1 ORDER BY _nurt_c.cid"
                .to_owned(),
            params: vec![SqlValue::Text(table.to_owned())],
        }
    }
}
