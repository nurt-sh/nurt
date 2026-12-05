//! The rows of the table a commit's truncates mark that its changes leave no row of.

use super::super::super::super::tables::STAGING_COLUMNS;
use super::super::super::super::{Sql, SqlDialect, SqlPlanner, Statement};
use super::super::super::ranked::{End, ended};
use super::super::{Changed, MARKED, MERGED, Pass};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement computing into staging, where deletes and truncates mark rows deleted in the
    /// column `at`, the rows of the table the commit's last truncate is past whose key the
    /// statement before it computed no row of: each at that truncate's sequence, and deleted when
    /// the first truncate past it that says when it deleted says, unless it was deleted already.
    ///
    /// It reads the commit's truncates from staging, and the table whole from its last truncate,
    /// which has no row where the commit truncates nothing, so that the table is then not read; a
    /// row's key it finds among the computed rows by the key's index of staging, and the first
    /// truncate past each row in one ordered pass over the rows and the truncates.
    pub(in crate::sqlgen::publish) fn truncated(
        &self,
        changed: &Changed<'_>,
        at: &str,
    ) -> Statement {
        let at = self.quote(at);
        let mut sql = self.sql();
        let staging_columns: Vec<String> = STAGING_COLUMNS.iter().map(|c| self.quote(c)).collect();
        sql.push(&format!(
            "INSERT INTO {} ({}, {}, {}) WITH ",
            changed.staging,
            staging_columns.join(", "),
            changed.names(""),
            changed.op,
        ));
        self.truncates(&mut sql, changed);
        self.untouched(&mut sql, changed, &at);
        sql.push(" SELECT ");
        let staged = self.computed_by(&mut sql, changed.of, None);
        let Pass {
            said,
            kind,
            next_at,
            ..
        } = &changed.pass;
        let columns: Vec<String> = changed
            .columns
            .iter()
            .map(|column| {
                if *column == changed.seq {
                    format!("(SELECT _nurt_c.{} FROM _nurt_latest _nurt_c)", changed.q)
                } else if *column == at {
                    format!("COALESCE(_nurt_n.{said}, _nurt_n.{next_at})")
                } else {
                    format!("_nurt_n.{column}")
                }
            })
            .collect();
        sql.push(&format!(
            "{staged}, {}, {MARKED} FROM _nurt_nexts _nurt_n WHERE _nurt_n.{kind} = 1",
            columns.join(", "),
        ));
        sql.finish()
    }

    /// Writes into `sql` the common table expressions `_nurt_bound`, the tombstones' bound,
    /// `_nurt_truncates`, the commit's staged truncates past it, and `_nurt_latest`, the last.
    fn truncates(&self, sql: &mut Sql<'_, D>, changed: &Changed<'_>) {
        let Changed {
            staging,
            tombstones,
            op,
            seq,
            q,
            rank,
            ..
        } = changed;
        sql.push(&format!(
            "_nurt_bound AS (SELECT {seq} AS {q} FROM {tombstones} WHERE {} IS NULL), \
             _nurt_truncates AS (SELECT {} FROM {staging} _nurt_s WHERE ",
            changed.keys[0],
            changed.names("_nurt_s"),
        ));
        self.computed_rows(sql, changed);
        sql.push(&format!(
            " AND _nurt_s.{op} = 3 AND NOT EXISTS (SELECT 1 FROM _nurt_bound _nurt_b WHERE \
             _nurt_s.{seq} < _nurt_b.{q})), _nurt_latest AS ({})",
            ended(&[], seq, "_nurt_truncates", End::Greatest, [q, rank]),
        ));
    }

    /// Writes into `sql` the common table expressions `_nurt_line`, the rows of the table the
    /// last truncate is past whose key has no computed row, at their own sequence, with their
    /// deletion time `at`, and each truncate that says when it deleted, at its own; `_nurt_runs`,
    /// each numbered, greatest sequence first, by the count of truncates met; and `_nurt_nexts`,
    /// which holds with each row the time of the first truncate past it, its run's first.
    fn untouched(&self, sql: &mut Sql<'_, D>, changed: &Changed<'_>, at: &str) {
        let Changed {
            staging,
            target,
            op,
            seq,
            q,
            ..
        } = changed;
        let Pass {
            said,
            kind,
            passed,
            next_at,
            ..
        } = &changed.pass;
        sql.push(&format!(
            ", _nurt_line AS (SELECT {}, _nurt_p.{at} AS {said}, _nurt_p.{seq} AS {q}, 1 AS {kind} \
             FROM _nurt_latest _nurt_c CROSS JOIN {target} _nurt_p WHERE _nurt_p.{seq} < \
             _nurt_c.{q} AND NOT EXISTS (SELECT 1 FROM {staging} _nurt_d WHERE ",
            changed.names("_nurt_p"),
        ));
        self.computed_rows(sql, changed);
        let order = format!("ORDER BY {q} DESC, {kind} DESC");
        sql.push(&format!(
            " AND _nurt_d.{op} IN ({MERGED}, {MARKED}) AND {}) UNION ALL SELECT {}, _nurt_t.{at}, \
             _nurt_t.{seq}, 0 FROM _nurt_truncates _nurt_t WHERE _nurt_t.{at} IS NOT NULL), \
             _nurt_runs AS (SELECT _nurt_l.*, COUNT(CASE WHEN {kind} = 0 THEN 1 END) OVER ({order} \
             ROWS UNBOUNDED PRECEDING) AS {passed} FROM _nurt_line _nurt_l), \
             _nurt_nexts AS (SELECT _nurt_runs.*, CASE WHEN {passed} > 0 THEN FIRST_VALUE({said}) \
             OVER (PARTITION BY {passed} {order}) END AS {next_at} FROM _nurt_runs)",
            changed.on("_nurt_d", "_nurt_p"),
            changed.names("_nurt_t"),
        ));
    }
}
