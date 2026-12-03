//! The rows a commit computes where deletes and truncates mark rows deleted, which stay.
//!
//! A key's inserts and updates set its columns, the last not flagging a column setting it. A
//! delete, or a truncate sequenced past the key's row, marks the row, where there is one then: it
//! takes the deletion's sequence, and its deletion time unless the row was deleted already.
//!
//! The table is read whole only where the commit truncates: `_nurt_latest` holds the last
//! truncate's sequence, or no row, and what reads the table for the rows before it joins from it.

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::{Changed, MARKED, MERGED, Pass};
use crate::error::{ConnectorError, Result};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement computing into staging, where deletes and truncates mark rows deleted in the
    /// column `at`, each changed key's row.
    pub(super) fn soft<'a>(&'a self, changed: &Changed<'_>, at: &str) -> Result<Sql<'a, D>> {
        let at = self.quote(at);
        let Some(at_ordinal) = changed.columns.iter().position(|column| *column == at) else {
            return Err(ConnectorError::internal(format!(
                "table {} was checked to hold {at}, which marks its deleted rows",
                changed.target
            )));
        };
        let (seq, q, target) = (&changed.seq, &changed.q, &changed.target);
        let mut sql = self.computing(changed);
        sql.push(&marking(changed, &at, at_ordinal));
        let staged = changed.of.staged_by(&mut sql, "NULL");
        sql.push(&format!(
            "{staged}, {}, CASE WHEN _nurt_l.{q} IS NULL THEN {MARKED} ELSE {MERGED} END FROM \
             _nurt_seqs _nurt_x LEFT JOIN _nurt_last _nurt_l ON {} LEFT JOIN _nurt_upserts _nurt_u \
             ON {} AND _nurt_u.{seq} = _nurt_l.{q} LEFT JOIN _nurt_assigned _nurt_g ON {} LEFT \
             JOIN {target} _nurt_p ON {}",
            marked(changed, &at),
            changed.on("_nurt_l", "_nurt_x"),
            changed.on("_nurt_u", "_nurt_x"),
            changed.on("_nurt_g", "_nurt_x"),
            changed.on("_nurt_p", "_nurt_x"),
        ));
        if changed.flags() {
            sql.push(&format!(
                " LEFT JOIN _nurt_set _nurt_s ON {} LEFT JOIN _nurt_vals _nurt_n ON {}",
                changed.on("_nurt_s", "_nurt_x"),
                changed.on("_nurt_n", "_nurt_x"),
            ));
        }
        Ok(sql)
    }
}

/// The common table expressions of the keys a commit marks or merges where deletes are soft:
/// its truncates and upserts, each key's first and last upsert and the last setting its deletion
/// time, the keys it touches, the deletions that mark each, and each key's sequence then.
fn marking(changed: &Changed<'_>, at: &str, at_ordinal: usize) -> String {
    let Changed {
        op,
        seq,
        q,
        target,
        keys,
        ..
    } = changed;
    let keys = keys.join(", ");
    format!(
        ", _nurt_truncates AS (SELECT {seq}, {at} FROM _nurt_admitted WHERE {op} = 3), \
         _nurt_upserts AS (SELECT * FROM _nurt_admitted WHERE {op} IN (0, 1)), \
         _nurt_first AS (SELECT {keys}, MIN({seq}) AS {q} FROM _nurt_upserts GROUP BY {keys}), \
         _nurt_last AS (SELECT {keys}, MAX({seq}) AS {q} FROM _nurt_upserts GROUP BY {keys}), \
         _nurt_assigned AS (SELECT {keys}, MAX({seq}) AS {q} FROM _nurt_upserts _nurt_v WHERE \
         NOT {flag} GROUP BY {keys}), {settings}\
         _nurt_latest AS (SELECT MAX({seq}) AS {q} FROM _nurt_truncates HAVING MAX({seq}) IS \
         NOT NULL), \
         _nurt_keys AS (SELECT {keys} FROM _nurt_admitted WHERE {op} IN (0, 1, 2) UNION SELECT \
         {kept_keys} FROM _nurt_latest _nurt_c CROSS JOIN {target} _nurt_p WHERE \
         _nurt_p.{seq} < _nurt_c.{q}), \
         {truncated}, \
         _nurt_deletions AS (SELECT {marked_keys}, _nurt_a.{seq}, _nurt_a.{at}, 1 AS {kind} FROM _nurt_keys \
         _nurt_k JOIN _nurt_admitted _nurt_a ON {on_ak} AND _nurt_a.{op} = 2 WHERE EXISTS \
         (SELECT 1 FROM {target} _nurt_p WHERE {on_pk}) OR EXISTS (SELECT 1 FROM _nurt_first \
         _nurt_f WHERE {on_fk} AND _nurt_f.{q} < _nurt_a.{seq}) UNION ALL SELECT \
         {timed_keys}, _nurt_t.{seq}, _nurt_t.{at}, 0 FROM _nurt_timed _nurt_n JOIN \
         _nurt_truncates _nurt_t ON _nurt_t.{seq} = _nurt_n.{next} WHERE _nurt_n.{kind} = 1), \
         _nurt_seqs AS (SELECT {keys}, MAX({seq}) AS {q} FROM (SELECT {keys}, {seq} FROM \
         _nurt_upserts UNION ALL SELECT {keys}, {seq} FROM _nurt_deletions UNION ALL SELECT \
         {bound_keys}, _nurt_c.{q} FROM _nurt_latest _nurt_c CROSS JOIN _nurt_bounds _nurt_b \
         WHERE _nurt_b.{low} < _nurt_c.{q}) _nurt_e GROUP BY {keys}) SELECT ",
        flag = changed.flagged("_nurt_v", at_ordinal),
        settings = if changed.flags() {
            format!("{}, ", changed.settings())
        } else {
            String::new()
        },
        kept_keys = changed.keyed("_nurt_p"),
        marked_keys = changed.keyed("_nurt_k"),
        timed_keys = changed.keyed("_nurt_n"),
        bound_keys = changed.keyed("_nurt_b"),
        truncated = truncated(changed, at),
        on_ak = changed.on("_nurt_a", "_nurt_k"),
        on_pk = changed.on("_nurt_p", "_nurt_k"),
        on_fk = changed.on("_nurt_f", "_nurt_k"),
        low = changed.pass.low,
        kind = changed.pass.kind,
        next = changed.pass.next,
    )
}

/// The common table expressions that bring each key together with the truncates that mark it, in
/// one ordered pass instead of a pair for every key and truncate.
///
/// `_nurt_bounds` holds, of each key, the least sequence it has a row at, the table's or its
/// first upsert's, which a truncate must pass to mark it, and the sequence past which a truncate
/// may give it its deletion time: that, or its last upsert setting the time, whichever is later.
/// `_nurt_timed` orders those with the truncates that say when they deleted, and finds for each
/// key the first of them past it. Every truncate past a key marks it, so the last gives it its
/// sequence, and only the first that says when can give it its deletion time.
fn truncated(changed: &Changed<'_>, at: &str) -> String {
    let Changed {
        seq,
        q,
        target,
        pass,
        ..
    } = changed;
    let Pass {
        low,
        past,
        kind,
        next,
    } = pass;
    let nulls: Vec<&str> = changed.keys.iter().map(|_| "NULL").collect();
    // A key the table holds no row of and no upsert makes a row of has no row to mark.
    let least = format!(
        "CASE WHEN _nurt_p.{seq} IS NULL THEN _nurt_f.{q} WHEN _nurt_f.{q} IS NULL OR \
         _nurt_p.{seq} < _nurt_f.{q} THEN _nurt_p.{seq} ELSE _nurt_f.{q} END"
    );
    format!(
        "_nurt_lows AS (SELECT {keys}, {least} AS {low}, _nurt_g.{q} AS {q} FROM _nurt_keys \
         _nurt_k LEFT JOIN {target} _nurt_p ON {on_pk} LEFT JOIN _nurt_first _nurt_f ON {on_fk} \
         LEFT JOIN _nurt_assigned _nurt_g ON {on_gk}), \
         _nurt_bounds AS (SELECT {plain_keys}, {low}, CASE WHEN {q} IS NULL OR {q} < {low} THEN \
         {low} ELSE {q} END AS {past} FROM _nurt_lows WHERE {low} IS NOT NULL), \
         _nurt_line AS (SELECT {plain_keys}, {past} AS {q}, 1 AS {kind} FROM _nurt_bounds UNION \
         ALL SELECT {nulls}, {seq}, 0 FROM _nurt_truncates WHERE {at} IS NOT NULL), \
         _nurt_timed AS (SELECT {plain_keys}, {kind}, MIN(CASE WHEN {kind} = 0 THEN {q} END) OVER \
         (ORDER BY {q} DESC, {kind} DESC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS \
         {next} FROM _nurt_line)",
        keys = changed.keyed("_nurt_k"),
        plain_keys = changed.keys.join(", "),
        nulls = nulls.join(", "),
        on_pk = changed.on("_nurt_p", "_nurt_k"),
        on_fk = changed.on("_nurt_f", "_nurt_k"),
        on_gk = changed.on("_nurt_g", "_nurt_k"),
    )
}

/// The columns of each changed key's row, `_nurt_x`: its row `_nurt_p` where no insert or update
/// applied, otherwise as its last upsert `_nurt_u` sets each, or for a column rows may flag
/// unchanged, as the last upsert not flagging it set it, `_nurt_n`'s, or else as its row left it;
/// its deletion time as [`deleted_at`] says.
fn marked(changed: &Changed<'_>, at: &str) -> String {
    let columns: Vec<String> = changed
        .columns
        .iter()
        .map(|column| {
            if *column == changed.seq {
                return format!("_nurt_x.{}", changed.q);
            }
            if column == at {
                return deleted_at(changed, at);
            }
            if !changed.flaggable(column) {
                return format!(
                    "CASE WHEN _nurt_l.{q} IS NULL THEN _nurt_p.{column} ELSE _nurt_u.{column} END",
                    q = changed.q
                );
            }
            // No upsert of the key sets the column: its row keeps what it holds.
            format!(
                "CASE WHEN _nurt_s.{column} IS NULL THEN _nurt_p.{column} ELSE _nurt_n.{column} END"
            )
        })
        .collect();
    columns.join(", ")
}

/// The deletion time of each changed key's row, `_nurt_x`: as its last upsert setting it,
/// `_nurt_g`, sets it, or else as its row holds it; where that is null, the time of the first
/// deletion after them that has one, a truncate's before a delete's of its own sequence, since
/// the truncate applies first.
fn deleted_at(changed: &Changed<'_>, at: &str) -> String {
    let (seq, q, kind) = (&changed.seq, &changed.q, &changed.pass.kind);
    // The sequence of the first deletion past the last upsert setting the time that says when.
    let first = format!(
        "(SELECT MIN(_nurt_f.{seq}) FROM _nurt_deletions _nurt_f WHERE {on_f} AND _nurt_f.{at} \
         IS NOT NULL AND (_nurt_g.{q} IS NULL OR _nurt_f.{seq} > _nurt_g.{q}))",
        on_f = changed.on("_nurt_f", "_nurt_x"),
    );
    format!(
        "COALESCE(CASE WHEN _nurt_g.{q} IS NULL THEN _nurt_p.{at} ELSE (SELECT _nurt_v.{at} FROM \
         _nurt_upserts _nurt_v WHERE {on_v} AND _nurt_v.{seq} = _nurt_g.{q}) END, (SELECT \
         MIN(_nurt_e.{at}) FROM _nurt_deletions _nurt_e WHERE {on_e} AND _nurt_e.{seq} = {first} \
         AND _nurt_e.{kind} = (SELECT MIN(_nurt_h.{kind}) FROM _nurt_deletions _nurt_h WHERE \
         {on_h} AND _nurt_h.{seq} = {first} AND _nurt_h.{at} IS NOT NULL)))",
        on_v = changed.on("_nurt_v", "_nurt_x"),
        on_e = changed.on("_nurt_e", "_nurt_x"),
        on_h = changed.on("_nurt_h", "_nurt_x"),
    )
}
