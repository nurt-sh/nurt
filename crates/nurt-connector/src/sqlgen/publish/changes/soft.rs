//! The rows a commit computes where deletes and truncates mark rows deleted, which stay.
//!
//! A key's inserts and updates set its columns, the last not flagging a column setting it. A
//! delete, or a truncate sequenced past the key's row, marks the row, where there is one then: it
//! takes the deletion's sequence, and its deletion time unless the row was deleted already.
//!
//! The table is read whole only where the commit truncates: `_nurt_latest` holds the last
//! truncate's sequence, or no row, and what reads the table for the rows before it joins from it.

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::{End, ended, first_past};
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
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, CASE WHEN _nurt_l.{q} IS NULL THEN {MARKED} ELSE {MERGED} END FROM \
             _nurt_seqs _nurt_x LEFT JOIN _nurt_last _nurt_l ON {} LEFT JOIN _nurt_upserts _nurt_u \
             ON {} AND _nurt_u.{seq} = _nurt_l.{q} LEFT JOIN _nurt_assigned _nurt_g ON {} LEFT \
             JOIN {target} _nurt_p ON {} LEFT JOIN _nurt_times _nurt_i ON {}",
            marked(changed, &at),
            changed.on("_nurt_l", "_nurt_x"),
            changed.on("_nurt_u", "_nurt_x"),
            changed.on("_nurt_g", "_nurt_x"),
            changed.on("_nurt_p", "_nurt_x"),
            changed.on("_nurt_i", "_nurt_x"),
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
/// time, the keys it touches, the deletions that mark each, and what [`settled`] leaves each.
fn marking(changed: &Changed<'_>, at: &str, at_ordinal: usize) -> String {
    let Changed {
        op,
        seq,
        q,
        target,
        keys,
        ..
    } = changed;
    let names = [q.as_str(), changed.rank.as_str()];
    let ends = |from: &str, end| ended(keys, seq, from, end, names);
    let plain_keys = keys.join(", ");
    format!(
        ", _nurt_truncates AS (SELECT {seq}, {at} FROM _nurt_admitted WHERE {op} = 3), \
         _nurt_upserts AS (SELECT * FROM _nurt_admitted WHERE {op} IN (0, 1)), \
         _nurt_first AS ({first}), \
         _nurt_last AS ({last}), \
         _nurt_assigned AS ({assigned}), {settings}\
         _nurt_latest AS ({latest}), \
         _nurt_keys AS (SELECT {plain_keys} FROM _nurt_admitted WHERE {op} IN (0, 1, 2) UNION \
         SELECT {kept_keys} FROM _nurt_latest _nurt_c CROSS JOIN {target} _nurt_p WHERE \
         _nurt_p.{seq} < _nurt_c.{q}), \
         {truncated}, \
         _nurt_deletions AS (SELECT {marked_keys}, _nurt_a.{seq}, _nurt_a.{at}, 1 AS {kind} FROM _nurt_keys \
         _nurt_k JOIN _nurt_admitted _nurt_a ON {on_ak} AND _nurt_a.{op} = 2 WHERE EXISTS \
         (SELECT 1 FROM {target} _nurt_p WHERE {on_pk}) OR EXISTS (SELECT 1 FROM _nurt_first \
         _nurt_f WHERE {on_fk} AND _nurt_f.{q} < _nurt_a.{seq}) UNION ALL SELECT \
         {timed_keys}, _nurt_t.{seq}, _nurt_t.{at}, 0 FROM _nurt_timed _nurt_n JOIN \
         _nurt_truncates _nurt_t ON _nurt_t.{seq} = _nurt_n.{next} WHERE _nurt_n.{kind} = 1), \
         {settled} SELECT ",
        first = ends("_nurt_upserts", End::Least),
        last = ends("_nurt_upserts", End::Greatest),
        assigned = ends(
            &format!(
                "{} WHERE NOT {}",
                changed.flagging("_nurt_upserts _nurt_v"),
                changed.flagged("_nurt_v", at_ordinal)
            ),
            End::Greatest,
        ),
        settings = if changed.flags() {
            format!("{}, ", changed.settings())
        } else {
            String::new()
        },
        latest = ended(&[], seq, "_nurt_truncates", End::Greatest, names),
        settled = settled(changed, at),
        kept_keys = changed.keyed("_nurt_p"),
        marked_keys = changed.keyed("_nurt_k"),
        timed_keys = changed.keyed("_nurt_n"),
        truncated = truncated(changed, at),
        on_ak = changed.on("_nurt_a", "_nurt_k"),
        on_pk = changed.on("_nurt_p", "_nurt_k"),
        on_fk = changed.on("_nurt_f", "_nurt_k"),
        kind = changed.pass.kind,
        next = changed.pass.next,
    )
}

/// The common table expressions of what the commit leaves each key: `_nurt_seqs`, its sequence,
/// the last of its upserts', its deletions' and the truncate past its rows'; and `_nurt_times`,
/// the deletion time of its first deletion past its last upsert setting one that says when, a
/// truncate's before a delete's of its own sequence, since the truncate applies first.
///
/// Each ranks a key's rows by sequence rather than aggregate them, since a sequence may be bytes,
/// which not every database takes the greatest or least of.
fn settled(changed: &Changed<'_>, at: &str) -> String {
    let Changed {
        seq, q, rank, keys, ..
    } = changed;
    let Pass { kind, low, .. } = &changed.pass;
    let keyed = changed.keyed("_nurt_d");
    let plain_keys = keys.join(", ");
    let seqs = ended(
        keys,
        seq,
        &format!(
            "(SELECT {plain_keys}, {seq} FROM _nurt_upserts UNION ALL SELECT {plain_keys}, {seq} \
             FROM _nurt_deletions UNION ALL SELECT {bound_keys}, _nurt_c.{q} FROM _nurt_latest \
             _nurt_c CROSS JOIN _nurt_bounds _nurt_b WHERE _nurt_b.{low} < _nurt_c.{q}) _nurt_e",
            bound_keys = changed.keyed("_nurt_b"),
        ),
        End::Greatest,
        [q, rank],
    );
    format!(
        "_nurt_seqs AS ({seqs}), \
         _nurt_times AS (SELECT {keys}, {at} FROM (SELECT {keyed}, _nurt_d.{at}, ROW_NUMBER() OVER \
         (PARTITION BY {keyed} ORDER BY _nurt_d.{seq}, _nurt_d.{kind}, _nurt_d.{at}) AS {rank} \
         FROM _nurt_deletions _nurt_d LEFT JOIN _nurt_assigned _nurt_g ON {on_gd} WHERE \
         _nurt_d.{at} IS NOT NULL AND (_nurt_g.{q} IS NULL OR _nurt_d.{seq} > _nurt_g.{q})) _nurt_r \
         WHERE {rank} = 1)",
        keys = plain_keys,
        on_gd = changed.on("_nurt_g", "_nurt_d"),
    )
}

/// The common table expressions that bring each key together with the truncates that mark it, in
/// one ordered pass instead of a pair for every key and truncate.
///
/// `_nurt_bounds` holds, of each key, the least sequence it has a row at, the table's or its
/// first upsert's, which a truncate must pass to mark it, and the sequence past which a truncate
/// may give it its deletion time: that, or its last upsert setting the time, whichever is later.
/// `_nurt_timed` orders those with the truncates that say when they deleted, and finds for each
/// key the first of them past it, as [`first_past`] does. Every truncate past a key marks it, so
/// the last gives it its sequence, and only the first that says when can give it its deletion
/// time.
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
        passed,
    } = pass;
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
         ALL SELECT {nulls}, {seq}, 0 FROM _nurt_truncates WHERE {at} IS NOT NULL), {timed}",
        keys = changed.keyed("_nurt_k"),
        plain_keys = changed.keys.join(", "),
        nulls = changed.nulls.listed(&changed.keys),
        on_pk = changed.on("_nurt_p", "_nurt_k"),
        on_fk = changed.on("_nurt_f", "_nurt_k"),
        on_gk = changed.on("_nurt_g", "_nurt_k"),
        timed = first_past(
            "_nurt_timed",
            "_nurt_line",
            &changed.keys.join(", "),
            [q, kind, passed, next],
        ),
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
/// deletion after them that has one, `_nurt_i`'s.
fn deleted_at(changed: &Changed<'_>, at: &str) -> String {
    let (seq, q) = (&changed.seq, &changed.q);
    format!(
        "COALESCE(CASE WHEN _nurt_g.{q} IS NULL THEN _nurt_p.{at} ELSE (SELECT _nurt_v.{at} FROM \
         _nurt_upserts _nurt_v WHERE {on_v} AND _nurt_v.{seq} = _nurt_g.{q}) END, _nurt_i.{at})",
        on_v = changed.on("_nurt_v", "_nurt_x"),
    )
}
