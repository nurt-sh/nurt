//! The rows a commit computes where deletes and truncates remove rows outright.
//!
//! A truncate removes every row sequenced before it, those the commit applied too, so of each key
//! only the rows at or past the commit's last truncate apply. After the key's last delete among
//! them, its inserts and updates make its row, starting from nothing; without a delete, from the
//! row the table holds, unless a truncate removed it. A key whose last change is a delete is
//! buried.

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::{End, ended};
use super::{BOUND, BURIED, Changed, MERGED};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement computing into staging, where deletes and truncates remove rows, each changed
    /// key's row, each key removed, and the bound the commit's last truncate raised.
    pub(super) fn hard<'a>(&'a self, changed: &Changed<'_>) -> Sql<'a, D> {
        let Changed {
            op, seq, q, keys, ..
        } = changed;
        let names = [q.as_str(), changed.rank.as_str()];
        let greatest = |keys: &[String], from: &str| ended(keys, seq, from, End::Greatest, names);
        let mut sql = self.computing(changed);
        sql.push(&format!(
            ", _nurt_cut AS ({cut}), \
             _nurt_live AS (SELECT _nurt_a.* FROM _nurt_admitted _nurt_a WHERE _nurt_a.{op} <> 3 \
             AND NOT EXISTS (SELECT 1 FROM _nurt_cut _nurt_c WHERE _nurt_a.{seq} < _nurt_c.{q})), \
             _nurt_deleted AS ({deleted}), \
             _nurt_upserts AS (SELECT _nurt_l.* FROM _nurt_live _nurt_l WHERE _nurt_l.{op} IN (0, 1) \
             AND NOT EXISTS (SELECT 1 FROM _nurt_deleted _nurt_d WHERE {on_dl} AND \
             _nurt_l.{seq} < _nurt_d.{q})), \
             _nurt_last AS ({last}){flags} SELECT ",
            cut = greatest(&[], &format!("_nurt_admitted WHERE {op} = 3")),
            deleted = greatest(keys, &format!("_nurt_live WHERE {op} = 2")),
            last = greatest(keys, "_nurt_upserts"),
            on_dl = changed.on("_nurt_d", "_nurt_l"),
            flags = kept(changed),
        ));
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, {MERGED} FROM _nurt_last _nurt_m JOIN _nurt_upserts _nurt_u ON {} AND \
             _nurt_u.{seq} = _nurt_m.{q}{} UNION ALL SELECT ",
            merged(changed),
            changed.on("_nurt_u", "_nurt_m"),
            if changed.flags() {
                format!(
                    " LEFT JOIN _nurt_set _nurt_s ON {} LEFT JOIN _nurt_vals _nurt_n ON {} LEFT \
                     JOIN _nurt_kept _nurt_k ON {}",
                    changed.on("_nurt_s", "_nurt_m"),
                    changed.on("_nurt_n", "_nurt_m"),
                    changed.on("_nurt_k", "_nurt_m"),
                )
            } else {
                String::new()
            },
        ));
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, {BURIED} FROM _nurt_deleted _nurt_d WHERE NOT EXISTS (SELECT 1 FROM \
             _nurt_upserts _nurt_u WHERE {}) UNION ALL SELECT ",
            removed(changed, Some("_nurt_d")),
            changed.on("_nurt_u", "_nurt_d"),
        ));
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, {BOUND} FROM _nurt_cut _nurt_c",
            removed(changed, None),
        ));
        sql
    }
}

/// Where rows may flag columns unchanged, the common table expressions a flagged column is
/// read from: what the key's upserts set, and `_nurt_kept`, the row the table holds of each
/// changed key unless the commit deleted its key or truncated it, found by its key and never by
/// reading the table whole.
fn kept(changed: &Changed<'_>) -> String {
    if !changed.flags() {
        return String::new();
    }
    format!(
        ", {}, _nurt_kept AS (SELECT {} FROM _nurt_last _nurt_m CROSS JOIN {} _nurt_p WHERE {} \
         AND NOT EXISTS (SELECT 1 FROM _nurt_deleted _nurt_d WHERE {}) AND NOT EXISTS (SELECT 1 \
         FROM _nurt_cut _nurt_c WHERE _nurt_p.{} < _nurt_c.{}))",
        changed.settings(),
        changed.names("_nurt_p"),
        changed.target,
        changed.on("_nurt_p", "_nurt_m"),
        changed.on("_nurt_d", "_nurt_p"),
        changed.seq,
        changed.q,
    )
}

/// The columns of each changed key's row, `_nurt_m`, whose last upsert is `_nurt_u`: each as it
/// sets it, or for a column rows may flag unchanged, as the last upsert not flagging it set it,
/// `_nurt_n`'s, or else as the row the table holds, `_nurt_k`, left it.
fn merged(changed: &Changed<'_>) -> String {
    let columns: Vec<String> = changed
        .columns
        .iter()
        .map(|column| {
            // Staging refuses a flag on a key or the sequence, so theirs are set by every row.
            if !changed.flaggable(column) {
                return format!("_nurt_u.{column}");
            }
            format!(
                "CASE WHEN _nurt_s.{column} IS NULL THEN _nurt_k.{column} ELSE _nurt_n.{column} END"
            )
        })
        .collect();
    columns.join(", ")
}

/// The columns of a removal: the key of `removed`, a key's computed sequence, or for the bound,
/// no key and the truncate's sequence, `_nurt_c`'s; every other column null.
fn removed(changed: &Changed<'_>, removed: Option<&str>) -> String {
    let columns: Vec<String> = changed
        .columns
        .iter()
        .map(|column| match removed {
            _ if *column == changed.seq => {
                format!("{}.{}", removed.unwrap_or("_nurt_c"), changed.q)
            }
            Some(alias) if changed.keys.contains(column) => format!("{alias}.{column}"),
            _ => changed.nulls.of(column).to_owned(),
        })
        .collect();
    columns.join(", ")
}
