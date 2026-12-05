//! The rows a commit computes where deletes and truncates remove rows outright.
//!
//! A truncate removes every row sequenced before it, those the commit applied too, so of each key
//! only the rows at or past the commit's last truncate apply. After the key's last delete among
//! them, its inserts and updates make its row, starting from nothing; without a delete, from the
//! row the table holds, unless a truncate removed it. A key whose last change is a delete is
//! buried.
//!
//! Each key's last change is its first row ranked by sequence, greatest first, in one pass over
//! the keys' rows: a merged row where it is an insert or an update, a buried key where it is a
//! delete. Nothing the commit computes is joined with anything else it computes, so no plan reads
//! one for each row of another, whatever rows the database expects of them.

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::{End, ended};
use super::{BOUND, BURIED, Changed, MERGED};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement computing into staging, where deletes and truncates remove rows, each changed
    /// key's row, each key removed, and the bound the commit's last truncate raised.
    pub(super) fn hard<'a>(&'a self, changed: &Changed<'_>) -> Sql<'a, D> {
        let Changed {
            op, seq, q, rank, ..
        } = changed;
        let names = [q.as_str(), rank.as_str()];
        let keys = changed.keys.join(", ");
        let mut sql = self.computing(changed);
        let cut = ended(
            &[],
            seq,
            &format!("_nurt_admitted WHERE {op} = 3"),
            End::Greatest,
            names,
        );
        // Where rows flag columns, each key's last delete, past which its upserts set them.
        let deleted = if changed.flags() {
            format!(
                ", FIRST_VALUE(CASE WHEN {op} = 2 THEN {seq} END) OVER (PARTITION BY {keys} ORDER \
                 BY CASE WHEN {op} = 2 THEN 0 ELSE 1 END, {seq} DESC) AS {q}"
            )
        } else {
            String::new()
        };
        let (rows, settings) = if changed.flags() {
            let upsert = |row: &str| {
                format!(
                    "{row}.{op} IN (0, 1) AND ({row}.{q} IS NULL OR NOT {row}.{seq} < {row}.{q})"
                )
            };
            let settings = changed.settings("_nurt_ordered", upsert, &[rank, q]);
            ("_nurt_valued", format!(", {settings}"))
        } else {
            ("_nurt_ordered", String::new())
        };
        sql.push(&format!(
            ", _nurt_cut AS ({cut}), \
             _nurt_live AS (SELECT _nurt_a.* FROM _nurt_admitted _nurt_a WHERE _nurt_a.{op} <> 3 \
             AND {}), \
             _nurt_ordered AS (SELECT _nurt_l.*, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY \
             {seq} DESC) AS {rank}{deleted} FROM _nurt_live _nurt_l){settings} SELECT ",
            uncut(changed, "_nurt_a"),
        ));
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, {MERGED} FROM {rows} _nurt_n{} WHERE _nurt_n.{rank} = 1 AND \
             _nurt_n.{op} IN (0, 1) UNION ALL SELECT ",
            merged(changed),
            kept(changed),
        ));
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, {BURIED} FROM {rows} _nurt_n WHERE _nurt_n.{rank} = 1 AND \
             _nurt_n.{op} = 2 UNION ALL SELECT ",
            removed(changed, Some("_nurt_n")),
        ));
        let staged = self.computed_by(&mut sql, changed.of, None);
        sql.push(&format!(
            "{staged}, {}, {BOUND} FROM _nurt_cut _nurt_c",
            removed(changed, None),
        ));
        sql
    }
}

/// Where rows flag columns, the join of each merged key's row, `_nurt_n`, with the row the table
/// holds of it, `_nurt_p`, unless the commit deleted the key or truncated the row: found by its
/// key from the key's row, never by reading the table whole.
fn kept(changed: &Changed<'_>) -> String {
    if !changed.flags() {
        return String::new();
    }
    format!(
        " LEFT JOIN {} _nurt_p ON {} AND _nurt_n.{} IS NULL AND {}",
        changed.target,
        changed.on("_nurt_p", "_nurt_n"),
        changed.q,
        uncut(changed, "_nurt_p"),
    )
}

/// The condition that the row `row` is not sequenced before the commit's last truncate,
/// `_nurt_cut`, which it reads apart from any row: a database may compute a common table
/// expression again for each row a subquery naming that row reads it for, as SQLite does.
fn uncut(changed: &Changed<'_>, row: &str) -> String {
    format!(
        "(NOT EXISTS (SELECT 1 FROM _nurt_cut) OR NOT {row}.{} < (SELECT _nurt_c.{} FROM \
         _nurt_cut _nurt_c))",
        changed.seq, changed.q
    )
}

/// The columns of each changed key's row, its last upsert `_nurt_n`: each as it sets it, or for a
/// column rows may flag unchanged, as the last upsert not flagging it set it, or else as the row
/// the table holds, `_nurt_p`, left it.
fn merged(changed: &Changed<'_>) -> String {
    let columns: Vec<String> = changed
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            // Staging refuses a flag on a key or the sequence, so theirs are set by every row.
            if !changed.flaggable(column) {
                return format!("_nurt_n.{column}");
            }
            format!(
                "CASE WHEN _nurt_n.{} IS NULL THEN _nurt_p.{column} ELSE _nurt_n.{} END",
                changed.set[ordinal], changed.value[ordinal]
            )
        })
        .collect();
    columns.join(", ")
}

/// The columns of a removal: of a buried key, its key and sequence as its last change, `removed`,
/// holds them; of the bound, no key and the truncate's sequence, `_nurt_c`'s; every other column
/// null.
fn removed(changed: &Changed<'_>, removed: Option<&str>) -> String {
    let columns: Vec<String> = changed
        .columns
        .iter()
        .map(|column| match removed {
            Some(alias) if *column == changed.seq || changed.keys.contains(column) => {
                format!("{alias}.{column}")
            }
            None if *column == changed.seq => format!("_nurt_c.{}", changed.q),
            _ => changed.nulls.of(column).to_owned(),
        })
        .collect();
    columns.join(", ")
}
