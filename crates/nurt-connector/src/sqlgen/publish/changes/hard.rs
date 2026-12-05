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
//! delete. Where rows flag columns, a flagged column's value is read by number, and the table's
//! row joined to each merged key's row by its key; or, where that is wider than the dialect's
//! select lists, column by column over the key's rows and the table's rows of the commit's keys,
//! found by key. Nothing the commit computes is joined with anything else it computes.

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::ended;
use super::width::Reading;
use super::{BOUND, BURIED, Changed, MERGED};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement computing into staging, where deletes and truncates remove rows, each changed
    /// key's row, each key removed, and the bound the commit's last truncate raised.
    pub(super) fn hard<'a>(&'a self, changed: &Changed<'_>) -> Sql<'a, D> {
        let Changed {
            op, seq, q, rank, ..
        } = changed;
        let mut sql = self.computing(changed);
        let cut = ended(
            &[],
            seq,
            &format!("_nurt_admitted WHERE {op} = 3"),
            [q, rank],
        );
        sql.push(&format!(
            ", _nurt_cut AS ({cut}), \
             _nurt_live AS (SELECT _nurt_a.* FROM _nurt_admitted _nurt_a WHERE _nurt_a.{op} <> 3 \
             AND {})",
            uncut(changed, "_nurt_a"),
        ));
        let (rows, read) = self.keys_rows(changed);
        sql.push(&read);
        sql.push(" SELECT ");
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

    /// The common table expressions after `_nurt_live` that rank each key's rows and read its
    /// flagged columns as the commit reads them; and the name of the last, which holds each row
    /// with its rank and every column as the key's last change leaves it.
    fn keys_rows(&self, changed: &Changed<'_>) -> (&'static str, String) {
        let Changed { op, q, rank, .. } = changed;
        match changed.reading {
            None => ("_nurt_ordered", ordered(changed, "_nurt_live", false)),
            Some(Reading::Numbered) => {
                let upsert = |row: &str| format!("{row}.{op} IN (0, 1) AND {}", past(changed, row));
                let carried = [rank, q, &changed.cut].map(String::as_str);
                let settings = changed.settings("_nurt_ordered", upsert, &carried);
                let ordered = ordered(changed, "_nurt_live", true);
                ("_nurt_valued", format!("{ordered}, {settings}"))
            }
            Some(Reading::Ordered) => {
                let setter = |row: &str, ordinal: usize| {
                    format!(
                        "{row}.{op} IN (0, 1) AND {} AND NOT {}",
                        past(changed, row),
                        changed.flagged(row, ordinal)
                    )
                };
                let kept = kept_where(changed, "_nurt_o", "_nurt_o");
                let held = format!("_nurt_o.{op} IS NULL AND {kept}");
                let read = [q, &changed.cut].map(String::as_str);
                let merged =
                    changed.ordered("_nurt_ordered", (setter, &held), &[], (&[rank], &read));
                let events = self.events_of_keys(changed);
                let ordered = ordered(changed, "_nurt_events", true);
                ("_nurt_merged", format!("{events}{ordered}, {merged}"))
            }
        }
    }

    /// The common table expression `_nurt_events`: the live rows of the commit's keys, and the
    /// rows the table holds of each, as no change, found by the key from the key's rows; a key
    /// the table holds no row of has a row of nulls beside its key.
    fn events_of_keys(&self, changed: &Changed<'_>) -> String {
        let mut held: Vec<String> = changed
            .columns
            .iter()
            .map(|column| {
                let row = if changed.keys.contains(column) {
                    "_nurt_k"
                } else {
                    "_nurt_p"
                };
                format!("{row}.{column}")
            })
            .collect();
        held.push(format!("CAST(NULL AS {})", self.integer));
        held.push(format!("CAST(NULL AS {})", self.blob));
        format!(
            ", _nurt_events AS (SELECT {} FROM _nurt_live UNION ALL SELECT {} FROM (SELECT \
             DISTINCT {} FROM _nurt_live) _nurt_k LEFT JOIN {} _nurt_p ON {})",
            changed.staged_names(),
            held.join(", "),
            changed.keys.join(", "),
            changed.target,
            changed.on("_nurt_p", "_nurt_k"),
        )
    }
}

/// The common table expression `_nurt_ordered`: each row of `from` ranked among its key's, its
/// last change first, a row the table holds last; and with `facts`, its key's last delete and
/// the commit's last truncate beside it.
fn ordered(changed: &Changed<'_>, from: &str, facts: bool) -> String {
    let Changed {
        op,
        seq,
        q,
        rank,
        cut,
        ..
    } = changed;
    let keys = changed.keyed("_nurt_l");
    let facts = if facts {
        format!(
            ", FIRST_VALUE(CASE WHEN _nurt_l.{op} = 2 THEN _nurt_l.{seq} END) OVER (PARTITION BY \
             {keys} ORDER BY CASE WHEN _nurt_l.{op} = 2 THEN 0 ELSE 1 END, _nurt_l.{seq} DESC) AS \
             {q}, (SELECT _nurt_c.{q} FROM _nurt_cut _nurt_c) AS {cut}"
        )
    } else {
        String::new()
    };
    format!(
        ", _nurt_ordered AS (SELECT _nurt_l.*, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY \
         CASE WHEN _nurt_l.{op} IS NULL THEN 1 ELSE 0 END, _nurt_l.{seq} DESC) AS {rank}{facts} \
         FROM {from} _nurt_l)"
    )
}

/// The condition that the row `row` is past its key's last delete, which an upsert must be to
/// set the key's columns.
fn past(changed: &Changed<'_>, row: &str) -> String {
    let (q, seq) = (&changed.q, &changed.seq);
    format!("({row}.{q} IS NULL OR NOT {row}.{seq} < {row}.{q})")
}

/// The condition that the table's row `held`, of the key whose row `key` carries its last delete
/// and the last truncate, keeps what it holds: the commit deleted no row of the key, and
/// truncated none before it.
fn kept_where(changed: &Changed<'_>, held: &str, key: &str) -> String {
    let (q, seq, cut) = (&changed.q, &changed.seq, &changed.cut);
    format!("{key}.{q} IS NULL AND ({key}.{cut} IS NULL OR NOT {held}.{seq} < {key}.{cut})")
}

/// Where flagged columns are read by number, the join of each merged key's row, `_nurt_n`, with
/// the row the table holds of it, `_nurt_p`, where it keeps what it holds: found by its key from
/// the key's row, never by reading the table whole.
fn kept(changed: &Changed<'_>) -> String {
    if changed.reading != Some(Reading::Numbered) {
        return String::new();
    }
    format!(
        " LEFT JOIN {} _nurt_p ON {} AND {}",
        changed.target,
        changed.on("_nurt_p", "_nurt_n"),
        kept_where(changed, "_nurt_p", "_nurt_n"),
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
/// column rows may flag unchanged and read by number, as the last upsert not flagging it set it,
/// or else as the row the table holds, `_nurt_p`, left it; read column by column, `_nurt_n` holds
/// that already.
fn merged(changed: &Changed<'_>) -> String {
    let numbered = changed.reading == Some(Reading::Numbered);
    let columns: Vec<String> = changed
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            // Staging refuses a flag on a key or the sequence, so theirs are set by every row.
            if !numbered || !changed.flaggable(column) {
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
