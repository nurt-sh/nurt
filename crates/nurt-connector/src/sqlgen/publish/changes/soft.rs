//! The rows a commit computes where deletes and truncates mark rows deleted, which stay.
//!
//! A key's inserts and updates set its columns, the last not flagging a column setting it. A
//! delete, or a truncate sequenced past the key's row, marks the row, where there is one then: it
//! takes the deletion's sequence, and its deletion time unless the row was deleted already.
//!
//! What it computes of each key, it computes in passes over the keys' rows, by windows over each
//! key's rows, then over the keys and the truncates in sequence order, and the table is joined to
//! each key's row by its key: nothing the commit computes is joined with anything else it
//! computes, and the statement reads the table only by key. Where flagged columns are read column
//! by column, the table's rows of the commit's keys, found by key, are rows of their keys too.
//!
//! The rows of the table a truncate marks whose key the commit's changes leave no row of, a
//! statement after it computes ([`SqlPlanner::truncated`]): the only one that reads the table
//! whole, where the commit truncates. A database plans a statement by the rows it expects of each
//! read, and expects a read of the table before a truncate to give a share of the table whether
//! the commit truncates or not: PostgreSQL costs a statement holding one as if the commit marked
//! that share, past where it compiles each expression of the statement before running it, which
//! for the statement computing each key's row takes longer than a commit of a thousand changes.

mod keyed;
mod truncated;

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::ended;
use super::width::Reading;
use super::{Changed, MARKED, MERGED, Pass};
use crate::error::{ConnectorError, Result};
use keyed::Keyed;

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
        let mut sql = self.computing(changed);
        sql.push(&self.held(changed));
        sql.push(&paced(changed, &at, at_ordinal));
        let rows = match changed.reading {
            Some(Reading::Numbered) => {
                sql.push(&format!(", {}", settings(changed)));
                "_nurt_valued"
            }
            Some(Reading::Ordered) => {
                sql.push(&format!(", {}", ordered(changed, at_ordinal)));
                "_nurt_merged"
            }
            None => "_nurt_marked",
        };
        let keyed = Keyed::new(changed, &at, at_ordinal);
        sql.push(&keyed.of(rows));
        sql.push(&keyed.timed());
        sql.push(&settled(changed));
        let staged = self.computed_by(&mut sql, changed.of, None);
        let Pass {
            last,
            marking,
            truncated,
            ..
        } = &changed.pass;
        sql.push(&format!(
            "{staged}, {}, CASE WHEN _nurt_z.{last} IS NULL THEN {MARKED} ELSE {MERGED} END FROM \
             _nurt_settled _nurt_z WHERE _nurt_z.{last} IS NOT NULL OR _nurt_z.{marking} IS NOT \
             NULL OR _nurt_z.{truncated} IS NOT NULL",
            marked(changed, &at),
        ));
        Ok(sql)
    }

    /// The common table expressions `_nurt_latest`, the commit's last truncate, and
    /// `_nurt_events`, the commit's rows of keys; where flagged columns are read column by column,
    /// with the table's rows of the commit's keys, as no change, found by the key from the key's
    /// rows.
    fn held(&self, changed: &Changed<'_>) -> String {
        let Changed {
            op, seq, q, rank, ..
        } = changed;
        let latest = ended(
            &[],
            seq,
            &format!("_nurt_admitted WHERE {op} = 3"),
            [q, rank],
        );
        let mut nothing = vec![format!("CAST(NULL AS {})", self.integer)];
        if changed.unchanged.is_some() {
            nothing.push(format!("CAST(NULL AS {})", self.blob));
        }
        let keyed = if changed.reading == Some(Reading::Ordered) {
            let mut keyed: Vec<String> = changed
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
            keyed.extend(nothing);
            format!(
                " UNION ALL SELECT {} FROM (SELECT DISTINCT {} FROM _nurt_admitted WHERE {op} IN \
                 (0, 1, 2)) _nurt_k LEFT JOIN {} _nurt_p ON {}",
                keyed.join(", "),
                changed.keys.join(", "),
                changed.target,
                changed.on("_nurt_p", "_nurt_k"),
            )
        } else {
            String::new()
        };
        format!(
            ", _nurt_latest AS ({latest}), \
             _nurt_events AS (SELECT {} FROM _nurt_admitted WHERE {op} IN (0, 1, 2){keyed})",
            changed.staged_names(),
        )
    }
}

/// What the passes over a key's rows say of it, which a pass after them carries.
fn facts<'a>(changed: &'a Changed<'_>) -> [&'a str; 10] {
    let Pass {
        first,
        last,
        assigned,
        assigned_at,
        deleted,
        timed,
        later,
        ..
    } = &changed.pass;
    [
        first,
        last,
        &changed.rank,
        assigned,
        assigned_at,
        deleted,
        &timed.seq,
        &timed.at,
        &later.seq,
        &later.at,
    ]
    .map(String::as_str)
}

/// The common table expressions of what a key's upserts leave in each column rows may flag, read
/// by number over `_nurt_marked`, ending in `_nurt_valued`.
fn settings(changed: &Changed<'_>) -> String {
    let op = &changed.op;
    let upsert = |row: &str| format!("{row}.{op} IN (0, 1)");
    changed.settings("_nurt_marked", upsert, &facts(changed))
}

/// The common table expression `_nurt_merged`: each row of `_nurt_marked` with each column rows
/// may flag, but the deletion time at `at_ordinal`, read column by column, as the key's last
/// upsert not flagging it sets it, or else as the table's row holds it.
fn ordered(changed: &Changed<'_>, at_ordinal: usize) -> String {
    let op = &changed.op;
    let setter = |row: &str, ordinal: usize| {
        format!(
            "{row}.{op} IN (0, 1) AND NOT {}",
            changed.flagged(row, ordinal)
        )
    };
    let held = format!("_nurt_o.{op} IS NULL");
    changed.ordered(
        "_nurt_marked",
        (setter, &held),
        &[at_ordinal],
        (&facts(changed), &[]),
    )
}

/// The common table expressions `_nurt_paced`, each row of a key with what its key's rows say:
/// its first and last upsert, its last delete, its last upsert setting its deletion time and that
/// time, and its rank, its last upsert first, else its last delete; and `_nurt_marked`, each with
/// its key's first delete that says when, past that upsert, and that time: of all its deletes, and
/// of those past its first upsert, which mark a row the table does not hold.
fn paced(changed: &Changed<'_>, at: &str, at_ordinal: usize) -> String {
    let Changed { op, seq, rank, .. } = changed;
    let Pass {
        first,
        last,
        assigned,
        assigned_at,
        deleted,
        timed,
        later,
        ..
    } = &changed.pass;
    // A window over each key's rows, those `holds` of ordered first, in sequence order as `order`
    // says.
    let by = |row: &str, holds: &str, order: &str| {
        format!(
            "PARTITION BY {} ORDER BY CASE WHEN {holds} THEN 0 ELSE 1 END, {row}.{seq}{order}",
            changed.keyed(row)
        )
    };
    let upsert = format!("_nurt_e.{op} IN (0, 1)");
    let assigning = format!(
        "{upsert} AND NOT {}",
        changed.flagged("_nurt_e", at_ordinal)
    );
    let delete = format!("_nurt_e.{op} = 2");
    let ranking = format!(
        "PARTITION BY {} ORDER BY CASE WHEN {upsert} THEN 0 WHEN {delete} THEN 1 ELSE 2 END, \
         _nurt_e.{seq} DESC",
        changed.keyed("_nurt_e")
    );
    let timing = format!(
        "_nurt_d.{op} = 2 AND _nurt_d.{at} IS NOT NULL AND (_nurt_d.{assigned} IS NULL OR \
         _nurt_d.{seq} > _nurt_d.{assigned})"
    );
    let marking = format!("{timing} AND _nurt_d.{first} < _nurt_d.{seq}");
    let first_of = |holds: &str, value: &str, name: &str| {
        format!(
            "FIRST_VALUE(CASE WHEN {holds} THEN _nurt_d.{value} END) OVER ({}) AS {name}",
            by("_nurt_d", holds, "")
        )
    };
    format!(
        ", _nurt_paced AS (SELECT _nurt_e.*, \
         FIRST_VALUE(CASE WHEN {upsert} THEN _nurt_e.{seq} END) OVER ({first_order}) AS {first}, \
         ROW_NUMBER() OVER ({ranking}) AS {rank}, \
         FIRST_VALUE(CASE WHEN {upsert} THEN _nurt_e.{seq} END) OVER ({ranking}) AS {last}, \
         FIRST_VALUE(CASE WHEN {assigning} THEN _nurt_e.{seq} END) OVER ({assigning_order}) AS \
         {assigned}, \
         FIRST_VALUE(CASE WHEN {assigning} THEN _nurt_e.{at} END) OVER ({assigning_order}) AS \
         {assigned_at}, \
         FIRST_VALUE(CASE WHEN {delete} THEN _nurt_e.{seq} END) OVER ({delete_order}) AS \
         {deleted} FROM {from}), \
         _nurt_marked AS (SELECT _nurt_d.*, {}, {}, {}, {} FROM _nurt_paced _nurt_d)",
        first_of(&timing, seq, &timed.seq),
        first_of(&timing, at, &timed.at),
        first_of(&marking, seq, &later.seq),
        first_of(&marking, at, &later.at),
        first_order = by("_nurt_e", &upsert, ""),
        assigning_order = by("_nurt_e", &assigning, " DESC"),
        delete_order = by("_nurt_e", &delete, " DESC"),
        from = changed.flagging("_nurt_events _nurt_e"),
    )
}

/// The common table expression `_nurt_settled`: each key's row of `_nurt_nexts`, with the
/// sequence its last delete marks it at, where one does, the commit's last truncate's where it is
/// past the key's least sequence, and the first of its deletes that says when, past its last
/// upsert setting that time, among those that mark it, and that time.
fn settled(changed: &Changed<'_>) -> String {
    let Changed { q, .. } = changed;
    let Pass {
        first,
        deleted,
        timed,
        later,
        held,
        low,
        kind,
        marking,
        truncated,
        timing,
        ..
    } = &changed.pass;
    let latest = format!("(SELECT _nurt_c.{q} FROM _nurt_latest _nurt_c)");
    let either = |if_held: &str, if_not: &str| {
        format!("CASE WHEN _nurt_t.{held} = 1 THEN _nurt_t.{if_held} ELSE _nurt_t.{if_not} END")
    };
    format!(
        ", _nurt_settled AS (SELECT _nurt_t.*, CASE WHEN _nurt_t.{deleted} IS NOT NULL AND \
         (_nurt_t.{held} = 1 OR _nurt_t.{first} < _nurt_t.{deleted}) THEN _nurt_t.{deleted} END \
         AS {marking}, CASE WHEN _nurt_t.{low} < {latest} THEN {latest} END AS {truncated}, {} AS \
         {}, {} AS {} FROM _nurt_nexts _nurt_t WHERE _nurt_t.{kind} = 1) SELECT ",
        either(&timed.seq, &later.seq),
        timing.seq,
        either(&timed.at, &later.at),
        timing.at,
    )
}

/// The columns of each changed key's row, `_nurt_z`: as `_nurt_keyed` leaves them, at the latest
/// of its last upsert's sequence and the sequences a delete or truncate marks it at, and with the
/// deletion time `_nurt_keyed` leaves it, or else that of its first deletion past its last upsert
/// setting the time that says when, a truncate's before a delete's of its own sequence, since the
/// truncate applies first.
fn marked(changed: &Changed<'_>, at: &str) -> String {
    let Pass {
        last,
        marking,
        truncated,
        next,
        next_at,
        timing,
        ..
    } = &changed.pass;
    let row = |name: &str| format!("_nurt_z.{name}");
    let columns: Vec<String> = changed
        .columns
        .iter()
        .map(|column| {
            if *column == changed.seq {
                let marked = Changed::later(&row(last), &row(marking));
                return Changed::later(&marked, &row(truncated));
            }
            if column == at {
                return format!(
                    "COALESCE(_nurt_z.{at}, CASE WHEN _nurt_z.{next} IS NOT NULL AND \
                     (_nurt_z.{t} IS NULL OR NOT _nurt_z.{t} < _nurt_z.{next}) THEN \
                     _nurt_z.{next_at} ELSE _nurt_z.{t_at} END)",
                    t = timing.seq,
                    t_at = timing.at,
                );
            }
            row(column)
        })
        .collect();
    columns.join(", ")
}
