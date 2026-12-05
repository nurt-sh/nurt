//! The rows a commit computes where deletes and truncates mark rows deleted, which stay.
//!
//! A key's inserts and updates set its columns, the last not flagging a column setting it. A
//! delete, or a truncate sequenced past the key's row, marks the row, where there is one then: it
//! takes the deletion's sequence, and its deletion time unless the row was deleted already.
//!
//! What it computes of each key, it computes in passes over the keys' rows, by windows over each
//! key's rows, then over the keys and the truncates in sequence order, and the table is joined to
//! each key's row by its key: nothing the commit computes is joined with anything else it
//! computes, so no plan reads one for each row of another, whatever rows the database expects of
//! them, and the statement reads the table only by key.
//!
//! The rows of the table a truncate marks whose key the commit's changes leave no row of, a
//! statement after it computes ([`SqlPlanner::truncated`]): the only one that reads the table
//! whole, where the commit truncates. A database plans a statement by the rows it expects of each
//! read, and expects a read of the table before a truncate to give a share of the table whether
//! the commit truncates or not: PostgreSQL costs a statement holding one as if the commit marked
//! that share, past where it compiles each expression of the statement before running it, which
//! for the statement computing each key's row takes longer than a commit of a thousand changes.

mod truncated;

use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::{End, ended};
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
        let mut sql = self.computing(changed);
        sql.push(&Self::held(changed));
        sql.push(&paced(changed, &at, at_ordinal));
        let rows = match settings(changed) {
            Some(settings) => {
                sql.push(&settings);
                "_nurt_valued"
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
    /// `_nurt_events`, the commit's rows of keys.
    fn held(changed: &Changed<'_>) -> String {
        let Changed {
            op, seq, q, rank, ..
        } = changed;
        let latest = ended(
            &[],
            seq,
            &format!("_nurt_admitted WHERE {op} = 3"),
            End::Greatest,
            [q, rank],
        );
        format!(
            ", _nurt_latest AS ({latest}), \
             _nurt_events AS (SELECT {} FROM _nurt_admitted WHERE {op} IN (0, 1, 2))",
            changed.staged_names(),
        )
    }
}

/// Where rows may flag columns, the common table expressions of what a key's upserts leave in
/// each, over `_nurt_marked`, ending in `_nurt_valued`, which carries what the passes before
/// computed of each key; none where no row may flag one.
fn settings(changed: &Changed<'_>) -> Option<String> {
    if !changed.flags() {
        return None;
    }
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
    let carried = [
        first,
        last,
        &changed.rank,
        assigned,
        assigned_at,
        deleted,
        &timed[0],
        &timed[1],
        &later[0],
        &later[1],
    ]
    .map(String::as_str);
    let op = &changed.op;
    let upsert = |row: &str| format!("{row}.{op} IN (0, 1)");
    Some(format!(
        ", {}",
        changed.settings("_nurt_marked", upsert, &carried)
    ))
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
        first_of(&timing, seq, &timed[0]),
        first_of(&timing, at, &timed[1]),
        first_of(&marking, seq, &later[0]),
        first_of(&marking, at, &later[1]),
        first_order = by("_nurt_e", &upsert, ""),
        assigning_order = by("_nurt_e", &assigning, " DESC"),
        delete_order = by("_nurt_e", &delete, " DESC"),
        from = changed.flagging("_nurt_events _nurt_e"),
    )
}

/// The columns of `_nurt_keyed`, each key's row with the row the table holds of the key: each
/// computed from the key's row, `_nurt_x`, and the table's, `_nurt_p`, beside a value of its type
/// a truncate's row of `_nurt_admitted`, `_nurt_a`, fills it with where the keys meet the
/// truncates, which nothing reads, its own where it has one.
struct Keyed<'a> {
    changed: &'a Changed<'a>,
    at: &'a str,
    /// Each column: what it is computed as, its name, and what a truncate fills it with.
    columns: Vec<[String; 3]>,
}

impl<'a> Keyed<'a> {
    /// The columns of the key's row: each of the table's as the key's row leaves it, but for its
    /// sequence and, of its deletion time, the part its upserts and the table say; whether the
    /// table holds the key, the least sequence the key has a row at, and what the passes over its
    /// rows say of it.
    fn new(changed: &'a Changed<'a>, at: &'a str, at_ordinal: usize) -> Self {
        let Changed { op, seq, .. } = changed;
        let Pass {
            first,
            last,
            assigned,
            deleted,
            timed,
            later,
            held,
            low,
            ..
        } = &changed.pass;
        let mut columns: Vec<[String; 3]> = changed
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, column)| {
                let value = left(changed, (ordinal, column), (at, at_ordinal));
                [value, column.clone(), format!("_nurt_a.{column}")]
            })
            .collect();
        let carried: [(&str, &str); 9] = [
            (op, op),
            (first, seq),
            (last, seq),
            (assigned, seq),
            (deleted, seq),
            (&timed[0], seq),
            (&timed[1], at),
            (&later[0], seq),
            (&later[1], at),
        ];
        columns.extend(carried.iter().map(|(name, like)| {
            [
                format!("_nurt_x.{name}"),
                (*name).to_owned(),
                format!("_nurt_a.{like}"),
            ]
        }));
        let first_key = &changed.keys[0];
        columns.push([
            format!("CASE WHEN _nurt_p.{first_key} IS NULL THEN 0 ELSE 1 END"),
            held.clone(),
            format!("_nurt_a.{op}"),
        ]);
        // A key the table holds no row of and no upsert makes a row of has no row to mark.
        columns.push([
            format!(
                "CASE WHEN _nurt_p.{seq} IS NULL THEN _nurt_x.{first} WHEN _nurt_x.{first} IS \
                 NULL OR _nurt_p.{seq} < _nurt_x.{first} THEN _nurt_p.{seq} ELSE _nurt_x.{first} \
                 END"
            ),
            low.clone(),
            format!("_nurt_a.{seq}"),
        ]);
        Self {
            changed,
            at,
            columns,
        }
    }

    /// The common table expression `_nurt_keyed`, each key's row of `rows` with the row the table
    /// holds of the key, found by its key.
    fn of(&self, rows: &str) -> String {
        let changed = self.changed;
        let computed: Vec<String> = self
            .columns
            .iter()
            .map(|[value, name, _]| format!("{value} AS {name}"))
            .collect();
        format!(
            ", _nurt_keyed AS (SELECT {} FROM {rows} _nurt_x LEFT JOIN {} _nurt_p ON {} WHERE \
             _nurt_x.{} = 1)",
            computed.join(", "),
            changed.target,
            changed.on("_nurt_p", "_nurt_x"),
            changed.rank,
        )
    }

    /// The common table expressions that bring each key together with the truncates that mark
    /// it, in one ordered pass instead of a pair for every key and truncate.
    ///
    /// `_nurt_line` holds each key's row of `_nurt_keyed` that has a row to mark, at the sequence
    /// past which a truncate may give it its deletion time, its least or its last upsert setting
    /// the time, whichever is later, and each truncate that says when it deleted, at its own. In
    /// order of sequence, greatest first, each truncate starts a run of the rows that follow it,
    /// numbered by the count of truncates met, `_nurt_runs`, so a key's run starts with the first
    /// truncate past it: `_nurt_nexts` holds that truncate's sequence and time with each key's
    /// row, where a count and a first value would otherwise aggregate sequences.
    fn timed(&self) -> String {
        let Changed { op, seq, q, .. } = self.changed;
        let at = self.at;
        let Pass {
            assigned,
            said,
            low,
            kind,
            passed,
            next,
            next_at,
            ..
        } = &self.changed.pass;
        let names: Vec<&str> = self
            .columns
            .iter()
            .map(|[_, name, _]| name.as_str())
            .collect();
        let keys: Vec<String> = names.iter().map(|name| format!("_nurt_k.{name}")).collect();
        let truncates: Vec<&str> = self
            .columns
            .iter()
            .map(|[_, _, filled]| filled.as_str())
            .collect();
        let order = format!("ORDER BY _nurt_r.{q} DESC, _nurt_r.{kind} DESC");
        let first = |value: &str| {
            format!(
                "CASE WHEN _nurt_r.{passed} > 0 THEN FIRST_VALUE(_nurt_r.{value}) OVER (PARTITION \
                 BY _nurt_r.{passed} {order}) END"
            )
        };
        format!(
            ", _nurt_line AS (SELECT {}, _nurt_k.{at} AS {said}, CASE WHEN _nurt_k.{assigned} IS \
             NULL OR _nurt_k.{assigned} < _nurt_k.{low} THEN _nurt_k.{low} ELSE _nurt_k.{assigned} \
             END AS {q}, 1 AS {kind} FROM _nurt_keyed _nurt_k WHERE _nurt_k.{low} IS NOT NULL \
             UNION ALL SELECT {}, _nurt_a.{at}, _nurt_a.{seq}, 0 FROM _nurt_admitted _nurt_a WHERE \
             _nurt_a.{op} = 3 AND _nurt_a.{at} IS NOT NULL), \
             _nurt_runs AS (SELECT _nurt_l.*, COUNT(CASE WHEN _nurt_l.{kind} = 0 THEN 1 END) OVER \
             (ORDER BY _nurt_l.{q} DESC, _nurt_l.{kind} DESC ROWS UNBOUNDED PRECEDING) AS \
             {passed} FROM _nurt_line _nurt_l), \
             _nurt_nexts AS (SELECT _nurt_r.*, {} AS {next}, {} AS {next_at} FROM _nurt_runs \
             _nurt_r)",
            keys.join(", "),
            truncates.join(", "),
            first(q),
            first(said),
        )
    }
}

/// What each key's row, `_nurt_x`, and the row the table holds of the key, `_nurt_p`, leave in
/// `column`, at `ordinal`: its key and sequence, its deletion time, `at` at `at_ordinal`, as its
/// last upsert setting it sets it, or else as the table's row holds it; a column rows may flag,
/// as the last upsert not flagging it sets it, or else as the table's row holds it; any other as
/// its last upsert sets it, or else as the table's row holds it.
fn left(
    changed: &Changed<'_>,
    (ordinal, column): (usize, &str),
    (at, at_ordinal): (&str, usize),
) -> String {
    let Pass {
        last,
        assigned,
        assigned_at,
        ..
    } = &changed.pass;
    if *column == changed.seq || changed.keys.iter().any(|key| key == column) {
        format!("_nurt_x.{column}")
    } else if ordinal == at_ordinal {
        format!(
            "CASE WHEN _nurt_x.{assigned} IS NULL THEN _nurt_p.{at} ELSE _nurt_x.{assigned_at} END"
        )
    } else if changed.flaggable(column) {
        // No upsert of the key sets the column: its row keeps what it holds.
        format!(
            "CASE WHEN _nurt_x.{} IS NULL THEN _nurt_p.{column} ELSE _nurt_x.{} END",
            changed.set[ordinal], changed.value[ordinal]
        )
    } else {
        format!("CASE WHEN _nurt_x.{last} IS NULL THEN _nurt_p.{column} ELSE _nurt_x.{column} END")
    }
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
        either(&timed[0], &later[0]),
        timing[0],
        either(&timed[1], &later[1]),
        timing[1],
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
                    t = timing[0],
                    t_at = timing[1],
                );
            }
            row(column)
        })
        .collect();
    columns.join(", ")
}
