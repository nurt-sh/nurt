//! Each key's row with the row the table holds of it, and the ordered pass that brings the keys
//! together with the truncates that mark them.

use super::super::super::ranked::first_past;
use super::super::width::Reading;
use super::super::{Changed, Pass};

/// A column of `_nurt_keyed`.
struct KeyedColumn {
    /// What the column is computed as, from the key's row, `_nurt_x`, and the table's, `_nurt_p`.
    computed: String,
    /// Its name.
    name: String,
    /// The value of its type a truncate's row of `_nurt_admitted`, `_nurt_a`, fills it with where
    /// the keys meet the truncates, which nothing reads: the truncate's own where it has one.
    filled: String,
}

/// The columns of `_nurt_keyed`, each key's row with the row the table holds of the key.
pub(super) struct Keyed<'a> {
    changed: &'a Changed<'a>,
    at: &'a str,
    columns: Vec<KeyedColumn>,
}

impl<'a> Keyed<'a> {
    /// The columns of the key's row: each of the table's as the key's row leaves it, but for its
    /// sequence and, of its deletion time, the part its upserts and the table say; whether the
    /// table holds the key, the least sequence the key has a row at, and what the passes over its
    /// rows say of it.
    pub(super) fn new(changed: &'a Changed<'a>, at: &'a str, at_ordinal: usize) -> Self {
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
        let column = |computed: String, name: &str, filled: &str| KeyedColumn {
            computed,
            name: name.to_owned(),
            filled: format!("_nurt_a.{filled}"),
        };
        let mut columns: Vec<KeyedColumn> = changed
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, name)| {
                let computed = left(changed, (ordinal, name), (at, at_ordinal));
                column(computed, name, name)
            })
            .collect();
        let carried: [(&str, &str); 9] = [
            (op, op),
            (first, seq),
            (last, seq),
            (assigned, seq),
            (deleted, seq),
            (&timed.seq, seq),
            (&timed.at, at),
            (&later.seq, seq),
            (&later.at, at),
        ];
        for (name, like) in carried {
            columns.push(column(format!("_nurt_x.{name}"), name, like));
        }
        let first_key = &changed.keys[0];
        let holds = format!("CASE WHEN _nurt_p.{first_key} IS NULL THEN 0 ELSE 1 END");
        columns.push(column(holds, held, op));
        // A key the table holds no row of and no upsert makes a row of has no row to mark.
        let least = format!(
            "CASE WHEN _nurt_p.{seq} IS NULL THEN _nurt_x.{first} WHEN _nurt_x.{first} IS NULL OR \
             _nurt_p.{seq} < _nurt_x.{first} THEN _nurt_p.{seq} ELSE _nurt_x.{first} END"
        );
        columns.push(column(least, low, seq));
        Self {
            changed,
            at,
            columns,
        }
    }

    /// The common table expression `_nurt_keyed`, each key's row of `rows` with the row the table
    /// holds of the key, found by its key.
    pub(super) fn of(&self, rows: &str) -> String {
        let changed = self.changed;
        let computed: Vec<String> = self
            .columns
            .iter()
            .map(|column| format!("{} AS {}", column.computed, column.name))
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
    /// the time, whichever is later, and each truncate that says when it deleted, at its own;
    /// `_nurt_nexts` holds with each key's row the first truncate past it and its time, as
    /// [`first_past`] finds it.
    pub(super) fn timed(&self) -> String {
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
        let keys: Vec<String> = self
            .columns
            .iter()
            .map(|column| format!("_nurt_k.{}", column.name))
            .collect();
        let truncates: Vec<&str> = self
            .columns
            .iter()
            .map(|column| column.filled.as_str())
            .collect();
        format!(
            ", _nurt_line AS (SELECT {}, _nurt_k.{at} AS {said}, CASE WHEN _nurt_k.{assigned} IS \
             NULL OR _nurt_k.{assigned} < _nurt_k.{low} THEN _nurt_k.{low} ELSE _nurt_k.{assigned} \
             END AS {q}, 1 AS {kind} FROM _nurt_keyed _nurt_k WHERE _nurt_k.{low} IS NOT NULL \
             UNION ALL SELECT {}, _nurt_a.{at}, _nurt_a.{seq}, 0 FROM _nurt_admitted _nurt_a WHERE \
             _nurt_a.{op} = 3 AND _nurt_a.{at} IS NOT NULL), {}",
            keys.join(", "),
            truncates.join(", "),
            first_past(
                "_nurt_nexts",
                "_nurt_line",
                "_nurt_runs.*",
                [q, kind, passed],
                &[(q, next), (said, next_at)],
            ),
        )
    }
}

/// What each key's row, `_nurt_x`, and the row the table holds of the key, `_nurt_p`, leave in
/// `column`, at `ordinal`: its deletion time, `at` at `at_ordinal`, as its last upsert setting it
/// sets it, or else as the table's row holds it; a column rows may flag, where they are read by
/// number, as the last upsert not flagging it sets it, or else as the table's row holds it; any
/// other as its last upsert leaves it, or else as the table's row holds it.
///
/// Read column by column, a flagged column's value, which `_nurt_x` holds, is the table's where no
/// upsert sets it; and a key's columns are the table's row's where it has no upsert.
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
    if ordinal == at_ordinal {
        format!(
            "CASE WHEN _nurt_x.{assigned} IS NULL THEN _nurt_p.{at} ELSE _nurt_x.{assigned_at} END"
        )
    } else if changed.flaggable(column) && changed.reading == Some(Reading::Numbered) {
        // No upsert of the key sets the column: its row keeps what it holds.
        format!(
            "CASE WHEN _nurt_x.{} IS NULL THEN _nurt_p.{column} ELSE _nurt_x.{} END",
            changed.set[ordinal], changed.value[ordinal]
        )
    } else {
        format!("CASE WHEN _nurt_x.{last} IS NULL THEN _nurt_p.{column} ELSE _nurt_x.{column} END")
    }
}
